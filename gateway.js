const http = require("http");
const IPC = require("./ipc");
const { LISTEN_HOST, COORD_HOST, COORD_PORT, HTTP_PORT } = require("./config");

const DISCOVERY_TIMEOUT_MS = 2000;
const WORKER_TIMEOUT_MS = 500;
const REFRESH_INTERVAL_MS = 2000;
const MAX_ATTEMPTS = 3;
const MAX_BATCH = 1000;


const coord = new IPC(COORD_PORT, COORD_HOST);
const workerConns = []; // { workerId, ipc }
const pendingRequests = new Map();
let nextWorker = 0;
let nextRequestID = 0;

// Sends a message and resolves with the reply that has the same requestId
const request = (ipc, type, timeoutMs, data = {}) =>
  new Promise((resolve, reject) => {
    const requestId = nextRequestID++;
    const timer = setTimeout(() => {
      pendingRequests.delete(requestId);
      const error = new Error(`${type} timed out`);
      error.timedOut = true;
      reject(error);
    }, timeoutMs);

    pendingRequests.set(requestId, { resolve, reject, timer });
    ipc.send({ ...data, type, requestId });
  });

const handleReply = (message) => {
  const pending = pendingRequests.get(message.requestId);
  if (!pending) return;

  clearTimeout(pending.timer);
  pendingRequests.delete(message.requestId);
  if (message.type === "error") pending.reject(new Error(message.message));
  else pending.resolve(message);
};

// --- workers ---
const removeWorker = (entry) => {
  const i = workerConns.indexOf(entry);
  if (i === -1) return;
  workerConns.splice(i, 1);
  console.log(`Worker ${entry.workerId} removed`);
};

const connectWorker = (info) => {
  if (workerConns.some((w) => w.workerId === info.workerId)) return;

  const ipc = new IPC(info.port, info.host);
  const entry = { workerId: info.workerId, ipc };

  ipc.on("message", handleReply);
  ipc.on("disconnected", () => removeWorker(entry));
  ipc.on("connectionError", (err) => {
    console.error(`Worker ${info.workerId}: ${err.message}`);
  });
  ipc.on("connected", () => {
    workerConns.push(entry);
    console.log(`Connected to worker ${info.workerId} at ${info.host}:${info.port}`);
  });

  ipc.connect();
};

const refreshWorkers = async () => {
  try {
    const { workers } = await request(coord, "listWorkers", DISCOVERY_TIMEOUT_MS);
    workers.forEach(connectWorker);
  } catch (err) {
    console.error(`Discovery failed: ${err.message}`);
  }
};

const getIDsOnce = async (count) => {
    if (workerConns.length === 0) throw new Error("No workers available");
  
    nextWorker = nextWorker % workerConns.length;
    const worker = workerConns[nextWorker];
    nextWorker = (nextWorker + 1) % workerConns.length;
  
    try {
      const { ids } = await request(worker.ipc, "getIds", WORKER_TIMEOUT_MS, { count });
      return ids;
    } catch (err) {
      if (err.timedOut) {
        removeWorker(worker); // so the retry can't pick it again
        worker.ipc.close();
      }
      throw err;
    }
  };
  
  const getIDs = async (count) => {
    let lastError;
    for (let attempt = 0; attempt < MAX_ATTEMPTS; attempt++) {
      try {
        return await getIDsOnce(count);
      } catch (err) {
        lastError = err;
      }
    }
    throw lastError;
  };
// --- coordinator ---
coord.on("message", handleReply);

coord.on("connected", () => {
  console.log("Connected to coordinator");
  refreshWorkers();
  setInterval(refreshWorkers, REFRESH_INTERVAL_MS);
});

coord.on("disconnected", () => {
  console.log("Coordinator gone, exiting");
  process.exit(1); // the restart policy brings it back
});

coord.on("connectionError", (err) => {
  console.error(`Coordinator connection error: ${err.message}`);
  process.exit(1);
});

coord.connect();

// --- HTTP ---
const sendJson = (res, status, body) => {
  res.writeHead(status, {
    "Content-Type": "application/json",
    "Cache-Control": "no-store", // an ID must never come from a cache
  });
  res.end(JSON.stringify(body));
};

const server = http.createServer(async (req, res) => {
    const [path, query] = req.url.split("?");
  
    if (req.method !== "GET" || (path !== "/id" && path !== "/ids")) {
      return sendJson(res, 404, { error: "Not found" });
    }
  
    const count = path === "/id" ? 1 : Number(new URLSearchParams(query).get("count"));
    if (!Number.isInteger(count) || count < 1 || count > MAX_BATCH) {
      return sendJson(res, 400, { error: `count must be between 1 and ${MAX_BATCH}` });
    }
  
    try {
      const ids = await getIDs(count);
      sendJson(res, 200, path === "/id" ? { id: ids[0] } : { ids });
    } catch (err) {
      sendJson(res, 503, { error: err.message });
    }
  });

server.listen(HTTP_PORT, LISTEN_HOST, () => {
  console.log(`Gateway listening on ${HTTP_PORT}`);
});