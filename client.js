const IPC = require("./ipc");
const { COORD_HOST, COORD_PORT } = require("./config");

const EPOCH = 1288834974657n;
const TIMEOUT_MS = 2000;

const decodeID = (id) => {
  const n = BigInt(id);
  return {
    time: new Date(Number((n >> 22n) + EPOCH)).toISOString(),
    workerId: Number((n >> 12n) & 1023n),
    sequence: Number(n & 4095n),
  };
};

const coord = new IPC(COORD_PORT, COORD_HOST);
const workerConns = []; // { workerId, ipc }
let nextWorker = 0;
let nextRequestID = 0;
const pendingRequests = new Map();

const listWorkers = () =>
  new Promise((resolve, reject) => {
    const requestId = nextRequestID++;
    const timer = setTimeout(() => {
      pendingRequests.delete(requestId);
      reject(new Error("listWorkers timeout"));
    }, TIMEOUT_MS);

    pendingRequests.set(requestId, {
      resolve: (workers) => {
        clearTimeout(timer);
        resolve(workers);
      },
      reject: (err) => {
        clearTimeout(timer);
        reject(err);
      },
    });

    coord.send({ type: "listWorkers", requestId });
  });

const connectWorker = (info) => {
  if (workerConns.some((w) => w.workerId === info.workerId)) return;

  const ipc = new IPC(info.port, info.host);
  const entry = { workerId: info.workerId, ipc };
//   workerConns.push(entry);
//   console.log(`Connected to worker ${info.workerId} at ${info.host}:${info.port}`);

  ipc.on("message", (message) => {
    const request = pendingRequests.get(message.requestId);
    if (!request) return;
    pendingRequests.delete(message.requestId);
    if (message.type === "id") request.resolve(message.id);
    else request.reject(new Error(message.message || "worker error"));
  });

  ipc.on("disconnected", () => {
    const i = workerConns.indexOf(entry);
    if (i !== -1) workerConns.splice(i, 1);
    console.log(`Worker ${info.workerId} connection lost`);
  });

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
  const list = await listWorkers();
  for (const info of list) connectWorker(info);
};

const getID = () => {
  if (workerConns.length === 0) {
    return Promise.reject(new Error("No workers available"));
  }

  nextWorker = nextWorker % workerConns.length;
  const worker = workerConns[nextWorker];
  nextWorker = (nextWorker + 1) % workerConns.length;

  const requestId = nextRequestID++;

  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      pendingRequests.delete(requestId);
      reject(new Error(`Timeout waiting for worker ${worker.workerId}`));
      worker.ipc.close();
    }, TIMEOUT_MS);

    pendingRequests.set(requestId, {
      resolve: (id) => {
        clearTimeout(timer);
        resolve(id);
      },
      reject: (err) => {
        clearTimeout(timer);
        reject(err);
      },
    });

    worker.ipc.send({ type: "getId", requestId });
  });
};

coord.on("message", (message) => {
  if (message.type === "workers") {
    const request = pendingRequests.get(message.requestId);
    if (!request) return;
    pendingRequests.delete(message.requestId);
    request.resolve(message.workers);
  }
});

coord.on("connected", async () => {
  console.log("Connected to coordinator (discovery only)");

  try {
    await refreshWorkers();
  } catch (err) {
    console.error(`initial discovery failed: ${err.message}`);
  }

  setInterval(() => {
    refreshWorkers().catch((err) => console.error(`refresh failed: ${err.message}`));
  }, 5000);

  const seen = new Set();
  setInterval(async () => {
    const results = await Promise.allSettled(Array.from({ length: 6 }, () => getID()));
    const servedBy = [];

    for (const result of results) {
      if (result.status === "rejected") {
        servedBy.push("x");
        continue;
      }
      if (seen.has(result.value)) console.log(`Duplicate ID detected: ${result.value}`);
      seen.add(result.value);
      servedBy.push(decodeID(result.value).workerId);
      console.log(result.value, decodeID(result.value));
    }

    console.log(`[${servedBy}]  total unique: ${seen.size}`);
  }, 1000);
});

coord.on("disconnected", () => {
  // Option B: ID traffic can continue on existing worker connections
//   console.log("Coordinator gone — still using known workers");
    console.log("Coordinator gone, exiting");
    process.exit(1);
});

coord.on("connectionError", (err) => {
  console.error(`Coordinator connection error: ${err.message}`);
  process.exit(1);
});

coord.connect();