const IPC = require("./ipc");
const { LISTEN_HOST, COORD_PORT } = require("./config");


const MAX_WORKER_ID = 1023;
const HEARTBEAT_INTERVAL_MS = 1000;
const HEARTBEAT_TIMEOUT_MS = 3 * HEARTBEAT_INTERVAL_MS;

const LEASE_MS = 3000;
const LEASE_MARGIN_MS = 500;

const workers = [];
const usedWorkerIds = new Set();

const allocateWorkerId = () => {
  for (let id = 0; id <= MAX_WORKER_ID; id++) {
    if (!usedWorkerIds.has(id)) {
      usedWorkerIds.add(id);
      return id;
    }
  }
  return null;
};

const ipc = new IPC(COORD_PORT, LISTEN_HOST);
ipc.on("error", (err) => {
  console.error(`Coordinator listen error: ${err.message}`);
  process.exit(1);
});
ipc.listen();
console.log(`Coordinator listening on ${COORD_PORT}`);

setInterval(() => {
//   const now = Date.now();
  const now = performance.now();
  for (const worker of [...workers]) {
    if (now - worker.lastHeartbeat > LEASE_MS) {
        console.log(`Worker ${worker.workerId} lease expired, disconnecting`);
      worker.close();
    }
  }
}, HEARTBEAT_INTERVAL_MS);

ipc.on("connection", (conn) => {
  conn.on("message", (message) => {
    if (message.type === "register") {
      conn.workerId = allocateWorkerId();
      conn.host = message.host;
      conn.port = message.port;
      //conn.lastHeartbeat = Date.now();
      conn.lastHeartbeat = performance.now();
      conn.send({ type: "assign", workerId: conn.workerId, leaseMs: LEASE_MS });
      workers.push(conn);
      console.log(
        `Worker ${conn.workerId} registered (pid ${message.pid}, ${conn.host}:${conn.port})`
      );
      return;
    }

    if (message.type === "heartbeat") {
      //conn.lastHeartbeat = Date.now();
      conn.lastHeartbeat = performance.now();
      conn.send({ type: "heartbeatAck", sentAt: message.sentAt });
      return;
    }

    if (message.type === "listWorkers") {
      conn.send({
        type: "workers",
        requestId: message.requestId,
        workers: workers.map((w) => ({
          workerId: w.workerId,
          host: w.host,
          port: w.port,
        })),
      });
      return;
    }
  });

  conn.on("disconnected", () => {
    const index = workers.indexOf(conn);
    if (index !== -1) workers.splice(index, 1);

    if (conn.workerId === undefined) return;
    const freeAt = conn.lastHeartbeat + LEASE_MS + LEASE_MARGIN_MS;
    const delay = Math.max(0, freeAt - performance.now());
    console.log(`Worker ${conn.workerId} disconnected, ID held for ${Math.round(delay)}ms`);
      
    // usedWorkerIds.delete(conn.workerId);
    // console.log(`Worker ${conn.workerId} disconnected, ID freed`);
    setTimeout(() => {
        usedWorkerIds.delete(conn.workerId);
        console.log(`Worker ID ${conn.workerId} freed`);
      }, delay);
  });
});