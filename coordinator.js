const IPC = require("./ipc");

const MAX_WORKER_ID = 1023;
const HEARTBEAT_INTERVAL_MS = 1000;
const HEARTBEAT_TIMEOUT_MS = 3 * HEARTBEAT_INTERVAL_MS;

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

const ipc = new IPC(9000);
ipc.on("error", (err) => {
  console.error(`Coordinator listen error: ${err.message}`);
  process.exit(1);
});
ipc.listen();
console.log("Coordinator listening on 9000");

setInterval(() => {
  const now = Date.now();
  for (const worker of [...workers]) {
    if (now - worker.lastHeartbeat > HEARTBEAT_TIMEOUT_MS) {
      console.log(`Worker ${worker.workerId} missed heartbeats, disconnecting`);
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
      conn.lastHeartbeat = Date.now();
      conn.send({ type: "assign", workerId: conn.workerId });
      workers.push(conn);
      console.log(
        `Worker ${conn.workerId} registered (pid ${message.pid}, ${conn.host}:${conn.port})`
      );
      return;
    }

    if (message.type === "heartbeat") {
      conn.lastHeartbeat = Date.now();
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
    usedWorkerIds.delete(conn.workerId);
    console.log(`Worker ${conn.workerId} disconnected, ID freed`);
  });
});