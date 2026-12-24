const IPC = require("./ipc");
const Snowflake = require("./index");

const WORKER_PORT = Number(process.argv[2] || 9100);
const HEARTBEAT_INTERVAL_MS = 1000;

let generator = null;
let heartbeatTimer = null;

// --- serve clients ---
const server = new IPC(WORKER_PORT, "127.0.0.1");
server.listen();
console.log(`Worker listening for clients on ${WORKER_PORT}`);

server.on("connection", (client) => {
  client.on("message", (message) => {
    if (message.type !== "getId") return;

    if (!generator) {
      client.send({
        type: "error",
        requestId: message.requestId,
        message: "Worker not ready",
      });
      return;
    }

    client.send({
      type: "id",
      requestId: message.requestId,
      id: generator.nextId(),
    });
  });
});

// --- register with coordinator ---
const coord = new IPC(9000, "127.0.0.1");

coord.on("connected", () => {
  coord.send({
    type: "register",
    pid: process.pid,
    host: "127.0.0.1",
    port: WORKER_PORT,
  });
});

coord.on("message", (message) => {
  if (message.type === "assign") {
    generator = new Snowflake(message.workerId);
    console.log(`Assigned worker ID ${message.workerId} (pid ${process.pid}, port ${WORKER_PORT})`);

    clearInterval(heartbeatTimer);
    heartbeatTimer = setInterval(() => {
      coord.send({ type: "heartbeat" });
    }, HEARTBEAT_INTERVAL_MS);
  }
});

coord.on("disconnected", () => {
  clearInterval(heartbeatTimer);
  console.log("Disconnected from coordinator, exiting");
  process.exit(0);
});

coord.on("connectionError", (err) => {
  console.error(`Coordinator connection error: ${err.message}`);
  process.exit(1);
});

coord.connect();