const IPC = require("./ipc");
const Snowflake = require("./index");

// const WORKER_PORT = Number(process.argv[2] || 9100);
const { LISTEN_HOST, ADVERTISE_HOST, COORD_HOST, COORD_PORT, WORKER_PORT } = require("./config");

const HEARTBEAT_INTERVAL_MS = 1000;

let generator = null;
let heartbeatTimer = null;

let leaseMs = 0;
let leaseExpiresAt = 0;
let registeredAt = 0;

// --- serve clients ---
const server = new IPC(WORKER_PORT, LISTEN_HOST);
server.listen();
console.log(`Worker listening for clients on ${WORKER_PORT}`);

server.on("connection", (client) => {
  client.on("message", (message) => {
    if (message.type !== "getIds") return;

    if (!generator|| performance.now() >= leaseExpiresAt) {
      client.send({
        type: "error",
        requestId: message.requestId,
        message: generator ? "Lease expired" : "Worker not ready",
      });
      return;
    }

    client.send({
      type: "ids",
      requestId: message.requestId,
      ids: Array.from({ length: message.count }, () => generator.nextId()),

    });
  });
});

// --- register with coordinator ---
const coord = new IPC(COORD_PORT, COORD_HOST);

coord.on("connected", () => {
  registeredAt = performance.now();
  coord.send({
    type: "register",
    pid: process.pid,
    host: ADVERTISE_HOST,
    port: WORKER_PORT,
  });
});

coord.on("message", (message) => {
  if (message.type === "assign") {
    leaseMs = message.leaseMs;
    leaseExpiresAt = registeredAt + leaseMs;
    generator = new Snowflake(message.workerId);
    console.log(`Assigned worker ID ${message.workerId} (pid ${process.pid}, port ${WORKER_PORT})`);

    clearInterval(heartbeatTimer);
    heartbeatTimer = setInterval(() => {
        if (performance.now() >= leaseExpiresAt) {
            console.log("Lease expired, exiting");
            process.exit(1);
        }        
      coord.send({ type: "heartbeat", sentAt: performance.now() });
    }, HEARTBEAT_INTERVAL_MS);
  }

  if (message.type === "heartbeatAck") {
    leaseExpiresAt = message.sentAt + leaseMs;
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