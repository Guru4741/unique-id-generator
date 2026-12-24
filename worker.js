// const Snowflake = require('./index');

// // const workerID = Number(process.argv[2]);
// // const generator = new Snowflake(workerID);

// let generator = null;

// // process.on("message",({requestId}) => {
    
// //         // process.send(generator.nextId());
// //         process.send({
// //             requestId,
// //             id: generator.nextId()
// //         })
  
// // })

// process.on("message", (message) => {
//     if (message.type === "assign") {
//         generator = new Snowflake(message.workerId);
//         return;
//     }

//     if (message.type === "next") {
//         process.send({ type: "id", requestId: message.requestId, id: generator.nextId() });
//     }
// })

// process.send({type: "register" });

const IPC = require("./ipc");
const Snowflake = require("./index");
const { type } = require("node:os");

// const SOCKET_PATH = "/tmp/idgen.sock";

const HEARTBEAT_INTERVAL_MS = 1000;
const HEARTBEAT_TIMEOUT_MS = 3 * HEARTBEAT_INTERVAL_MS;

const ipc = new IPC(9000, "127.0.0.1");
let generator = null;
let heartbeatTimer = null;

ipc.on("connected", () => {
    ipc.send({type: "register", pid: process.pid });
})

ipc.on("message", (message) => {
    if (message.type === "assign") {
        generator = new Snowflake(message.workerId);
        console.log(`Assigned worker ID ${message.workerId} (pid ${process.pid})`);

        setInterval(() => {
            ipc.send({type: "heartbeat"})
        }, HEARTBEAT_INTERVAL_MS);



        return;
    }

    if (message.type === "next") {
        ipc.send({ type: "id", requestId: message.requestId, id: generator.nextId() });
    }
})

ipc.on("disconnected", () => {
    clearInterval(heartbeatTimer);
    console.log("Disconnected from coordinator, exiting");
    process.exit(0);    
})

ipc.on("connectionError", (err) => {
    console.error(`Connection error: ${err.message}`);
    process.exit(1);
});

ipc.connect();