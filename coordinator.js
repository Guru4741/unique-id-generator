const IPC = require("./ipc");
// const { fork } = require('child_process');
const path = require('path');

const SOCKET_PATH = "/tmp/idgen.sock";

const NUM_WORKERS = 3;
// const IDS_PER_WORKER = 5000;
const MAX_WORKER_ID = 1023;
const EPOCH = 1288834974657n;
const TIMEOUT_MS = 2000;
const RESPAWN_DELAY_MS = 500;

const HEARTBEAT_INTERVAL_MS = 1000;
const HEARTBEAT_TIMEOUT_MS = 3 * HEARTBEAT_INTERVAL_MS;

// const decodeID = (id) => {
//     const n = BigInt(id);
//     return {
//         time: new Date(Number((n >> 22n) + EPOCH)).toISOString(),
//         workerId: Number((n >> 12n) & 1023n),
//         sequence: Number(n & 4095n),
//     }
// }

const children = [];
const workers = [];
// const seen = new Set();
// let pending = IDS_PER_WORKER * NUM_WORKERS;
const usedWorkerIds = new Set();
const pendingRequests = new Map();
let nextRequestID = 0;
let nextWorker = 0;
let shuttingDown = false;

const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

const getID = () => {

    // if (children.length === 0) {
    //     return Promise.reject(new Error("No workers available"));
    // }

    if (workers.length === 0) {
        return Promise.reject(new Error("No workers available"));
    }

    // nextChild = nextChild % children.length;
    // const child = children[nextChild];
    // nextChild = (nextChild + 1) % children.length;



    nextWorker = nextWorker % workers.length;
    const worker = workers[nextWorker];
    nextWorker = (nextWorker + 1) % workers.length;

    const requestID = nextRequestID++;

    return new Promise((resolve, reject) => {
        // pendingRequests.set(requestID, resolve);
        // child.send({requestId: requestID});
        const timer = setTimeout(() => {
            pendingRequests.delete(requestID);
            reject(new Error(`Timeout waiting for ID from worker ${worker.pid}`));
            console.log(`Worker ${worker.workerId} unresponsive, killing it`);
            // worker.kill("SIGKILL");
            worker.close();
        }, TIMEOUT_MS);

        pendingRequests.set(requestID, { resolve, reject, timer, worker });
        // child.send({requestId: requestID});
        worker.send({type: "next", requestId: requestID});
    })
}

const ipc = new IPC(9000);
ipc.listen();
console.log(`Coordinator listening on 9000`);


const allocateWorkerId = () => {
    for (let id = 0; id <= MAX_WORKER_ID; id++) {
        if (!usedWorkerIds.has(id)) {
            usedWorkerIds.add(id);
            return id;
        }
    }
    return null;
}

setInterval(() => {
    const now = Date.now();
    for (const worker of [...workers]) {
        if (now - worker.lastHeartbeat > HEARTBEAT_TIMEOUT_MS) {
            console.log(`Worker ${worker.workerId} missed heartbeats, disconnecting`);
            worker.close();
        }
    }
}, HEARTBEAT_INTERVAL_MS);

ipc.on("connection", (worker) => {
    worker.on("message", (message) => {
        if (message.type === "register") {
            worker.workerId = allocateWorkerId();
            worker.lastHeartbeat = Date.now();
            worker.send({ type: "assign", workerId: worker.workerId });
            workers.push(worker);
            console.log(`Worker ${worker.workerId} registered (pid ${message.pid})`);
            return;
          }

          if (message.type === "heartbeat") {
            worker.lastHeartbeat = Date.now();
            return;
          }

          if (message.type === "getId") {
            getID()
                .then((id) => worker.send({ type: "id", requestId: message.requestId, id }))
                .catch((err) => worker.send({ type: "error", requestId: message.requestId, message: err.message }));
            return;
        }

          if (message.type === "id") {
            const request = pendingRequests.get(message.requestId);
            if (!request) return;
            clearTimeout(request.timer);
            pendingRequests.delete(message.requestId);
            request.resolve(message.id);
          }
    })

    worker.on("disconnected", () => {
        const index = workers.indexOf(worker);
        if (index !== -1) workers.splice(index, 1);
        for (const [requestId, request] of pendingRequests) {
          if (request.worker !== worker) continue;
          clearTimeout(request.timer);
          pendingRequests.delete(requestId);
          request.reject(new Error(`Worker ${worker.workerId} disconnected`));
        }
        if (worker.workerId === undefined) return;
        usedWorkerIds.delete(worker.workerId);
        console.log(`Worker ${worker.workerId} disconnected, ID freed`);
      });
})

// setInterval(async () => {
//     const results = await Promise.allSettled(Array.from({ length: 6 }, () => getID()));

//     const servedBy = [];

//     for (const r of results) {
//         if (r.status === "rejected") {
//           servedBy.push("x");
//           continue;
//         }
//         if (seen.has(r.value)) console.log(`Duplicate ID detected: ${r.value}`);
//         seen.add(r.value);
//         servedBy.push(decodeID(r.value).workerId);
//       }
//     console.log(`[${servedBy}]  total unique: ${seen.size}`);


// }, 1000)

// const spawnChild = () => {
//     const child = fork(path.join(__dirname, "child.js"));
    

//     console.log("Children: ", children.length);

//     child.on("message", (message) => {
//         // const request = pendingRequests.get(requestId);
//         // if (!request) return

//         // clearTimeout(request.timer);
//         // pendingRequests.delete(requestId);
//         // request.resolve(id);
        
//         if (message.type === "register") {
//             child.workerId = allocateWorkerId();
//             child.send({type: "assign", workerId: child.workerId});
//             children.push(child);
//             console.log(`Worker ${child.workerId} ready (pid ${child.pid})`);
//             return;
//         }

//         if (message.type === "id") {
//             const request = pendingRequests.get(message.requestId);
//             if (!request) return;

//             clearTimeout(request.timer);
//             pendingRequests.delete(message.requestId);
//             request.resolve(message.id);
//         }
//     })

//     child.on("error", (error) => {
//         console.error(`Worker ${child.pid} error: ${error.message}`);
//     })

//     child.on("exit", (code, signal) => {
//         const index = children.indexOf(child);
//         if (index !== -1) children.splice(index, 1);

//         for (const [requestId, request] of pendingRequests) {
//             if (request.child !== child) continue;
//             clearTimeout(request.timer);
//             pendingRequests.delete(requestId);
//             request.reject(new Error(`Worker ${child.pid} exited with code ${code} and signal ${signal}`));
//         }

//         // if (children.length === 0) {
//         //     console.log("No workers available, shutting down");
//         //     process.exit(0);
//         // }

//         usedWorkerIds.delete(child.workerId);

//         if (shuttingDown) return;
//         console.log(`Worker ${child.workerId} (pid ${child.pid}) died: ${signal ?? code}, respawning`);
//         setTimeout(spawnChild, RESPAWN_DELAY_MS);

//     })

//     // children.push(child);
// }

// for (let workerID = 0; workerID < NUM_WORKERS; workerID++) {
// for (let i = 0; i < NUM_WORKERS; i++) {
//     spawnChild();
//     // const child = fork(path.join(__dirname, "child.js"), [String(workerID)]);
    

//     // console.log("Children: ", children.length);

//     // child.on("message", ({requestId, id}) => {
//     //     // if (seen.has(id)) {
//     //     //     console.log(`Duplicate ID detected: ${id}`);
//     //     //     return;
//     //     // }
//     //     // seen.add(id);

//     //     // console.log(`Worker ${workerID} generated ID: ${id}`);        
//     //     // console.log(decodeID(id));

//     //     // if (--pending === 0) {
//     //     //     console.log(`\nReceived ${seen.size} unique IDs`);
//     //     //     children.forEach((c) => c.disconnect());
//     //     // }

//     //     const request = pendingRequests.get(requestId);
//     //     if (!request) return

//     //     clearTimeout(request.timer);
//     //     pendingRequests.delete(requestId);
//     //     request.resolve(id);

//     //     // const resolve = pendingRequests.get(requestId);
//     //     // pendingRequests.delete(requestId);
//     //     // resolve(id);
//     // })

//     // child.on("error", (error) => {
//     //     console.error(`Worker ${child.pid} error: ${error.message}`);
//     // })

//     // child.on("exit", (code, signal) => {
//     //     const index = children.indexOf(child);
//     //     if (index !== -1) children.splice(index, 1);

//     //     for (const [requestId, request] of pendingRequests) {
//     //         if (request.child !== child) continue;
//     //         clearTimeout(request.timer);
//     //         request.reject(new Error(`Worker ${child.pid} exited with code ${code} and signal ${signal}`));
//     //         pendingRequests.delete(requestId);
//     //     }

//     //     if (children.length === 0) {
//     //         console.log("No workers available, shutting down");
//     //         process.exit(0);
//     //     }
//     // })

//     // children.push(child);

//     // for (let i = 0; i < IDS_PER_WORKER; i++) {
//     //     child.send("next");
//     // }
// }

// const main = async () => {
//     await sleep(500);

//     const ids = await Promise.allSettled(Array.from({ length: 15 }, () => getID()));

//     console.log(`Ids: ${ids}`);

//     const seen = new Set();

//     for (const id of ids) {
//       if (seen.has(id)) console.log(`Duplicate ID detected: ${id}`);
//       seen.add(id);
//       console.log(id, decodeID(id));
//     }
    
//     console.log(`\nReceived ${seen.size} unique IDs`);
//     shuttingDown = true;
//     children.forEach((c) => c.disconnect());
//   }

// const main = async () => {
//     const batch = Array.from({ length: 15 }, () => getID());
//     children[0].kill("SIGKILL");
//     const results = await Promise.allSettled(batch);
//     for (const r of results) {
//         if (r.status === "fulfilled") console.log(r.value, decodeID(r.value));
//         else console.log(`Failed: ${r.reason.message}`);
//     }
//     const after = await Promise.allSettled(Array.from({ length: 6 }, () => getID()));
//     console.log("\nAfter the kill:", after.map((r) => r.value && decodeID(r.value).workerId));
//     children.forEach((c) => c.disconnect());
// };

// const main = async () => {
//     await sleep(500); // children need time to start and register
//     const seen = new Set();
//     for (let round = 1; round <= 20; round++) {
//       if (round === 3) {
//         console.log(`\n>>> SIGKILL worker ${children[0].workerId}`);
//         children[0].kill("SIGKILL");
//       }
//       if (round === 8) {
//         console.log(`\n>>> SIGSTOP (freeze) worker ${children[0].workerId}`);
//         children[0].kill("SIGSTOP");
//       }
//       const results = await Promise.allSettled(Array.from({ length: 6 }, () => getID()));
//       const servedBy = [];
//       for (const r of results) {
//         if (r.status === "rejected") {
//           servedBy.push("x");
//           continue;
//         }
//         if (seen.has(r.value)) console.log(`Duplicate ID detected: ${r.value}`);
//         seen.add(r.value);
//         servedBy.push(decodeID(r.value).workerId);
//       }
//       console.log(`Round ${round}: [${servedBy}]`);
//       await sleep(300);
//     }
//     console.log(`\nUnique IDs: ${seen.size}`);
//     shuttingDown = true;
//     children.forEach((c) => c.disconnect());
//   };

//   main();