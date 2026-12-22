const IPC = require("./ipc");

const EPOCH = 1288834974657n;

const decodeID = (id) => {
    const n = BigInt(id);
    return {
        time: new Date(Number((n >> 22n) + EPOCH)).toISOString(),
        workerId: Number((n >> 12n) & 1023n),
        sequence: Number(n & 4095n),
    };
};

const ipc = new IPC(9000, "127.0.0.1");
const pendingRequests = new Map();
let nextRequestID = 0;

const getID = () =>
    new Promise((resolve, reject) => {
        const requestId = nextRequestID++;
        pendingRequests.set(requestId, { resolve, reject });
        ipc.send({ type: "getId", requestId });
    });

ipc.on("message", (message) => {
    const request = pendingRequests.get(message.requestId);
    if (!request) return;

    pendingRequests.delete(message.requestId);
    if (message.type === "id") request.resolve(message.id);
    else request.reject(new Error(message.message));
});

ipc.on("connected", () => {
    console.log("Connected to coordinator");
    const seen = new Set();

    setInterval(async () => {
        const results = await Promise.allSettled(Array.from({ length: 6 }, () => getID()));
        const servedBy = [];

        for (const r of results) {
            if (r.status === "rejected") {
                servedBy.push("x");
                continue;
            }
            if (seen.has(r.value)) console.log(`Duplicate ID detected: ${r.value}`);
            seen.add(r.value);
            servedBy.push(decodeID(r.value).workerId);
        }

        console.log(`[${servedBy}]  total unique: ${seen.size}`);
    }, 1000);
});

ipc.on("disconnected", () => {
    console.log("Coordinator gone, exiting");
    process.exit(0);
});

ipc.on("connectionError", (err) => {
    console.error(`Connection error: ${err.message}`);
    process.exit(1);
});

ipc.connect();