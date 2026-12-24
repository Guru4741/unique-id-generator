const { GATEWAY_URL } = require("./config");

const EPOCH = 1288834974657n;

const decodeID = (id) => {
  const n = BigInt(id);
  return {
    time: new Date(Number((n >> 22n) + EPOCH)).toISOString(),
    workerId: Number((n >> 12n) & 1023n),
    sequence: Number(n & 4095n),
  };
};

const getID = async () => {
  const res = await fetch(`${GATEWAY_URL}/id`);
  const body = await res.json();
  if (!res.ok) throw new Error(body.error);
  return body.id;
};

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