const RETRY_DELAY_MS = 200;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const createIdClient = ({ url, batchSize = 100, refillAt = 20, timeoutMs = 2000 }) => {
  const buffer = [];
  let refilling = null; // the refill in progress, shared by all callers

  const fetchBatch = async () => {
    const res = await fetch(`${url}/ids?count=${batchSize}`, {
      signal: AbortSignal.timeout(timeoutMs),
    });
    const body = await res.json();
    if (!res.ok) throw new Error(body.error);
    return body.ids;
  };

  const fetchWithRetry = async () => {
    try {
      return await fetchBatch();
    } catch {
      await sleep(RETRY_DELAY_MS);
      return fetchBatch();
    }
  };

  const refill = () => {
    if (!refilling) {
      refilling = fetchWithRetry()
        .then((ids) => { buffer.push(...ids); })
        .finally(() => { refilling = null; });
    }
    return refilling;
  };

  const next = async () => {
    // a loop, because other callers may empty the new batch first
    while (buffer.length === 0) await refill();

    const id = buffer.shift();
    // background refill: if it fails, a later call tries again
    if (buffer.length <= refillAt) refill().catch(() => {});
    return id;
  };

  return { next };
};

module.exports = { createIdClient };