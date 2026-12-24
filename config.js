const os = require("os");

const LISTEN_HOST = process.env.LISTEN_HOST || "127.0.0.1";
const HTTP_PORT = Number(process.env.HTTP_PORT || 8080);

const ownIP = () => Object.values(os.networkInterfaces()).flat().find(a => a.family === "IPv4" && !a.internal).address;

module.exports = {
    LISTEN_HOST,
    HTTP_PORT,
    GATEWAY_URL: process.env.GATEWAY_URL || `http://127.0.0.1:${HTTP_PORT}`,
    // the address other processes should use to reach this one
    ADVERTISE_HOST: LISTEN_HOST === "0.0.0.0" ? ownIP() : LISTEN_HOST,
    COORD_HOST: process.env.COORD_HOST || "127.0.0.1",
    COORD_PORT: Number(process.env.COORD_PORT || 9000),
    WORKER_PORT: Number(process.argv[2] || process.env.WORKER_PORT || 9100),
  };