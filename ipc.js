// const net = require("net")
// const EventEmitter = require("events");
// const fs = require("fs");

// const SOCKET_PATH = "/tmp/my-node-ipc-new.sock";

// class IPC extends EventEmitter {

//   constructor() {
//     super()
//     this.server = null;
//     this.socket = null;
//   }

//   listen() {
//     this.server = net.createServer(socket => {
//       this.attach(socket);
//     })

//     this.server.listen(SOCKET_PATH);

//     process.on("exit", () => {
//       fs.unlinkSync(SOCKET_PATH);
//       this.close();
//     })

//     process.on("SIGINT", () => {
//       fs.unlinkSync(SOCKET_PATH);
//       this.close();
//     })
//   }
  
//   attach(socket) {
//     this.socket = socket;
//     let buffer;

//     socket.on("data", (chunk) => {
//       buffer += chunk.toString();

//       let index;

//       while((index = buffer.indexOf("\n")) !== -1) {
//         const message = buffer.slice(0, index);
//         buffer = buffer.slice(index + 1);
//         this.emit("message", JSON.parse(message));
//       }
//     })

//     socket.on("close", () => {
//       if (this.socket === socket) {
//         this.socket = null;
//       }

//       this.emit("disconnected");
//     })
//   }

//   connect() {
//     const socket = net.createConnection(SOCKET_PATH);
    
//     socket.on("connect", () => {
//       this.attach(socket);
//       this.emit("connected");
//     })

//    return socket;
//   }

//   send(data) {
//     this.socket.write(JSON.stringify(data) + "\n");
//   }

//   close() {
//     this.socket?.destroy();
//     this.server.close();
//   }

// }

// module.exports = IPC;




const net = require("net");
const EventEmitter = require("events");
const fs = require("fs");

const SOCKET_PATH = "/tmp/my-node-ipc-new.sock";
const PORT = 9000;
const HOST = "127.0.0.1";

class IPC extends EventEmitter {
    constructor(port = PORT, host = HOST) {
        super();
        // this.socketPath = socketPath;
        this.port = port;
        this.host = host;
        this.socket = null;
        this.buffer = "";
        this.server = null;
    }

    listen() {

        // fs.rmSync(this.socketPath, { force: true });

        this.server = net.createServer(socket => {
            // this.attach(socket);
            const connection = new IPC(this.port, this.host);
            connection.attach(socket);
            this.emit("connection", connection);
        });

        this.server.on("error", err => {
            if (err.code !== "EADDRINUSE") {
                this.emit("error", err);
            }
        });

        this.server.listen(this.port, this.host);
    }

    connect() {
        const socket = net.createConnection(this.port, this.host);

        socket.on("connect", () => {
            this.attach(socket);
            this.emit("connected");
        });

        socket.on("error", err => {
            this.emit("connectionError", err);
        });

        return socket;
    }

    attach(socket) {
        this.socket = socket;
        this.buffer = "";

        socket.on("data", chunk => {
            this.buffer += chunk.toString();

            let index;

            while ((index = this.buffer.indexOf("\n")) !== -1) {
                const message = this.buffer.slice(0, index);
                this.buffer = this.buffer.slice(index + 1);

                try {
                    this.emit("message", JSON.parse(message));
                } catch (err) {
                    this.emit("error", err);
                }
            }
        });

        socket.on("close", () => {
            if (this.socket === socket) {
                this.socket = null;
            }

            this.emit("disconnected");
        });

        socket.on("error", err => {
            this.emit("connectionError", err);
        });
    }

    send(data) {
        if (!this.socket || this.socket.destroyed) {
            return false;
        }

        return this.socket.write(JSON.stringify(data) + "\n");
    }

    close() {
        this.socket?.destroy();
        this.server?.close();
    }
}

module.exports = IPC;
