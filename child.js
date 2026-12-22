const Snowflake = require('./index');

// const workerID = Number(process.argv[2]);
// const generator = new Snowflake(workerID);

let generator = null;

// process.on("message",({requestId}) => {
    
//         // process.send(generator.nextId());
//         process.send({
//             requestId,
//             id: generator.nextId()
//         })
  
// })

process.on("message", (message) => {
    if (message.type === "assign") {
        generator = new Snowflake(message.workerId);
        return;
    }

    if (message.type === "next") {
        process.send({ type: "id", requestId: message.requestId, id: generator.nextId() });
    }
})

process.send({type: "register" });