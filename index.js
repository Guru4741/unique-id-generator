
class Snowflake {
    constructor(workerId = 1) {
      this.epoch = 1288834974657n;
  
      this.workerId = BigInt(workerId);
      this.sequence = 0n;
      this.lastTimestamp = -1n;
  
      if (workerId < 0 || workerId > 1023) {
        throw new Error("Worker ID must be between 0 and 1023");
      }
    }
  
    currentTime() {
      return BigInt(Date.now());
    }
  
    waitNextMillis(lastTimestamp) {
      let timestamp = this.currentTime();
  
      while (timestamp <= lastTimestamp) {
        timestamp = this.currentTime();
      }
  
      return timestamp;
    }
  
    nextId() {
      let timestamp = this.currentTime();
  
      // Clock rollback protection
      if (timestamp < this.lastTimestamp) {
        throw new Error("Clock moved backwards");
      }
  
      if (timestamp === this.lastTimestamp) {
        this.sequence = (this.sequence + 1n) & 4095n;
  
        // Sequence exhausted
        if (this.sequence === 0n) {
          timestamp = this.waitNextMillis(this.lastTimestamp);
        }
      } else {
        this.sequence = 0n;
      }
  
      this.lastTimestamp = timestamp;
  
      const id =
        ((timestamp - this.epoch) << 22n) |
        (this.workerId << 12n) |
        this.sequence;
  
      return id.toString();
    }
  }
  
  module.exports = Snowflake;
  