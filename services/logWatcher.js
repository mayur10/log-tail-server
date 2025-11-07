const fs = require("fs");
const path = require("path");
const { start } = require("repl");
const { EventEmitter } = require("events");

const numOfLines = 10;
const logFile = path.join(__dirname, "../test-logs.log");

class LogWatcher extends EventEmitter {
  constructor() {
    super();
    this.tailing = false;
    this.logs = [];
  }

  getLogs() {
    return this.logs;
  }

  addLogs(log) {
    this.logs.push(log);
    if (this.logs.length > numOfLines) {
      this.logs.shift();
    }
  }

  /**
   *
   * This function will read the last N lines from the file & then start streaming in real-time.
   */
  tailFile() {
    if (this.tailing) return;
    this.tailing = true;

    const self = this;

    fs.open(logFile, async (err, fd) => {
      if (err) {
        console.error(err);
        return;
      }

      fs.fstat(fd, (err, stat) => {
        if (err) {
          console.error(err);
          fs.close(fd, () => {});
          return;
        }

        const fileSize = stat.size;
        let bufferSize = fileSize > 1024 ? 1024 : fileSize;
        let buffer = new Buffer.alloc(bufferSize);
        let position = Math.max(0, fileSize - bufferSize);
        let lines = [];
        let remainingChunk = "";

        function readChunks() {
          fs.read(fd, buffer, 0, bufferSize, position, (err, bytesRead) => {
            if (err) {
              console.error(err);
              fs.close(fd, () => {});
              return;
            }

            if (bytesRead > 0) {
              let chunk = buffer.toString("utf-8", 0, bytesRead);
              let data = chunk + remainingChunk;
              let tempData = data.split("\n");
              if (position > 0) remainingChunk = tempData.shift();
              else remainingChunk = "";
              lines = tempData.concat(lines);

              if (lines.length >= numOfLines || position === 0) {
                fs.close(fd, () => {});
                for (const line of lines) {
                  if (line) {
                    self.addLogs(line);
                    // self.emit("log", line);
                  }
                }
                /** start watching file */
                self.watchFile();
              } else {
                position -= bufferSize;
                readChunks();
              }
            }
          });
        }
        readChunks();
      });
    });
  }

  watchFile() {
    const self = this;
    const stat = fs.statSync(logFile);
    let position = stat.size;

    fs.watchFile(logFile, { interval: 1000 }, (curr, prev) => {
      if (curr.size > prev.size) {
        let bufferSize = curr.size - position;
        let buffer = new Buffer.alloc(bufferSize);
        fs.open(logFile, async (err, fd) => {
          if (err) {
            console.error(err);
            return;
          }
          fs.read(fd, buffer, 0, bufferSize, position, (err, bytesRead) => {
            fs.close(fd, () => {});

            if (err) {
              console.error(err);
              return;
            }

            if (bytesRead > 0) {
              let chunk = buffer.toString("utf-8", 0, bytesRead);
              let data = chunk.split("\n");
              for (const line of data) {
                if (line) {
                  self.addLogs(line);
                  self.emit("log", line);
                }
              }
              position = curr.size;
            }
          });
        });
      }
    });
  }

  stopTailing() {
    if (this.tailing) {
      fs.unwatchFile(logFile);
      this.tailing = false;
    }
  }
}

module.exports = new LogWatcher();
