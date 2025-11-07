const { createServer } = require("node:http");
const { Server } = require("socket.io");
const logWatcher = require("./services/logWatcher");

const port = 3000;

const server = createServer((req, res) => {
  res.statusCode = 200;
  res.setHeader("Content-Type", "text/plain");
  res.end("Hello World");
});

const io = new Server(server, {
  cors: {
    origin: "*",
  },
});

logWatcher.tailFile();

io.on("connection", (socket) => {
  console.log("User connected: ", socket.id);
  let logHandler = null;

  const recentLogs = logWatcher.getLogs();

  socket.emit("logs-batch", recentLogs);

  logHandler = (log) => {
    socket.emit("log", log);
  };

  logWatcher.on("log", logHandler);

  socket.on("disconnect", () => {
    if (logHandler) logWatcher.removeListener("log", logHandler);
  });
});

server.listen(port, () => {
  console.log(`Server running on ${port}`);
  console.log(`WS Server running on ${port}`);
});
