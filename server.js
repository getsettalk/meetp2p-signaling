/**
 * server.js
 * Production-ready lightweight WebRTC signaling server (in-memory)
 *
 * - Express for health endpoints
 * - ws for WebSocket signaling
 * - winsiton + rotating-file-stream for logs
 *
 * How it works:
 * - Clients connect via WebSocket, immediately send { type: "join", roomId, role?: "creator" }
 * - Server enforces max 2 participants per room
 * - Server forwards messages (offer/answer/candidate/leave) to the other peer
 * - Rooms stored only in memory (rooms object)
 * - Graceful close, pings for dead clients
 */

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const helmet = require("helmet");
const path = require("path");
const fs = require("fs");
const winston = require("winston");
const rfs = require("rotating-file-stream");

const PORT = process.env.PORT ? Number(process.env.PORT) : 3000;
const LOG_DIR = process.env.LOG_PATH || path.join(__dirname, "logs");
if (!fs.existsSync(LOG_DIR)) fs.mkdirSync(LOG_DIR, { recursive: true });

// create rotating stream for plain logs (optional)
const accessLogStream = rfs.createStream("access.log", {
  interval: "1d",
  path: LOG_DIR,
  maxFiles: 10,
});

const logger = winston.createLogger({
  level: process.env.LOG_LEVEL || "info",
  format: winston.format.combine(
    winston.format.timestamp(),
    winston.format.printf((info) => `${info.timestamp} ${info.level}: ${info.message}`)
  ),
  transports: [
    new winston.transports.Console(),
    new winston.transports.File({ filename: path.join(LOG_DIR, "app.log") }),
  ],
});

// --- In-memory rooms structure ---
// rooms = {
//   roomId: {
//     clients: [ws1, ws2],
//     createdAt: Date,
//   }
// }
const rooms = Object.create(null);

// helper: safe JSON parse
function safeParse(msg) {
  try {
    return JSON.parse(msg);
  } catch (e) {
    return null;
  }
}

// validation helpers
function validRoomId(id) {
  if (!id || typeof id !== "string") return false;
  // room id allowed chars: alnum, 4-32 length
  return /^[A-Z0-9_-]{4,32}$/i.test(id);
}

function createRoomIfNot(roomId) {
  if (!rooms[roomId]) {
    rooms[roomId] = { clients: [], createdAt: Date.now() };
    logger.info(`Room created: ${roomId}`);
  }
}

// express for health and basic info
const app = express();
app.use(helmet());

app.get("/", (req, res) => {
  res.send({ ok: true, time: new Date().toISOString(), rooms: Object.keys(rooms).length });
});

app.get("/health", (req, res) => res.send("OK"));

const server = http.createServer(app);

// WebSocket server
const wss = new WebSocket.Server({ server });

// heartbeat
function noop() {}
function heartbeat() {
  this.isAlive = true;
}

// remove a ws from room
function removeClientFromRoom(roomId, ws) {
  const room = rooms[roomId];
  if (!room) return;
  room.clients = room.clients.filter((c) => c !== ws);
  logger.info(`Client removed from ${roomId}. now=${room.clients.length}`);
  if (room.clients.length === 0) {
    delete rooms[roomId];
    logger.info(`Room deleted (empty): ${roomId}`);
  }
}

wss.on("connection", (ws, req) => {
  ws.isAlive = true;
  ws.on("pong", heartbeat);

  ws.on("message", (raw) => {
    const data = safeParse(raw);
    if (!data || !data.type) {
      logger.warn("Bad message or parse error");
      return;
    }

    const { type } = data;

    // --- JOIN ---
    if (type === "join") {
      const { roomId } = data;
      if (!validRoomId(roomId)) {
        ws.send(JSON.stringify({ type: "error", reason: "invalid_room_id" }));
        logger.warn(`Invalid join attempt roomId=${roomId}`);
        return;
      }

      createRoomIfNot(roomId);
      const room = rooms[roomId];

      if (room.clients.length >= 2) {
        ws.send(JSON.stringify({ type: "full", roomId }));
        logger.info(`Rejected join: room full ${roomId}`);
        return;
      }

      // attach metadata
      ws.roomId = roomId;
      ws.joinedAt = Date.now();
      room.clients.push(ws);

      // notify this client who is current members
      const isCreator = room.clients.length === 1;
      ws.send(JSON.stringify({ type: "joined", roomId, isCreator }));

      // notify the other peer that someone joined
      room.clients.forEach((c) => {
        if (c !== ws && c.readyState === WebSocket.OPEN) {
          c.send(JSON.stringify({ type: "peer-joined", roomId }));
        }
      });

      logger.info(`Client joined room=${roomId} total=${room.clients.length}`);
      return;
    }

    // --- LEAVE / HANGUP ---
    if (type === "leave" || type === "hangup") {
      const roomId = ws.roomId;
      removeClientFromRoom(roomId, ws);

      // notify remaining peer
      const room = rooms[roomId];
      if (room) {
        room.clients.forEach((c) => {
          if (c.readyState === WebSocket.OPEN) {
            c.send(JSON.stringify({ type: "peer-left", roomId }));
          }
        });
      }
      return;
    }

    // --- SIGNAL FORWARDING (offer/answer/candidate) ---
    if (["offer", "answer", "candidate"].includes(type)) {
      const roomId = data.roomId || ws.roomId;
      if (!roomId || !rooms[roomId]) {
        ws.send(JSON.stringify({ type: "error", reason: "no_such_room" }));
        return;
      }
      // forward to other peer(s)
      rooms[roomId].clients.forEach((client) => {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify(data));
        }
      });
      return;
    }

    // --- CUSTOM / PING / other events forward as-is to peer ---
    if (data.forward === true && ws.roomId) {
      const roomId = ws.roomId;
      (rooms[roomId]?.clients || []).forEach((client) => {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(JSON.stringify(data));
        }
      });
      return;
    }

    // unknown message
    logger.warn(`Unknown message type: ${type}`);
    ws.send(JSON.stringify({ type: "error", reason: "unknown_type" }));
  });

  ws.on("close", () => {
    if (ws.roomId) {
      removeClientFromRoom(ws.roomId, ws);
      const room = rooms[ws.roomId];
      if (room) {
        room.clients.forEach((c) => {
          if (c.readyState === WebSocket.OPEN) {
            c.send(JSON.stringify({ type: "peer-left", roomId: ws.roomId }));
          }
        });
      }
    }
    logger.info("WebSocket closed");
  });

  ws.on("error", (err) => {
    logger.error("WS error: " + (err && err.stack ? err.stack : String(err)));
  });
});

// periodic ping to remove dead sockets
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      logger.info("Terminating dead socket");
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping(noop);
  });
}, 30000);

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

function shutdown() {
  logger.info("Shutting down server...");
  clearInterval(interval);
  try {
    wss.clients.forEach((ws) => ws.close());
    server.close(() => {
      logger.info("HTTP server closed");
      process.exit(0);
    });
  } catch (e) {
    logger.error("Shutdown error: " + e);
    process.exit(1);
  }
}

server.listen(PORT, () => {
  logger.info(`Signaling server listening on port ${PORT}`);
});
