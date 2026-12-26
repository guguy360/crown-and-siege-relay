const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = parseInt(process.env.PORT || "8080", 10);
const ROOM_IDLE_TTL_MS = 10 * 60 * 1000;
const rooms = new Map();

function allocateSixDigitCode() {
  for (let i = 0; i < 200; i++) {
    const code = String(Math.floor(100000 + Math.random() * 900000));
    if (!rooms.has(code)) return code;
  }
  return String((Date.now() % 900000) + 100000);
}

function sendJson(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj));
}

const server = http.createServer((req, res) => {
  if (req.url === "/health" || req.url === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, service: "crown-and-siege-relay", activeRooms: rooms.size }));
    return;
  }
  res.writeHead(404);
  res.end("Not found");
});

const wss = new WebSocketServer({ server, path: "/ws", maxPayload: 256 * 1024 });

wss.on("connection", (ws) => {
  ws.roomCode = null;
  ws.role = null;

  ws.on("message", (data, isBinary) => {
    if (isBinary) {
      const room = ws.roomCode ? rooms.get(ws.roomCode) : null;
      if (!room) return;
      room.lastActive = Date.now();
      const peer = ws.role === "host" ? room.guest : room.host;
      if (peer && peer.readyState === WebSocket.OPEN) peer.send(data, { binary: true });
      return;
    }

    let msg;
    try { msg = JSON.parse(data.toString("utf8")); }
    catch { sendJson(ws, { op: "error", message: "Invalid JSON." }); return; }

    if (msg.op === "host") {
      if (ws.roomCode) return;
      const code = allocateSixDigitCode();
      rooms.set(code, { code, host: ws, guest: null, lastActive: Date.now() });
      ws.roomCode = code;
      ws.role = "host";
      sendJson(ws, { op: "hosted", code });
      return;
    }

    if (msg.op === "join") {
      const cleanCode = String(msg.code || "").replace(/\D/g, "");
      const room = rooms.get(cleanCode);
      if (!room || !room.host || room.host.readyState !== WebSocket.OPEN) {
        sendJson(ws, { op: "error", message: "Code invalide ou salon expiré." });
        return;
      }
      if (room.guest && room.guest.readyState === WebSocket.OPEN) {
        sendJson(ws, { op: "error", message: "Ce salon 1v1 est déjà complet." });
        return;
      }
      room.guest = ws;
      room.lastActive = Date.now();
      ws.roomCode = cleanCode;
      ws.role = "guest";
      sendJson(room.host, { op: "peer_joined" });
      sendJson(room.guest, { op: "peer_joined" });
    }
  });

  ws.on("close", () => {
    const code = ws.roomCode;
    if (!code) return;
    const room = rooms.get(code);
    if (!room) return;
    if (ws.role === "host") {
      if (room.guest && room.guest.readyState === WebSocket.OPEN) {
        sendJson(room.guest, { op: "peer_left" });
        room.guest.roomCode = null;
      }
      rooms.delete(code);
    } else if (ws.role === "guest" && room.guest === ws) {
      room.guest = null;
      if (room.host && room.host.readyState === WebSocket.OPEN) sendJson(room.host, { op: "peer_left" });
    }
  });
});

setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (now - room.lastActive > ROOM_IDLE_TTL_MS) {
      try { room.host?.close(); } catch {}
      try { room.guest?.close(); } catch {}
      rooms.delete(code);
    }
  }
}, 60 * 1000).unref();

server.listen(PORT, "0.0.0.0", () => {
  console.log(`[Crown & Siege Relay] Listening on port ${PORT} (/ws)`);
});
