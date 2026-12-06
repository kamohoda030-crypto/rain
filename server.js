const http = require("http");
const express = require("express");
const WebSocket = require("ws");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

app.get("/", (req, res) => {
  res.status(200).json({ ok: true, service: "albarka-voice-call-server" });
});

// rooms: callId -> Map(clientId -> ws)
const rooms = new Map();

function getRoom(callId) {
  if (!rooms.has(callId)) {
    rooms.set(callId, new Map());
  }
  return rooms.get(callId);
}

function cleanupClient(ws) {
  const { callId, clientId } = ws;
  if (!callId || !clientId) return;

  const room = rooms.get(callId);
  if (room) {
    room.delete(clientId);
    for (const [, peerWs] of room.entries()) {
      if (peerWs.readyState === WebSocket.OPEN) {
        peerWs.send(JSON.stringify({ type: "peer-left", clientId }));
      }
    }
    if (room.size === 0) {
      rooms.delete(callId);
    }
  }
}

wss.on("connection", (ws) => {
  ws.callId = null;
  ws.clientId = null;

  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      let msg;
      try {
        msg = JSON.parse(data.toString());
      } catch (_) {
        return;
      }

      if (!msg || typeof msg.type !== "string") return;

      if (msg.type === "join" && msg.callId && msg.clientId) {
        cleanupClient(ws);
        ws.callId = String(msg.callId);
        ws.clientId = String(msg.clientId);
        const room = getRoom(ws.callId);
        room.set(ws.clientId, ws);

        ws.send(JSON.stringify({ type: "joined", callId: ws.callId, peers: room.size }));

        for (const [peerId, peerWs] of room.entries()) {
          if (peerId !== ws.clientId && peerWs.readyState === WebSocket.OPEN) {
            peerWs.send(JSON.stringify({ type: "peer-joined", clientId: ws.clientId }));
          }
        }
        return;
      }

      if (ws.callId && ws.clientId) {
        const room = rooms.get(ws.callId);
        if (!room) return;
        const payload = JSON.stringify({ ...msg, from: ws.clientId });
        for (const [peerId, peerWs] of room.entries()) {
          if (peerId !== ws.clientId && peerWs.readyState === WebSocket.OPEN) {
            peerWs.send(payload);
          }
        }
      }
      return;
    }

    // بث حزم الصوت الثنائية (PCM) مباشرة للطرف الآخر في نفس المكالمة
    if (ws.callId && ws.clientId) {
      const room = rooms.get(ws.callId);
      if (!room) return;
      for (const [peerId, peerWs] of room.entries()) {
        if (peerId !== ws.clientId && peerWs.readyState === WebSocket.OPEN) {
          peerWs.send(data, { binary: true });
        }
      }
    }
  });

  ws.on("close", () => cleanupClient(ws));
  ws.on("error", () => cleanupClient(ws));
});

const PORT = process.env.PORT || 8080;
server.listen(PORT, () => {
  console.log("Voice call server running on port", PORT);
});
