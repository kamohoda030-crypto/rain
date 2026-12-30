const http = require("http");
const express = require("express");
const WebSocket = require("ws");
const admin = require("firebase-admin");

const app = express();
app.use(express.json({ limit: "1mb" }));

const API_KEY = process.env.API_KEY || process.env.NOTIF_KEY || "";
const DB_URL = (process.env.FIREBASE_DATABASE_URL || "").trim();

// تهيئة Firebase Admin لإرسال إشعارات FCM في /send-call
let fcmReady = false;
let fcmError = "";

try {
  const rawJson = (process.env.FIREBASE_SERVICE_ACCOUNT_JSON || "").trim();
  if (rawJson) {
    const serviceAccount = JSON.parse(rawJson);
    if (serviceAccount.private_key && typeof serviceAccount.private_key === "string") {
      serviceAccount.private_key = serviceAccount.private_key.replace(/\\n/g, "\n");
    }
    const cfg = { credential: admin.credential.cert(serviceAccount) };
    if (DB_URL) cfg.databaseURL = DB_URL;
    admin.initializeApp(cfg);
    fcmReady = true;
  } else if (process.env.GOOGLE_APPLICATION_CREDENTIALS) {
    const cfg = { credential: admin.credential.applicationDefault() };
    if (DB_URL) cfg.databaseURL = DB_URL;
    admin.initializeApp(cfg);
    fcmReady = true;
  } else {
    fcmError = "FIREBASE_SERVICE_ACCOUNT_JSON is empty or missing";
  }
} catch (err) {
  fcmError = err && err.message ? err.message : String(err);
  console.error("Firebase Admin init error:", err && err.stack ? err.stack : err);
}

app.get("/", (req, res) => {
  res.status(200).json({
    ok: true,
    service: "albarka-voice-call-server",
    fcmReady,
    fcmError: fcmReady ? undefined : fcmError,
  });
});

app.post("/send-call", async (req, res) => {
  try {
    if (API_KEY) {
      const providedKey = req.header("X-Key") || req.header("x-key") || "";
      if (providedKey !== API_KEY) {
        return res.status(401).json({ error: "unauthorized" });
      }
    }

    const body = req.body || {};
    const targetUid = String(body.to || body.receiverId || body.targetUid || "").trim();
    const callerId = String(body.callerId || body.from || "").trim();
    const callerName = String(body.callerName || body.title || "مكالمة واردة").trim();
    const callId = String(body.callId || "").trim();
    let token = String(body.token || body.fcmToken || "").trim();

    if (!targetUid && !token) {
      return res.status(400).json({ error: "missing_target" });
    }

    if (!fcmReady) {
      return res.status(503).json({ error: "fcm_not_configured", details: fcmError });
    }

    if (!token && DB_URL) {
      const paths = [
        `users/${targetUid}/fcmToken`,
        `users/${targetUid}/token`,
        `ahmed1/${targetUid}/fcmToken`,
        `ahmed1/${targetUid}/token`,
        `tokens/${targetUid}`,
      ];
      for (const p of paths) {
        try {
          const snap = await admin.database().ref(p).get();
          if (snap.exists()) {
            const val = snap.val();
            token = typeof val === "string" ? val.trim() : String(val?.token || "").trim();
            if (token) break;
          }
        } catch (_) {}
      }
    }

    if (!token) {
      return res.status(400).json({ error: "missing_fcm_token" });
    }

    const messageId = await admin.messaging().send({
      token,
      android: { priority: "high" },
      data: {
        type: "call",
        callId,
        callerId,
        callerName,
        receiverId: targetUid,
      },
    });

    return res.status(200).json({ ok: true, messageId });
  } catch (err) {
    console.error("/send-call error:", err);
    return res.status(500).json({ error: err.message || "send_failed" });
  }
});

const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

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
