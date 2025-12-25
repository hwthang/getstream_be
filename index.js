// index.js
import express from "express";
import morgan from "morgan";
import cors from "cors";
import http from "http";
import { Server } from "socket.io";
import { StreamClient } from "@stream-io/node-sdk";
import { configDotenv } from "dotenv";

configDotenv();

/* =====================
   INIT
===================== */
const app = express();
const server = http.createServer(app);

const io = new Server(server, {
  cors: { origin: "*" },
});

// expose io cho routes
app.set("io", io);

const PORT = process.env.PORT || 3000;

const apiKey = process.env.GETSTREAM_API_KEY;
const secret = process.env.GETSTREAM_SECRET;
const streamClient = new StreamClient(apiKey, secret);

// token validity (1 hour)
const validity = 60 * 60;

/* =====================
   MIDDLEWARE
===================== */
app.use(cors());
app.use(express.json());
app.use(morgan("dev"));

/* =====================
   ROUTES
===================== */

// Health check
app.get("/", (_, res) => {
  res.send("Server is running!");
});

// Create user + Stream token
app.post("/create-user-token", async (req, res) => {
  try {
    const { id, name } = req.body;

    if (!id) {
      return res.status(400).json({ message: "Missing user id" });
    }

    const user = { id, name };

    await streamClient.upsertUsers([user]);

    const token = streamClient.generateUserToken({
      user_id: id,
      validity_in_seconds: validity,
    });

    res.json({
      apiKey,
      token,
      user,
    });
  } catch (err) {
    console.error("❌ create-user-token error:", err);
    res.status(500).json({ message: "Internal server error" });
  }
});

/* =====================
   CALL SIGNALING ROUTES
===================== */

/**
 * Payload chuẩn:
 * {
 *   from: string,
 *   to: string,
 *   callId: string (userId caller)
 * }
 */

// 📞 Request call
app.post("/request-call", (req, res) => {
  const { from, to } = req.body;
  const io = req.app.get("io");

  if (!from || !to) {
    return res.status(400).json({ message: "Invalid payload" });
  }

  const callId = from;

  console.log(`📞 ${from} → ${to} | callId=${callId}`);

  io.to(to).emit("call:incoming", {
    from,
    to,
    callId,
  });

  res.json({ success: true, callId });
});

// ✅ Accept call
app.post("/accept-call", (req, res) => {
  const { from, to, callId } = req.body;
  const io = req.app.get("io");

  // if (!from || !to || !callId) {
  //   return res.status(400).json({ message: "Invalid payload" });
  // }

  console.log(`✅ ${from} accepted call ${callId}`);

  io.to(to).emit("call:accepted", {
    from,
    to,
    callId,
  });

  res.json({ success: true });
});

// ❌ Reject call
app.post("/reject-call", (req, res) => {
  const { from, to, callId } = req.body;
  const io = req.app.get("io");

  // if (!from || !to || !callId) {
  //   return res.status(400).json({ message: "Invalid payload" });
  // }

  console.log(`❌ ${from} rejected call ${callId}`);

  io.to(to).emit("call:rejected", {
    from,
    to,
    callId,
  });

  res.json({ success: true });
});

// 🚫 Cancel call (caller hủy)
app.post("/cancel-call", (req, res) => {
  const { from, to, callId } = req.body;
  const io = req.app.get("io");

  if (!from || !to || !callId) {
    return res.status(400).json({ message: "Invalid payload" });
  }

  console.log(`🚫 ${from} cancelled call ${callId}`);

  io.to(to).emit("call:cancelled", {
    from,
    to,
    callId,
  });

  res.json({ success: true });
});

// 🔚 End call (đang trong cuộc gọi)
app.post("/end-call", (req, res) => {
  const { from, to, callId } = req.body;
  const io = req.app.get("io");

  // if (!from || !to || !callId) {
  //   return res.status(400).json({ message: "Invalid payload" });
  // }

  console.log(`🔚 ${from} ended call ${callId} to ${to}`);

  // báo cho người còn lại
  io.to(to).emit("call:ended", {
    from,
    to,
    callId,
  });

  res.json({ success: true });
});

/* =====================
   SOCKET.IO
===================== */
io.on("connection", (socket) => {
  const userId = socket.handshake.auth?.userId;

  if (!userId) {
    console.log("❌ Missing userId in socket auth");
    socket.disconnect();
    return;
  }

  socket.join(userId);
  console.log(`🔌 User ${userId} joined room`);

  socket.on("disconnect", () => {
    console.log(`❌ User ${userId} disconnected`);
  });
});

/* =====================
   START SERVER
===================== */
server.listen(PORT, () => {
  console.log(`🚀 Server running on http://localhost:${PORT}`);
});
