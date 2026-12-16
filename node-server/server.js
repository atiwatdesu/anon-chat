// เว็บแชทไม่ระบุตัวตน — Node.js + Express + Socket.IO
// ข้อความเก็บไว้ในหน่วยความจำเท่านั้น (ล่าสุด 50 ข้อความต่อห้อง) และถูกลบเมื่อห้องว่าง
const path = require("path");
const http = require("http");
const crypto = require("crypto");
const express = require("express");
const { Server } = require("socket.io");

const PORT = process.env.PORT || 3000;
const MAX_LEN = 500;            // ความยาวข้อความสูงสุด
const HISTORY = 50;             // จำนวนข้อความย้อนหลังที่ส่งให้คนเข้าห้องใหม่
const RATE_COUNT = 5;           // ส่งได้ไม่เกิน 5 ข้อความ...
const RATE_WINDOW = 5000;       // ...ต่อ 5 วินาที
const ROOM_RE = /^[a-z0-9-]{1,32}$/;

const app = express();
app.disable("x-powered-by");
app.use((req, res, next) => {
  res.setHeader("X-Content-Type-Options", "nosniff");
  res.setHeader("Referrer-Policy", "no-referrer");
  res.setHeader("X-Frame-Options", "DENY");
  next();
});
app.use(express.static(path.join(__dirname, "public")));
// ทุก path (/r/xxxx) ให้หน้าเดียวกัน — ฝั่งเว็บอ่านชื่อห้องจาก URL
app.get("/r/:room", (req, res) => res.sendFile(path.join(__dirname, "public", "index.html")));
app.get("/healthz", (req, res) => res.send("ok"));

const server = http.createServer(app);
const io = new Server(server, { maxHttpBufferSize: 4096 });

const ANIMALS = ["แมว", "หมา", "นกฮูก", "เพนกวิน", "แพนด้า", "จิ้งจอก", "กระต่าย", "หมีขาว",
  "ปลาวาฬ", "เต่า", "นากทะเล", "ช้าง", "ยีราฟ", "หมึก", "โลมา", "แรคคูน"];
const COLORS = ["#f87171", "#fb923c", "#facc15", "#4ade80", "#2dd4bf", "#38bdf8", "#818cf8", "#e879f9"];

const rooms = new Map(); // room -> { history: [], users: Map(socketId -> profile) }

function getRoom(name) {
  if (!rooms.has(name)) rooms.set(name, { history: [], users: new Map() });
  return rooms.get(name);
}
function randomProfile() {
  return {
    name: `${ANIMALS[crypto.randomInt(ANIMALS.length)]}#${crypto.randomInt(1000, 10000)}`,
    color: COLORS[crypto.randomInt(COLORS.length)],
  };
}
function cleanText(s) {
  if (typeof s !== "string") return "";
  // ตัดอักขระควบคุม (ยกเว้นขึ้นบรรทัดใหม่) และช่องว่างเกิน
  return s.replace(/[\u0000-\u0009\u000B-\u001F\u007F​-‏‪-‮]/g, "")
    .replace(/\n{3,}/g, "\n\n").trim().slice(0, MAX_LEN);
}
function broadcastCount(name) {
  const r = rooms.get(name);
  io.to(name).emit("count", r ? r.users.size : 0);
}

io.on("connection", (socket) => {
  let room = null;
  let profile = randomProfile();
  let sent = [];

  socket.on("join", (raw) => {
    const name = typeof raw === "string" ? raw.toLowerCase() : "";
    if (!ROOM_RE.test(name) || room) return;
    room = name;
    const r = getRoom(room);
    r.users.set(socket.id, profile);
    socket.join(room);
    socket.emit("welcome", { me: profile, history: r.history, maxLen: MAX_LEN });
    socket.to(room).emit("system", `${profile.name} เข้ามาในห้อง`);
    broadcastCount(room);
  });

  socket.on("rename", () => {
    if (!room) return;
    const old = profile.name;
    profile = randomProfile();
    rooms.get(room).users.set(socket.id, profile);
    socket.emit("me", profile);
    io.to(room).emit("system", `${old} เปลี่ยนชื่อเป็น ${profile.name}`);
  });

  socket.on("msg", (raw, ack) => {
    if (!room) return;
    const now = Date.now();
    sent = sent.filter((t) => now - t < RATE_WINDOW);
    if (sent.length >= RATE_COUNT) {
      if (typeof ack === "function") ack({ ok: false, error: "ส่งเร็วเกินไป รอสักครู่นะ" });
      return;
    }
    const text = cleanText(raw);
    if (!text) return;
    sent.push(now);
    const m = { id: crypto.randomUUID(), name: profile.name, color: profile.color, text, at: now, from: socket.id };
    const r = rooms.get(room);
    r.history.push(m);
    if (r.history.length > HISTORY) r.history.shift();
    io.to(room).emit("msg", m);
    if (typeof ack === "function") ack({ ok: true });
  });

  socket.on("typing", (on) => {
    if (!room) return;
    socket.to(room).emit("typing", { id: socket.id, name: profile.name, on: !!on });
  });

  socket.on("disconnect", () => {
    if (!room) return;
    const r = rooms.get(room);
    if (!r) return;
    r.users.delete(socket.id);
    socket.to(room).emit("typing", { id: socket.id, on: false });
    if (r.users.size === 0) {
      rooms.delete(room); // ห้องว่าง = ลบข้อความทั้งหมดทิ้ง
    } else {
      io.to(room).emit("system", `${profile.name} ออกจากห้อง`);
      broadcastCount(room);
    }
  });
});

server.listen(PORT, () => console.log(`Anon chat running on http://localhost:${PORT}`));
