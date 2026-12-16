// ห้องแชทที่ส่งข้อความผ่าน Nostr relay (WebSocket) แทนการต่อตรงแบบ P2P
// - ใช้ได้ทุกเครือข่าย รวมถึงเน็ตมือถือที่ต่อ P2P ไม่ได้
// - เนื้อหาทุกอย่างเข้ารหัส AES-GCM ด้วยกุญแจที่ได้จากรหัสห้อง relay อ่านไม่ได้
// - ชื่อห้องถูกแฮชก่อนส่ง relay ไม่รู้ว่าเป็นห้องไหน
// - ใช้ event แบบ ephemeral (kind 20000–29999) ซึ่ง relay ไม่เก็บไว้
// - ทุกครั้งที่เข้าห้องจะสร้างกุญแจตัวตนใหม่แบบสุ่ม จึงไม่ผูกกับใคร
// รูปแบบ API เลียนแบบส่วนที่แอปใช้จาก Trystero
import { SimplePool, generateSecretKey, getPublicKey, finalizeEvent } from "./vendor/nostr.js";

const KIND = 23456;
const BEAT_MS = 15000;      // ส่งสัญญาณว่ายังอยู่ทุก 15 วิ
const GONE_MS = 50000;      // ไม่ได้ยินเกิน 50 วิ = ออกจากห้อง
const CHUNK = 12000;        // แบ่งข้อความใหญ่เป็นชิ้นละประมาณนี้ (ตัวอักษร)

const enc = new TextEncoder(), dec = new TextDecoder();
const b64 = (u8) => { let s = ""; for (let i = 0; i < u8.length; i += 0x8000) s += String.fromCharCode(...u8.subarray(i, i + 0x8000)); return btoa(s); };
const unb64 = (s) => Uint8Array.from(atob(s), (c) => c.charCodeAt(0));
const hex = (buf) => [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, "0")).join("");

let pool = null;
const getPool = () => (pool ??= new SimplePool({ enablePing: true, enableReconnect: true }));
export const relayStatus = () => (pool ? Object.fromEntries(pool.listConnectionStatus()) : {});

async function deriveKey(appId, password) {
  const base = await crypto.subtle.importKey("raw", enc.encode(password), "PBKDF2", false, ["deriveKey"]);
  return crypto.subtle.deriveKey({ name: "PBKDF2", salt: enc.encode("ninta-v1:" + appId), iterations: 60000, hash: "SHA-256" },
    base, { name: "AES-GCM", length: 256 }, false, ["encrypt", "decrypt"]);
}

export function joinRoom({ appId, password, relays }, roomId) {
  const P = getPool();
  const sk = generateSecretKey(), me = getPublicKey(sk);
  const users = new Map();          // pubkey -> { seen, profile }
  const joinH = [], leaveH = [], states = new Map(), actions = new Map();
  const seenEvents = new Set(), parts = new Map();
  let key, tag, sub, beatTimer, sweepTimer, closed = false;

  const encrypt = async (obj) => {
    const iv = crypto.getRandomValues(new Uint8Array(12));
    const ct = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, enc.encode(JSON.stringify(obj))));
    const out = new Uint8Array(12 + ct.length); out.set(iv); out.set(ct, 12);
    return b64(out);
  };
  const decrypt = async (s) => {
    const u = unb64(s);
    const pt = await crypto.subtle.decrypt({ name: "AES-GCM", iv: u.subarray(0, 12) }, key, u.subarray(12));
    return JSON.parse(dec.decode(pt));
  };
  const publishRaw = async (obj) => {
    const ev = finalizeEvent({ kind: KIND, created_at: Math.floor(Date.now() / 1000), tags: [["t", tag]], content: await encrypt(obj) }, sk);
    const results = await Promise.allSettled(P.publish(relays, ev));
    if (!results.some((r) => r.status === "fulfilled")) throw new Error("ไม่มี relay ไหนรับข้อความ");
  };
  const publish = async (obj) => {
    const s = JSON.stringify(obj);
    if (s.length <= CHUNK) return publishRaw(obj);
    const mid = crypto.randomUUID(), n = Math.ceil(s.length / CHUNK);
    for (let i = 0; i < n; i++) await publishRaw({ t: "part", mid, i, n, c: s.slice(i * CHUNK, (i + 1) * CHUNK) });
  };

  const myProfile = () => Object.fromEntries([...states].map(([ns, st]) => [ns, st.value]));
  const sendBeat = (t = "beat") => !closed && publish({ t, p: myProfile() }).catch(() => {});

  function touch(pk, profile) {
    const isNew = !users.has(pk);
    const u = users.get(pk) || { seen: 0, profile: {} };
    u.seen = Date.now(); users.set(pk, u);
    if (isNew) joinH.forEach((h) => h({ userId: pk, peerId: pk }));
    if (profile && typeof profile === "object") {
      for (const [ns, v] of Object.entries(profile)) {
        if (JSON.stringify(u.profile[ns]) === JSON.stringify(v)) continue;
        u.profile[ns] = v;
        states.get(ns)?.handlers.forEach((h) => h(v, { userId: pk }));
      }
    }
    return isNew;
  }
  function drop(pk) {
    if (!users.delete(pk)) return;
    leaveH.forEach((h) => h({ userId: pk, peerId: pk }));
  }

  async function handle(msg, pk) {
    if (!msg || typeof msg !== "object") return;
    if (msg.t === "part") {
      if (!Number.isInteger(msg.n) || msg.n < 1 || msg.n > 64 || typeof msg.c !== "string") return;
      const id = pk + msg.mid;
      const p = parts.get(id) || { got: new Array(msg.n), count: 0, at: Date.now() };
      if (p.got[msg.i] === undefined) { p.got[msg.i] = msg.c; p.count++; }
      parts.set(id, p);
      if (p.count === msg.n) { parts.delete(id); try { handle(JSON.parse(p.got.join("")), pk); } catch {} }
      return;
    }
    if (msg.t === "bye") { drop(pk); return; }
    const isNew = touch(pk, msg.p);
    if (msg.t === "hi" || (isNew && msg.t !== "beat")) setTimeout(() => sendBeat(), 300 + Math.random() * 1200); // ให้คนใหม่รู้จักเรา
    // คนเดิมกลับมา (เช่น มือถือเพิ่งเปิดจอ) ขอข้อมูลใหม่: แจ้งแอปเหมือนเพิ่งเข้าห้อง จะได้ส่งข้อความที่พลาดไปให้
    if (msg.t === "hi" && !isNew) joinH.forEach((h) => h({ userId: pk, peerId: pk, rejoin: true }));
    if (msg.t === "act") {
      if (msg.to && msg.to !== me) return;
      const data = msg.b ? unb64(msg.d).buffer : msg.d;
      actions.get(msg.ns)?.forEach((h) => h(data, { userId: pk, peerId: pk, metadata: msg.m }));
    }
  }

  const ready = (async () => {
    key = await deriveKey(appId, password);
    tag = hex(await crypto.subtle.digest("SHA-256", enc.encode(`ninta-tag:${appId}:${roomId}`))).slice(0, 40);
    await new Promise((resolve, reject) => {
      let done = false;
      const finish = (ok) => { if (done) return; done = true; ok ? resolve() : reject(new Error("ต่อ relay ไม่ได้")); };
      sub = P.subscribeMany(relays, { kinds: [KIND], "#t": [tag], since: Math.floor(Date.now() / 1000) - 10 }, {
        onevent: async (ev) => {
          if (ev.pubkey === me || seenEvents.has(ev.id)) return;
          seenEvents.add(ev.id); if (seenEvents.size > 5000) seenEvents.clear();
          try { await handle(await decrypt(ev.content), ev.pubkey); } catch { /* ไม่ใช่ของห้องนี้ หรือข้อมูลเสีย */ }
        },
        oneose: () => finish([...P.listConnectionStatus().values()].some(Boolean)),
        maxWait: 8000,
      });
      setTimeout(() => finish([...P.listConnectionStatus().values()].some(Boolean)), 8000);
    });
    sendBeat("hi");
    beatTimer = setInterval(() => sendBeat(), BEAT_MS);
    sweepTimer = setInterval(() => {
      const now = Date.now();
      for (const [pk, u] of users) if (now - u.seen > GONE_MS) drop(pk);
      for (const [id, p] of parts) if (now - p.at > 60000) parts.delete(id);
    }, 5000);
  })();
  ready.catch(() => {});

  return {
    ready,
    getSelf: async () => ({ userId: me, peerId: me }),
    // ประกาศตัวใหม่ (ใช้ตอนกลับมาเปิดหน้า/เน็ตกลับมา) ให้คนอื่นส่งข้อความที่ค้างอยู่มาให้
    resync: () => ready.then(() => sendBeat("hi")).catch(() => {}),
    getUsers: () => Object.fromEntries([...users.keys()].map((k) => [k, {}])),
    onUserJoin: (h) => { joinH.push(h); },
    onUserLeave: (h) => { leaveH.push(h); },
    async leave() {
      if (closed) return;
      try { await ready; await publishRaw({ t: "bye" }); } catch {}
      closed = true; clearInterval(beatTimer); clearInterval(sweepTimer); sub?.close();
    },
    makeUserState(ns, init) {
      const st = { value: init, handlers: [] }; states.set(ns, st);
      return {
        set: async (v) => { st.value = v; await ready; return sendBeat(); },
        onChange: (h, opts) => {
          st.handlers.push(h);
          if (opts?.replay) for (const [pk, u] of users) if (u.profile[ns] !== undefined) h(u.profile[ns], { userId: pk });
        },
      };
    },
    makeAction(ns) {
      const hs = []; actions.set(ns, hs);
      return {
        send: async (data, opts = {}) => {
          await ready;
          const bin = data instanceof ArrayBuffer || ArrayBuffer.isView(data);
          const d = bin ? b64(data instanceof ArrayBuffer ? new Uint8Array(data) : new Uint8Array(data.buffer, data.byteOffset, data.byteLength)) : data;
          return publish({ t: "act", ns, d, b: bin || undefined, m: opts.metadata, to: opts.target, p: myProfile() });
        },
        onMessage: (h) => { hs.push(h); },
      };
    },
  };
}
