// Tiny WebSocket relay for Rust Survival. No dependencies (own RFC 6455 framing), runs on any Node >= 18.
// Every client connects to wss://host/?room=NAME. A message from one client is forwarded to all the others
// in the same room. The world is deterministic, so only positions travel. Nothing is stored.
const http = require("http");
const crypto = require("crypto");

const PORT = process.env.PORT || 8080;
const GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_PER_ROOM = 32;
const MAX_MSG = 300;          // bytes; a position message is ~60
const MIN_GAP_MS = 25;        // per client: faster messages are dropped (normal is every 100 ms)
const PING_MS = 25000;        // keeps free hosts from closing idle sockets
const DEAD_MS = 70000;        // no data and no pong for this long = gone

const rooms = new Map();      // room name -> Set of clients
let total = 0;

const num = (v, lim) => typeof v === "number" && isFinite(v) && Math.abs(v) <= lim;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "content-type": "text/plain", "access-control-allow-origin": "*" });
  res.end("rust-survival server OK. players online: " + total + ", rooms: " + rooms.size + "\n");
});

function frame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | opcode, len]);
  else { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2); }
  return Buffer.concat([head, payload]);
}

function send(c, buf) {
  if (c.dead) return;
  try { c.socket.write(buf); } catch (e) { kill(c); }
}

function kill(c, code) {
  if (c.dead) return;
  c.dead = true;
  try {
    if (code) { const b = Buffer.alloc(2); b.writeUInt16BE(code); c.socket.write(frame(0x8, b)); }
    c.socket.end();
  } catch (e) {}
  try { c.socket.destroy(); } catch (e) {}
  const set = rooms.get(c.room);
  if (set) {
    set.delete(c);
    total--;
    if (c.id) { const bye = frame(0x1, Buffer.from(JSON.stringify({ i: c.id, q: 1 }))); set.forEach((o) => send(o, bye)); }
    if (set.size === 0) rooms.delete(c.room);
  }
}

function onText(c, text) {
  if (text.length > MAX_MSG) return;
  const now = Date.now();
  if (now - c.last < MIN_GAP_MS) return;
  c.last = now;
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m.i !== "string" || m.i.length > 12) return;
  if (!c.id) c.id = m.i;
  else if (c.id !== m.i) return; // one connection = one player id
  if (!m.q) {
    const p = m.p;
    if (!num(m.n, 1e12) || !Array.isArray(p) || p.length < 4 || !num(p[0], 1e6) || !num(p[1], 1e4) || !num(p[2], 1e6) || !num(p[3], 1e6)) return;
  }
  const out = frame(0x1, Buffer.from(text));
  rooms.get(c.room).forEach((o) => { if (o !== c) send(o, out); });
}

function onData(c, chunk) {
  c.buf = Buffer.concat([c.buf, chunk]);
  c.seen = Date.now();
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) return kill(c, 1009); // huge frame: not for us
    if (!masked || !fin || len > 1000) return kill(c, 1008); // clients must mask; no fragmentation here
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4);
    const data = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let k = 0; k < data.length; k++) data[k] ^= mask[k & 3];
    c.buf = b.subarray(off + 4 + len);
    if (op === 0x1) onText(c, data.toString("utf8"));
    else if (op === 0x8) return kill(c, 1000);
    else if (op === 0x9) send(c, frame(0xa, data)); // ping -> pong
    // 0xA pong / others: ignored (c.seen already updated)
    if (c.dead) return;
  }
}

server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key || String(req.headers.upgrade).toLowerCase() !== "websocket") { socket.destroy(); return; }
  let room = "main";
  try { room = (new URL(req.url, "http://x").searchParams.get("room") || "main").replace(/[^A-Za-z0-9._-]/g, "").slice(0, 80) || "main"; } catch (e) {}
  let set = rooms.get(room);
  if (!set) { set = new Set(); rooms.set(room, set); }
  if (set.size >= MAX_PER_ROOM) { socket.write("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n"); socket.destroy(); return; }
  const accept = crypto.createHash("sha1").update(key + GUID).digest("base64");
  socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n");
  socket.setNoDelay(true);
  const c = { socket, room, id: null, buf: Buffer.alloc(0), last: 0, seen: Date.now(), dead: false };
  set.add(c);
  total++;
  socket.on("data", (d) => onData(c, d));
  socket.on("close", () => kill(c));
  socket.on("error", () => kill(c));
});

setInterval(() => {
  const now = Date.now(), ping = frame(0x9, Buffer.alloc(0));
  rooms.forEach((set) => set.forEach((c) => { if (now - c.seen > DEAD_MS) kill(c); else send(c, ping); }));
}, PING_MS);

server.listen(PORT, () => console.log("listening on " + PORT));
