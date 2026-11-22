// HUMAN vs MOSQUITO — room relay server (no dependencies: plain Node http + a small WebSocket implementation)
// Rooms: 12 seats (0-3 humans, 4-11 mosquitoes). Empty seats are bots run by the room host (the oldest player).
// The server only assigns seats, picks hosts and relays messages between players in the same room.
'use strict';
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const N_HUMANS = 4, SEATS = 12;
const MAX_MSG = 64 * 1024;

let rooms = [], nextRoom = 1, nextConn = 1;
const conns = new Set();

// ---------------- minimal WebSocket ----------------
class Conn {
  constructor(sock) {
    this.id = nextConn++; this.sock = sock; this.buf = Buffer.alloc(0); this.frag = []; this.alive = true; this.room = null; this.seat = -1; this.name = ''; this.joinedAt = Date.now();
    sock.setNoDelay(true);
    sock.on('data', (d) => this.onData(d));
    sock.on('close', () => this.onClose());
    sock.on('error', () => this.close());
  }
  onData(d) {
    this.buf = Buffer.concat([this.buf, d]);
    while (this.buf.length >= 2) {
      const b0 = this.buf[0], b1 = this.buf[1], fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; len = Number(this.buf.readBigUInt64BE(2)); off = 10; }
      if (len > MAX_MSG) { this.close(); return; }
      const mOff = off; if (masked) off += 4;
      if (this.buf.length < off + len) return;
      let payload = this.buf.subarray(off, off + len);
      if (masked) { const mk = this.buf.subarray(mOff, mOff + 4); payload = Buffer.from(payload); for (let i = 0; i < payload.length; i++) payload[i] ^= mk[i & 3]; }
      this.buf = this.buf.subarray(off + len);
      if (op === 0x8) { this.close(); return; }
      if (op === 0x9) { this.raw(0xA, payload); continue; }
      if (op === 0xA) { this.alive = true; continue; }
      if (op === 0x1 || op === 0x0) {
        this.frag.push(payload);
        if (fin) { const msg = Buffer.concat(this.frag).toString('utf8'); this.frag = []; this.alive = true; onMessage(this, msg); }
      }
    }
  }
  raw(op, payload) {
    if (this.sock.destroyed) return;
    const len = payload.length;
    let head;
    if (len < 126) head = Buffer.from([0x80 | op, len]);
    else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | op; head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[0] = 0x80 | op; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
    try { this.sock.write(Buffer.concat([head, payload])); } catch (e) { }
  }
  send(obj) { this.raw(0x1, Buffer.from(typeof obj === 'string' ? obj : JSON.stringify(obj))); }
  close() { try { this.raw(0x8, Buffer.alloc(0)); } catch (e) { } try { this.sock.destroy(); } catch (e) { } }
  onClose() { if (!conns.has(this)) return; conns.delete(this); leaveRoom(this); }
}

// ---------------- rooms ----------------
function seatTeam(s) { return s < N_HUMANS ? 'human' : 'mosquito'; }
function freeSeats(room, team) {
  const used = new Set([...room.players].map((c) => c.seat)), out = [];
  for (let s = 0; s < SEATS; s++) if (!used.has(s) && (!team || seatTeam(s) === team)) out.push(s);
  return out;
}
function pickRoom(team, roomId) {
  if (roomId) { const want = rooms.find((r) => String(r.id) === String(roomId)); if (want && freeSeats(want).length) return want; }
  // fullest room that still has a seat on the wanted team, then any room with a seat
  let best = null;
  for (const r of rooms) if (freeSeats(r, team).length && (!best || r.players.size > best.players.size)) best = r;
  if (!best) for (const r of rooms) if (freeSeats(r).length && (!best || r.players.size > best.players.size)) best = r;
  if (!best) { best = { id: nextRoom++, players: new Set(), host: null, seed: (Math.random() * 1e9) | 0, lastG: null }; rooms.push(best); }
  return best;
}
function joinRoom(c, name, team, roomId) {
  if (c.room) return;
  team = team === 'mosquito' ? 'mosquito' : 'human';
  const room = pickRoom(team, roomId);
  let seats = freeSeats(room, team); if (!seats.length) seats = freeSeats(room);
  c.seat = seats[0]; c.name = String(name || 'Player').replace(/[<>&"'`\\]/g, '').slice(0, 14) || 'Player'; c.room = room;
  room.players.add(c);
  if (!room.host) room.host = c;
  const peers = [...room.players].filter((o) => o !== c).map((o) => ({ seat: o.seat, name: o.name, team: seatTeam(o.seat) }));
  c.send({ t: 'welcome', seat: c.seat, team: seatTeam(c.seat), host: room.host === c, peers, seed: room.seed, g: room.lastG, room: room.id, free: freeSeats(room).length });
  broadcast(room, { t: 'peer', ev: 'join', seat: c.seat, name: c.name, team: seatTeam(c.seat), free: freeSeats(room).length }, c);
}
function leaveRoom(c) {
  const room = c.room; if (!room) return;
  room.players.delete(c); c.room = null;
  broadcast(room, { t: 'peer', ev: 'leave', seat: c.seat, free: freeSeats(room).length }, null);
  if (!room.players.size) { rooms = rooms.filter((r) => r !== room); return; }
  if (room.host === c) {
    room.host = [...room.players].sort((a, b) => a.joinedAt - b.joinedAt)[0];
    broadcast(room, { t: 'host', seat: room.host.seat }, null);
  }
}
function broadcast(room, obj, except) {
  const s = typeof obj === 'string' ? obj : JSON.stringify(obj);
  for (const o of room.players) if (o !== except) o.send(s);
}
function onMessage(c, txt) {
  let m; try { m = JSON.parse(txt); } catch (e) { return; }
  if (!m || typeof m.t !== 'string') return;
  if (m.t === 'join') { joinRoom(c, m.name, m.team, m.room); return; }
  if (m.t === 'leave') { leaveRoom(c); return; }
  const room = c.room; if (!room) return;
  if (m.t === 'g') { if (room.host !== c) return; room.lastG = m; }
  if (m.t === 'new') { if (room.host !== c) return; room.lastG = null; }
  m.f = c.seat;
  broadcast(room, m, c);
}

// ---------------- http + upgrade ----------------
const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  if (path === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); return; }
  res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
  res.end(JSON.stringify({ ok: true, game: 'human-vs-mosquito', players: conns.size, rooms: rooms.length }));
});
server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || !/^\/ws/.test(req.url || '')) { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  const c = new Conn(sock);
  conns.add(c);
  c.send({ t: 'hello', players: conns.size, rooms: rooms.length });
});
// keep-alive pings (proxies drop idle sockets) and dead-connection cleanup
setInterval(() => {
  for (const c of conns) {
    if (!c.alive) { c.close(); c.onClose(); continue; }
    c.alive = false; c.raw(0x9, Buffer.alloc(0));
  }
}, 25000);
server.listen(PORT, () => console.log('human-vs-mosquito server on :' + PORT));
