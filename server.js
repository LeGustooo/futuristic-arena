// Futuristic Arena – Spielserver (nur Node.js nötig, nichts zu installieren)
// Start:  node server.js
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');

const PORT = Number(process.env.PORT) || 8080;   // <- derselbe Port wie "Local port" im Playit-Tunnel
const GAME = path.join(__dirname, 'index.html');
const ACCF = path.join(__dirname, 'accounts.json');
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

// ---------- minimaler WebSocket (RFC 6455) ----------
function frame(op, buf) {
  const n = buf.length; let h;
  if (n < 126) h = Buffer.from([0x80 | op, n]);
  else if (n < 65536) { h = Buffer.alloc(4); h[0] = 0x80 | op; h[1] = 126; h.writeUInt16BE(n, 2); }
  else { h = Buffer.alloc(10); h[0] = 0x80 | op; h[1] = 127; h.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([h, buf]);
}
const all = new Set();
class Conn {
  constructor(s) { this.s = s; this.buf = Buffer.alloc(0); this.frag = null; this.alive = true; this.gone = false;
    this.room = ''; this.id = ''; this.pres = null; this.user = null; this.where = ''; this.dl = false; this.last = Date.now(); }
  send(o) { if (!this.alive) return; try { this.s.write(frame(1, Buffer.from(JSON.stringify(o)))); } catch (e) {} }
  feed(d) {
    this.buf = Buffer.concat([this.buf, d]);
    if (this.buf.length > 2e6) { this.close(); return; }
    for (;;) {
      const b = this.buf; if (b.length < 2) return;
      const op = b[0] & 15, fin = b[0] & 128, m = b[1] & 128; let n = b[1] & 127, o = 2;
      if (n === 126) { if (b.length < 4) return; n = b.readUInt16BE(2); o = 4; }
      else if (n === 127) { if (b.length < 10) return; n = Number(b.readBigUInt64BE(2)); o = 10; }
      if (n > 1e6) { this.close(); return; }
      const need = o + (m ? 4 : 0) + n; if (b.length < need) return;
      let p = b.subarray(o + (m ? 4 : 0), need);
      if (m) { const k = b.subarray(o, o + 4); p = Buffer.from(p); for (let i = 0; i < p.length; i++) p[i] ^= k[i & 3]; }
      this.buf = b.subarray(need); this.last = Date.now();
      if (op === 8) { this.close(); return; }
      if (op === 9) { try { this.s.write(frame(10, p)); } catch (e) {} continue; }
      if (op === 1) this.frag = [p]; else if (op === 0 && this.frag) this.frag.push(p); else continue;
      if (fin && this.frag) { const t = Buffer.concat(this.frag).toString(); this.frag = null; try { onMsg(this, t); } catch (e) { console.log('Fehler:', e.message); } }
    }
  }
  close() { if (!this.alive) return; this.alive = false; try { this.s.write(frame(8, Buffer.alloc(0))); } catch (e) {} try { this.s.end(); } catch (e) {} onClose(this); }
}

// ---------- Räume (Gruppen) ----------
const rooms = new Map();
function bcast(c, o) { const set = rooms.get(c.room); if (!set) return; const s = JSON.stringify(o); set.forEach(x => { if (x !== c) x.send(o); }); }
function leaveRoom(c) {
  if (!c.room) return;
  const set = rooms.get(c.room);
  if (set) { set.delete(c); bcast(c, { t: 'l', id: c.id }); if (!set.size) rooms.delete(c.room); }
  c.room = ''; c.pres = null;
}

// ---------- Gruppen-Liste ----------
const dir = new Map();
const dirList = () => { const n = Date.now(); return { t: 'dir', list: [...dir.values()].map(e => ({ c: e.c, n: e.n, p: e.p, m: e.m, ago: n - e.ts })) }; };
const pushDir = () => { const l = dirList(); all.forEach(c => { if (c.dl) c.send(l); }); };
setInterval(() => { const n = Date.now(); let ch = false; dir.forEach((e, k) => { if (n - e.ts > 30000) { dir.delete(k); ch = true; } }); if (ch) pushDir(); }, 5000);

// ---------- Konten & Freunde ----------
let DB = { users: {} };
try { DB = JSON.parse(fs.readFileSync(ACCF, 'utf8')); if (!DB.users) DB.users = {}; } catch (e) {}
let saveT = null;
const save = () => { clearTimeout(saveT); saveT = setTimeout(() => fs.writeFile(ACCF, JSON.stringify(DB), () => {}), 300); };
const hash = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
const byCode = code => Object.values(DB.users).find(u => u.code === code);
const byToken = t => t && Object.values(DB.users).find(u => u.tokens.includes(t));
const conns = u => [...all].filter(c => c.user === u && c.alive);
function friendsList(u) {
  return u.friends.map(code => {
    const f = byCode(code), cs = f ? conns(f) : [], on = cs.length > 0;
    const w = on ? ((cs.find(x => x.where) || {}).where || '') : '';
    return { c: code, n: f ? f.name : code, on, room: w };
  });
}
const pushFl = () => all.forEach(c => { if (c.user && c.alive) c.send({ t: 'fl', list: friendsList(c.user) }); });
const authMsg = (u, tok) => ({ t: 'auth', name: u.name, code: u.code, friends: friendsList(u), token: tok });
const err = (c, e) => c.send({ t: 'aerr', e });
const newCode = () => { let c; do { c = String(100000 + Math.floor(Math.random() * 900000)); } while (byCode(c)); return c; };

function onMsg(c, txt) {
  let o; try { o = JSON.parse(txt); } catch (e) { return; }
  if (!o || typeof o.t !== 'string') return;
  switch (o.t) {
    case 'join': {
      leaveRoom(c);
      const code = String(o.room || '').replace(/[^a-z0-9-]/g, '').slice(0, 40); if (!code) return;
      c.id = String(o.id || '').slice(0, 20) || crypto.randomBytes(4).toString('hex'); c.room = code;
      if (!rooms.has(code)) rooms.set(code, new Set());
      const set = rooms.get(code); set.add(c); c.send({ t: 'ok' });
      set.forEach(x => { if (x !== c && x.pres) c.send({ t: 'p', id: x.id, d: x.pres }); });
      break; }
    case 'p': if (c.room && o.d && typeof o.d === 'object') { c.pres = o.d; bcast(c, { t: 'p', id: c.id, d: o.d }); } break;
    case 'e': if (c.room && typeof o.e === 'string') bcast(c, { t: 'e', e: o.e, id: c.id, d: o.d }); break;
    case 'x': leaveRoom(c); break;
    case 'dir': if (typeof o.c === 'string') { if (o.e && typeof o.e === 'object') dir.set(o.c, { c: o.c, n: o.e.n, p: o.e.p, m: o.e.m, ts: Date.now() }); else dir.delete(o.c); pushDir(); } break;
    case 'list': c.dl = true; c.send(dirList()); break;
    case 'reg': {
      const name = String(o.name || '').trim(), pw = String(o.pass || '');
      if (!/^[A-Za-z0-9_-]{3,14}$/.test(name)) return err(c, 'badname');
      if (pw.length < 4 || pw.length > 100) return err(c, 'badpw');
      if (DB.users[name.toLowerCase()]) return err(c, 'taken');
      const salt = crypto.randomBytes(8).toString('hex'), tok = crypto.randomBytes(16).toString('hex');
      const u = { name, salt, hash: hash(pw, salt), code: newCode(), friends: [], tokens: [tok] };
      DB.users[name.toLowerCase()] = u; save(); c.user = u; c.send(authMsg(u, tok)); pushFl(); break; }
    case 'login': {
      const u = DB.users[String(o.name || '').trim().toLowerCase()], pw = String(o.pass || '');
      if (!u || hash(pw, u.salt) !== u.hash) return err(c, 'wrong');
      const tok = crypto.randomBytes(16).toString('hex'); u.tokens = u.tokens.slice(-4).concat(tok); save();
      c.user = u; c.send(authMsg(u, tok)); pushFl(); break; }
    case 'tok': {
      const u = byToken(String(o.token || ''));
      if (!u) return err(c, 'tok');
      c.user = u; c.send(authMsg(u, String(o.token))); pushFl(); break; }
    case 'logout': {
      if (c.user) { c.user.tokens = c.user.tokens.filter(t => t !== o.token); save(); }
      c.user = null; c.where = ''; pushFl(); break; }
    case 'where': c.where = String(o.room || '').slice(0, 40); pushFl(); break;
    case 'fadd': {
      if (!c.user) return err(c, 'wrong');
      const code = String(o.code || '').replace(/\D/g, ''); if (code.length !== 6) return err(c, 'badcode');
      const f = byCode(code); if (!f) return err(c, 'nofound');
      if (f === c.user) return err(c, 'self');
      if (c.user.friends.includes(code)) return err(c, 'already');
      c.user.friends.push(code); save(); c.send({ t: 'fl', list: friendsList(c.user) }); break; }
    case 'fdel': {
      if (!c.user) return;
      c.user.friends = c.user.friends.filter(x => x !== String(o.code)); save(); c.send({ t: 'fl', list: friendsList(c.user) }); break; }
  }
}
function onClose(c) {
  if (c.gone) return; c.gone = true; c.alive = false; all.delete(c);
  leaveRoom(c); if (c.user) pushFl();
}

// ---------- HTTP (liefert das Spiel aus) + Upgrade ----------
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/favicon.ico') { res.writeHead(204); res.end(); return; }
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); return; }
  fs.readFile(GAME, (e, d) => {
    if (e) { res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('index.html fehlt – lege sie in denselben Ordner wie server.js.'); return; }
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' }); res.end(d);
  });
});
server.on('upgrade', (req, sock, head) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const acc = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + acc + '\r\n\r\n');
  sock.setNoDelay(true);
  const c = new Conn(sock); all.add(c);
  sock.on('data', d => c.feed(d)); sock.on('close', () => onClose(c)); sock.on('error', () => {});
  if (head && head.length) c.feed(head);
});
setInterval(() => { const n = Date.now(); all.forEach(c => { if (n - c.last > 70000) c.close(); else { try { c.s.write(frame(9, Buffer.alloc(0))); } catch (e) {} } }); }, 20000);

server.listen(PORT, () => {
  console.log('Futuristic Arena Server läuft auf Port ' + PORT);
  console.log('Lokal testen:  http://localhost:' + PORT);
});
