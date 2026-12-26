// Servidor multijugador de Fútbol Arcade. Solo Node (18 o más), sin dependencias ni claves.
// Reenvía la "presencia" de cada jugador a los de su misma sala y entrega el juego a los navegadores.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const GRACE = Number(process.env.GRACE_MS || 30000); // tiempo para reconectarse sin perder el puesto
const MAX_CLIENTS = 200, MAX_MSG = 8192, MAX_PRESENCE = 6144;
const GAME = path.join(__dirname, 'index.html');

const players = new Map(); // id -> {id, secret, sock, p: presencia, watch, gone: temporizador}
const socks = new Set();

function page() {
  const g = fs.readFileSync(GAME, 'utf8');
  return '<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no,viewport-fit=cover">' +
    '<style>body{margin:0}[hidden]{display:none!important}</style></head><body>' + g + '</body></html>';
}

const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json', 'access-control-allow-origin': '*' });
    return res.end(JSON.stringify({ ok: true, players: players.size }));
  }
  if (url === '/' || url === '/index.html') {
    try {
      const html = page();
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      return res.end(html);
    } catch (e) { res.writeHead(500); return res.end('Falta web/index.html'); }
  }
  res.writeHead(404); res.end('No encontrado');
});

/* ---------- WebSocket ---------- */
function frame(op, data) {
  const n = data.length;
  const head = n < 126 ? Buffer.from([0x80 | op, n])
    : n < 65536 ? Buffer.from([0x80 | op, 126, n >> 8, n & 255])
      : (() => { const b = Buffer.alloc(10); b[0] = 0x80 | op; b[1] = 127; b.writeBigUInt64BE(BigInt(n), 2); return b; })();
  return Buffer.concat([head, data]);
}
function send(sock, msg) {
  if (!sock || sock.destroyed) return;
  if (sock.writableLength > 512 * 1024) return sock.destroy(); // conexión demasiado lenta
  sock.write(frame(1, Buffer.from(JSON.stringify(msg))));
}

/* ---------- salas ---------- */
const group = c => (c.p.fa && typeof c.p.fa.c === 'string' ? c.p.fa.c : c.watch) || null;
const toGroup = (g, msg, except) => { if (g) for (const o of players.values()) if (o !== except && group(o) === g) send(o.sock, msg); };
function sendPeers(c) {
  const g = group(c);
  const list = [];
  if (g) for (const o of players.values()) if (o !== c && group(o) === g && Object.keys(o.p).length) list.push([o.id, o.p, o.gone ? 1 : 0]);
  send(c.sock, { t: 'peers', list });
}
function drop(c) {
  clearTimeout(c.gone);
  players.delete(c.id);
  toGroup(group(c), { t: 'left', id: c.id });
}
function patch(c, d, full) {
  const next = full ? {} : { ...c.p };
  for (const k of ['fa', 'in', 'st', 'ch']) {
    if (!(k in d)) continue;
    if (d[k] === null) delete next[k]; else next[k] = d[k];
  }
  if (Buffer.byteLength(JSON.stringify(next)) > MAX_PRESENCE) return;
  const before = group(c);
  c.p = next;
  const after = group(c);
  if (before !== after) {
    toGroup(before, { t: 'left', id: c.id }, c);
    sendPeers(c);
  } else if (full) sendPeers(c);
  toGroup(after, { t: 'p', id: c.id, d: c.p }, c);
}

function message(sock, text) {
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'ping') return send(sock, { t: 'pong' });
  if (m.t === 'hi') {
    if (sock.player) return;
    const ok = v => typeof v === 'string' && /^[a-z0-9]{8,40}$/.test(v);
    let c = ok(m.id) ? players.get(m.id) : null;
    if (c && c.secret !== m.secret) c = null;
    if (c) { // volvió: recupera su puesto
      clearTimeout(c.gone); c.gone = null;
      if (c.sock && c.sock !== sock) { c.sock.player = null; c.sock.destroy(); }
    } else {
      if (players.size >= MAX_CLIENTS) { send(sock, { t: 'full' }); return sock.end(); }
      const free = ok(m.id) && ok(m.secret) && !players.has(m.id); // p. ej. tras reiniciar el servidor
      const id = free ? m.id : crypto.randomBytes(8).toString('hex');
      c = { id, secret: free ? m.secret : crypto.randomBytes(16).toString('hex'), p: {}, watch: null, gone: null };
      players.set(id, c);
    }
    c.sock = sock; sock.player = c;
    return send(sock, { t: 'welcome', id: c.id, secret: c.secret });
  }
  const c = sock.player;
  if (!c) return;
  // cada conexión solo puede cambiar su propio jugador
  if (m.t === 'p' && m.d && typeof m.d === 'object') patch(c, m.d, !!m.full);
  else if (m.t === 'watch') { c.watch = typeof m.c === 'string' ? m.c.slice(0, 4) : null; sendPeers(c); }
  else if (m.t === 'bye') { sock.player = null; drop(c); sock.end(); }
}

function lost(sock) {
  socks.delete(sock);
  const c = sock.player;
  if (!c || c.sock !== sock) return;
  sock.player = null; c.sock = null;
  toGroup(group(c), { t: 'away', id: c.id }, c);
  c.gone = setTimeout(() => drop(c), GRACE);
}

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (req.url.split('?')[0] !== '/ws' || !key || socks.size >= MAX_CLIENTS * 2) return sock.destroy();
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true);
  sock.seen = Date.now(); sock.count = 0;
  socks.add(sock);
  let buf = Buffer.alloc(0);
  sock.on('data', d => {
    sock.seen = Date.now();
    buf = Buffer.concat([buf, d]);
    while (buf.length >= 2) {
      const fin = buf[0] & 0x80, op = buf[0] & 15, masked = buf[1] & 0x80;
      let n = buf[1] & 127, at = 2;
      if (n === 126) { if (buf.length < 4) return; n = buf.readUInt16BE(2); at = 4; }
      if (n === 127 || n > MAX_MSG || !masked || !fin) return sock.destroy();
      if (buf.length < at + 4 + n) return;
      const mask = buf.subarray(at, at + 4);
      const data = Buffer.from(buf.subarray(at + 4, at + 4 + n));
      for (let i = 0; i < n; i++) data[i] ^= mask[i & 3];
      buf = buf.subarray(at + 4 + n);
      if (op === 8) return sock.end();
      if (op === 9) sock.write(frame(10, data));
      else if (op === 1) {
        if (++sock.count > 400) return sock.destroy(); // más de 80 mensajes por segundo
        message(sock, data.toString('utf8'));
      }
    }
  });
  sock.on('error', () => sock.destroy());
  sock.on('end', () => sock.end());
  sock.on('close', () => lost(sock));
});

setInterval(() => { for (const s of socks) { s.count = 0; if (Date.now() - s.seen > 15000) s.destroy(); } }, 5000);

server.listen(PORT, () => console.log('Fútbol Arcade escuchando en el puerto ' + PORT));
