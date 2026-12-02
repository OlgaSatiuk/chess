// Сервер онлайн-режима: отдаёт игру (index.html) и связывает игроков по WebSocket.
// Запуск: npm install && npm start   (порт берётся из переменной PORT, по умолчанию 3000)
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const HTML = process.env.GAME_FILE || path.join(__dirname, 'index.html');
const MAX_PRESENCE = 4096, MAX_ROOMS_PER_PEER = 16, MAX_PEERS_PER_ROOM = 256, MAX_MSG = 8192;
const NAME_RE = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
const BAD = new Set(['__proto__', 'constructor', 'prototype']);

const rooms = new Map(); // name -> { peers: Map(id -> presence), dirty, timer }
let nextId = 1;

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/healthz') { res.writeHead(200, { 'content-type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    fs.readFile(HTML, (err, buf) => {
      if (err) { res.writeHead(500, { 'content-type': 'text/plain; charset=utf-8' }); return res.end('Не найден index.html рядом с server.js'); }
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
      res.end(buf);
    });
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain' }); res.end('404');
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_MSG });

function getRoom(name) {
  let r = rooms.get(name);
  if (!r) { r = { peers: new Map(), dirty: false, timer: null }; rooms.set(name, r); }
  return r;
}
function flush(name) {
  const r = rooms.get(name); if (!r) return;
  r.timer = null; r.dirty = false;
  const list = [];
  r.peers.forEach((c, id) => list.push({ peer: id, presence: c.presence }));
  const msg = JSON.stringify({ t: 'peers', room: name, peers: list });
  r.peers.forEach(c => { if (c.ws.readyState === 1) c.ws.send(msg); });
}
function touch(name) {
  const r = rooms.get(name); if (!r) return;
  if (!r.timer) r.timer = setTimeout(() => flush(name), 60); // склеиваем частые обновления
}
function leave(client, name) {
  const r = rooms.get(name); if (!r) return;
  if (r.peers.delete(client.id)) {
    client.rooms.delete(name);
    if (r.peers.size === 0) { clearTimeout(r.timer); rooms.delete(name); } else touch(name);
  }
}
function cleanPatch(p) {
  if (!p || typeof p !== 'object' || Array.isArray(p)) return null;
  const out = {};
  for (const k of Object.keys(p)) {
    if (BAD.has(k) || !/^[A-Za-z_][A-Za-z0-9_-]{0,63}$/.test(k)) continue;
    out[k] = p[k];
  }
  return out;
}
function depth(v, d = 0) {
  if (d > 8) return false;
  if (v && typeof v === 'object') { for (const k of Object.keys(v)) { if (BAD.has(k) || !depth(v[k], d + 1)) return false; } }
  return true;
}

wss.on('connection', ws => {
  const client = { id: 'p' + (nextId++).toString(36) + Math.random().toString(36).slice(2, 8), ws, rooms: new Set(), alive: true, tokens: 80, last: Date.now() };
    ws.send(JSON.stringify({ t: 'hello', id: client.id }));

  ws.on('message', raw => {
    // ограничение частоты (~40 сообщений/с, всплеск 80)
    const now = Date.now();
    client.tokens = Math.min(80, client.tokens + (now - client.last) * 0.04); client.last = now;
    if (client.tokens < 1) return; client.tokens -= 1;

    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;
    const name = typeof m.room === 'string' ? m.room : '';
    if (name !== '' && !NAME_RE.test(name)) return;

    if (m.t === 'join') {
      if (!client.rooms.has(name)) {
        if (client.rooms.size >= MAX_ROOMS_PER_PEER) return;
        const r = getRoom(name);
        if (r.peers.size >= MAX_PEERS_PER_ROOM) return;
        r.peers.set(client.id, { ws, presence: {} });
        client.rooms.add(name);
      }
      touch(name);
    } else if (m.t === 'leave') {
      leave(client, name);
    } else if (m.t === 'presence') {
      const r = rooms.get(name); const me = r && r.peers.get(client.id); if (!me) return;
      const patch = cleanPatch(m.patch || m.set); if (!patch) return;
      const next = Object.assign({}, me.presence);
      for (const k of Object.keys(patch)) { if (patch[k] === null) delete next[k]; else next[k] = patch[k]; }
      if (!depth(next) || Buffer.byteLength(JSON.stringify(next)) > MAX_PRESENCE) return;
      me.presence = next; touch(name);
    }
  });
  ws.on('close', () => { Array.from(client.rooms).forEach(n => leave(client, n)); });
  ws.on('error', () => { try { ws.terminate(); } catch (e) {} });
});

// убираем «зависшие» соединения
const hb = setInterval(() => {
  wss.clients.forEach(ws => { if (ws._alive === false) return ws.terminate(); ws._alive = false; ws.ping(); });
}, 30000);
wss.on('connection', ws => { ws._alive = true; ws.on('pong', () => { ws._alive = true; }); });
wss.on('close', () => clearInterval(hb));

server.listen(PORT, () => console.log('Шахматы: сервер запущен на порту ' + PORT));
