'use strict';

/**
 * Zombies Crazy Tide 实时服务端
 * - 匹配队列：最多 5 名真人一组；等待 3 秒仍不足 5 人时，剩余位置由客户端补机器人
 * - 对局中继：转发各玩家的状态快照（10Hz）与即时事件（开火 / 受击 / 击杀等）
 * - HTTP 健康检查与在线人数，供 Render 健康检查与探活
 */
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT ? parseInt(process.env.PORT, 10) : 8787;
const MATCH_SIZE = 5;
const MATCH_WAIT_MS = parseInt(process.env.MATCH_WAIT_MS || '3000', 10);
const TICK_MS = 100;
const ONLINE_TTL_MS = 30000;
const MAX_MSG = 16384;
const ROOM_TTL_MS = 30 * 60 * 1000;

const conns = new Set();
const byCode = new Map();
const rooms = new Map();
let queue = [];

const now = () => Date.now();
const genRoomId = () => 'R' + crypto.randomBytes(4).toString('hex').toUpperCase();

function send(ws, obj) {
  try {
    if (ws.readyState === 1) ws.send(typeof obj === 'string' ? obj : JSON.stringify(obj));
  } catch (_) {}
}

function broadcast(room, obj, exceptCode) {
  const data = typeof obj === 'string' ? obj : JSON.stringify(obj);
  for (const m of room.members) {
    if (exceptCode && m.code === exceptCode) continue;
    send(m.ws, data);
  }
}

function onlineCount() {
  const t = now();
  let n = 0;
  for (const c of conns) {
    if (c.code && t - c.lastSeen <= ONLINE_TTL_MS) n++;
  }
  return n;
}

function queueBroadcast() {
  const alive = queue.filter((c) => c.ws.readyState === 1 && !c.room);
  queue = alive;
  const count = Math.min(alive.length, MATCH_SIZE);
  for (const c of alive) {
    send(c.ws, { t: 'queue', count: Math.max(1, count), need: Math.max(0, MATCH_SIZE - count) });
  }
}

function removeFromQueue(c) {
  queue = queue.filter((x) => x !== c);
}

function leaveRoom(c, notify) {
  const room = c.room;
  if (!room) return;
  c.room = null;
  room.members = room.members.filter((m) => m !== c);
  if (notify) broadcast(room, { t: 'peer_left', c: c.code, n: c.name }, c.code);
  if (room.members.length === 0) rooms.delete(room.id);
}

function startRoom(members) {
  const room = {
    id: genRoomId(),
    members: [],
    states: new Map(),
    seq: 0,
    seed: (crypto.randomBytes(2).readUInt16BE(0) % 65535) + 1,
    createdAt: now(),
    matchT: now(),
  };
  // 随机分配序号 1..5，互不重复
  const nums = [1, 2, 3, 4, 5];
  for (let i = nums.length - 1; i > 0; i--) {
    const j = crypto.randomInt(0, i + 1);
    [nums[i], nums[j]] = [nums[j], nums[i]];
  }
  room.members = members.slice();
  room.members.forEach((m, i) => {
    removeFromQueue(m);
    m.room = room;
    m.num = nums[i];
    m.state = null;
  });
  const players = room.members.map((m) => ({ c: m.code, n: m.name, num: m.num, bot: false }));
  for (let i = room.members.length; i < MATCH_SIZE; i++) {
    players.push({ c: '', n: '机器人 ' + nums[i], num: nums[i], bot: true });
  }
  rooms.set(room.id, room);
  const bots = MATCH_SIZE - room.members.length;
  for (const m of room.members) {
    send(m.ws, {
      t: 'matched',
      room: room.id,
      you: m.code,
      players,
      real: room.members.length,
      bots,
      seed: room.seed,
    });
  }
  console.log('[match] room=' + room.id + ' real=' + room.members.length + ' bots=' + bots + ' codes=' + room.members.map((m) => m.code).join(','));
}

function matchmaker() {
  const t = now();
  queue = queue.filter((c) => c.ws.readyState === 1 && !c.room);
  if (queue.length >= MATCH_SIZE) {
    startRoom(queue.slice(0, MATCH_SIZE));
    queueBroadcast();
    return;
  }
  if (queue.length > 0 && t - queue[0].queuedAt >= MATCH_WAIT_MS) {
    startRoom(queue.slice(0, MATCH_SIZE));
    queueBroadcast();
    return;
  }
  queueBroadcast();
}

function snapshotTick() {
  const t = now();
  for (const [id, room] of rooms) {
    if (room.members.length === 0 || t - room.createdAt > ROOM_TTL_MS) {
      rooms.delete(id);
      continue;
    }
    room.seq++;
    const p = [];
    for (const m of room.members) {
      if (m.state) p.push({ c: m.code, n: m.name, num: m.num, s: m.state });
    }
    if (p.length) {
      broadcast(room, { t: 'snap', q: room.seq, room: room.id, tm: t, p });
    }
  }
}

function sanitizeCode(v) {
  return String(v == null ? '' : v).trim().slice(0, 40);
}
function sanitizeName(v) {
  const s = String(v == null ? '' : v).trim().slice(0, 24);
  return s || '玩家';
}
function sanitizeState(v) {
  if (!v || typeof v !== 'object' || Array.isArray(v)) return null;
  const out = {};
  const keys = ['x', 'y', 'a', 'h', 'm', 'l', 'f', 'k', 'd', 'r'];
  for (const k of keys) {
    if (typeof v[k] === 'number' && Number.isFinite(v[k])) out[k] = Math.round(v[k] * 100) / 100;
  }
  if (Object.keys(out).length === 0) return null;
  return out;
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  const json = (code, obj) => {
    const body = JSON.stringify(obj);
    res.writeHead(code, {
      'Content-Type': 'application/json; charset=utf-8',
      'Access-Control-Allow-Origin': '*',
      'Cache-Control': 'no-store',
      'Content-Length': Buffer.byteLength(body),
    });
    res.end(body);
  };
  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET,POST,OPTIONS',
      'Access-Control-Allow-Headers': '*',
    });
    res.end();
    return;
  }
  if (url.pathname === '/' || url.pathname === '/health' || url.pathname === '/stats') {
    json(200, {
      ok: true,
      service: 'zct-relay',
      version: '1.0.0',
      time: now(),
      online: onlineCount(),
      queued: queue.length,
      rooms: rooms.size,
      matchSize: MATCH_SIZE,
      matchWaitMs: MATCH_WAIT_MS,
    });
    return;
  }
  if (url.pathname === '/online') {
    json(200, { ok: true, online: onlineCount(), queued: queue.length, rooms: rooms.size });
    return;
  }
  if (url.pathname === '/room') {
    const id = url.searchParams.get('id') || '';
    const room = rooms.get(id);
    if (!room) { json(404, { ok: false, error: 'room_not_found' }); return; }
    json(200, {
      ok: true,
      room: room.id,
      members: room.members.map((m) => ({ code: m.code, name: m.name, num: m.num })),
      seq: room.seq,
    });
    return;
  }
  json(404, { ok: false, error: 'not_found' });
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG });

wss.on('connection', (ws, req) => {
  const c = {
    ws,
    code: '',
    name: '',
    num: 0,
    room: null,
    state: null,
    queuedAt: 0,
    lastSeen: now(),
    alive: true,
    ip: (req.headers['x-forwarded-for'] || '').toString().split(',')[0].trim(),
  };
  conns.add(c);

  ws.on('message', (buf) => {
    c.lastSeen = now();
    let msg;
    try { msg = JSON.parse(buf.toString('utf8')); } catch (_) { return; }
    if (!msg || typeof msg !== 'object') return;
    const t = msg.t;
    if (t === 'hello') {
      const code = sanitizeCode(msg.code);
      c.code = code;
      c.name = sanitizeName(msg.name);
      if (code) {
        const prev = byCode.get(code);
        if (prev && prev !== c && prev.ws !== ws) {
          delete prev.code;
          try { prev.ws.close(4001, 'replaced'); } catch (_) {}
        }
        byCode.set(code, c);
      }
      send(ws, {
        t: 'hello_ok',
        online: onlineCount(),
        proto: 1,
        matchSize: MATCH_SIZE,
        matchWaitMs: MATCH_WAIT_MS,
      });
      return;
    }
    if (t === 'queue') {
      if (!c.code) { send(ws, { t: 'err', m: 'hello_required' }); return; }
      if (c.room) leaveRoom(c, true);
      if (!queue.includes(c)) {
        c.queuedAt = now();
        queue.push(c);
      }
      queueBroadcast();
      return;
    }
    if (t === 'cancel') {
      removeFromQueue(c);
      if (c.room) leaveRoom(c, true);
      queueBroadcast();
      return;
    }
    if (t === 'st' || t === 'state') {
      if (!c.room) return;
      const s = sanitizeState(msg.s || msg);
      if (s) {
        c.state = s;
        c.lastSeen = now();
      }
      return;
    }
    if (t === 'ev') {
      if (!c.room) return;
      const raw = JSON.stringify(msg);
      if (raw.length > 700) return;
      const out = Object.assign({}, msg, { c: c.code });
      broadcast(c.room, out, c.code);
      return;
    }
    if (t === 'ping') {
      send(ws, { t: 'pong', tm: now() });
      return;
    }
    if (t === 'leave') {
      removeFromQueue(c);
      if (c.room) leaveRoom(c, true);
      queueBroadcast();
      return;
    }
  });

  ws.on('close', () => {
    c.alive = false;
    removeFromQueue(c);
    if (c.room) leaveRoom(c, true);
    if (c.code && byCode.get(c.code) === c) byCode.delete(c.code);
    conns.delete(c);
    queueBroadcast();
  });

  ws.on('error', () => {});
});

// 心跳：清理掉线连接
setInterval(() => {
  const t = now();
  for (const c of conns) {
    if (c.ws.readyState !== 1) continue;
    if (t - c.lastSeen > 5 * 60 * 1000) {
      try { c.ws.close(4000, 'timeout'); } catch (_) {}
    }
  }
}, 30000);

setInterval(matchmaker, 200);
setInterval(snapshotTick, TICK_MS);

server.listen(PORT, '0.0.0.0', () => {
  console.log('[zct-relay] listening on :' + PORT + ' matchSize=' + MATCH_SIZE + ' waitMs=' + MATCH_WAIT_MS);
});
