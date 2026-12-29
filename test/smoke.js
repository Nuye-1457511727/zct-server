'use strict';
// 本地冒烟测试：启动服务端，2 个客户端排队，验证 3 秒后匹配成功并补 3 个机器人，再验证状态快照中继
const { spawn } = require('child_process');
const path = require('path');
const WebSocket = require('ws');

const PORT = 18787;
const URL = 'ws://127.0.0.1:' + PORT + '/ws';

function sleep(ms) { return new Promise((r) => setTimeout(r, ms)); }
function client(code, name) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(URL);
    const events = [];
    ws.on('open', () => {
      ws.send(JSON.stringify({ t: 'hello', code, name }));
      ws.send(JSON.stringify({ t: 'queue' }));
      resolve({ ws, events, code });
    });
    ws.on('message', (b) => {
      try { events.push(JSON.parse(b.toString())); } catch (_) {}
    });
    ws.on('error', reject);
  });
}

(async () => {
  const srv = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
    env: Object.assign({}, process.env, { PORT: String(PORT), MATCH_WAIT_MS: '1200' }),
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  srv.stdout.on('data', (d) => process.stdout.write('[srv] ' + d));
  srv.stderr.on('data', (d) => process.stderr.write('[srv-err] ' + d));
  await sleep(500);
  try {
    const a = await client('TestA!1234@ab', '甲');
    await sleep(100);
    const b = await client('TestB@5678#cd', '乙');
    await sleep(1800);
    for (const c of [a, b]) {
      const m = c.events.find((e) => e.t === 'matched');
      if (!m) throw new Error(c.code + ' not matched');
      console.log('matched', c.code, 'room=' + m.room, 'real=' + m.real, 'bots=' + m.bots, 'nums=' + m.players.map((p) => p.num).join(','));
      if (m.real !== 2 || m.bots !== 3) throw new Error('unexpected real/bots');
    }
    a.ws.send(JSON.stringify({ t: 'st', s: { x: 100.5, y: 200.25, a: 1.2, h: 150, l: 1 } }));
    await sleep(300);
    const snap = b.events.find((e) => e.t === 'snap' && e.p.some((p) => p.c === a.code));
    if (!snap) throw new Error('snapshot not relayed');
    console.log('snap ok', JSON.stringify(snap.p[0].s));
    a.ws.send(JSON.stringify({ t: 'ev', k: 'shot', x: 10, y: 20 }));
    await sleep(200);
    const ev = b.events.find((e) => e.t === 'ev');
    if (!ev) throw new Error('event not relayed');
    console.log('ev ok', JSON.stringify(ev));
    console.log('SMOKE PASS');
  } catch (e) {
    console.error('SMOKE FAIL', e);
    process.exitCode = 1;
  } finally {
    try { srv.kill(); } catch (_) {}
    process.exit(process.exitCode || 0);
  }
})();
