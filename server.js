// BAYKO RACING — сервер: раздаёт клиент, ведёт комнаты по WebSocket и отвечает на /start в Telegram.
const http = require('http'), fs = require('fs'), path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const BOT_TOKEN = process.env.BOT_TOKEN;
const APP_URL = 'https://bayko-racing.enzonic.dev';
const TRACKS = ['city', 'park', 'neon'];

function tgRequest(method, payload) {
  return new Promise((resolve) => {
    if (!BOT_TOKEN) return resolve(null);
    const data = JSON.stringify(payload);
    const req = http.request ? null : null;
    const https = require('https');
    const options = {
      hostname: 'api.telegram.org',
      path: `/bot${BOT_TOKEN}/${method}`,
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(data)
      }
    };
    const r = https.request(options, (res) => {
      let body = '';
      res.on('data', (chunk) => body += chunk);
      res.on('end', () => resolve(body));
    });
    r.on('error', () => resolve(null));
    r.write(data);
    r.end();
  });
}

async function handleTelegramUpdate(update) {
  const msg = update?.message;
  if (!msg || !msg.text) return;

  const chatId = msg.chat.id;
  const text = msg.text.trim();

  if (text === '/start' || text.startsWith('/start ')) {
    const firstName = msg.from?.first_name ? `, ${msg.from.first_name}` : '';
    await tgRequest('sendMessage', {
      chat_id: chatId,
      text: `Привет${firstName}! Добро пожаловать в BAYKO RACING 🏎️\n\nЗаходи в лобби, зови друзей по коду комнаты и гоняй на трассах City, Park и Neon.`,
      reply_markup: {
        inline_keyboard: [
          [
            {
              text: '🚀 Открыть BAYKO RACING',
              web_app: { url: APP_URL }
            }
          ]
        ]
      }
    });
  }
}

const srv = http.createServer((q, r) => {
  if (q.url === '/health') return r.end('ok');

  if (q.method === 'POST' && q.url === '/webhook') {
    let raw = '';
    q.on('data', (chunk) => {
      raw += chunk;
      if (raw.length > 1e6) q.destroy();
    });
    q.on('end', async () => {
      try {
        const update = JSON.parse(raw);
        await handleTelegramUpdate(update);
      } catch {}
      r.writeHead(200, { 'Content-Type': 'application/json' });
      r.end('{"ok":true}');
    });
    return;
  }

  r.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  r.end(fs.readFileSync(path.join(__dirname, 'public', 'index.html')));
});

const wss = new WebSocketServer({ server: srv });
const rooms = new Map();
let nid = 1;

const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const all = (r, m, except) => r.players.forEach(p => p.ws !== except && send(p.ws, m));
const push = r => all(r, {
  t: 'room', code: r.code, host: r.host, track: r.track, state: r.state,
  players: [...r.players.values()].map(p => ({ id: p.id, name: p.name, ready: p.ready }))
});
function newCode() {
  let c;
  do c = Array.from({ length: 4 }, () => 'ABCDEFGHJKLMNPQRSTUVWXYZ'[Math.random() * 24 | 0]).join('');
  while (rooms.has(c));
  return c;
}

function count(r) {
  if (r.state !== 'lobby') return;
  r.state = 'count';
  let n = 3;
  all(r, { t: 'cd', n, track: r.track });
  r.cd = setInterval(() => {
    n--;
    if (n > 0) return all(r, { t: 'cd', n });
    clearInterval(r.cd);
    r.state = 'race';
    r.t0 = Date.now();
    r.players.forEach(p => { p.fin = null; p.d = 0; });
    all(r, { t: 'go' });
  }, 1000);
}
function checkEnd(r) {
  if (r.state !== 'race') return;
  const ps = [...r.players.values()];
  if (ps.every(p => p.fin != null)) return end(r);
  if (ps.some(p => p.fin != null) && !r.timer) r.timer = setTimeout(() => end(r), 25000);
}
function end(r) {
  if (r.state !== 'race') return;
  clearTimeout(r.timer); r.timer = null;
  r.state = 'lobby';
  const list = [...r.players.values()]
    .map(p => ({ id: p.id, name: p.name, time: p.fin, d: p.d }))
    .sort((a, b) => (a.time != null && b.time != null) ? a.time - b.time : a.time != null ? -1 : b.time != null ? 1 : b.d - a.d);
  all(r, { t: 'res', list });
  r.players.forEach(p => p.ready = false);
  push(r);
}
function leave(ws) {
  const r = ws.room; if (!r) return;
  r.players.delete(ws.id); ws.room = null;
  if (!r.players.size) { clearInterval(r.cd); clearTimeout(r.timer); rooms.delete(r.code); return; }
  if (r.host === ws.id) r.host = r.players.keys().next().value;
  if (r.state === 'count' && r.players.size < 2) {
    clearInterval(r.cd); r.state = 'lobby';
    r.players.forEach(p => p.ready = false);
    all(r, { t: 'abort' });
  }
  push(r);
  checkEnd(r);
}

wss.on('connection', ws => {
  ws.id = nid++; ws.alive = true;
  ws.on('pong', () => ws.alive = true);
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    const r = ws.room, nm = String(m.name || 'Racer').slice(0, 12);
    switch (m.t) {
      case 'create': case 'join': {
        if (r) leave(ws);
        let R;
        if (m.t === 'create') {
          R = { code: newCode(), host: ws.id, track: TRACKS.includes(m.track) ? m.track : 'city', state: 'lobby', players: new Map() };
          rooms.set(R.code, R);
        } else {
          R = rooms.get(String(m.code || '').toUpperCase().trim());
          if (!R) return send(ws, { t: 'err', m: 'Комната не найдена. Проверьте код.' });
          if (R.state !== 'lobby') return send(ws, { t: 'err', m: 'В этой комнате уже идёт гонка.' });
          if (R.players.size >= 4) return send(ws, { t: 'err', m: 'Комната заполнена (4/4).' });
        }
        ws.room = R;
        R.players.set(ws.id, { id: ws.id, ws, name: nm, ready: false, fin: null, d: 0 });
        send(ws, { t: 'me', id: ws.id });
        push(R); break;
      }
      case 'ready':
        if (r && r.state === 'lobby') {
          r.players.get(ws.id).ready = !!m.v; push(r);
          if (r.players.size === 4 && [...r.players.values()].every(p => p.ready)) count(r);
        } break;
      case 'track':
        if (r && r.host === ws.id && r.state === 'lobby' && TRACKS.includes(m.track)) { r.track = m.track; push(r); }
        break;
      case 'start':
        if (r && r.host === ws.id && r.state === 'lobby') {
          if (r.players.size >= 2 && [...r.players.values()].every(p => p.ready || p.id === r.host)) count(r);
          else send(ws, { t: 'err', m: 'Нужно минимум 2 игрока, и все (кроме вас) должны нажать READY.' });
        } break;
      case 's':
        if (r && (r.state === 'race' || r.state === 'count')) {
          const p = r.players.get(ws.id);
          if (r.state === 'race') p.d = +m.d || 0;
          all(r, { t: 's', id: ws.id, d: +m.d || 0, x: +m.x || 0, v: +m.v || 0 }, ws);
        } break;
      case 'fin':
        if (r && r.state === 'race') {
          const p = r.players.get(ws.id);
          if (p.fin == null) { p.fin = Date.now() - r.t0; all(r, { t: 'fin', id: ws.id }); checkEnd(r); }
        } break;
      case 'leave': leave(ws); break;
    }
  });
  ws.on('close', () => leave(ws));
});
setInterval(() => wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; w.ping(); }), 20000);
srv.listen(PORT, () => console.log('BAYKO RACING: http://localhost:' + PORT));
    
