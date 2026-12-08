// BAYKO RACING — сервер: клиент, WebSocket (/ws), комнаты, статистика, Telegram webhook.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const BOT = process.env.BOT_TOKEN || '';                       // токен ТОЛЬКО из переменной окружения
const PUBLIC_URL = (process.env.PUBLIC_URL || 'https://bayko-racing.enzonic.dev').replace(/\/$/, '');
const SECRET = process.env.WEBHOOK_SECRET || 'bayko-' + crypto.createHash('sha256').update('wh' + BOT).digest('hex').slice(0, 24);
const DB_FILE = path.join(process.env.DATA_DIR || __dirname, 'stats.json');
const TRACKS = ['city', 'park', 'neon'];

// ---------- статистика (файл, атомарная запись) ----------
let db = {}, dirty = false;
try { db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch (e) {}
function flush() {
  if (!dirty) return; dirty = false;
  try { fs.writeFileSync(DB_FILE + '.tmp', JSON.stringify(db)); fs.renameSync(DB_FILE + '.tmp', DB_FILE); }
  catch (e) { console.error('Не удалось сохранить статистику:', e.message); dirty = true; }
}
setInterval(flush, 3000);
['SIGTERM', 'SIGINT'].forEach(s => process.on(s, () => { flush(); process.exit(0); }));
process.on('uncaughtException', e => console.error('uncaught', e));
const rec = (uid, name) => { const r = db[uid] || (db[uid] = { name: name || 'Racer', wins: 0, races: 0, finishes: 0, best: {} }); if (name) r.name = name; return r; };
const top = () => Object.entries(db).filter(([, r]) => r.races > 0)
  .map(([id, r]) => ({ id, name: r.name, wins: r.wins, races: r.races, finishes: r.finishes }))
  .sort((a, b) => b.wins - a.wins || b.finishes - a.finishes || a.races - b.races).slice(0, 20);

// проверка подписи Telegram initData
function auth(initData) {
  if (!BOT || !initData) return null;
  try {
    const p = new URLSearchParams(initData), h = p.get('hash'); p.delete('hash');
    const str = [...p.entries()].sort(([a], [b]) => a < b ? -1 : 1).map(([k, v]) => k + '=' + v).join('\n');
    const key = crypto.createHmac('sha256', 'WebAppData').update(BOT).digest();
    if (crypto.createHmac('sha256', key).update(str).digest('hex') !== h) return null;
    const u = JSON.parse(p.get('user'));
    return { uid: 'tg' + u.id, name: u.first_name };
  } catch (e) { return null; }
}

// ---------- Telegram Bot API ----------
const api = (m, b) => fetch('https://api.telegram.org/bot' + BOT + '/' + m, {
  method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(b)
}).then(r => r.json()).catch(e => ({ ok: false, description: e.message }));
function onUpdate(u) {
  const m = u.message;
  if (m && m.text && /^\/start/.test(m.text)) {
    api('sendMessage', {
      chat_id: m.chat.id,
      text: '🏁 BAYKO RACING — гонки на картах с друзьями. Нажмите «Играть», создайте комнату и отправьте код друзьям.',
      reply_markup: { inline_keyboard: [[{ text: '🏎 Играть', web_app: { url: PUBLIC_URL } }]] }
    });
  }
}
async function setup() {
  if (!BOT) return console.log('BOT_TOKEN не задан: webhook не настроен, игра работает без бота.');
  console.log('setWebhook:', JSON.stringify(await api('setWebhook', { url: PUBLIC_URL + '/webhook', secret_token: SECRET, allowed_updates: ['message'] })));
  console.log('menuButton:', JSON.stringify(await api('setChatMenuButton', { menu_button: { type: 'web_app', text: 'Играть', web_app: { url: PUBLIC_URL } } })));
  await api('setMyCommands', { commands: [{ command: 'start', description: 'Запустить игру' }] });
}

// ---------- HTTP ----------
const srv = http.createServer((q, r) => {
  r.setHeader('Access-Control-Allow-Origin', '*');
  r.setHeader('Access-Control-Allow-Headers', '*');
  if (q.method === 'OPTIONS') { r.writeHead(204); return r.end(); }
  if (q.url === '/health') return r.end('ok');
  if (q.url === '/webhook' && q.method === 'POST') {
    if (q.headers['x-telegram-bot-api-secret-token'] !== SECRET) { r.writeHead(403); return r.end(); }
    let b = ''; q.on('data', d => { b += d; if (b.length > 1e5) q.destroy(); });
    q.on('end', () => { r.end('ok'); try { onUpdate(JSON.parse(b)); } catch (e) {} });
    return;
  }
  if (q.url.startsWith('/api/top')) { r.writeHead(200, { 'Content-Type': 'application/json' }); return r.end(JSON.stringify(top())); }
  r.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  r.end(fs.readFileSync(path.join(__dirname, 'public', 'index.html')));
});

// ---------- комнаты ----------
const wss = new WebSocketServer({ server: srv, path: '/ws' });
const rooms = new Map();
let nid = 1;
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const all = (r, m, except) => r.players.forEach(p => p.ws !== except && send(p.ws, m));
const sendStats = ws => ws.uid && send(ws, { t: 'stats', s: { ...rec(ws.uid), id: ws.uid }, top: top() });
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
    r.state = 'race'; r.t0 = Date.now();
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
  clearTimeout(r.timer); r.timer = null; r.state = 'lobby';
  const list = [...r.players.values()]
    .map(p => ({ id: p.id, name: p.name, time: p.fin, d: p.d }))
    .sort((a, b) => (a.time != null && b.time != null) ? a.time - b.time : a.time != null ? -1 : b.time != null ? 1 : b.d - a.d);
  list.forEach((x, i) => {
    const p = r.players.get(x.id); if (!p || !p.uid) return;
    const s = rec(p.uid, p.name); s.races++;
    if (x.time != null) {
      s.finishes++;
      if (!s.best[r.track] || x.time < s.best[r.track]) s.best[r.track] = x.time;
      if (i === 0 && list.length > 1) s.wins++;
    }
  });
  dirty = true; flush();
  all(r, { t: 'res', list });
  r.players.forEach(p => p.ready = false);
  push(r);
  r.players.forEach(p => sendStats(p.ws));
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
  push(r); checkEnd(r);
}

wss.on('connection', ws => {
  ws.id = nid++; ws.alive = true;
  ws.on('pong', () => ws.alive = true);
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    const r = ws.room, nm = String(m.name || ws.nm || 'Racer').slice(0, 12);
    switch (m.t) {
      case 'hi': {
        const a = auth(m.initData);
        ws.uid = a ? a.uid : 'g' + String(m.gid || ws.id).replace(/\W/g, '').slice(0, 16);
        ws.nm = String(m.name || (a && a.name) || 'Racer').slice(0, 12);
        rec(ws.uid, ws.nm); dirty = true; sendStats(ws); break;
      }
      case 'top': send(ws, { t: 'top', top: top() }); break;
      case 'solo':
        if (ws.uid && TRACKS.includes(m.track) && +m.time > 5000) {
          const s = rec(ws.uid); s.races++; s.finishes++;
          if (!s.best[m.track] || m.time < s.best[m.track]) s.best[m.track] = Math.round(m.time);
          dirty = true; flush(); sendStats(ws);
        } break;
      case 'create': case 'join': {
        if (!ws.uid) { ws.uid = 'g' + ws.id; ws.nm = nm; }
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
        R.players.set(ws.id, { id: ws.id, uid: ws.uid, ws, name: nm, ready: false, fin: null, d: 0 });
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
          if (r.state === 'race') r.players.get(ws.id).d = +m.d || 0;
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
srv.listen(PORT, () => { console.log('BAYKO RACING: порт ' + PORT); setup(); });
