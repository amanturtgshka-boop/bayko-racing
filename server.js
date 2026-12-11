// BAYKO RACING — сервер: клиент, WebSocket (/ws), комнаты, статистика, Telegram webhook.
const http = require('http'), fs = require('fs'), os = require('os'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = process.env.PORT || 3000;
const BOT = process.env.BOT_TOKEN || '';                       // токен ТОЛЬКО из переменной окружения
const PUBLIC_URL = (process.env.PUBLIC_URL || 'https://bayko-racing.enzonic.dev').replace(/\/$/, '');
const SECRET = process.env.WEBHOOK_SECRET || 'bayko-' + crypto.createHash('sha256').update('wh' + BOT).digest('hex').slice(0, 24);
// Файл статистики: DATA_DIR (если задан и доступен), иначе временная папка ОС. На read-only хостингах (/var/task) запись в папку приложения запрещена.
const DB_PATHS = [...new Set([process.env.DATA_DIR && path.join(process.env.DATA_DIR, 'stats.json'), path.join(os.tmpdir(), 'stats.json')].filter(Boolean))];
let diskOff = false, lastLog = 0, pi = 0;
const logOnce = msg => { const n = Date.now(); if (n - lastLog > 60000) { lastLog = n; console.error(msg); } };   // не чаще раза в минуту
const TRACKS = ['city', 'park', 'neon'];
const ADMIN_PIN = String(process.env.ADMIN_PIN || '7777');     // PIN админ-панели (проверяется на сервере)

// ---------- статистика (файл, атомарная запись) ----------
let db = {}, dirty = false;
for (let i = 0; i < DB_PATHS.length; i++) { try { db = JSON.parse(fs.readFileSync(DB_PATHS[i], 'utf8')); pi = i; break; } catch (e) {} }
function flush() {
  if (!dirty || diskOff) return; dirty = false;
  while (pi < DB_PATHS.length) {
    const f = DB_PATHS[pi];
    try { fs.writeFileSync(f + '.tmp', JSON.stringify(db)); fs.renameSync(f + '.tmp', f); return; }
    catch (e) { logOnce('Статистика: запись в ' + f + ' недоступна (' + (e.code || e.message) + '), пробую следующий путь'); pi++; }
  }
  diskOff = true;                                                  // запись на диск отключена: комнаты, WebSocket, админка и звёзды работают, данные живут в памяти
  logOnce('Статистика: диск недоступен, данные хранятся только в памяти до перезапуска');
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
const wss = new WebSocketServer({ server: srv, path: '/ws', maxPayload: 65536 });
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

// ---------- звёзды от админа: очередь начислений на сервере ----------
const online = uid => [...wss.clients].filter(w => w.readyState === 1 && w.uid === uid);
function deliver(ws) {
  const r = ws.uid && db[ws.uid];
  if (!r || !Array.isArray(r.inbox) || !r.inbox.length) return;
  send(ws, { t: 'grants', list: r.inbox.map(g => ({ id: g.id, n: g.n })) });
}
function pinOK(ws, pin) {
  const now = Date.now();
  if (ws.pinBlock && now < ws.pinBlock) return false;
  if (String(pin) === ADMIN_PIN) { ws.pinFail = 0; return true; }
  ws.pinFail = (ws.pinFail | 0) + 1;
  if (ws.pinFail >= 5) { ws.pinBlock = now + 60000; ws.pinFail = 0; }
  return false;
}
function resolveTarget(t) {
  t = String(t || '').trim().slice(0, 40); if (!t) return null;
  if (db[t]) return { id: t, name: db[t].name };
  const low = t.toLowerCase(), c = Object.entries(db).filter(([, r]) => String(r.name).toLowerCase() === low);
  if (c.length) { const on = c.find(([id]) => online(id).length); const [id, r] = on || c[0]; return { id, name: r.name }; }
  if (/^tg\d{1,15}$/i.test(t)) return { id: 'tg' + t.slice(2), name: null };      // ID, который сервер ещё не видел
  if (/^g[a-z0-9]{1,16}$/.test(t)) return { id: t, name: null };
  if (/^\d{3,15}$/.test(t)) return { id: 'tg' + t, name: null };
  return null;
}
function adminPlayers() {
  const rows = new Map();
  wss.clients.forEach(w => { if (w.readyState === 1 && w.uid) rows.set(w.uid, { id: w.uid, name: w.nm || (db[w.uid] && db[w.uid].name) || 'Racer', online: true, room: w.room ? w.room.code : null }); });
  Object.entries(db).forEach(([id, r]) => { if (!rows.has(id) && (r.races > 0 || (r.inbox && r.inbox.length))) rows.set(id, { id, name: r.name, online: false, room: null }); });
  return [...rows.values()].map(x => Object.assign(x, {
    stars: db[x.id] ? db[x.id].stars | 0 : 0,
    queued: db[x.id] && db[x.id].inbox ? db[x.id].inbox.reduce((a, g) => a + g.n, 0) : 0
  })).sort((a, b) => (b.online - a.online) || (b.queued - a.queued)).slice(0, 80);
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
        const rr = rec(ws.uid, ws.nm);
        if (Number.isFinite(+m.stars)) rr.stars = Math.max(0, Math.min(1e9, Math.floor(+m.stars)));
        dirty = true; sendStats(ws); deliver(ws); break;
      }
      case 'top': send(ws, { t: 'top', top: top() }); break;
      case 'bal':                                                    // снимок баланса Stars (со слов клиента) для учёта на сервере
        if (ws.uid) { const v = Math.floor(+m.stars); if (Number.isFinite(v)) { rec(ws.uid).stars = Math.max(0, Math.min(1e9, v)); dirty = true; } }
        break;
      case 'gack':                                                   // клиент подтвердил получение начислений: убираем из очереди
        if (ws.uid && db[ws.uid] && Array.isArray(m.ids)) {
          const r0 = db[ws.uid], ids = new Set(m.ids.slice(0, 50).map(String)); let sum = 0;
          r0.inbox = (r0.inbox || []).filter(g => { if (ids.has(g.id)) { sum += g.n; return false; } return true; });
          if (sum) { r0.granted = (r0.granted | 0) + sum; dirty = true; flush(); }
        } break;
      case 'ap':                                                     // админ: список игроков
        if (!pinOK(ws, m.pin)) return send(ws, { t: 'admin_res', ok: false, msg: 'Неверный PIN' });
        send(ws, { t: 'admin_players', list: adminPlayers() }); break;
      case 'ag': {                                                   // админ: начислить звёзды игроку
        if (!pinOK(ws, m.pin)) return send(ws, { t: 'admin_res', ok: false, msg: 'Неверный PIN (или слишком много попыток)' });
        const n = Math.floor(+m.amount);
        if (!Number.isFinite(n) || n < 1 || n > 100000) return send(ws, { t: 'admin_res', ok: false, msg: 'Сумма: целое число от 1 до 100000' });
        const tg = resolveTarget(m.target);
        if (!tg) return send(ws, { t: 'admin_res', ok: false, msg: 'Игрок не найден. Введите точный ник или ID вида tg123456.' });
        const r1 = rec(tg.id, tg.name || undefined);
        r1.inbox = Array.isArray(r1.inbox) ? r1.inbox : [];
        r1.inbox.push({ id: crypto.randomBytes(6).toString('hex'), n, ts: Date.now() });
        if (r1.inbox.length > 200) r1.inbox.shift();
        dirty = true; flush();
        const conns = online(tg.id); conns.forEach(deliver);
        send(ws, { t: 'admin_res', ok: true, status: conns.length ? 'sent' : 'queued', id: tg.id, name: r1.name, amount: n,
          msg: conns.length ? 'Зачислено сразу: игрок онлайн' : 'В очереди: применится, когда игрок зайдёт в игру' });
        send(ws, { t: 'admin_players', list: adminPlayers() });
        break;
      }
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
        
