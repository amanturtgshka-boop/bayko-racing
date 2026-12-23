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
const TRACKS = ['city', 'park', 'neon', 'canyon', 'coast', 'night_highway'];
const RATE = 30;                                                 // 1 Telegram Star = 30 игровых звёзд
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
    return { uid: 'tg' + u.id, name: u.first_name, un: String(u.username || '').toLowerCase() };
  } catch (e) { return null; }
}

// ---------- Telegram Bot API ----------
const api = (m, b) => fetch('https://api.telegram.org/bot' + BOT + '/' + m, {
  method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(b)
}).then(r => r.json()).catch(e => ({ ok: false, description: e.message }));
// Оплата Telegram Stars: pre_checkout_query -> successful_payment. Зачисление идемпотентно (по telegram_payment_charge_id).
function creditPayment(sp) {
  let pl; try { pl = JSON.parse(sp.invoice_payload); } catch (e) { return; }
  if (!pl || sp.currency !== 'XTR' || !db[pl.u]) return;
  const r = db[pl.u], cid = String(sp.telegram_payment_charge_id || ''), n = Math.floor(+sp.total_amount);
  if (!cid || !Number.isFinite(n) || n < 1) return;
  r.charges = r.charges || {};
  if (r.charges[cid]) return;                                     // повторная доставка webhook: не начисляем второй раз
  r.charges[cid] = Date.now();
  const keys = Object.keys(r.charges); if (keys.length > 200) delete r.charges[keys[0]];
  const gs = n * RATE; r.pay = Array.isArray(r.pay) ? r.pay : [];
  let p = r.pay.find(x => x.id === pl.id);
  if (!p) { p = { id: pl.id || cid, ts: Date.now(), xtr: n, gs }; r.pay.push(p); }
  p.st = 'paid'; p.xtr = n; p.gs = gs; r.pay = r.pay.slice(-40);
  pushGrant(pl.u, { id: 'pay' + crypto.createHash('sha1').update(cid).digest('hex').slice(0, 12), n: gs });
  online(pl.u).forEach(sendStats);
}
function onUpdate(u) {
  if (u.pre_checkout_query) {
    const q = u.pre_checkout_query; let ok = false;
    try { const pl = JSON.parse(q.invoice_payload); ok = q.currency === 'XTR' && q.total_amount >= 10 && !!db[pl.u] && !db[pl.u].banned; } catch (e) {}
    api('answerPreCheckoutQuery', ok ? { pre_checkout_query_id: q.id, ok: true } : { pre_checkout_query_id: q.id, ok: false, error_message: 'Платёж недоступен' });
    return;
  }
  const m = u.message; if (!m) return;
  if (m.successful_payment) { creditPayment(m.successful_payment); return; }
  if (m.text && /^\/start/.test(m.text)) {
    api('sendMessage', {
      chat_id: m.chat.id,
      text: '🏁 BAYKO RACING — гонки на картах с друзьями. Нажмите «Играть», создайте комнату и отправьте код друзьям.',
      reply_markup: { inline_keyboard: [[{ text: '🏎 Играть', web_app: { url: PUBLIC_URL } }]] }
    });
  }
}
async function setup() {
  if (!BOT) return console.log('BOT_TOKEN не задан: webhook не настроен, игра работает без бота.');
  console.log('setWebhook:', JSON.stringify(await api('setWebhook', { url: PUBLIC_URL + '/webhook', secret_token: SECRET, allowed_updates: ['message', 'pre_checkout_query'] })));
  console.log('menuButton:', JSON.stringify(await api('setChatMenuButton', { menu_button: { type: 'web_app', text: 'Играть', web_app: { url: PUBLIC_URL } } })));
  await api('setMyCommands', { commands: [{ command: 'start', description: 'Запустить игру' }] });
}

// ---------- HTTP ----------
const STATIC = {
  '/bugatti-noir.glb': { type: 'model/gltf-binary' },
  '/pagani_zonda_r_2000.glb': { type: 'model/gltf-binary' },
  '/nissan_gt-r_lm_nismo.glb': { type: 'model/gltf-binary' },
  '/lada_priora_vaz_sedan.glb': { type: 'model/gltf-binary' },
  '/toyota_mark_ii_jzx100.glb': { type: 'model/gltf-binary' },
  '/porsche_911_gt3.glb': { type: 'model/gltf-binary' },
  '/nissan_silvia_s15_lbwk_super_silhouette.glb': { type: 'model/gltf-binary' },
  '/cover-sprint.png': { type: 'image/png' },
  '/cover-drag.png': { type: 'image/png' },
  '/cover-drift.png': { type: 'image/png' },
  '/cover-elim.png': { type: 'image/png' },
  '/cover-island.png': { type: 'image/png' }
};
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
  const su = q.url.split('?')[0];
  if (STATIC[su]) {                                                // статические файлы (3D-модель BK-NOIR)
    try {
      const fp = path.join(__dirname, 'public', su.slice(1)), st = fs.statSync(fp);
      r.writeHead(200, { 'Content-Type': STATIC[su].type, 'Content-Length': st.size, 'Cache-Control': 'public, max-age=86400' });
      return fs.createReadStream(fp).on('error', () => r.destroy()).pipe(r);
    } catch (e) { r.writeHead(404); return r.end('not found'); }
  }
  r.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
  r.end(fs.readFileSync(path.join(__dirname, 'public', 'index.html')));
});

// ---------- комнаты ----------
const wss = new WebSocketServer({ server: srv, path: '/ws', maxPayload: 65536 });
const rooms = new Map();
let nid = 1;
const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const all = (r, m, except) => r.players.forEach(p => p.ws !== except && send(p.ws, m));
const stripS = (r, id) => { const o = { ...r, id }; delete o.inbox; delete o.charges; return o; };
const sendStats = ws => ws.uid && send(ws, { t: 'stats', s: stripS(rec(ws.uid), ws.uid), top: top() });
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
  const hostP = r.players.get(r.host), dragRoom = !!hostP && String(hostP.name).split('\u2063')[1] === '1';   // режим комнаты закодирован в имени хоста
  list.forEach((x, i) => {
    const p = r.players.get(x.id); if (!p || !p.uid) return;
    const s = rec(p.uid, p.name); s.races++;
    if (x.time != null) {
      s.finishes++;
      if (dragRoom) updDrag(s, x.time, p.fv); else if (!s.best[r.track] || x.time < s.best[r.track]) s.best[r.track] = x.time;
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
  send(ws, { t: 'grants', list: r.inbox.map(g => ({ id: g.id, n: g.n | 0, op: g.op, car: g.car })) });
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
  Object.entries(db).forEach(([id, r]) => { if (!rows.has(id) && (r.races > 0 || (r.inbox && r.inbox.length) || r.banned)) rows.set(id, { id, name: r.name, online: false, room: null }); });
  return [...rows.values()].map(x => {
    const r = db[x.id] || {};
    return Object.assign(x, { stars: r.stars | 0, queued: (r.inbox || []).reduce((a, g) => a + (g.n | 0), 0), cars: Array.isArray(r.cars) && r.cars.length ? r.cars : [0], banned: !!r.banned });
  }).sort((a, b) => (b.online - a.online) || (b.queued - a.queued)).slice(0, 80);
}
function pushGrant(uid, g) {                                       // положить начисление/операцию в очередь игрока и сразу доставить, если он онлайн
  const r = rec(uid); r.inbox = Array.isArray(r.inbox) ? r.inbox : [];
  r.inbox.push(Object.assign({ id: crypto.randomBytes(6).toString('hex'), ts: Date.now() }, g));
  if (r.inbox.length > 200) r.inbox.shift();
  dirty = true; flush();
  const c = online(uid); c.forEach(deliver); return c.length;
}
function adminTarget(ws, m) {
  if (!pinOK(ws, m.pin)) { send(ws, { t: 'admin_res', ok: false, msg: 'Неверный PIN (или слишком много попыток)' }); return null; }
  const tg = resolveTarget(m.target);
  if (!tg) { send(ws, { t: 'admin_res', ok: false, msg: 'Игрок не найден. Введите точный ник или ID вида tg123456.' }); return null; }
  return tg;
}
function adminDone(ws, tg, extra) {
  send(ws, Object.assign({ t: 'admin_res', ok: true, id: tg.id, name: rec(tg.id).name }, extra));
  send(ws, { t: 'admin_players', list: adminPlayers() });
}

// ---------- промокоды (хранятся на сервере: активировать их должны другие игроки) ----------
// ВАЖНО: баланс Stars у игрока пока клиентский, сервер проверяет заявленный баланс (m.bal). Для защиты от накрутки нужен серверный кошелёк.
const PM_MAX_USER = 10;
const promos = () => db._promos || (db._promos = {});
function pmExpire(c) {                                             // по окончании срока неиспользованный остаток возвращается владельцу
  const p = promos()[c];
  if (p && !p.refunded && Date.now() > p.exp) { p.refunded = 1; const left = (p.limit - p.uses) * p.reward; if (left > 0) pushGrant(p.owner, { id: 'pmx' + c, n: left }); dirty = true; }
}
const pmView = p => ({ code: p.code, reward: p.reward, limit: p.limit, uses: p.uses, exp: p.exp, created: p.created, refunded: !!p.refunded, acts: (p.acts || []).slice(-50).map(a => ({ n: cleanName(a.n), t: a.t })) });
function sendPm(ws) {
  if (!ws.uid) return;
  Object.keys(promos()).forEach(pmExpire);
  send(ws, { t: 'pm', mine: Object.values(promos()).filter(p => p.owner === ws.uid).map(pmView), hist: (rec(ws.uid).pmh || []).slice(-30) });
}
// ---------- рекорд «Драг 402 м»: обновляется только при улучшении ----------
function updDrag(s, t, v) {
  if (!(t >= 5000)) return;
  s.drag = s.drag || { t: 0, v: 0 };
  if (!s.drag.t || t < s.drag.t) s.drag.t = Math.round(t);
  if (Number.isFinite(v) && v > (s.drag.v | 0)) s.drag.v = Math.round(Math.min(400, v));
  dirty = true;
}
// ---------- друзья ----------
const cleanName = n => String(n || 'Racer').split('\u2063')[0];
const fa = r => { r.fr = r.fr || []; r.req = r.req || []; r.out = r.out || []; return r; };
function presence(uid) { const c = online(uid); if (!c.length) return 'off'; const w = c[0]; if (w.isl) return 'isl'; if (w.room) return (w.room.state === 'race' || w.room.state === 'count') ? 'race' : 'lobby'; return 'menu'; }
const finfo = uid => { const r = db[uid] || {}; return { id: uid, name: cleanName(r.name), un: r.un || '', st: presence(uid) }; };
function relation(a, b) { if (a === b) return 'self'; const r = fa(rec(a)); if (r.fr.includes(b)) return 'friend'; if (r.out.includes(b)) return 'sent'; if (r.req.includes(b)) return 'incoming'; return 'none'; }
function sendFr(ws) { if (!ws.uid) return; const r = fa(rec(ws.uid)); send(ws, { t: 'fr', friends: r.fr.filter(i => db[i]).map(finfo), incoming: r.req.filter(i => db[i]).map(finfo), outgoing: r.out.filter(i => db[i]).map(finfo) }); }
const rmv = (arr, x) => arr.filter(i => i !== x);
const frSync = (a, b) => { online(a).forEach(sendFr); online(b).forEach(sendFr); };

// ---------- Тусовочный остров: один сервер, до 10 игроков, без кодов ----------
const ISL_MAX = 10, isl = new Map();
const islCount = () => [...isl.values()].filter(w => w.readyState === 1).length;
const appr = a => { a = a || {}; const i = (v, lo, hi) => Math.max(lo, Math.min(hi, Math.floor(+v) || 0)), u = Array.isArray(a.up) ? a.up : [];
  return { car: i(a.car, 0, 11), col: i(a.col, 0, 5), tint: i(a.tint, 0, 4), liv: i(a.liv, 0, 4), raw: i(a.raw, 0, 1), up: [i(u[0], 0, 2), i(u[1], 0, 2), i(u[2], 0, 3)] }; };
function islPushCount() { const n = islCount(); wss.clients.forEach(w => { if (w.readyState === 1 && w.islWatch) send(w, { t: 'isl_n', n }); }); }
function islLeave(ws) {
  if (!ws.isl) return; ws.isl = false; isl.delete(ws.id);
  isl.forEach(w => send(w, { t: 'isl_gone', id: ws.id })); islPushCount();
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
        if (a) rr.un = a.un || '';                                   // @username только из проверенных данных Telegram
        if (m.a) rr.app = appr(m.a);
        if (Number.isFinite(+m.stars)) rr.stars = Math.max(0, Math.min(1e9, Math.floor(+m.stars)));
        if (Array.isArray(m.cars)) rr.cars = m.cars.filter(x => Number.isInteger(x) && x >= 0 && x < 12).slice(0, 12);
        dirty = true; sendStats(ws); deliver(ws);
        if (rr.banned) send(ws, { t: 'banned', reason: rr.banReason || '' });
        break;
      }
      case 'pm_list': sendPm(ws); break;
      case 'pm_create': {
        const say = (ok, msg, x) => send(ws, Object.assign({ t: 'pm_res', kind: 'create', ok, msg }, x || {}));
        if (!ws.uid) return say(false, 'Нет подключения к профилю');
        const r = rec(ws.uid); if (r.banned) return say(false, 'Аккаунт заблокирован');
        const reward = Math.floor(+m.reward), limit = Math.floor(+m.limit), hours = Math.floor(+m.hours), cost = reward * limit, bal = Math.floor(+m.bal);
        if (!(reward >= 1 && reward <= 100000)) return say(false, 'Награда: от 1 до 100000 ⭐');
        if (!(limit >= 1 && limit <= 1000)) return say(false, 'Лимит активаций: от 1 до 1000');
        if (!(hours >= 1 && hours <= 720)) return say(false, 'Срок: от 1 до 720 часов');
        if (!(bal >= cost)) return say(false, 'Недостаточно Stars: нужно ' + cost);
        if (Object.values(promos()).filter(p => p.owner === ws.uid && !p.refunded && Date.now() <= p.exp).length >= PM_MAX_USER) return say(false, 'Не более ' + PM_MAX_USER + ' активных промокодов');
        let code = String(m.code || '').toUpperCase().trim();
        if (code) { if (!/^[A-Z0-9_-]{4,16}$/.test(code)) return say(false, 'Код: 4–16 символов A–Z, 0–9, _ или -'); if (promos()[code]) return say(false, 'Такой код уже существует'); }
        else { do code = Array.from({ length: 8 }, () => 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'[Math.random() * 32 | 0]).join(''); while (promos()[code]); }
        promos()[code] = { code, owner: ws.uid, reward, limit, uses: 0, exp: Date.now() + hours * 3600000, created: Date.now(), acts: [] };
        r.stars = Math.max(0, bal - cost); dirty = true; flush();
        say(true, 'Промокод ' + code + ' создан', { code, cost }); sendPm(ws); break;
      }
      case 'pm_act': {
        const say = (ok, msg, x) => send(ws, Object.assign({ t: 'pm_res', kind: 'act', ok, msg }, x || {}));
        if (!ws.uid) return say(false, 'Нет подключения к профилю');
        const r = rec(ws.uid); if (r.banned) return say(false, 'Аккаунт заблокирован');
        const now = Date.now(); ws.pmT = (ws.pmT || []).filter(t => now - t < 60000);
        if (ws.pmT.length >= 6) return say(false, 'Слишком много попыток, подождите минуту'); ws.pmT.push(now);
        const code = String(m.code || '').toUpperCase().trim(), p = promos()[code];
        if (!p) return say(false, 'Промокод не найден'); pmExpire(code);
        if (now > p.exp) return say(false, 'Срок действия промокода истёк');
        if (p.uses >= p.limit) return say(false, 'Лимит активаций исчерпан');
        if (p.owner === ws.uid) return say(false, 'Нельзя активировать собственный промокод');
        if ((p.acts || []).some(a => a.u === ws.uid)) return say(false, 'Вы уже активировали этот промокод');
        p.acts.push({ u: ws.uid, n: ws.nm || r.name, t: now }); p.uses++;
        r.pmh = (r.pmh || []).concat([{ code, reward: p.reward, t: now }]).slice(-50); dirty = true;
        pushGrant(ws.uid, { id: 'pm' + code + '_' + String(ws.uid).slice(0, 12), n: p.reward });       // идемпотентное начисление: повтор по тому же id не засчитывается
        online(p.owner).forEach(w => send(w, { t: 'pm_ev', code, who: cleanName(ws.nm || r.name) }));
        say(true, 'Промокод активирован: +' + p.reward + ' ⭐', { reward: p.reward }); sendPm(ws); break;
      }
      case 'pm_del': {
        const say = (ok, msg) => send(ws, { t: 'pm_res', kind: 'del', ok, msg });
        const code = String(m.code || '').toUpperCase().trim(), p = promos()[code];
        if (!ws.uid || !p || p.owner !== ws.uid) return say(false, 'Промокод не найден');
        const left = p.refunded ? 0 : (p.limit - p.uses) * p.reward; delete promos()[code];
        if (left > 0) pushGrant(ws.uid, { id: 'pmd' + code + Date.now().toString(36), n: left });
        dirty = true; flush(); say(true, 'Промокод удалён' + (left ? '. Возвращено ' + left + ' ⭐' : '')); sendPm(ws); break;
      }
      case 'fr_list': sendFr(ws); break;
      case 'fr_add': {                                               // заявка в друзья по @username (с @ или без) или по ID
        const say = (ok, msg) => send(ws, { t: 'fr_res', ok, msg });
        if (!ws.uid) return say(false, 'Нет подключения к профилю');
        const me = fa(rec(ws.uid)), q = String(m.id || m.q || '').trim().slice(0, 40); let tid = null;
        if (!q) return say(false, 'Введите @username друга');
        if (db[q] && q[0] !== '_') tid = q;
        else {
          const un = q.replace(/^@/, '').toLowerCase();
          if (!/^[a-z0-9_]{3,32}$/.test(un)) return say(false, 'Некорректный @username (3–32 символа: буквы, цифры, _)');
          tid = Object.keys(db).find(id => db[id].un === un) || null;
          if (!tid) return say(false, 'Игрок @' + un + ' не найден. Он должен хотя бы раз открыть игру через Telegram.');
        }
        if (tid === ws.uid) return say(false, 'Это вы');
        const t = fa(rec(tid));
        if (me.fr.includes(tid)) return say(false, 'Вы уже друзья');
        if (me.out.includes(tid)) return say(false, 'Заявка уже отправлена');
        if (me.req.includes(tid)) { me.req = rmv(me.req, tid); t.out = rmv(t.out, ws.uid); me.fr.push(tid); t.fr.push(ws.uid); dirty = true; frSync(ws.uid, tid); return say(true, 'Вы теперь друзья: ' + cleanName(t.name)); }
        me.out.push(tid); t.req.push(ws.uid); dirty = true;
        online(tid).forEach(w => send(w, { t: 'fr_ev', k: 'req', from: finfo(ws.uid) }));
        frSync(ws.uid, tid); say(true, 'Заявка отправлена: ' + cleanName(t.name)); break;
      }
      case 'fr_acc': case 'fr_dec': case 'fr_del': case 'fr_cancel': {
        if (!ws.uid) break;
        const id = String(m.id || ''); if (!db[id]) break;
        const me = fa(rec(ws.uid)), t = fa(rec(id));
        if (m.t === 'fr_acc' && me.req.includes(id)) {
          me.req = rmv(me.req, id); t.out = rmv(t.out, ws.uid);
          if (!me.fr.includes(id)) me.fr.push(id); if (!t.fr.includes(ws.uid)) t.fr.push(ws.uid);
          online(id).forEach(w => send(w, { t: 'fr_ev', k: 'acc', from: finfo(ws.uid) }));
        } else if (m.t === 'fr_dec') { me.req = rmv(me.req, id); t.out = rmv(t.out, ws.uid); }
        else if (m.t === 'fr_cancel') { me.out = rmv(me.out, id); t.req = rmv(t.req, ws.uid); }
        else if (m.t === 'fr_del') { me.fr = rmv(me.fr, id); t.fr = rmv(t.fr, ws.uid); }
        dirty = true; frSync(ws.uid, id); break;
      }
      case 'fr_inv': {                                               // приглашение друга в созданную комнату
        const say = (ok, msg) => send(ws, { t: 'fr_res', ok, msg }), id = String(m.id || '');
        if (!ws.uid || !ws.room || ws.room.state !== 'lobby') return say(false, 'Сначала создайте комнату и откройте лобби');
        if (!fa(rec(ws.uid)).fr.includes(id)) return say(false, 'Этот игрок не в друзьях');
        const c = online(id); if (!c.length) return say(false, 'Друг не в сети');
        if (presence(id) === 'race') return say(false, 'Друг сейчас в гонке');
        c.forEach(w => send(w, { t: 'fr_inv', from: finfo(ws.uid), code: ws.room.code }));
        say(true, 'Приглашение отправлено'); break;
      }
      case 'pc': {                                                   // мини-карточка игрока
        const id = String(m.id || ''), r = db[id];
        if (!r || id[0] === '_') return send(ws, { t: 'pc', ok: false, msg: 'Игрок не найден' });
        send(ws, { t: 'pc', ok: true, id, name: cleanName(r.name), un: r.un || '', wins: r.wins | 0, races: r.races | 0, finishes: r.finishes | 0, drag: r.drag || null, app: r.app || null, st: presence(id), rel: ws.uid ? relation(ws.uid, id) : 'none' });
        break;
      }
      case 'trp': case 'trx':                                        // ловушки: ретрансляция соперникам по комнате
        if (r && r.state === 'race') all(r, { t: m.t, id: ws.id, k: String(m.k || '').slice(0, 8), d: +m.d || 0, x: Math.max(-2, Math.min(2, +m.x || 0)) }, ws);
        break;
      case 'isl_q': ws.islWatch = true; send(ws, { t: 'isl_n', n: islCount() }); break;
      case 'isl_join': {
        if (!ws.uid) { ws.uid = 'g' + ws.id; ws.nm = nm; }
        if (db[ws.uid] && db[ws.uid].banned) return send(ws, { t: 'banned', reason: db[ws.uid].banReason || '' });
        if (!ws.isl && islCount() >= ISL_MAX) return send(ws, { t: 'err', m: 'Сервер острова заполнен (10 / 10). Попробуйте позже.' });
        if (ws.room) leave(ws);
        ws.ia = appr(m.a); ws.isl = true; ws.islWatch = true; isl.set(ws.id, ws);
        const others = [...isl.values()].filter(w => w !== ws && w.readyState === 1).map(w => ({ id: w.id, name: w.nm || 'Racer', a: w.ia }));
        send(ws, { t: 'isl_ok', id: ws.id, players: others });
        isl.forEach(w => { if (w !== ws) send(w, { t: 'isl_new', id: ws.id, name: ws.nm || 'Racer', a: ws.ia }); });
        islPushCount(); break;
      }
      case 'isl_leave': islLeave(ws); break;
      case 'isa': if (ws.isl) { ws.ia = appr(m.a); isl.forEach(w => { if (w !== ws) send(w, { t: 'isl_new', id: ws.id, name: ws.nm || 'Racer', a: ws.ia }); }); } break;
      case 'isp':
        if (ws.isl) {
          const now = Date.now(); if (ws.lastIsp && now - ws.lastIsp < 40) break; ws.lastIsp = now;
          const f = v => Math.max(-2000, Math.min(2000, +v || 0));
          const o = { t: 'isp', id: ws.id, x: f(m.x), z: f(m.z), h: f(m.h), v: f(m.v), y: Math.max(0, Math.min(60, +m.y || 0)) };
          isl.forEach(w => { if (w !== ws) send(w, o); });
        } break;
      case 'top': send(ws, { t: 'top', top: top() }); break;
      case 'bal':                                                    // снимок баланса Stars (со слов клиента) для учёта на сервере
        if (ws.uid) {
          const v = Math.floor(+m.stars), rr = rec(ws.uid);
          if (Number.isFinite(v)) rr.stars = Math.max(0, Math.min(1e9, v));
          if (Array.isArray(m.cars)) rr.cars = m.cars.filter(x => Number.isInteger(x) && x >= 0 && x < 12).slice(0, 12);
          if (m.a) rr.app = appr(m.a);
          dirty = true;
        }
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
      case 'ag': {                                                   // админ: начислить (+) или списать (−) звёзды
        const tg = adminTarget(ws, m); if (!tg) break;
        const n = Math.floor(+m.amount);
        if (!Number.isFinite(n) || n === 0 || Math.abs(n) > 100000) { send(ws, { t: 'admin_res', ok: false, msg: 'Сумма: целое число от 1 до 100000' }); break; }
        const live = pushGrant(tg.id, { n });
        adminDone(ws, tg, { status: live ? 'sent' : 'queued', amount: n,
          msg: live ? (n > 0 ? 'Зачислено сразу: игрок онлайн' : 'Списано сразу: игрок онлайн') : 'В очереди: применится, когда игрок зайдёт в игру' });
        break;
      }
      case 'acar': {                                                 // админ: выдать / забрать машину
        const tg = adminTarget(ws, m); if (!tg) break;
        const car = Math.floor(+m.car), give = m.op === 'give';
        if (!Number.isInteger(car) || car < 0 || car > 11) { send(ws, { t: 'admin_res', ok: false, msg: 'Неверная машина' }); break; }
        const live = pushGrant(tg.id, { n: 0, op: give ? 'car+' : 'car-', car }), r2 = rec(tg.id);
        r2.cars = Array.isArray(r2.cars) && r2.cars.length ? r2.cars.slice() : [0];
        if (give) { if (!r2.cars.includes(car)) r2.cars.push(car); } else { r2.cars = r2.cars.filter(c => c !== car); if (!r2.cars.length) r2.cars = [0]; }   // всегда остаётся базовая машина
        dirty = true;
        adminDone(ws, tg, { status: live ? 'sent' : 'queued', msg: (give ? 'Машина выдана' : 'Машина забрана') + (live ? ': игрок онлайн' : ': в очереди до входа игрока') });
        break;
      }
      case 'aban': {                                                 // админ: бан / разбан
        const tg = adminTarget(ws, m); if (!tg) break;
        const r3 = rec(tg.id), ban = !!m.ban;
        r3.banned = ban ? 1 : 0; r3.banReason = ban ? String(m.reason || '').slice(0, 60) : ''; dirty = true; flush();
        online(tg.id).forEach(w => { if (ban) { send(w, { t: 'banned', reason: r3.banReason }); leave(w); } else send(w, { t: 'unbanned' }); sendStats(w); });
        adminDone(ws, tg, { status: 'sent', msg: ban ? 'Игрок забанен' : 'Игрок разбанен' });
        break;
      }
      case 'inv': {                                                  // счёт на оплату Telegram Stars
        if (!ws.uid) break;
        const r4 = rec(ws.uid);
        if (r4.banned) return send(ws, { t: 'invoice', ok: false, msg: 'Аккаунт заблокирован' });
        if (!BOT) return send(ws, { t: 'invoice', ok: false, msg: 'Оплата пока не настроена: на сервере не задан BOT_TOKEN' });
        const n = Math.floor(+m.stars);
        if (!Number.isFinite(n) || n < 10 || n > 10000) return send(ws, { t: 'invoice', ok: false, msg: 'Количество: от 10 до 10000 Telegram Stars' });
        if (ws.lastInv && Date.now() - ws.lastInv < 3000) return send(ws, { t: 'invoice', ok: false, msg: 'Подождите пару секунд' });
        ws.lastInv = Date.now();
        const id = crypto.randomBytes(5).toString('hex');
        api('createInvoiceLink', { title: 'Игровые звёзды', description: n + ' Telegram Stars = ' + n * RATE + ' игровых звёзд BAYKO RACING',
          payload: JSON.stringify({ u: ws.uid, id, n }), currency: 'XTR', prices: [{ label: 'Игровые звёзды', amount: n }] }).then(res => {
          if (res && res.ok && res.result) {
            r4.pay = (Array.isArray(r4.pay) ? r4.pay : []).concat([{ id, ts: Date.now(), xtr: n, gs: n * RATE, st: 'pending' }]).slice(-40);
            dirty = true; flush(); send(ws, { t: 'invoice', ok: true, link: res.result, id }); sendStats(ws);
          } else send(ws, { t: 'invoice', ok: false, msg: 'Не удалось создать счёт: ' + ((res && res.description) || 'ошибка Telegram') });
        });
        break;
      }
      case 'invx':
        if (ws.uid && db[ws.uid] && Array.isArray(db[ws.uid].pay)) {
          const p = db[ws.uid].pay.find(x => x.id === String(m.id));
          if (p && p.st === 'pending') { p.st = m.st === 'failed' ? 'failed' : 'cancelled'; dirty = true; sendStats(ws); }
        } break;
      case 'solo':
        if (ws.uid && TRACKS.includes(m.track) && +m.time > 5000) {
          const s = rec(ws.uid); s.races++; s.finishes++;
          if (m.mode === 'drag') updDrag(s, +m.time, +m.sp); else if (!s.best[m.track] || m.time < s.best[m.track]) s.best[m.track] = Math.round(m.time);
          dirty = true; flush(); sendStats(ws);
        } break;
      case 'create': case 'join': {
        if (!ws.uid) { ws.uid = 'g' + ws.id; ws.nm = nm; }
        if (db[ws.uid] && db[ws.uid].banned) return send(ws, { t: 'banned', reason: db[ws.uid].banReason || '' });   // забаненным вход в комнаты закрыт
        if (ws.isl) islLeave(ws);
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
          if (p.fin == null) { p.fin = Date.now() - r.t0; p.fv = Math.max(0, Math.min(400, +m.sp || 0)); all(r, { t: 'fin', id: ws.id }); checkEnd(r); }
        } break;
      case 'leave': leave(ws); break;
    }
  });
  ws.on('close', () => { leave(ws); islLeave(ws); });
});
setInterval(() => wss.clients.forEach(w => { if (!w.alive) return w.terminate(); w.alive = false; w.ping(); }), 20000);
srv.listen(PORT, () => { console.log('BAYKO RACING: порт ' + PORT); setup(); });
