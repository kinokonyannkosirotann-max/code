/****************************************************
 * CodeRoom - リアルタイムサーバー（Render用）
 *  - public/index.html を配信
 *  - https://○○.onrender.com/公開名 で公開サイトを表示
 *  - オンライン一覧 / チャット / 通話・画面共有の中継（WebSocket）
 *
 * Render の環境変数:
 *   GAS_URL    = GASのウェブアプリURL
 *   SERVER_KEY = GASの setup を実行したときにログに出たキー
 ****************************************************/
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const GAS_URL = process.env.GAS_URL || '';
const SERVER_KEY = process.env.SERVER_KEY || '';
const PUBLIC_DIR = path.join(__dirname, 'public');
const SITE_CACHE_MS = 30 * 1000;   // 公開サイトを30秒キャッシュ（GASの負担を減らす）
const RING_TIMEOUT_MS = 45 * 1000; // 45秒出なければ呼び出し終了

if (!GAS_URL || !SERVER_KEY) console.warn('⚠ 環境変数 GAS_URL と SERVER_KEY を設定してください');

/* ---------- GAS 呼び出し ---------- */
async function gas(action, data = {}) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), 30000);
  try {
    const res = await fetch(GAS_URL, {
      method: 'POST',
      headers: { 'Content-Type': 'text/plain;charset=utf-8' },
      body: JSON.stringify({ action, key: SERVER_KEY, ...data }),
      redirect: 'follow',
      signal: ctl.signal
    });
    const j = await res.json();
    if (!j.ok) throw new Error(j.error || 'GAS error');
    return j.data;
  } finally {
    clearTimeout(timer);
  }
}

/* ---------- HTTP ---------- */
const MIME = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg',
  '.gif': 'image/gif', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.webp': 'image/webp'
};
const siteCache = new Map();

function sendJSON(res, obj) {
  res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' });
  res.end(JSON.stringify(obj));
}
function serveFile(res, file) {
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file).toLowerCase()] || 'application/octet-stream' });
    res.end(buf);
  });
}

const server = http.createServer(async (req, res) => {
  let url, p;
  try { url = new URL(req.url, 'http://x'); p = decodeURIComponent(url.pathname); }
  catch (e) { res.writeHead(400); return res.end('Bad request'); }

  if (p === '/healthz') { res.writeHead(200); return res.end('ok'); }

  // 公開サイトのデータ（キャッシュ付き）
  const m = p.match(/^\/api\/site\/([a-z0-9_-]{3,30})$/);
  if (m) {
    const slug = m[1];
    const c = siteCache.get(slug);
    if (c && Date.now() - c.t < SITE_CACHE_MS && !url.searchParams.has('fresh')) return sendJSON(res, { ok: true, data: c.data });
    try {
      const data = await gas('getDeploy', { slug });
      siteCache.set(slug, { t: Date.now(), data });
      if (siteCache.size > 200) siteCache.delete(siteCache.keys().next().value);
      return sendJSON(res, { ok: true, data });
    } catch (e) {
      return sendJSON(res, { ok: false, error: e.message });
    }
  }

  // public フォルダの静的ファイル
  const file = path.join(PUBLIC_DIR, path.normalize(p));
  if (file.startsWith(PUBLIC_DIR) && path.extname(file) && fs.existsSync(file) && fs.statSync(file).isFile()) {
    return serveFile(res, file);
  }
  // / や /公開名 は index.html（index.html 側で公開サイトを表示する）
  serveFile(res, path.join(PUBLIC_DIR, 'index.html'));
});

/* ---------- WebSocket ---------- */
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 256 * 1024 });
const users = new Map(); // name -> session

function send(ws, obj) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); }
function emptyRel() { return { friends: new Set(), blocked: new Set(), blockedBy: new Set() }; }

async function loadRel(u) {
  try {
    const r = await gas('server_relations', { name: u.name });
    u.rel = { friends: new Set(r.friends), blocked: new Set(r.blocked), blockedBy: new Set(r.blockedBy) };
  } catch (e) { console.error('relations', e.message); }
}
function blockedBetween(a, b) {
  return a.rel.blocked.has(b.name) || a.rel.blockedBy.has(b.name);
}
function broadcastOnline() {
  const all = [...users.values()].map(u => ({ name: u.name, inCall: !!u.callWith, allowCalls: u.allowCalls }));
  for (const u of users.values()) {
    send(u.ws, { type: 'online', users: all.filter(x => !u.rel.blockedBy.has(x.name)) });
  }
}
function clearRing(caller) {
  if (!caller) return;
  clearTimeout(caller.ringTimer);
  const callee = users.get(caller.calling);
  if (callee && callee.ringFrom === caller.name) callee.ringFrom = null;
  caller.calling = null;
}
function endCall(u, notify = true) {
  if (u.callWith) {
    const p = users.get(u.callWith);
    if (p && p.callWith === u.name) { p.callWith = null; if (notify) send(p.ws, { type: 'call-ended', from: u.name }); }
    u.callWith = null;
  }
  if (u.calling) {
    const t = users.get(u.calling);
    if (t && t.ringFrom === u.name) send(t.ws, { type: 'call-cancelled', from: u.name });
    clearRing(u);
  }
  if (u.ringFrom) {
    const c = users.get(u.ringFrom);
    if (c && c.calling === u.name) { send(c.ws, { type: 'call-failed', to: u.name, reason: 'offline' }); clearRing(c); }
    u.ringFrom = null;
  }
}

wss.on('connection', ws => {
  let me = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', async raw => {
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }

    if (!me) {
      if (m.type !== 'hello') return;
      try {
        const who = await gas('server_whoami', { deviceId: String(m.deviceId || '') });
        if (!who) { send(ws, { type: 'error', msg: 'ユーザー登録がまだです' }); return ws.close(); }
        const old = users.get(who.name);
        if (old) { endCall(old); send(old.ws, { type: 'kicked' }); old.ws.close(); }
        me = { ws, name: who.name, allowCalls: m.allowCalls !== false, rel: emptyRel(), callWith: null, calling: null, ringFrom: null };
        users.set(me.name, me);
        await loadRel(me);
        send(ws, { type: 'welcome', name: me.name });
        broadcastOnline();
      } catch (e) {
        send(ws, { type: 'error', msg: 'ログインに失敗しました: ' + e.message });
        ws.close();
      }
      return;
    }
    if (users.get(me.name) !== me) return; // 古い接続

    switch (m.type) {
      case 'settings':
        me.allowCalls = m.allowCalls !== false;
        broadcastOnline();
        break;

      case 'chat': {
        const to = String(m.to || '');
        const text = String(m.text || '').trim().slice(0, 1000);
        if (!text) return;
        if (!me.rel.friends.has(to)) return send(ws, { type: 'error', msg: 'フレンドとだけチャットできます' });
        if (me.rel.blocked.has(to) || me.rel.blockedBy.has(to)) return send(ws, { type: 'error', msg: '送信できませんでした' });
        const msg = { type: 'chat', from: me.name, to, text, time: Date.now() };
        send(ws, msg);
        const t = users.get(to);
        if (t) send(t.ws, msg);
        gas('server_saveChat', msg).catch(e => console.error('saveChat', e.message));
        break;
      }

      case 'relations-changed': {
        await loadRel(me);
        const t = users.get(String(m.other || ''));
        if (t) {
          await loadRel(t);
          send(t.ws, { type: 'relations-changed', from: me.name });
          if (blockedBetween(me, t) && me.callWith === t.name) endCall(me);
        }
        broadcastOnline();
        break;
      }

      case 'call-request': {
        const to = String(m.to || '');
        const t = users.get(to);
        const fail = reason => send(ws, { type: 'call-failed', to, reason });
        if (me.callWith || me.calling) return fail('you-busy');
        if (to === me.name) return fail('self');
        if (!t) return fail('offline');
        if (blockedBetween(me, t)) return fail('unavailable');
        if (!t.allowCalls) return fail('off');
        if (t.callWith || t.ringFrom || t.calling) return fail('busy');
        me.calling = t.name;
        t.ringFrom = me.name;
        me.ringTimer = setTimeout(() => {
          if (me.calling === t.name) {
            send(ws, { type: 'call-failed', to: t.name, reason: 'no-answer' });
            send(t.ws, { type: 'call-cancelled', from: me.name });
            clearRing(me);
          }
        }, RING_TIMEOUT_MS);
        send(t.ws, { type: 'call-incoming', from: me.name });
        break;
      }

      case 'call-cancel': {
        const t = users.get(String(m.to || ''));
        if (t && me.calling === t.name) { send(t.ws, { type: 'call-cancelled', from: me.name }); clearRing(me); }
        break;
      }

      case 'call-response': {
        const c = users.get(String(m.to || ''));
        if (!c || c.calling !== me.name) return send(ws, { type: 'call-ended', from: String(m.to || '') });
        clearRing(c);
        if (m.accept) {
          c.callWith = me.name;
          me.callWith = c.name;
          send(c.ws, { type: 'call-accepted', from: me.name });
          broadcastOnline();
        } else {
          send(c.ws, { type: 'call-declined', from: me.name });
        }
        break;
      }

      case 'signal': {
        const to = String(m.to || '');
        if (me.callWith !== to) return;
        const t = users.get(to);
        if (t) send(t.ws, { type: 'signal', from: me.name, data: m.data });
        break;
      }

      case 'call-end':
        endCall(me);
        broadcastOnline();
        break;
    }
  });

  ws.on('close', () => {
    if (me && users.get(me.name) === me) {
      endCall(me);
      users.delete(me.name);
      broadcastOnline();
    }
  });
});

// 切れた接続のお掃除
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

server.listen(PORT, () => console.log('CodeRoom server on :' + PORT));
