// Render用サーバー。環境変数: GAS_URL（GASのウェブアプリURL）, SECRET（Code.gsと同じ文字列）
const express = require('express'), http = require('http'), path = require('path');
const { Server } = require('socket.io');
const GAS = process.env.GAS_URL, SECRET = process.env.SECRET || '', PORT = process.env.PORT || 3000;
const app = express(), srv = http.createServer(app), io = new Server(srv, { cors: { origin: '*' } });

const gas = p => fetch(GAS, { method: 'POST', body: JSON.stringify({ ...p, secret: SECRET }) }).then(r => r.json());
const esc = s => String(s).replace(/[&<>"]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));

// ===== ページ配信 =====
app.get('/', (q, r) => r.sendFile(path.join(__dirname, 'index.html')));
app.get('/favicon.ico', (q, r) => r.status(204).end());

// 公開サイト： https://このサイト/デプロイ名
app.get('/:name', async (q, r) => {
  const d = await gas({ action: 'get', name: q.params.name }).catch(() => null);
  if (!d || !d.ok) return r.status(404).send('見つかりません');
  // sandbox：公開ページからIDE側のlocalStorage(DeviceID)を盗めないようにする大事な1行
  r.set('Content-Security-Policy', 'sandbox allow-scripts allow-forms allow-modals allow-popups').type('html').send(d.html);
});
// コード公開ページ： https://このサイト/デプロイ名/code
app.get('/:name/code', async (q, r) => {
  const d = await gas({ action: 'get', name: q.params.name }).catch(() => null);
  if (!d || !d.ok || !d.source) return r.status(404).send('コードは非公開です');
  const f = JSON.parse(d.source);
  r.type('html').send('<meta charset=utf-8><body style="font:14px monospace;background:#111;color:#eee">' +
    Object.keys(f).map(n => `<h3>${esc(n)}</h3><pre>${esc(f[n])}</pre>`).join(''));
});

// ===== フレンド情報（GASのシートに保存して再起動でも消えない）=====
let db = { friends: {}, pending: {}, blocks: {} };
const get = (k, n) => (db[k][n] ??= []);
let timer;
const persist = () => { clearTimeout(timer); timer = setTimeout(() => gas({ action: 'social_set', data: JSON.stringify(db) }).catch(() => {}), 3000); };
gas({ action: 'social_get' }).then(r => { if (r.ok && r.data) db = { friends: {}, pending: {}, blocks: {}, ...JSON.parse(r.data) }; }).catch(() => {});

const users = new Map(); // name -> socket
const calls = new Map(); // name -> 通話相手
const st = n => ({ friends: get('friends', n), pending: get('pending', n), blocks: get('blocks', n) });
const push = n => users.get(n)?.emit('state', st(n));
const bcast = () => io.emit('online', [...users.entries()].map(([name, s]) => ({ name, voice: s.voice })));

io.on('connection', s => {
  let me = null;
  const need = f => (...a) => me && f(...a);

  s.on('login', async ({ deviceId, voice }) => {
    const r = await gas({ action: 'me', deviceId }).catch(() => null); // 名前はGASで確認（なりすまし防止）
    if (!r || !r.ok || !r.name) return s.emit('toast', 'ログインできません');
    me = r.name; users.get(me)?.disconnect();
    s.voice = voice !== false; users.set(me, s);
    push(me); bcast();
  });
  s.on('voice', need(v => { s.voice = !!v; bcast(); }));

  // --- フレンド ---
  s.on('fr', need(({ to }) => {
    if (to === me || !users.has(to)) return s.emit('toast', 'その人は今オンラインではありません');
    if (get('friends', me).includes(to)) return;
    if (!get('blocks', to).includes(me)) { const p = get('pending', to); if (!p.includes(me)) p.push(me); push(to); persist(); }
    s.emit('toast', to + ' にフレンド申請しました');
  }));
  s.on('ac', need(({ from }) => {
    const p = get('pending', me), i = p.indexOf(from); if (i < 0) return;
    p.splice(i, 1);
    [[me, from], [from, me]].forEach(([a, b]) => { if (!get('friends', a).includes(b)) get('friends', a).push(b); });
    push(me); push(from); persist();
  }));
  s.on('bl', need(({ from }) => {
    const p = get('pending', me), i = p.indexOf(from); if (i >= 0) p.splice(i, 1);
    if (!get('blocks', me).includes(from)) get('blocks', me).push(from);
    push(me); persist();
  }));

  // --- チャット（フレンドだけ）---
  s.on('chat', need(({ to, text }, ack) => {
    if (!get('friends', me).includes(to) || get('blocks', to).includes(me)) return ack?.({ ok: false, error: 'フレンドにだけ送れます' });
    const t = users.get(to); if (!t) return ack?.({ ok: false, error: '相手はオフラインです' });
    t.emit('chat', { from: me, text: String(text).slice(0, 500) }); ack?.({ ok: true });
  }));

  // --- 通話 ---
  s.on('call:req', need(({ to }, ack) => {
    const t = users.get(to);
    const err = !to || to === me ? '名前が違います'
      : !t ? '相手がログインしていません'
      : !t.voice ? '相手が通話をオフにしています'
      : get('blocks', to).includes(me) ? '相手に通話できません'
      : calls.has(to) ? '相手は通話中です' : null;
    if (err) return ack({ ok: false, error: err });
    t.emit('call:incoming', { from: me }); ack({ ok: true });
  }));
  s.on('call:answer', need(({ to, accept }) => {
    users.get(to)?.emit('call:result', { from: me, accept });
    if (accept) { calls.set(me, to); calls.set(to, me); }
  }));
  s.on('sig', need(({ to, data }) => calls.get(me) === to && users.get(to)?.emit('sig', { data }))); // WebRTCの中継
  s.on('call:end', need(({ to }) => {
    users.get(to)?.emit('call:end', { from: me });
    if (calls.get(me) === to) { calls.delete(me); calls.delete(to); }
  }));

  s.on('disconnect', () => {
    if (me && users.get(me) === s) {
      const p = calls.get(me);
      if (p) { users.get(p)?.emit('call:end', { from: me }); calls.delete(p); }
      calls.delete(me); users.delete(me); bcast();
    }
  });
});

srv.listen(PORT, () => console.log('listening', PORT));
