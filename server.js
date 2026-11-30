'use strict';
/**
 * CaptureMob グローバル・トレード 中継サーバー（Node.js + ws）
 *
 *  - 合言葉交換 / ランダム交換 … 接続中の2人を部屋でつなぎ、提示・ロック・最終確認の状態をこのサーバーが管理する（すり替え防止の本体）
 *  - マジカル交換 … 預けた個体を、お互いの導入MODに存在する種類どうしで自動マッチングして保管する（要: 永続ディスク = DATA_DIR）
 *  - 本人確認 … クライアントが Mojang のセッションサーバーに「このnonceで参加」と申告 → ここで hasJoined で検証する
 *
 * 環境変数:
 *   PORT … Renderが自動設定
 *   マジカル交換の預かりデータの保存先（どちらか1つ。設定するとマジカル交換が有効になる）
 *     UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN … 無料の Upstash Redis（Render の無料プランでも使える・おすすめ）
 *     DATA_DIR … 永続ディスクのパス（Render の有料プラン + Disk）
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const DATA_DIR = process.env.DATA_DIR || '';
const REDIS_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/+$/, '');
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const USE_REDIS = !!(REDIS_URL && REDIS_TOKEN);
const DURABLE = USE_REDIS || DATA_DIR !== '';                       // 預かりデータを保存できる = マジカル交換が使える
const STATE_FILE = (!USE_REDIS && DATA_DIR) ? path.join(DATA_DIR, 'state.json') : '';
let storageOk = true;                                                // 起動時に保存先を読めなかったら false（マジカル交換だけ止める）

// 同じアカウント・同じUUID（Prism Launcher のオフラインのサブ垢や、1人で2台）、同じLAN・同じIPからでもマッチ・交換できる（IPでは判定しない）。
// 自分自身とはマッチしたくない場合だけ BLOCK_SELF=1 にする
const ALLOW_SELF = process.env.BLOCK_SELF !== '1';
const MAX_PAYLOAD = 1024 * 1024;     // 1メッセージの最大サイズ
const MAX_SLOTS = 6;                 // 1人が出せる個体の最大数
const MAX_NBT_CHARS = 150000;        // 1体のデータの最大サイズ（文字数）
const COOLDOWN_MS = 2000;            // 提示が変わった後の安全クールタイム
const FINAL_COUNTDOWN_MS = 3000;     // 両者ロック後、最終決定が押せるようになるまで
const PREPARE_TIMEOUT_MS = 20000;    // 交換の準備（各自のサーバーでの預かり）の待ち時間
const TRADE_KEEP_MS = 6 * 3600 * 1000;

// ------------------------------------------------------------------ 状態
const rooms = new Map();             // code -> room
const queue = [];                    // ランダム交換の待機列(ws)
const trades = new Map();            // tradeId -> trade（途中経過を覚えておく。再接続したクライアントの問い合わせ用）
let deposits = new Map();            // depositId -> deposit（マジカル交換の待機中）
let results = new Map();             // uuid -> [{depositId, slot, partner}]（マッチ済み・未受け取り）

// ---- 保存先（Upstash Redis の REST API、または永続ディスクのファイル）
async function redis(cmd) {
  const r = await fetch(REDIS_URL, { method: 'POST', headers: { Authorization: `Bearer ${REDIS_TOKEN}`, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd) });
  if (!r.ok) throw new Error('redis ' + r.status);
  const j = await r.json();
  if (j.error) throw new Error('redis ' + j.error);
  return j.result;
}
/** 複数のコマンドを、全部成功か全部失敗かの1回で実行する（マッチの保存を途中で切らさないため） */
async function redisMulti(cmds) {
  const r = await fetch(REDIS_URL + '/multi-exec', { method: 'POST', headers: { Authorization: `Bearer ${REDIS_TOKEN}`, 'Content-Type': 'application/json' }, body: JSON.stringify(cmds) });
  if (!r.ok) throw new Error('redis multi ' + r.status);
  const j = await r.json();
  if (Array.isArray(j) && j.some(x => x && x.error)) throw new Error('redis multi error');
}

async function loadState() {
  if (!DURABLE) return;
  if (USE_REDIS) {
    const depKeys = await redis(['KEYS', 'cm:dep:*']), resKeys = await redis(['KEYS', 'cm:res:*']);
    for (const k of depKeys) { const v = await redis(['GET', k]); if (v) { const d = JSON.parse(v); deposits.set(d.id, d); } }
    for (const k of resKeys) { const v = await redis(['GET', k]); if (v) results.set(k.slice('cm:res:'.length), JSON.parse(v)); }
  } else {
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const j = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      deposits = new Map((j.deposits || []).map(d => [d.id, d]));
      results = new Map(Object.entries(j.results || {}));
    } catch (e) { if (e.code !== 'ENOENT') throw e; }
  }
  // すでにマッチ済み（結果が出ている）のに残っていた預かりは、二重にマッチしないよう捨てる
  for (const list of results.values()) for (const r of list) deposits.delete(r.depositId);
  console.log(`state loaded: deposits=${deposits.size} results=${results.size} (${USE_REDIS ? 'redis' : 'file'})`);
}
function saveFile() {
  try {
    const tmp = STATE_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ deposits: [...deposits.values()], results: Object.fromEntries(results) }));
    fs.renameSync(tmp, STATE_FILE);          // 書き込み途中で落ちても壊れないよう、置き換えで保存する
  } catch (e) { console.error('state save failed', e); throw e; }
}
async function persistDeposit(dep) { if (USE_REDIS) await redis(['SET', 'cm:dep:' + dep.id, JSON.stringify(dep)]); else saveFile(); }
async function dropDeposit(id) { if (USE_REDIS) await redis(['DEL', 'cm:dep:' + id]); else saveFile(); }
async function persistResults(uuid) {
  const l = results.get(uuid);
  if (USE_REDIS) { if (l && l.length) await redis(['SET', 'cm:res:' + uuid, JSON.stringify(l)]); else await redis(['DEL', 'cm:res:' + uuid]); }
  else saveFile();
}
/** マッチ成立の保存: 双方の結果を先に、そのあと預かりを消す（Redisでは1回の不可分な実行） */
async function persistMatch(o, dep) {
  if (USE_REDIS) {
    await redisMulti([
      ['SET', 'cm:res:' + o.uuid, JSON.stringify(results.get(o.uuid) || [])],
      ['SET', 'cm:res:' + dep.uuid, JSON.stringify(results.get(dep.uuid) || [])],
      ['DEL', 'cm:dep:' + o.id], ['DEL', 'cm:dep:' + dep.id]
    ]);
  } else saveFile();
}

// ------------------------------------------------------------------ 補助
const now = () => Date.now();
const send = (ws, obj) => { if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj)); };
const sha = s => crypto.createHash('sha1').update(String(s)).digest('hex');
const normUuid = u => String(u || '').toLowerCase().replace(/[^0-9a-f-]/g, '').slice(0, 36);
const dashed = id => id.length === 32 ? `${id.slice(0,8)}-${id.slice(8,12)}-${id.slice(12,16)}-${id.slice(16,20)}-${id.slice(20)}` : id;

function publicInfo(ws) {
  const i = ws.info;
  return { uuid: i.uuid, name: i.name, country: i.country, verified: i.verified, mods: [...i.mods] };
}
function slotOk(s, partnerMods) {
  return s && typeof s.id === 'string' && s.id.length <= 64 && typeof s.type === 'string' && s.type.length <= 100
    && typeof s.nbt === 'string' && s.nbt.length > 0 && s.nbt.length <= MAX_NBT_CHARS
    && (!partnerMods || partnerMods.has(s.type));
}
function cleanSlot(s) {
  return { id: s.id, type: s.type, name: String(s.name || '').slice(0, 64), nbt: s.nbt, info: (s.info && typeof s.info === 'object') ? s.info : {} };
}

// ------------------------------------------------------------------ 本人確認（Mojang）
async function verifyMojang(name, nonce) {
  try {
    const url = `https://sessionserver.mojang.com/session/minecraft/hasJoined?username=${encodeURIComponent(name)}&serverId=${encodeURIComponent(nonce)}`;
    const r = await fetch(url);
    if (r.status !== 200) return null;
    const j = await r.json();
    return { uuid: dashed(String(j.id)), name: String(j.name) };
  } catch (e) { return null; }
}

// ------------------------------------------------------------------ 部屋
function newRoom(mode) {
  const room = { code: '', mode, members: [], offers: [[], []], locks: [false, false], finals: [false, false], cooldownUntil: 0, finalAt: 0, trade: null };
  return room;
}
function pairUp(room, a, b) {
  console.log(`matched(${room.mode}): ${a.info.name} <-> ${b.info.name}`);
  room.members = [a, b];
  a.room = room; b.room = room;
  send(a, { t: 'matched', mode: room.mode, partner: publicInfo(b) });
  send(b, { t: 'matched', mode: room.mode, partner: publicInfo(a) });
  pushState(room);
}
function pushState(room) {
  const t = now();
  for (let i = 0; i < 2; i++) {
    const ws = room.members[i];
    if (!ws) continue;
    const both = room.locks[0] && room.locks[1];
    send(ws, {
      t: 'state',
      myLock: room.locks[i], theirLock: room.locks[1 - i],
      myFinal: room.finals[i], theirFinal: room.finals[1 - i],
      cooldownMs: Math.max(0, room.cooldownUntil - t),
      finalInMs: both ? Math.max(0, room.finalAt - t) : -1,
      myCount: room.offers[i].length, theirCount: room.offers[1 - i].length
    });
  }
}
function resetRoom(room) {
  room.locks = [false, false];
  room.finals = [false, false];
  room.finalAt = 0;
  room.cooldownUntil = now() + COOLDOWN_MS;
  pushState(room);
  // クールタイムが明けたことを知らせる（ボタンの有効化用）
  setTimeout(() => pushState(room), COOLDOWN_MS + 50);
}
function leaveRoom(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;
  const idx = room.members.indexOf(ws);
  if (idx >= 0) room.members[idx] = null;
  const other = room.members[1 - idx];
  if (room.trade) {
    const tr = trades.get(room.trade);
    if (tr && tr.state === 'preparing') abortTrade(tr, 'partner_left');
  }
  if (other) { other.room = other.room; send(other, { t: 'partner_left' }); }
  if (!room.members[0] && !room.members[1]) rooms.delete(room.code);
  else if (other) { room.offers = [[], []]; room.locks = [false, false]; room.finals = [false, false]; room.members = idx === 0 ? [null, other] : [other, null]; }
}
function dropFromQueue(ws) { const i = queue.indexOf(ws); if (i >= 0) queue.splice(i, 1); }

// ------------------------------------------------------------------ 交換の実行（2段階: 各自が預かり → 両方OKで受け渡し）
function sideOf(tr, ws) {
  const i = tr.room.members.indexOf(ws);
  return i >= 0 ? i : tr.uuids.indexOf(ws.info.uuid);
}
function startTrade(room) {
  const [a, b] = room.members;
  const id = crypto.randomBytes(12).toString('hex');
  const tr = {
    id, uuids: [a.info.uuid, b.info.uuid], infos: [publicInfo(a), publicInfo(b)],
    slots: [room.offers[0], room.offers[1]], prepared: [null, null], acked: [false, false],
    state: 'preparing', created: now(), timer: null, room
  };
  tr.timer = setTimeout(() => abortTrade(tr, 'timeout'), PREPARE_TIMEOUT_MS);
  trades.set(id, tr);
  room.trade = id;
  send(a, { t: 'prepare', trade: id, give: tr.slots[0].map(s => s.id) });
  send(b, { t: 'prepare', trade: id, give: tr.slots[1].map(s => s.id) });
}
function finishPayload(tr, i) {
  return { t: 'finish', trade: tr.id, receive: tr.slots[1 - i], partner: tr.infos[1 - i] };
}
function abortTrade(tr, reason) {
  if (tr.state !== 'preparing') return;
  tr.state = 'aborted';
  clearTimeout(tr.timer);
  const room = tr.room;
  for (let i = 0; i < 2; i++) { const ws = room.members[i]; if (ws) send(ws, { t: 'abort', trade: tr.id, reason }); }
  room.trade = null;
  room.offers = [[], []];
  resetRoom(room);
}
function onPrepared(ws, m) {
  const tr = trades.get(String(m.trade));
  if (!tr || tr.state !== 'preparing') return;
  const i = sideOf(tr, ws);
  if (i < 0) return;
  tr.prepared[i] = !!m.ok;
  if (!m.ok) return abortTrade(tr, 'prepare_failed');
  // 各自のサーバーが「実際に預かった（箱から消した）データ」で、提示した内容を置き換える（提示後に変わった中身・色のシード値も含めて正確に渡すため）
  const partnerMods = tr.infos[1 - i].mods ? new Set(tr.infos[1 - i].mods) : null;
  const auth = Array.isArray(m.slots) ? m.slots : [];
  const offeredIds = tr.slots[i].map(s => s.id).sort().join(',');
  if (auth.length !== tr.slots[i].length || !auth.every(s => slotOk(s, partnerMods)) || auth.map(s => s.id).sort().join(',') !== offeredIds)
    return abortTrade(tr, 'prepare_mismatch');
  tr.slots[i] = auth.map(cleanSlot);
  if (tr.prepared[0] && tr.prepared[1]) {
    tr.state = 'finished';
    clearTimeout(tr.timer);
    const room = tr.room;
    for (let k = 0; k < 2; k++) { const w = room.members[k]; if (w) send(w, finishPayload(tr, k)); }
    room.trade = null;
    room.offers = [[], []];
    room.locks = [false, false]; room.finals = [false, false];
    pushState(room);
  }
}
function onResolve(ws, m) {
  const tr = trades.get(String(m.trade));
  const id = String(m.trade);
  if (!tr) return send(ws, { t: 'resolve_result', trade: id, state: 'unknown' });
  const i = sideOf(tr, ws);
  if (i < 0) return send(ws, { t: 'resolve_result', trade: id, state: 'unknown' });
  if (tr.state === 'finished') return send(ws, tr.acked[i] ? { t: 'resolve_result', trade: id, state: 'done' } : finishPayload(tr, i));
  if (tr.state === 'aborted') return send(ws, { t: 'resolve_result', trade: id, state: 'aborted' });
  send(ws, { t: 'resolve_result', trade: id, state: 'preparing' });
}

// ------------------------------------------------------------------ マジカル交換
async function tryMagicMatch(dep) {
  for (const o of deposits.values()) {
    if (o.id === dep.id || (!ALLOW_SELF && o.uuid === dep.uuid)) continue;
    if (!o.mods.includes(dep.type) || !dep.mods.includes(o.type)) continue;
    console.log(`magic matched: ${o.name}(${o.type}) <-> ${dep.name}(${dep.type})`);
    deposits.delete(o.id); deposits.delete(dep.id);          // 先にメモリ上で確保して、同時に別の人とマッチしないようにする
    addResult(o.uuid, { depositId: o.id, slot: dep.slot, partner: { uuid: dep.uuid, name: dep.name, country: dep.country, verified: dep.verified } });
    addResult(dep.uuid, { depositId: dep.id, slot: o.slot, partner: { uuid: o.uuid, name: o.name, country: o.country, verified: o.verified } });
    try { await persistMatch(o, dep); }
    catch (e) { console.error('persist match failed', e); }   // 保存できなくてもメモリ上は成立済み。次の起動で整合する
    pushResults(o.uuid); pushResults(dep.uuid);
    return true;
  }
  return false;
}
function addResult(uuid, r) { const l = results.get(uuid) || []; l.push(r); results.set(uuid, l); }
function pushResults(uuid) {
  const l = results.get(uuid) || [];
  for (const ws of clients) if (ws.info && ws.info.uuid === uuid) for (const r of l) send(ws, { t: 'magic_result', ...r });
}

// ------------------------------------------------------------------ 接続
const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, durable: DURABLE && storageOk, storage: USE_REDIS ? 'redis' : (DATA_DIR ? 'file' : 'none'), online: clients.size }));
  } else { res.writeHead(404); res.end(); }
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_PAYLOAD });
const clients = new Set();

wss.on('connection', ws => {
  ws.alive = true; ws.room = null; ws.info = null; ws.msgCount = 0; ws.lastChat = 0;
  ws.nonce = crypto.randomBytes(12).toString('hex');
  clients.add(ws);
  send(ws, { t: 'challenge', nonce: ws.nonce, durable: DURABLE && storageOk });
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', async data => {
    if (++ws.msgCount > 400) return ws.close(1008, 'rate');      // 10秒あたり400通まで
    let m; try { m = JSON.parse(data.toString()); } catch { return; }
    try { await handle(ws, m); } catch (e) { console.error('handler error', e); }
  });
  ws.on('close', () => {
    clients.delete(ws);
    dropFromQueue(ws);
    leaveRoom(ws);
  });
  ws.on('error', () => {});
});

async function handle(ws, m) {
  if (m.t === 'ping') return send(ws, { t: 'pong' });
  if (m.t === 'hello') {
    const claimed = normUuid(m.uuid);
    const name = String(m.name || '').slice(0, 16);
    let verified = false, uuid = claimed, vname = name;
    if (m.auth) {
      const v = await verifyMojang(name, ws.nonce);
      if (v) { verified = true; uuid = v.uuid; vname = v.name; }
    }
    if (!uuid) return send(ws, { t: 'error', msg: 'bad_hello' });
    ws.info = {
      uuid, name: vname, country: String(m.country || '').toUpperCase().slice(0, 2), verified,
      mods: new Set((Array.isArray(m.mods) ? m.mods : []).slice(0, 20000).map(String))
    };
    console.log(`hello: ${vname} verified=${verified} country=${ws.info.country} mods=${ws.info.mods.size}`);
    return send(ws, { t: 'welcome', durable: DURABLE && storageOk, verified, online: clients.size });
  }
  if (!ws.info) return send(ws, { t: 'error', msg: 'no_hello' });

  switch (m.t) {
    case 'room_create': {
      leaveRoom(ws); dropFromQueue(ws);
      let code; do { code = String(Math.floor(100000 + Math.random() * 900000)); } while (rooms.has(code));
      const room = newRoom('code'); room.code = code; room.members = [ws, null]; ws.room = room; rooms.set(code, room);
      return send(ws, { t: 'room_created', code });
    }
    case 'room_join': {
      const room = rooms.get(String(m.code || ''));
      if (!room || room.mode !== 'code' || !room.members[0] || room.members[1] || room.members[0] === ws) return send(ws, { t: 'error', msg: 'room_not_found' });
      leaveRoom(ws); dropFromQueue(ws);
      return pairUp(room, room.members[0], ws);
    }
    case 'queue': {
      leaveRoom(ws); dropFromQueue(ws);
      const other = queue.find(w => w !== ws && w.readyState === 1 && !w.room && (ALLOW_SELF || w.info.uuid !== ws.info.uuid));
      if (other) {
        dropFromQueue(other);
        const room = newRoom('random'); room.code = 'r' + crypto.randomBytes(6).toString('hex'); rooms.set(room.code, room);
        return pairUp(room, other, ws);
      }
      queue.push(ws);
      return send(ws, { t: 'queued' });
    }
    case 'queue_cancel': dropFromQueue(ws); return send(ws, { t: 'queue_cancelled' });
    case 'leave': dropFromQueue(ws); leaveRoom(ws); return;

    case 'offer': {
      const room = ws.room; if (!room || !room.members[0] || !room.members[1] || room.trade) return;
      const idx = room.members.indexOf(ws), partner = room.members[1 - idx];
      const slots = Array.isArray(m.slots) ? m.slots : [];
      const ids = new Set();
      if (slots.length > MAX_SLOTS || !slots.every(s => slotOk(s, partner.info.mods) && !ids.has(s.id) && ids.add(s.id)))
        return send(ws, { t: 'error', msg: 'invalid_offer' });
      const clean = slots.map(cleanSlot);
      const sig = a => JSON.stringify(a.map(s => s.id + ':' + sha(s.nbt)));
      if (sig(clean) === sig(room.offers[idx])) return;
      room.offers[idx] = clean;
      send(partner, { t: 'partner_offer', slots: clean });
      return resetRoom(room);                       // 1体でも変わったら、双方のロックと最終承認を取り消す
    }
    case 'lock': {
      const room = ws.room; if (!room || !room.members[1] || room.trade) return;
      const idx = room.members.indexOf(ws);
      if (now() < room.cooldownUntil) return pushState(room);
      if (m.v && room.offers[idx].length === 0) return send(ws, { t: 'error', msg: 'empty_offer' });
      room.locks[idx] = !!m.v; room.finals = [false, false];
      room.finalAt = (room.locks[0] && room.locks[1]) ? now() + FINAL_COUNTDOWN_MS : 0;
      pushState(room);
      if (room.finalAt) setTimeout(() => pushState(room), FINAL_COUNTDOWN_MS + 50);
      return;
    }
    case 'final': {
      const room = ws.room; if (!room || !room.members[1] || room.trade) return;
      const idx = room.members.indexOf(ws);
      if (!(room.locks[0] && room.locks[1]) || now() < room.finalAt) return pushState(room);
      room.finals[idx] = true;
      pushState(room);
      if (room.finals[0] && room.finals[1]) startTrade(room);
      return;
    }
    case 'prepared': return onPrepared(ws, m);
    case 'finish_ack': { const tr = trades.get(String(m.trade)); if (tr) { const i = sideOf(tr, ws); if (i >= 0) tr.acked[i] = true; } return; }
    case 'resolve': return onResolve(ws, m);
    case 'chat': {
      const room = ws.room; if (!room) return;
      const partner = room.members[1 - room.members.indexOf(ws)]; if (!partner) return;
      if (now() - ws.lastChat < 400) return; ws.lastChat = now();
      if (Number.isInteger(m.preset)) return send(partner, { t: 'chat', preset: m.preset });
      const text = String(m.text || '').replace(/[\u0000-\u001f]/g, '').slice(0, 120);
      if (text) send(partner, { t: 'chat', text });
      return;
    }

    case 'magic_deposit': {
      if (!DURABLE) return send(ws, { t: 'error', msg: 'not_durable' });
      if (!storageOk) return send(ws, { t: 'error', msg: 'storage_error' });
      const sl = m.slot, id = String(m.depositId || '');
      if (!id || id.length > 64 || !slotOk(sl, null)) return send(ws, { t: 'error', msg: 'invalid_offer' });
      if (deposits.has(id)) { const d = deposits.get(id); d.mods = [...ws.info.mods]; return send(ws, { t: 'magic_waiting', depositId: id }); }
      if ([...(results.get(ws.info.uuid) || [])].some(r => r.depositId === id)) return pushResults(ws.info.uuid);   // もうマッチ済み（受け取り待ち）
      const dep = { id, uuid: ws.info.uuid, name: ws.info.name, country: ws.info.country, verified: ws.info.verified, type: sl.type, slot: cleanSlot(sl), mods: [...ws.info.mods], created: now() };
      console.log(`magic deposit: ${dep.name} ${dep.type} (waiting=${deposits.size + 1})`);
      deposits.set(id, dep);
      try { await persistDeposit(dep); }
      catch (e) { deposits.delete(id); console.error('persist deposit failed', e); return send(ws, { t: 'error', msg: 'storage_error' }); }
      if (!(await tryMagicMatch(dep))) send(ws, { t: 'magic_waiting', depositId: id });
      return;
    }
    case 'magic_poll': {
      for (const d of deposits.values()) if (d.uuid === ws.info.uuid) { d.mods = [...ws.info.mods]; send(ws, { t: 'magic_waiting', depositId: d.id }); }
      // 待っている間に、新しく入った相手とマッチできるか試す（相手のMOD一覧が変わっている場合もあるため）
      for (const d of [...deposits.values()]) if (d.uuid === ws.info.uuid && deposits.has(d.id)) await tryMagicMatch(d);
      pushResults(ws.info.uuid);
      return;
    }
    case 'magic_ack': {
      const id = String(m.depositId || ''), l = results.get(ws.info.uuid);
      if (l) {
        const rest = l.filter(r => r.depositId !== id);
        if (rest.length) results.set(ws.info.uuid, rest); else results.delete(ws.info.uuid);
        try { await persistResults(ws.info.uuid); } catch (e) { console.error('persist ack failed', e); }
      }
      return;
    }
    case 'magic_cancel': {
      const id = String(m.depositId || ''), d = deposits.get(id);
      if (d && d.uuid === ws.info.uuid) {
        deposits.delete(id);
        try { await dropDeposit(id); } catch (e) { deposits.set(id, d); return send(ws, { t: 'error', msg: 'storage_error' }); }
        return send(ws, { t: 'magic_cancel_ok', depositId: id });
      }
      const pending = (results.get(ws.info.uuid) || []).some(r => r.depositId === id);
      if (pending) return send(ws, { t: 'magic_cancel_denied', depositId: id });
      return send(ws, { t: 'magic_cancel_ok', depositId: id });     // もう存在しない（受け取り済み）
    }
    default: return;
  }
}

// ------------------------------------------------------------------ 定期処理
setInterval(() => {
  for (const ws of clients) { ws.msgCount = 0; if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
  const t = now();
  for (const [id, tr] of trades) if (tr.state !== 'preparing' && t - tr.created > TRADE_KEEP_MS) trades.delete(id);
}, 10000);

async function start() {
  try { await loadState(); }
  catch (e) {
    console.error('state load failed — magical trade disabled until storage works', e);
    storageOk = false;
    const retry = setInterval(async () => { try { await loadState(); storageOk = true; clearInterval(retry); } catch (e2) { console.error('state retry failed', e2.message); } }, 15000);
  }
  server.listen(PORT, '0.0.0.0', () => console.log(`trade relay listening on :${PORT} (durable=${DURABLE && storageOk}, storage=${USE_REDIS ? 'redis' : DATA_DIR ? 'file' : 'none'})`));
}
process.on('unhandledRejection', e => console.error('unhandledRejection', e));    // 1回のエラーでサーバーが落ちないように
process.on('uncaughtException', e => console.error('uncaughtException', e));
if (require.main === module) start();
module.exports = { handle, clients, getDeposits: () => deposits, getResults: () => results };   // （動作テスト用）
