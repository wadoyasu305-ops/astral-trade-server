'use strict';
/**
 * CaptureMob グローバル・トレード 中継サーバー（Node.js + ws）
 *
 *  - 合言葉交換 / ランダム交換 … 接続中の2人を部屋でつなぎ、提示・ロック・最終確認の状態をこのサーバーが管理する（すり替え防止の本体）
 *  - マジカル交換 … 預けた個体を、お互いの導入MODに存在する種類どうしで自動マッチングして保管する（要: 永続ディスク = DATA_DIR）
 *  - 本人確認 … クライアントが Mojang のセッションサーバーに「このnonceで参加」と申告 → ここで hasJoined で検証する
 *  - オンラインPvP … バニラ限定 / MODあり無制限 のキュー分離（1体 or 3体）。マッチ後に「見せ合い・選出（30秒）」→ バトル中の同期を中継 → 勝敗でElo更新
 *  - 世界レートランキング … TOP50（順位・MCID・出身国・レート・連勝・相棒アイコン）。Upstash Redis（または DATA_DIR）へ永続保存
 *  - 世界観戦 … 進行中のPvPの一覧を配信し、誰でも観戦（実況テロップ・応援エール）
 *  - オンラインPvE協力タワー … 2〜8人のロビー、相棒の選出、全員の「共通MOD」の積集合から敵・ボスを抽選（ホストの案をサーバーが検証して配布）、階層ごとの同期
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

// ---- オンライン対戦の設定（テスト用に環境変数で上書きできる）
const envInt = (k, d) => { const v = parseInt(process.env[k] || '', 10); return Number.isFinite(v) ? v : d; };
const RATING_START = 1500;                              // レートの初期値
const RATING_FLOOR = 100;
const RANK_TOP = 50;                                    // 世界ランキングの表示件数
const RANK_ALLOW_UNVERIFIED = process.env.RANK_ALLOW_UNVERIFIED === '1';   // 既定: Mojang本人確認ができた2人の試合だけレートが動く（なりすまし対策）
const PAIR_LIMIT_PER_HOUR = envInt('PAIR_LIMIT_PER_HOUR', 6);              // 同じ2人でレートが動くのは1時間に6戦まで
const PARTY_MS = envInt('PARTY_MS', 20000);             // マッチ後、手持ち6体を送る時間
const PICK_MS = envInt('PICK_MS', 30000);               // 見せ合い・選出の制限時間
const AUTO_PICK_GRACE_MS = envInt('AUTO_PICK_GRACE_MS', 8000);
const START_DELAY_MS = envInt('START_DELAY_MS', 4000);  // 稲妻VSカットインを流す時間
const BATTLE_MAX_MS = envInt('BATTLE_MAX_MS', 10 * 60 * 1000);
const SYNC_MAX_CHARS = 4000;                            // 同期1通の最大サイズ
const SPEC_MAX = envInt('SPEC_MAX', 200);               // 1試合あたりの観戦者の上限
const PVP_MAX_NBT = envInt('PVP_MAX_NBT', 60000);       // PvPに出す1体のデータの最大サイズ（観戦者にも配るため交換より小さめ）
const COST_CAP = envInt('COST_CAP', 12);                // 選出コストの合計上限（各Mobのコストは「あらゆるバフが無い状態」の基礎値から各クライアントが計算して申告する）
const MOB_COST_MAX = envInt('MOB_COST_MAX', 6);         // 1体あたりのコスト上限（チーム合計は COST_CAP）
const BP_MAX_CHARS = 4096;                              // 骨格設計図（ホログラム用の数値データ）1体ぶんの上限。テクスチャ画像は送らない
const MINION_MAX = 4;                                   // 1人あたり同時に同期する取り巻きの上限
const PVE_MAX_PLAYERS = 8, PVE_MAX_PICKS = 2, PVE_MAX_FLOORS = 120;
const PVE_HP_PER_PLAYER = 0.6, PVE_COUNT_PER_PLAYER = 0.5;    // 人数スケーリング: 1人増えるごとに 敵HP +60% / 出現数 +50%
const PLAN_TIMEOUT_MS = envInt('PLAN_TIMEOUT_MS', 20000);
// ---- リアルタイム同期（20Hz = 50msごとの状態フレーム）
const FRAME_MIN_MS = envInt('FRAME_MIN_MS', 35);        // 1人あたり最大 約28フレーム/秒（20Hzに余裕を持たせた上限）
const SPEC_FRAME_DIV = Math.max(1, envInt('SPEC_FRAME_DIV', 2));      // 観戦者へのフレームは 20Hz ÷ この値（既定2＝10Hz）。観戦者が増えるほど通信量が掛け算で増えるため
const FRAME_MAX_CHARS = 9000;                          // 姿勢・アニメ用の項目が増えたぶん少し広げた
const EVENT_MIN_MS = envInt('EVENT_MIN_MS', 8);          // anim_event / fx_event の最短間隔
const HIT_MAX = 5000;                                   // 1回の攻撃ダメージの上限
const HIT_BUDGET_PER_SEC = envInt('HIT_BUDGET_PER_SEC', 4000);     // 1秒あたりの総ダメージ上限（改造クライアント対策）
const RAID_BUDGET_PER_SEC = envInt('RAID_BUDGET_PER_SEC', 2500);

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
    await loadRanks();
  } else {
    try {
      fs.mkdirSync(DATA_DIR, { recursive: true });
      const j = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
      deposits = new Map((j.deposits || []).map(d => [d.id, d]));
      results = new Map(Object.entries(j.results || {}));
      for (const p of (j.ranks || [])) if (p && p.uuid) ranks.set(p.uuid, normRank(p));
      rankDirty = true;
    } catch (e) { if (e.code !== 'ENOENT') throw e; }
  }
  // すでにマッチ済み（結果が出ている）のに残っていた預かりは、二重にマッチしないよう捨てる
  for (const list of results.values()) for (const r of list) deposits.delete(r.depositId);
  console.log(`state loaded: deposits=${deposits.size} results=${results.size} ranks=${ranks.size} (${USE_REDIS ? 'redis' : 'file'})`);
}
function saveFile() {
  try {
    const tmp = STATE_FILE + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify({ deposits: [...deposits.values()], results: Object.fromEntries(results), ranks: [...ranks.values()] }));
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

// ====================================================================================================================
//  ここから: オンラインPvP / オンラインPvE協力タワー / 世界レートランキング / 世界観戦（v2 追加分）
//  ※ 既存のトレード処理（合言葉・ランダム・マジカル交換、Mojang本人確認、Redis/ファイル保存）には手を入れていない
// ====================================================================================================================

// ------------------------------------------------------------------ 状態
const ranks = new Map();                 // uuid -> プロフィール {uuid,name,country,rating,wins,losses,draws,streak,best,games,icon,updated}
let rankSorted = [];                     // レート順のキャッシュ（変更があったときだけ作り直す）
let rankDirty = true;
const pvpQueues = new Map();             // "vanilla:1" など -> [{ws, since}]
const battles = new Map();               // id -> バトル
const lobbies = new Map();               // code -> PvEロビー
const pairHistory = new Map();           // "uuidA|uuidB" -> [時刻...]（同じ2人の連戦でのレート稼ぎ防止）
let specListJson = '';

const VANILLA_NS = new Set(['minecraft', 'capturemob']);
const ID_RE = /^[a-z0-9_.-]+:[a-z0-9_./-]+$/;
const isId = s => typeof s === 'string' && s.length <= 100 && ID_RE.test(s);

// ------------------------------------------------------------------ ランキングの保存
function rankJson(p) { return JSON.stringify({ uuid: p.uuid, name: p.name, country: p.country, rating: p.rating, wins: p.wins, losses: p.losses, draws: p.draws, streak: p.streak, best: p.best, games: p.games, icon: p.icon, updated: p.updated }); }
async function persistRank(...ps) {
  if (USE_REDIS) {
    const cmds = [];
    for (const p of ps) { cmds.push(['SET', 'cm:rank:p:' + p.uuid, rankJson(p)]); cmds.push(['ZADD', 'cm:rank:z', String(p.rating), p.uuid]); }
    if (cmds.length) await redisMulti(cmds);
  } else if (STATE_FILE) saveFile();
}
async function loadRanks() {
  if (USE_REDIS) {
    const keys = await redis(['KEYS', 'cm:rank:p:*']);
    for (let i = 0; i < keys.length; i += 100) {
      const part = keys.slice(i, i + 100);
      const vals = await redis(['MGET', ...part]);
      for (const v of vals) { if (!v) continue; try { const p = JSON.parse(v); if (p && p.uuid) ranks.set(p.uuid, normRank(p)); } catch { /* 壊れた1件は飛ばす */ } }
    }
  }
  rankDirty = true;
}
function normRank(p) {
  return { uuid: String(p.uuid), name: String(p.name || '?').slice(0, 16), country: String(p.country || '').slice(0, 2), rating: Math.round(Number(p.rating) || RATING_START),
    wins: p.wins | 0, losses: p.losses | 0, draws: p.draws | 0, streak: p.streak | 0, best: p.best | 0, games: p.games | 0, icon: isId(p.icon) ? p.icon : '', updated: Number(p.updated) || 0 };
}
function profileOf(info) {
  let p = ranks.get(info.uuid);
  if (!p) { p = normRank({ uuid: info.uuid, name: info.name, country: info.country, rating: RATING_START }); ranks.set(info.uuid, p); }
  return p;
}
function rebuildRank() {
  if (!rankDirty) return;
  rankSorted = [...ranks.values()].filter(p => p.games > 0).sort((a, b) => b.rating - a.rating || b.wins - a.wins || a.updated - b.updated);
  rankDirty = false;
}
function rankEntry(p, i) { return { rank: i + 1, uuid: p.uuid, name: p.name, country: p.country, rating: p.rating, streak: p.streak, wins: p.wins, losses: p.losses, icon: p.icon }; }
function topList() { rebuildRank(); return rankSorted.slice(0, RANK_TOP).map(rankEntry); }
function rankPayload(uuid) {
  rebuildRank();
  const i = rankSorted.findIndex(p => p.uuid === uuid);
  const me = ranks.get(uuid);
  return { t: 'rank_top', top: topList(), total: rankSorted.length, me: me ? { ...rankEntry(me, i), rank: i < 0 ? 0 : i + 1 } : null, durable: DURABLE && storageOk, at: now() };
}

// ------------------------------------------------------------------ レート計算（Elo）
function expected(ra, rb) { return 1 / (1 + Math.pow(10, (rb - ra) / 400)); }
function kFactor(p) { return p.games < 30 ? 40 : p.games < 100 ? 28 : 20; }
function pairKey(a, b) { return a < b ? a + '|' + b : b + '|' + a; }
function farmed(a, b) {
  const k = pairKey(a, b), t = now(), l = (pairHistory.get(k) || []).filter(x => t - x < 3600 * 1000);
  pairHistory.set(k, l);
  return l.length >= PAIR_LIMIT_PER_HOUR;
}
/** winner: 0 / 1 / -1(引き分け)。返り値: 各プレイヤーの {before, after, delta, counted} */
async function applyRating(B, winner) {
  const out = [{ counted: false }, { counted: false }];
  if (!B.ranked) return out;
  const [ia, ib] = B.infos;
  if (!RANK_ALLOW_UNVERIFIED && !(ia.verified && ib.verified)) { out[0].why = out[1].why = 'unverified'; return out; }
  if (ia.uuid === ib.uuid) { out[0].why = out[1].why = 'self'; return out; }
  if (farmed(ia.uuid, ib.uuid)) { out[0].why = out[1].why = 'farm'; return out; }
  const a = profileOf(ia), b = profileOf(ib);
  a.name = ia.name; a.country = ia.country || a.country; b.name = ib.name; b.country = ib.country || b.country;
  if (B.icons[0]) a.icon = B.icons[0]; if (B.icons[1]) b.icon = B.icons[1];
  const sa = winner === 0 ? 1 : winner === 1 ? 0 : 0.5;
  const da = Math.round(kFactor(a) * (sa - expected(a.rating, b.rating)));
  const db = Math.round(kFactor(b) * ((1 - sa) - expected(b.rating, a.rating)));
  const ba = a.rating, bb = b.rating;
  a.rating = Math.max(RATING_FLOOR, a.rating + da); b.rating = Math.max(RATING_FLOOR, b.rating + db);
  a.games++; b.games++; a.updated = b.updated = now();
  if (winner === 0) { a.wins++; b.losses++; a.streak++; b.streak = 0; }
  else if (winner === 1) { b.wins++; a.losses++; b.streak++; a.streak = 0; }
  else { a.draws++; b.draws++; a.streak = b.streak = 0; }
  a.best = Math.max(a.best, a.streak); b.best = Math.max(b.best, b.streak);
  rankDirty = true;
  const hist = pairHistory.get(pairKey(ia.uuid, ib.uuid)) || []; hist.push(now()); pairHistory.set(pairKey(ia.uuid, ib.uuid), hist);
  out[0] = { counted: true, before: ba, after: a.rating, delta: a.rating - ba, streak: a.streak };
  out[1] = { counted: true, before: bb, after: b.rating, delta: b.rating - bb, streak: b.streak };
  try { await persistRank(a, b); } catch (e) { console.error('persist rank failed', e); }
  return out;
}

// ------------------------------------------------------------------ 人数表示（presence）
function presence() {
  let online = 0; for (const ws of clients) if (ws.info) online++;
  let pvpWait = 0; for (const q of pvpQueues.values()) pvpWait += q.length;
  let pveWait = 0; for (const L of lobbies.values()) if (L.state === 'open') pveWait += L.members.length;
  let inBattle = 0; for (const B of battles.values()) if (B.phase === 'battle') inBattle++;
  return { t: 'presence', online, pvpWait, pveWait, battles: inBattle, lobbies: lobbies.size };
}
function broadcastPresence() {
  const p = presence();
  for (const ws of clients) if (ws.info && ws.wantPresence) send(ws, p);
}

// ------------------------------------------------------------------ 共通MODの計算
/** 全員のエンティティID一覧の積集合（全員に存在するIDだけ） */
function intersect(sets) {
  if (!sets.length) return [];
  let base = [...sets[0]];
  for (let i = 1; i < sets.length; i++) base = base.filter(x => sets[i].has(x));
  return base;
}
const vanillaOnly = ids => ids.filter(id => VANILLA_NS.has(id.split(':')[0]));

// ------------------------------------------------------------------ オンラインPvP: 待機列・マッチング
const pvpKey = rule => rule;                            // キューはルール別のみ（MODの組み合わせ・体数は問わない＝誰とでもマッチする）
const isVanillaType = t => VANILLA_NS.has(String(t).split(':')[0]);
function validBp(bp) {
  if (!bp || typeof bp !== 'object' || !Array.isArray(bp.parts) || bp.parts.length > 40) return false;
  return JSON.stringify(bp).length <= BP_MAX_CHARS;
}
/** 全ルールのキューから、この ws と同じ uuid の待機エントリをすべて消す（古い接続・前の試合の取り残しの掃除） */
function purgeQueues(ws) {
  let n = 0;
  for (const q of pvpQueues.values()) for (let i = q.length - 1; i >= 0; i--) {
    const e = q[i];
    if (e.ws === ws || (e.ws.info && ws.info && e.ws.info.uuid === ws.info.uuid)) { q.splice(i, 1); n++; }
  }
  ws.pvpQ = null;
  return n;
}
function dequeuePvp(ws) {
  if (!ws.pvpQ) return;
  const q = pvpQueues.get(ws.pvpQ);
  if (q) { const i = q.findIndex(e => e.ws === ws); if (i >= 0) q.splice(i, 1); }
  ws.pvpQ = null;
}
function ratingOf(info) { const p = ranks.get(info.uuid); return p ? p.rating : RATING_START; }
const MATCH_WINDOW_BASE = envInt('MATCH_WINDOW_BASE', 300);         // マッチングで許容するレート差の初期値（待つほど広がる）。1回戦の直後でも即マッチするよう広めにしてある
function tryMatch(key, verbose) {
  const q = pvpQueues.get(key);
  if (!q || q.length < 2) { if (verbose) console.log(`pvp tryMatch[${key}]: waiting=${q ? q.length : 0} (need 2) -> no pair`); return; }
  const t = now();
  const alive = q.filter(e => e.ws.readyState === 1 && e.ws.info);
  q.length = 0; q.push(...alive);
  let again = true, matched = 0, nearest = null;
  while (again) {
    again = false;
    let best = null;
    for (let i = 0; i < q.length; i++) for (let j = i + 1; j < q.length; j++) {
      const a = q[i], b = q[j];
      if (!ALLOW_SELF && a.ws.info.uuid === b.ws.info.uuid) continue;
      const diff = Math.abs(ratingOf(a.ws.info) - ratingOf(b.ws.info));
      const wait = Math.max(t - a.since, t - b.since);
      const window = MATCH_WINDOW_BASE + Math.floor(wait / 5000) * 40;          // 待つほど許容レート差が広がる
      if (!nearest || diff < nearest.diff) nearest = { diff, window, a: a.ws.info.name, b: b.ws.info.name };
      if (diff <= window && (!best || diff < best.diff)) best = { i, j, diff };
    }
    if (best) {
      const [a, b] = [q[best.i], q[best.j]];
      q.splice(best.j, 1); q.splice(best.i, 1);
      a.ws.pvpQ = null; b.ws.pvpQ = null;
      matched++;
      startBattle(key, a.ws, b.ws, a.icon, b.icon);
      again = true;
    }
  }
  if (verbose) console.log(`pvp tryMatch[${key}]: waiting=${q.length + matched * 2} matched=${matched} left=${q.length}` + (matched ? '' : nearest ? ` -> no pair (closest ${nearest.a}/${nearest.b} diff=${nearest.diff} window=${nearest.window})` : ' -> no pair (only same-uuid entries)'));
}

function startBattle(key, wa, wb, ia, ib) {
  const rule = key;
  const id = 'b' + crypto.randomBytes(6).toString('hex');
  const B = {
    id, rule, cost: COST_CAP, ranked: true, phase: 'party', players: [wa, wb], infos: [wa.info, wb.info], icons: [ia || '', ib || ''],
    parties: [null, null], picks: [null, null], locked: [false, false], deadline: 0, bpUpdates: [0, 0],
    minions: [new Map(), new Map()],                       // 取り巻きの骨格設計図（途中参加の観戦者にも配る）
    specs: new Set(), last: [null, null], seq: [0, 0], ko: [new Set(), new Set()], created: now(), startedAt: 0, timer: null, ended: false, lead: -1, lastSync: [0, 0]
  };
  battles.set(id, B);
  wa.battle = B; wb.battle = B; wa.side = 0; wb.side = 1;
  console.log(`pvp matched(${rule}/cost${COST_CAP}): ${wa.info.name}(${ratingOf(wa.info)}) <-> ${wb.info.name}(${ratingOf(wb.info)})`);
  for (let i = 0; i < 2; i++) send(B.players[i], { t: 'pvp_matched', battle: id, rule, cost: COST_CAP, ranked: B.ranked, you: i, partner: pubPlayer(B.infos[1 - i]), partyMs: PARTY_MS });
  B.timer = setTimeout(() => { if (B.phase === 'party') abortBattle(B, 'party_timeout'); }, PARTY_MS);
}
/** 試合の終了・中断で必ず通る: 双方の ws.battle / ws.pvpQ と、観戦者の ws.spec を即座に空にする */
function releaseBattleLocks(B) {
  for (const w of B.players) { if (!w) continue; if (w.battle === B) w.battle = null; w.pvpQ = null; }
  for (const w of B.specs) { if (w.spec === B) w.spec = null; }
}
function pubPlayer(info) { return { uuid: info.uuid, name: info.name, country: info.country, verified: info.verified, rating: ratingOf(info), streak: (ranks.get(info.uuid) || {}).streak | 0, icon: (ranks.get(info.uuid) || {}).icon || '' }; }


function cleanParty(B, arr) {
  if (!Array.isArray(arr) || arr.length === 0 || arr.length > 6) return null;
  const out = [], seen = new Set();
  for (const s of arr) {
    if (!s || !Number.isInteger(s.slot) || s.slot < 0 || s.slot > 63 || seen.has(s.slot) || !isId(s.type)) return null;
    seen.add(s.slot);
    const cost = Math.max(1, Math.min(99, Math.round(Number(s.cost)) || 6));
    const ok = cost <= MOB_COST_MAX && cost <= B.cost && (B.rule === 'all' || isVanillaType(s.type));      // MODあり無制限は何でも可（未導入MODのMobはホログラムで表示）。バニラ限定はバニラ＋本MODのみ
    out.push({ slot: s.slot, type: s.type, name: String(s.name || '').replace(/[\u0000-\u001f]/g, '').slice(0, 32), level: Math.max(1, Math.min(999, s.level | 0 || 1)), boss: !!s.boss, shiny: !!s.shiny, cost, ok });
  }
  return out;
}

function onPvpParty(ws, m) {
  const B = ws.battle; if (!B || B.phase !== 'party' || B.parties[ws.side]) return;
  const party = cleanParty(B, m.party);
  if (!party) return send(ws, { t: 'error', msg: 'invalid_party' });
  B.parties[ws.side] = party;
  if (!B.parties[0] || !B.parties[1]) return;
  if (!B.parties[0].some(p => p.ok) || !B.parties[1].some(p => p.ok)) return abortBattle(B, 'no_eligible');
  clearTimeout(B.timer);
  B.phase = 'preview'; B.deadline = now() + PICK_MS;
  for (let i = 0; i < 2; i++) send(B.players[i], { t: 'pvp_preview', battle: B.id, opp: B.parties[1 - i], costCap: B.cost, deadlineMs: PICK_MS });
  B.timer = setTimeout(() => forcePicks(B), PICK_MS + 300);
}

function slotForBattle(s) {
  if (!s || typeof s.id !== 'string' || s.id.length > 64 || !isId(s.type) || typeof s.nbt !== 'string' || !s.nbt.length || s.nbt.length > PVP_MAX_NBT) return null;
  return { id: s.id, type: s.type, name: String(s.name || '').slice(0, 64), nbt: s.nbt, info: (s.info && typeof s.info === 'object') ? s.info : {}, bp: validBp(s.bp) ? s.bp : null };
}

function onPvpPick(ws, m) {
  const B = ws.battle; if (!B || B.phase !== 'preview' || B.locked[ws.side]) return;
  const i = ws.side, party = B.parties[i];
  const order = Array.isArray(m.order) ? m.order : [], slots = Array.isArray(m.slots) ? m.slots : [];
  if (order.length < 1 || order.length > 6 || slots.length !== order.length || new Set(order).size !== order.length) return send(ws, { t: 'error', msg: 'invalid_pick' });
  const picks = []; let total = 0;
  for (let k = 0; k < order.length; k++) {
    const p = party.find(x => x.slot === order[k]), s = slotForBattle(slots[k]);
    if (!p || !p.ok || !s || s.type !== p.type) return send(ws, { t: 'error', msg: 'invalid_pick' });
    total += p.cost;
    picks.push({ slot: p.slot, cost: p.cost, ...s });
  }
  if (total > B.cost) return send(ws, { t: 'error', msg: 'cost_over' });         // 合計コスト 12 まで
  B.picks[i] = picks; B.locked[i] = true;
  send(B.players[1 - i], { t: 'pvp_opp_locked' });
  send(ws, { t: 'pvp_pick_ok', total });
  if (B.locked[0] && B.locked[1]) revealBattle(B);
}

function forcePicks(B) {
  if (B.phase !== 'preview') return;
  for (let i = 0; i < 2; i++) if (!B.locked[i]) send(B.players[i], { t: 'pvp_auto_pick', cap: B.cost });
  B.timer = setTimeout(() => { if (B.phase === 'preview') abortBattle(B, 'pick_timeout'); }, AUTO_PICK_GRACE_MS);
}

function revealBattle(B) {
  clearTimeout(B.timer);
  B.phase = 'battle'; B.startedAt = now() + START_DELAY_MS;
  const seed = crypto.randomBytes(4).readInt32BE(0);
  for (let i = 0; i < 2; i++) {
    send(B.players[i], { t: 'pvp_battle', battle: B.id, you: i, rule: B.rule, cost: B.cost, ranked: B.ranked, seed, startInMs: START_DELAY_MS, opp: B.picks[1 - i], players: [pubPlayer(B.infos[0]), pubPlayer(B.infos[1])] });
  }
  B.timer = setTimeout(() => timeoutBattle(B), START_DELAY_MS + BATTLE_MAX_MS);
  commentary(B, 'start', [B.infos[0].name, B.infos[1].name]);
  pushSpecList();
}
function commentary(B, key, args) {
  const m = { t: 'commentary', battle: B.id, key, args: args || [] };
  for (const w of B.players) send(w, m);
  for (const w of B.specs) send(w, m);
}
function forwardSpec(B, obj) { for (const w of B.specs) send(w, obj); }
function allowRate(ws, key, minMs) {
  const t = now(); ws.rl = ws.rl || {};
  if (ws.rl[key] && t - ws.rl[key] < minMs) return false;
  ws.rl[key] = t; return true;
}
function onPvpSync(ws, m) {
  const B = ws.battle; if (!B || B.phase !== 'battle' || B.ended) return;
  if (!allowRate(ws, 'sync', 70)) return;                                           // 約14回/秒まで
  const d = m.d; if (!d || typeof d !== 'object') return;
  const s = JSON.stringify(d); if (s.length > SYNC_MAX_CHARS) return;
  B.last[ws.side] = d;
  send(B.players[1 - ws.side], { t: 'pvp_sync', side: ws.side, d });
  if (B.specs.size) forwardSpec(B, { t: 'spec_sync', battle: B.id, side: ws.side, d });
}
function onPvpHit(ws, m) {                                                         // 攻撃した側が、相手のMobへ与えたダメージを相手へ知らせる
  const B = ws.battle; if (!B || B.phase !== 'battle' || B.ended) return;
  if (!allowRate(ws, 'hit', 25)) return;
  const amount = Number(m.amount); if (!(amount > 0) || amount > 5000) return;
  const idx = m.idx | 0; if (idx < 0 || idx >= (B.picks[1 - ws.side] || []).length) return;
  send(B.players[1 - ws.side], { t: 'pvp_hit', idx, amount, src: m.src | 0, kind: String(m.kind || '').slice(0, 24) });
  if (B.specs.size) forwardSpec(B, { t: 'spec_hit', battle: B.id, side: 1 - ws.side, idx, amount });
}
function onPvpEvent(ws, m) {
  const B = ws.battle; if (!B || B.phase !== 'battle' || B.ended) return;
  const i = ws.side, k = String(m.k || ''), idx = m.idx | 0, mine = B.picks[i] || [];
  if (idx < 0 || idx >= mine.length) return;
  if (k === 'ko') {
    if (B.ko[i].has(idx)) return;
    B.ko[i].add(idx);
    const ev = { t: 'pvp_event', side: i, k: 'ko', idx };
    send(B.players[1 - i], ev); forwardSpec(B, { ...ev, t: 'spec_event', battle: B.id });
    const left = mine.length - B.ko[i].size;
    commentary(B, left === 0 ? 'wipe' : left === 1 ? 'last_mob' : 'ko', [B.infos[i].name, mine[idx].name || mine[idx].type, String(left)]);
    const lead = B.ko[0].size < B.ko[1].size ? 0 : B.ko[0].size > B.ko[1].size ? 1 : -1;
    if (lead !== B.lead && lead >= 0 && B.lead >= 0 && B.lead !== lead) commentary(B, 'comeback', [B.infos[lead].name]);
    B.lead = lead;
    if (left === 0) endBattle(B, 1 - i, 'wipe');
  } else if (k === 'send') {
    const ev = { t: 'pvp_event', side: i, k: 'send', idx };
    send(B.players[1 - i], ev); forwardSpec(B, { ...ev, t: 'spec_event', battle: B.id });
    commentary(B, 'send', [B.infos[i].name, mine[idx].name || mine[idx].type]);
  } else if (k === 'awaken' || k === 'skill') {
    const ev = { t: 'pvp_event', side: i, k, idx, skill: String(m.skill || '').slice(0, 32) };
    send(B.players[1 - i], ev); forwardSpec(B, { ...ev, t: 'spec_event', battle: B.id });
    commentary(B, k, [B.infos[i].name, mine[idx].name || mine[idx].type, String(m.skill || '').slice(0, 32)]);
  }
}
function teamHp(B, i) { const d = B.last[i]; return d && typeof d.hpf === 'number' ? d.hpf : 0; }

function timeoutBattle(B) {
  if (B.phase !== 'battle' || B.ended) return;
  const a = B.picks[0].length - B.ko[0].size, b = B.picks[1].length - B.ko[1].size;       // 生き残りの数 → 同数ならチーム残りHP割合
  let w = a > b ? 0 : b > a ? 1 : (teamHp(B, 0) > teamHp(B, 1) + 0.02 ? 0 : teamHp(B, 1) > teamHp(B, 0) + 0.02 ? 1 : -1);
  endBattle(B, w, 'time');
}
async function endBattle(B, winner, reason) {
  if (B.ended) return; B.ended = true; clearTimeout(B.timer);
  B.phase = 'ended';
  releaseBattleLocks(B);                      // レート計算（Redis待ち）より先に、双方の対戦中ロックを外す＝次の pvp_queue が busy で弾かれない
  let r = [{ counted: false }, { counted: false }];
  try { r = await applyRating(B, winner); } catch (e) { console.error('rating failed', e); }
  console.log(`pvp end: ${B.infos[0].name} vs ${B.infos[1].name} winner=${winner} reason=${reason} rating=${r.map(x => x.delta)}`);
  for (let i = 0; i < 2; i++) send(B.players[i], { t: 'pvp_end', battle: B.id, winner, you: i, reason, rating: r[i] });
  forwardSpec(B, { t: 'spec_end', battle: B.id, winner, reason, rating: r });
  for (const w of B.specs) w.spec = null;
  for (const w of B.players) if (w && w.battle === B) w.battle = null;
  B.specs.clear(); battles.delete(B.id); pushSpecList();
}
function abortBattle(B, reason) {
  if (B.ended) return; B.ended = true; clearTimeout(B.timer);
  releaseBattleLocks(B);
  for (const w of B.players) { if (w) { send(w, { t: 'pvp_abort', battle: B.id, reason }); if (w.battle === B) w.battle = null; } }
  for (const w of B.specs) { send(w, { t: 'spec_end', battle: B.id, winner: -1, reason, rating: [{}, {}] }); w.spec = null; }
  B.specs.clear(); battles.delete(B.id); pushSpecList();
}
function onPlayerGone(ws) {                                                         // 切断・退出
  dequeuePvp(ws);
  const B = ws.battle;
  if (B && !B.ended) {
    ws.battle = null;
    if (B.phase === 'battle') endBattle(B, 1 - ws.side, 'forfeit');
    else abortBattle(B, 'partner_left');
  }
  if (ws.spec) { ws.spec.specs.delete(ws); ws.spec = null; pushSpecList(); }
  leaveLobby(ws, true);
}

// ------------------------------------------------------------------ 世界観戦
function specList() {
  const rooms = [];
  for (const B of battles.values()) {
    if (B.phase !== 'battle') continue;
    const mk = i => { const p = pubPlayer(B.infos[i]); return { name: p.name, country: p.country, rating: p.rating, icon: B.icons[i] || (B.picks[i] && B.picks[i][0] ? B.picks[i][0].type : '') }; };
    rooms.push({ id: B.id, rule: B.rule, cost: B.cost, ranked: B.ranked, a: mk(0), b: mk(1), specs: B.specs.size, elapsed: Math.max(0, Math.round((now() - B.startedAt) / 1000)), ko: [B.ko[0].size, B.ko[1].size] });
  }
  rooms.sort((x, y) => (y.a.rating + y.b.rating) - (x.a.rating + x.b.rating));
  return rooms.slice(0, 100);
}
function pushSpecList(force) {
  const msg = { t: 'spec_list', rooms: specList() };
  const j = JSON.stringify(msg.rooms.map(r => ({ ...r, elapsed: 0 })));
  if (!force && j === specListJson) return;
  specListJson = j;
  for (const ws of clients) if (ws.info && ws.wantSpec) send(ws, msg);
}
function onSpecJoin(ws, m) {
  const B = battles.get(String(m.id || ''));
  if (!B || B.phase !== 'battle' || B.ended) return send(ws, { t: 'error', msg: 'spec_gone' });
  if (ws.battle) return send(ws, { t: 'error', msg: 'spec_busy' });
  if (B.players.includes(ws)) return;
  if (B.specs.size >= SPEC_MAX) return send(ws, { t: 'error', msg: 'spec_full' });
  if (ws.spec) { ws.spec.specs.delete(ws); }
  dequeuePvp(ws); leaveLobby(ws, true);
  ws.spec = B; B.specs.add(ws);
  send(ws, { t: 'spec_joined', battle: B.id, rule: B.rule, cost: B.cost, ranked: B.ranked, players: [pubPlayer(B.infos[0]), pubPlayer(B.infos[1])], picks: B.picks,
    minions: [0, 1].map(sd => [...B.minions[sd]].map(([k, bp]) => ({ k, bp }))), ko: [[...B.ko[0]], [...B.ko[1]]], last: B.last, startedAgoMs: Math.max(0, now() - B.startedAt) });
  commentary(B, 'join', [B.specs.size.toString()]);
  pushSpecList();
}
function onSpecLeave(ws) { if (ws.spec) { ws.spec.specs.delete(ws); ws.spec = null; pushSpecList(); } }
function onSpecCheer(ws, m) {
  const B = ws.spec; if (!B || B.ended || !allowRate(ws, 'cheer', 1200)) return;
  const side = m.side === 1 ? 1 : 0, kind = Math.max(0, Math.min(5, m.kind | 0));
  const msg = { t: 'cheer', battle: B.id, from: ws.info.name, side, kind };
  for (const w of B.players) send(w, msg);
  for (const w of B.specs) send(w, msg);
}

// ------------------------------------------------------------------ オンラインPvE協力タワー
const PVE_MODES = new Set(['normal10', 'normal20', 'endless', 'rush']);
function lobbyView(L) {
  return {
    code: L.code, mode: L.mode, max: L.max, isPublic: L.isPublic, state: L.state, host: L.host,
    members: L.members.map(w => ({ uuid: w.info.uuid, name: w.info.name, country: w.info.country, verified: w.info.verified, host: w.info.uuid === L.host, ready: L.ready.has(w.info.uuid),
      picks: (L.picks.get(w.info.uuid) || []).map(s => ({ type: s.type, name: s.name })), party: L.parties.get(w.info.uuid) || [] }))
  };
}
function pushLobby(L) { const v = { t: 'pve_lobby', lobby: lobbyView(L) }; for (const w of L.members) send(w, v); }
function newLobbyCode() { let c; do { c = 'P' + String(Math.floor(100000 + Math.random() * 900000)); } while (lobbies.has(c)); return c; }
function createLobby(ws, mode, max, isPublic) {
  leaveLobby(ws, true); dequeuePvp(ws);
  const L = { code: newLobbyCode(), host: ws.info.uuid, members: [ws], mode: PVE_MODES.has(mode) ? mode : 'normal10', max: Math.max(2, Math.min(PVE_MAX_PLAYERS, max | 0 || 4)), isPublic: !!isPublic,
    state: 'open', created: now(), ready: new Set(), picks: new Map(), parties: new Map(), common: [], seed: 0, progress: new Map(), cleared: new Map(), downed: new Set(), floor: 1, over: new Set(), timer: null };
  lobbies.set(L.code, L); ws.lobby = L;
  return L;
}
function joinLobby(ws, L) {
  if (L.state !== 'open') return send(ws, { t: 'error', msg: 'pve_started' });
  if (L.members.length >= L.max) return send(ws, { t: 'error', msg: 'pve_full' });
  if (L.members.includes(ws)) return;
  leaveLobby(ws, true); dequeuePvp(ws); onSpecLeave(ws);
  L.members.push(ws); ws.lobby = L;
  pushLobby(L);
}
function leaveLobby(ws, silent) {
  const L = ws.lobby; if (!L) return;
  ws.lobby = null;
  const i = L.members.indexOf(ws); if (i >= 0) L.members.splice(i, 1);
  const u = ws.info && ws.info.uuid;
  L.ready.delete(u); L.picks.delete(u); L.parties.delete(u);
  if (!silent) send(ws, { t: 'pve_left' });
  if (L.members.length === 0) { clearTimeout(L.timer); lobbies.delete(L.code); return; }
  if (L.host === u) L.host = L.members[0].info.uuid;
  if (L.state === 'planning') { L.state = 'open'; clearTimeout(L.timer); }
  if (L.state === 'open') pushLobby(L);
  else { for (const w of L.members) send(w, { t: 'pve_member_left', uuid: u, name: ws.info ? ws.info.name : '' }); L.downed.add(u); checkBarrier(L); if (L.members.length < 1) lobbies.delete(L.code); }
}
function cleanPveSlot(s) { return slotForBattle(s); }       // bp（骨格設計図）つき
function onPve(ws, m) {
  switch (m.t) {
    case 'pve_create': { const L = createLobby(ws, m.mode, m.max, m.isPublic); send(ws, { t: 'pve_created', lobby: lobbyView(L) }); pushPresenceSoon(); return; }
    case 'pve_join': {
      const L = lobbies.get(String(m.code || '').toUpperCase());
      if (!L) return send(ws, { t: 'error', msg: 'pve_not_found' });
      joinLobby(ws, L); pushPresenceSoon(); return;
    }
    case 'pve_quick': {
      const mode = PVE_MODES.has(m.mode) ? m.mode : null;
      let L = [...lobbies.values()].filter(x => x.state === 'open' && x.isPublic && x.members.length < x.max && (!mode || x.mode === mode))
        .sort((a, b) => b.members.length - a.members.length)[0];
      if (L) joinLobby(ws, L);
      else { L = createLobby(ws, mode || 'normal10', 4, true); send(ws, { t: 'pve_created', lobby: lobbyView(L) }); }
      pushPresenceSoon(); return;
    }
    case 'pve_leave': leaveLobby(ws, false); pushPresenceSoon(); return;
    default: break;
  }
  const L = ws.lobby; if (!L) return send(ws, { t: 'error', msg: 'pve_none' });
  const u = ws.info.uuid, host = L.host === u;
  switch (m.t) {
    case 'pve_set': {
      if (!host || L.state !== 'open') return;
      if (PVE_MODES.has(m.mode)) L.mode = m.mode;
      if (Number.isInteger(m.max)) L.max = Math.max(Math.max(2, L.members.length), Math.min(PVE_MAX_PLAYERS, m.max));
      if (typeof m.isPublic === 'boolean') L.isPublic = m.isPublic;
      pushLobby(L); pushPresenceSoon(); return;
    }
    case 'pve_party': {
      if (L.state !== 'open' || !Array.isArray(m.party) || m.party.length > 6) return;
      const party = [];
      for (const s of m.party) if (s && isId(s.type)) party.push({ slot: s.slot | 0, type: s.type, name: String(s.name || '').slice(0, 32), level: Math.max(1, Math.min(999, s.level | 0 || 1)) });
      L.parties.set(u, party); pushLobby(L); return;
    }
    case 'pve_pick': {
      if (L.state !== 'open') return;
      const slots = Array.isArray(m.slots) ? m.slots.map(cleanPveSlot) : [];
      if (slots.length < 1 || slots.length > PVE_MAX_PICKS || slots.some(s => !s) || new Set(slots.map(s => s.id)).size !== slots.length) return send(ws, { t: 'error', msg: 'invalid_pick' });
      L.picks.set(u, slots); L.ready.delete(u); pushLobby(L); return;
    }
    case 'pve_ready': {
      if (L.state !== 'open') return;
      if (m.v && !(L.picks.get(u) || []).length) return send(ws, { t: 'error', msg: 'pve_no_pick' });
      if (m.v) L.ready.add(u); else L.ready.delete(u);
      pushLobby(L); return;
    }
    case 'pve_kick': {
      if (!host || L.state !== 'open') return;
      const t = L.members.find(w => w.info.uuid === String(m.uuid || '') && w !== ws);
      if (t) { send(t, { t: 'pve_kicked' }); leaveLobby(t, true); pushLobby(L); pushPresenceSoon(); }
      return;
    }
    case 'pve_start': {
      if (!host || L.state !== 'open') return;
      if (L.members.length < 2) return send(ws, { t: 'error', msg: 'pve_need_two' });
      const notReady = L.members.filter(w => !L.ready.has(w.info.uuid)).map(w => w.info.name);
      if (notReady.length) return send(ws, { t: 'error', msg: 'pve_not_ready', who: notReady });
      L.state = 'planning';
      L.common = intersect(L.members.map(w => w.info.mods));
      L.commonSet = new Set(L.common);
      const n = L.members.length;
      L.scale = { players: n, hpMult: round2(1 + PVE_HP_PER_PLAYER * (n - 1)), countMult: round2(1 + PVE_COUNT_PER_PLAYER * (n - 1)) };
      L.seed = crypto.randomBytes(4).readInt32BE(0);
      // 敵・ボスの抽選はホストのクライアントが「共通MODのIDだけ」から行い、サーバーが全員の共通MODに入っているか検証してから全員へ配る
      send(ws, { t: 'pve_plan_request', code: L.code, mode: L.mode, common: L.common, scale: L.scale, seed: L.seed });
      for (const w of L.members) if (w !== ws) send(w, { t: 'pve_planning' });
      L.timer = setTimeout(() => { if (L.state === 'planning') { L.state = 'open'; pushLobby(L); for (const w of L.members) send(w, { t: 'error', msg: 'pve_plan_timeout' }); } }, PLAN_TIMEOUT_MS);
      pushPresenceSoon(); return;
    }
    case 'pve_plan': {
      if (!host || L.state !== 'planning') return;
      const plan = m.plan;
      if (!validPlan(L, plan)) { L.state = 'open'; clearTimeout(L.timer); pushLobby(L); return send(ws, { t: 'error', msg: 'pve_plan_invalid' }); }
      clearTimeout(L.timer);
      L.state = 'running'; L.plan = plan; L.floor = 1; L.startedAt = now();
      const members = L.members.map(w => ({ uuid: w.info.uuid, name: w.info.name, country: w.info.country, picks: L.picks.get(w.info.uuid) || [] }));
      console.log(`pve start: ${L.code} mode=${L.mode} players=${members.length} common=${L.common.length}`);
      for (const w of L.members) send(w, { t: 'pve_go', code: L.code, mode: L.mode, seed: L.seed, scale: L.scale, plan, members, common: L.common, host: L.host, startInMs: START_DELAY_MS });
      pushPresenceSoon(); return;
    }
    case 'pve_progress': {
      if (L.state !== 'running' || !allowRate(ws, 'pveprog', 400)) return;
      const d = { floor: m.floor | 0, hpf: Math.max(0, Math.min(1, Number(m.hpf) || 0)), alive: m.alive | 0 };
      L.progress.set(u, d);
      for (const w of L.members) if (w !== ws) send(w, { t: 'pve_progress', uuid: u, ...d });
      return;
    }
    case 'pve_sync': {
      if (L.state !== 'running' || !allowRate(ws, 'pvesync', 80)) return;
      const d = m.d; if (!d || typeof d !== 'object' || JSON.stringify(d).length > SYNC_MAX_CHARS) return;
      for (const w of L.members) if (w !== ws) send(w, { t: 'pve_sync', uuid: u, d });
      return;
    }
    case 'pve_clear': {                                                            // この階を突破した（全員が揃うまで次の階へ進まない）
      if (L.state !== 'running') return;
      const f = m.floor | 0; if (f !== L.floor) return;
      L.cleared.set(u, f);
      if (L.host === u) for (const w of L.members) if (w !== ws) send(w, { t: 'pve_force_clear', floor: f });      // ホストが突破した階は、ゲストに敵が残っていても同期クリア扱いにする（クリア待ちの固まり防止）
      checkBarrier(L);
      for (const w of L.members) if (w !== ws) send(w, { t: 'pve_mate_clear', uuid: u, name: ws.info.name, floor: f });
      return;
    }
    case 'pve_down': {                                                             // 全滅した（その人は待たない）
      if (L.state !== 'running') return;
      L.downed.add(u);
      for (const w of L.members) if (w !== ws) send(w, { t: 'pve_mate_down', uuid: u, name: ws.info.name, floor: L.floor });
      checkBarrier(L); return;
    }
    case 'pve_finish': {
      if (L.state !== 'running') return;
      L.over.add(u);
      if (L.members.every(w => L.over.has(w.info.uuid) || L.downed.has(w.info.uuid)) && L.over.size > 0) endLobby(L, String(m.result || 'fail'), m.floor | 0);
      return;
    }
    default: return;
  }
}
const round2 = x => Math.round(x * 100) / 100;
function validPlan(L, plan) {
  if (!plan || typeof plan !== 'object' || !Array.isArray(plan.floors) || plan.floors.length < 1 || plan.floors.length > PVE_MAX_FLOORS) return false;
  let total = 0;
  for (const f of plan.floors) {
    if (!f || !Array.isArray(f.enemies) || f.enemies.length > 24) return false;
    for (const e of f.enemies) { if (!e || !isId(e.type) || !L.commonSet.has(e.type) || !(e.count >= 1 && e.count <= 64)) return false; total += 1; }
    if (f.boss != null && (!isId(f.boss.type) || !L.commonSet.has(f.boss.type))) return false;     // ボスも全員の共通MOD（＋バニラ）から
  }
  return total < 5000 && JSON.stringify(plan).length < 200000;
}
function checkBarrier(L) {
  if (L.state !== 'running') return;
  const active = L.members.filter(w => !L.downed.has(w.info.uuid));
  if (active.length === 0) { endLobby(L, 'fail', L.floor); return; }
  if (active.every(w => L.cleared.get(w.info.uuid) === L.floor)) {
    L.floor++; L.cleared.clear();
    for (const w of L.members) send(w, { t: 'pve_next', floor: L.floor });
  }
}
function endLobby(L, result, floor) {
  if (L.state === 'over') return; L.state = 'over'; clearTimeout(L.timer);
  for (const w of L.members) { send(w, { t: 'pve_over', result, floor: floor || L.floor }); w.lobby = null; }
  lobbies.delete(L.code); pushPresenceSoon();
}
let presenceTimer = null;
function pushPresenceSoon() { if (presenceTimer) return; presenceTimer = setTimeout(() => { presenceTimer = null; broadcastPresence(); }, 400); }


// ------------------------------------------------------------------ リアルタイム高速リレー（SYNC_FRAME / HIT_EVENT / BOSS_SYNC / RAID_DAMAGE）
const RT_TYPES = new Set(['sync_frame', 'hit_event', 'boss_sync', 'raid_damage', 'anim_event', 'fx_event', 'blueprint_update', 'minion_sync']);
function dmgBudget(ws, amount, cap) {
  const t = now();
  if (!ws.dmgWin || t - ws.dmgWin.t > 1000) ws.dmgWin = { t, sum: 0 };
  ws.dmgWin.sum += amount;
  return ws.dmgWin.sum <= cap;
}
const num = (v, lim) => Math.max(-lim, Math.min(lim, Number(v) || 0));
/** プレイヤー・相棒Mobの状態フレーム。PvP: 相手＋観戦者へ / PvE: 同じロビーの他の全員へ。中身は検証せず（サイズ・頻度のみ）そのまま転送する */
function onSyncFrame(ws, m) {
  const f = m.f; if (!f || typeof f !== 'object') return;
  if (!allowRate(ws, 'frame', FRAME_MIN_MS)) return;
  if (JSON.stringify(f).length > FRAME_MAX_CHARS) return;
  const B = ws.battle;
  if (B && B.phase === 'battle' && !B.ended) {
    if (typeof f.hpf === 'number') B.last[ws.side] = { hpf: f.hpf };         // 時間切れの判定用
    const seq = ++B.seq[ws.side], ts = now();
    send(B.players[1 - ws.side], { t: 'sync_frame', side: ws.side, seq, ts, f });
    if (B.specs.size && (seq - 1) % SPEC_FRAME_DIV === 0) forwardSpec(B, { t: 'spec_frame', battle: B.id, side: ws.side, seq, ts, f });   // 観戦者へは間引いて送る（通信量の節約。受信側で補間する）
    return;
  }
  const L = ws.lobby;
  if (L && L.state === 'running') {
    const seq = ++ws.seq, ts = now();
    for (const w of L.members) if (w !== ws) send(w, { t: 'sync_frame', uuid: ws.info.uuid, seq, ts, f });
  }
}
/** PvP: 自分のMobが相手のプロキシに当てた攻撃。守る側（相手）のワールドの本物のMobへダメージ・ノックバック・エフェクトを適用させる */
function onHitEvent(ws, m) {
  const B = ws.battle; if (!B || B.phase !== 'battle' || B.ended) return;
  if (!allowRate(ws, 'hit', 8)) return;
  const dmg = Math.max(0, Number(m.dmg) || 0); if (dmg > HIT_MAX) return;
  const idx = m.idx | 0, atk = m.atk | 0;
  if (idx < 0 || idx >= (B.picks[1 - ws.side] || []).length) return;
  const kb = Array.isArray(m.kb) ? [num(m.kb[0], 4), num(m.kb[1], 4), num(m.kb[2], 4)] : [0, 0, 0];
  const fire = Math.max(0, Math.min(600, m.fire | 0));                                         // 炎上（tick）
  const eff = [];                                                                               // 状態異常（毒・移動速度低下など）
  if (Array.isArray(m.eff)) for (const e of m.eff.slice(0, 4)) if (e && NAME_RE.test(String(e.e || ''))) eff.push({ e: String(e.e), a: Math.max(0, Math.min(10, e.a | 0)), d: Math.max(1, Math.min(1200, e.d | 0)) });
  const hasMotion = kb.some(x => Math.abs(x) > 0.01);
  if (dmg <= 0 && !hasMotion && !fire && !eff.length) return;                                  // ダメージ0でも、吹き飛ばし・状態異常があれば通す
  if (dmg > 0 && !dmgBudget(ws, dmg, HIT_BUDGET_PER_SEC)) { ws.cheat++; return; }
  const out = { idx, dmg, atk: atk < 0 ? -1 : atk, skill: String(m.skill || '').slice(0, 32), kb, fx: Math.max(0, Math.min(8, m.fx | 0)), id: m.id | 0, fire, eff };
  send(B.players[1 - ws.side], { t: 'hit_event', ...out });
  if (B.specs.size) forwardSpec(B, { t: 'spec_hit_event', battle: B.id, side: 1 - ws.side, idx, dmg, fx: out.fx, skill: out.skill });
}
/** PvE（ホスト権威）: ホストのボスの状態を、他の全員へ */
function onBossSync(ws, m) {
  const L = ws.lobby; if (!L || L.state !== 'running' || L.host !== ws.info.uuid) return;
  if (!allowRate(ws, 'boss', FRAME_MIN_MS)) return;
  const b = m.b; if (!b || typeof b !== 'object' || JSON.stringify(b).length > 2000) return;
  const seq = ++ws.seq, ts = now();
  for (const w of L.members) if (w !== ws) send(w, { t: 'boss_sync', seq, ts, b });
}
/** PvE: ゲストがプロキシのボスに与えたダメージを、ホストへ（ホストのボス総HPに合算される） */
function onRaidDamage(ws, m) {
  const L = ws.lobby; if (!L || L.state !== 'running' || L.host === ws.info.uuid) return;
  const amount = Number(m.amount); if (!(amount > 0) || amount > 3000) return;
  if (!allowRate(ws, 'raid', 8)) return;
  if (!dmgBudget(ws, amount, RAID_BUDGET_PER_SEC)) { ws.cheat++; return; }
  const host = L.members.find(w => w.info.uuid === L.host); if (!host) return;
  send(host, { t: 'raid_damage', uuid: ws.info.uuid, name: ws.info.name, amount, skill: String(m.skill || '').slice(0, 32), id: m.id | 0 });
}


// ------------------------------------------------------------------ アニメ・エフェクト・効果音のイベント（anim_event / fx_event）
// 中身は「種類・対象スロット・名前・相対座標」だけの小さなメッセージ。検証して作り直したものだけを転送する（任意のJSONは通さない）。
const ANIM_KINDS = new Set(['swing', 'hurt', 'trig']);
const FX_KINDS = new Set(['bunny', 'skill', 'bash', 'impact', 'snd']);
const NAME_RE = /^[A-Za-z0-9_.:\/-]{1,96}$/;
const FX_NUMS = ['x', 'y', 'z', 'yaw', 'pitch', 's', 'sk', 'ph', 'w', 'ax', 'ay', 'az', 'bx', 'by', 'bz', 'i', 'd', 'v', 'p'];
/** 1秒あたりの個数の上限（超えた分は捨てる） */
function countWin(ws, key, max) {
  const t = now(); ws.cw = ws.cw || {};
  const w = ws.cw[key];
  if (!w || t - w.t > 1000) { ws.cw[key] = { t, n: 1 }; return true; }
  return ++w.n <= max;
}
/** 送り先: PvP＝相手＋観戦者 / PvE＝同じロビーの他の全員。out にはイベント本体を渡す */
function routeEvent(ws, type, specType, o) {
  const B = ws.battle;
  if (B && B.phase === 'battle' && !B.ended) {
    send(B.players[1 - ws.side], { t: type, side: ws.side, ...o });
    if (B.specs.size) forwardSpec(B, { t: specType, battle: B.id, side: ws.side, ...o });
    return;
  }
  const L = ws.lobby;
  if (L && L.state === 'running') for (const w of L.members) if (w !== ws) send(w, { t: type, uuid: ws.info.uuid, ...o });
}
/** 腕振り・被弾・GeckoLibのtriggerAnim（コントローラー名・アニメ名）。w = 相棒スロット(0〜63) / 64 = ボス / 65 = プレイヤー */
function onAnimEvent(ws, m) {
  if (!allowRate(ws, 'anim', EVENT_MIN_MS) || !countWin(ws, 'anim', 150)) return;
  const k = String(m.k || ''); if (!ANIM_KINDS.has(k)) return;
  const w = m.w | 0; if (w < 0 || w > 65) return;
  const o = { w, k };
  if (k === 'trig') {
    if (!NAME_RE.test(String(m.n || ''))) return;
    o.n = String(m.n);
    o.c = m.c == null || m.c === '' ? '' : (NAME_RE.test(String(m.c)) ? String(m.c) : null);
    if (o.c === null) return;
  }
  routeEvent(ws, 'anim_event', 'spec_anim_event', o);
}
/** 技のエフェクト（AAAParticles・残像・衝撃波・カメラシェイク）と効果音。座標はアリーナ中心からの相対座標 */
function onFxEvent(ws, m) {
  if (!allowRate(ws, 'fx', EVENT_MIN_MS) || !countWin(ws, 'fx', 120)) return;
  const k = String(m.k || ''); if (!FX_KINDS.has(k)) return;
  const o = { k };
  if (m.n != null) { if (!NAME_RE.test(String(m.n))) return; o.n = String(m.n); }
  if ((k === 'bunny' || k === 'snd') && !o.n) return;
  for (const f of FX_NUMS) if (m[f] != null) { const v = Number(m[f]); if (!Number.isFinite(v)) return; o[f] = Math.max(-1e4, Math.min(1e4, Math.round(v * 100) / 100)); }
  if (m.rush != null) o.rush = !!m.rush;
  if (k === 'snd') { o.c = ['master', 'music', 'record', 'weather', 'block', 'hostile', 'neutral', 'player', 'ambient', 'voice'].includes(m.c) ? m.c : 'hostile'; }
  routeEvent(ws, 'fx_event', 'spec_fx_event', o);
}


// ------------------------------------------------------------------ 骨格設計図の更新・取り巻きの同期（blueprint_update / minion_sync）
/** 第二形態などで当たり判定・形が変わったとき、持ち主のクライアントが骨格設計図を再抽出して送る → 相手・観戦者のホログラムを上書き */
function onBlueprintUpdate(ws, m) {
  const B = ws.battle; if (!B || B.phase !== 'battle' || B.ended) return;
  const w = m.w | 0, mine = B.picks[ws.side] || [];
  if (w < 0 || w >= mine.length || !validBp(m.bp)) return;
  if (!allowRate(ws, 'bpu', 250) || ++B.bpUpdates[ws.side] > 40) return;          // 1試合・1人あたり40回まで
  mine[w].bp = m.bp;
  // 第二形態・死後変化: 新しい表示名と最大HPも一緒に（相手・観戦者のプロキシの頭上の名前・HPバーの分母を更新する）
  const nm = typeof m.nm === 'string' ? m.nm.replace(/[\u0000-\u001f]/g, '').slice(0, 48) : '';
  const mhp = Number.isFinite(Number(m.mhp)) ? Math.max(0, Math.min(1e6, Number(m.mhp))) : 0;
  if (nm) mine[w].name = nm;
  send(B.players[1 - ws.side], { t: 'blueprint_update', side: ws.side, w, bp: m.bp, nm, mhp });
  if (B.specs.size) forwardSpec(B, { t: 'spec_blueprint_update', battle: B.id, side: ws.side, w, bp: m.bp, nm, mhp });
}
/** 召喚・周囲に湧く取り巻き。同時に4体まで（それ以上は捨てる）。座標・HP は20Hz、骨格設計図は最初と変形時だけ */
function onMinionSync(ws, m) {
  const B = ws.battle; if (!B || B.phase !== 'battle' || B.ended) return;
  if (!allowRate(ws, 'minion', FRAME_MIN_MS) || !Array.isArray(m.mn)) return;
  const map = B.minions[ws.side], out = [];
  for (const e of m.mn.slice(0, MINION_MAX)) {
    if (!e || !Number.isInteger(e.k) || e.k < 0 || e.k >= MINION_MAX) continue;
    if (!map.has(e.k) && map.size >= MINION_MAX) continue;
    const o = { k: e.k, ko: !!e.ko };
    if (e.t != null) { if (!NAME_RE.test(String(e.t))) continue; o.t = String(e.t); }
    for (const f of ['x', 'y', 'z', 'yaw', 'hp', 'mhp']) if (e[f] != null) { const v = Number(e[f]); if (!Number.isFinite(v)) continue; o[f] = Math.max(-1e4, Math.min(1e4, Math.round(v * 100) / 100)); }
    if (e.bp != null) { if (!validBp(e.bp)) continue; o.bp = e.bp; }
    if (typeof e.j === 'string' && e.j.length <= 700 && /^[A-Za-z0-9+\/=]*$/.test(e.j)) o.j = e.j;                                  // 関節（1バイト圧縮・Base64）
    else if (Array.isArray(e.j) && e.j.length <= 72 && e.j.every(v => Number.isInteger(v) && v >= -128 && v <= 127)) o.j = e.j;       // 旧形式（整数配列）
    if (!map.has(e.k)) map.set(e.k, null);
    if (o.bp) map.set(e.k, o.bp);
    if (o.ko) map.delete(e.k);
    out.push(o);
  }
  if (!out.length) return;
  send(B.players[1 - ws.side], { t: 'minion_sync', side: ws.side, mn: out });
  if (B.specs.size) forwardSpec(B, { t: 'spec_minion_sync', battle: B.id, side: ws.side, mn: out });
}

// ------------------------------------------------------------------ オンライン機能のメッセージ入口
async function handleOnline(ws, m) {
  const t = String(m.t || '');
  if (!t.startsWith('pvp_') && !t.startsWith('pve_') && !t.startsWith('spec_') && !t.startsWith('rank_') && !RT_TYPES.has(t) && t !== 'presence_sub' && t !== 'set_icon') return;
  if (!ws.info.proto || ws.info.proto < 2) return send(ws, { t: 'error', msg: 'old_client' });
  switch (t) {
    case 'presence_sub': ws.wantPresence = !!m.v; if (m.v) send(ws, presence()); return;
    case 'set_icon': { if (isId(m.icon)) { const p = profileOf(ws.info); p.icon = m.icon; } return; }
    case 'rank_get': return send(ws, rankPayload(ws.info.uuid));
    case 'pvp_queue': {
      const rule = m.rule === 'vanilla' ? 'vanilla' : 'all';
      const purged = purgeQueues(ws);                                                              // ① 古い待機エントリ（同じws・同じuuid）を全ルールから完全に削除
      let abandoned = '';
      if (ws.battle) {                                                                              // ② 前の試合の取り残し: 終了済みなら無条件で解除。まだ進行中なのに待機に入るなら、その試合は離脱（棄権）扱い
        const B0 = ws.battle; ws.battle = null;
        if (!B0.ended) { abandoned = B0.id; if (B0.phase === 'battle') endBattle(B0, 1 - ws.side, 'forfeit'); else abortBattle(B0, 'partner_left'); }
      }
      if (ws.spec) onSpecLeave(ws);
      ws.spec = null;
      leaveRoom(ws); dropFromQueue(ws); leaveLobby(ws, true);
      const key = pvpKey(rule);
      if (!pvpQueues.has(key)) pvpQueues.set(key, []);
      const icon = isId(m.icon) ? m.icon : '';
      if (icon) profileOf(ws.info).icon = icon;
      pvpQueues.get(key).push({ ws, since: now(), icon });
      ws.pvpQ = key;
      console.log(`pvp_queue from ${ws.info.name}: rule=${rule} purged=${purged} abandoned=${abandoned || '-'} queues=[${[...pvpQueues].map(([k, q]) => k + ':' + q.length).join(', ')}]`);
      send(ws, { t: 'pvp_queued', rule, cost: COST_CAP, rating: ratingOf(ws.info) });
      tryMatch(key, true); pushPresenceSoon(); return;
    }
    case 'pvp_local_end': {          // 自分のローカル試合だけ先に終わった（時間切れ・退場など）: 中継サーバーも、KOの数と残りHPで決着させる
      const B = ws.battle;
      if (B && B.phase === 'battle' && !B.ended && now() - B.startedAt > 15000) { console.log(`pvp local end reported by ${ws.info.name} -> evaluating`); timeoutBattle(B); }
      return;
    }
    case 'pvp_cancel': { dequeuePvp(ws); send(ws, { t: 'pvp_cancelled' }); pushPresenceSoon(); return; }
    case 'sync_frame': return onSyncFrame(ws, m);
    case 'hit_event': return onHitEvent(ws, m);
    case 'boss_sync': return onBossSync(ws, m);
    case 'raid_damage': return onRaidDamage(ws, m);
    case 'anim_event': return onAnimEvent(ws, m);
    case 'blueprint_update': return onBlueprintUpdate(ws, m);
    case 'minion_sync': return onMinionSync(ws, m);
    case 'fx_event': return onFxEvent(ws, m);
    case 'pvp_party': return onPvpParty(ws, m);
    case 'pvp_pick': return onPvpPick(ws, m);
    case 'pvp_sync': return onPvpSync(ws, m);
    case 'pvp_hit': return onPvpHit(ws, m);
    case 'pvp_event': return onPvpEvent(ws, m);
    case 'pvp_start_failed': {       // 片方のMODでアリーナの準備などに失敗した: 勝敗なしの無効試合にする（棄権負けにしない）
      const B = ws.battle; if (!B || B.ended) return;
      console.log(`pvp start failed by ${ws.info.name}: ${String(m.why || '').slice(0, 60)}`);
      return abortBattle(B, 'start_failed:' + String(m.why || '').replace(/[^A-Za-z0-9_(),=:]/g, '').slice(0, 40));
    }
    case 'pvp_forfeit': { const B = ws.battle; if (B && B.phase === 'battle') endBattle(B, 1 - ws.side, 'forfeit'); else if (B) abortBattle(B, 'partner_left'); return; }
    case 'spec_sub': { ws.wantSpec = !!m.v; if (m.v) send(ws, { t: 'spec_list', rooms: specList() }); return; }
    case 'spec_join': return onSpecJoin(ws, m);
    case 'spec_leave': return onSpecLeave(ws);
    case 'spec_cheer': return onSpecCheer(ws, m);
    default: if (t.startsWith('pve_')) return onPve(ws, m);
  }
}

// ------------------------------------------------------------------ 接続
const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ ok: true, durable: DURABLE && storageOk, storage: USE_REDIS ? 'redis' : (DATA_DIR ? 'file' : 'none'), online: clients.size, v: 2 }));
  } else if (req.url === '/rank') {                       // 世界ランキングTOP50（ブラウザや外部ツール用。読み取り専用）
    res.writeHead(200, { 'content-type': 'application/json; charset=utf-8', 'access-control-allow-origin': '*' });
    res.end(JSON.stringify({ top: topList(), total: rankSorted.length }));
  } else { res.writeHead(404); res.end(); }
});
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_PAYLOAD });
const clients = new Set();

wss.on('connection', ws => {
  ws.alive = true; ws.room = null; ws.info = null; ws.msgCount = 0; ws.lastChat = 0;
  ws.battle = null; ws.spec = null; ws.lobby = null; ws.pvpQ = null; ws.side = 0; ws.seq = 0; ws.dmgWin = null; ws.cheat = 0; ws.wantPresence = false; ws.wantSpec = false; ws.rl = {};
  ws.nonce = crypto.randomBytes(12).toString('hex');
  clients.add(ws);
  send(ws, { t: 'challenge', nonce: ws.nonce, durable: DURABLE && storageOk });
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', async data => {
    if (++ws.msgCount > 900) return ws.close(1008, 'rate');      // 10秒あたり900通まで（バトル中の同期を含む）
    let m; try { m = JSON.parse(data.toString()); } catch { return; }
    try { await handle(ws, m); } catch (e) { console.error('handler error', e); }
  });
  ws.on('close', () => {
    clients.delete(ws);
    dropFromQueue(ws);
    leaveRoom(ws);
    if (ws.info) onPlayerGone(ws);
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
      mods: new Set((Array.isArray(m.mods) ? m.mods : []).slice(0, 20000).map(String)),
      proto: Math.max(1, Math.min(9, parseInt(m.proto, 10) || 1))
    };
    { const pr = ranks.get(uuid); if (pr) { pr.name = vname; if (ws.info.country) pr.country = ws.info.country; } }
    console.log(`hello: ${vname} verified=${verified} country=${ws.info.country} mods=${ws.info.mods.size}`);
    send(ws, { t: 'welcome', durable: DURABLE && storageOk, verified, online: clients.size, proto: 2, features: ['pvp', 'pve', 'rank', 'spec'] });
    return send(ws, presence());
  }
  if (!ws.info) return send(ws, { t: 'error', msg: 'no_hello' });

  switch (m.t) {
    case 'room_create': {
      if (!enterTrade(ws)) return;
      leaveRoom(ws); dropFromQueue(ws);
      let code; do { code = String(Math.floor(100000 + Math.random() * 900000)); } while (rooms.has(code));
      const room = newRoom('code'); room.code = code; room.members = [ws, null]; ws.room = room; rooms.set(code, room);
      return send(ws, { t: 'room_created', code });
    }
    case 'room_join': {
      const room = rooms.get(String(m.code || ''));
      if (!room || room.mode !== 'code' || !room.members[0] || room.members[1] || room.members[0] === ws) return send(ws, { t: 'error', msg: 'room_not_found' });
      if (!enterTrade(ws)) return;
      leaveRoom(ws); dropFromQueue(ws);
      return pairUp(room, room.members[0], ws);
    }
    case 'queue': {
      if (!enterTrade(ws)) return;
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
    default: return handleOnline(ws, m);
  }
}
/** 交換を始める前に、PvPの待機・PvEロビー・観戦から抜ける（バトル中は入れない） */
function enterTrade(ws) {
  if (ws.battle) { send(ws, { t: 'error', msg: 'busy' }); return false; }
  dequeuePvp(ws); leaveLobby(ws, true); onSpecLeave(ws);
  return true;
}

// ------------------------------------------------------------------ 定期処理
setInterval(() => {
  for (const ws of clients) { ws.msgCount = 0; if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); }
  const t = now();
  for (const [id, tr] of trades) if (tr.state !== 'preparing' && t - tr.created > TRADE_KEEP_MS) trades.delete(id);
}, 10000);
setInterval(() => { for (const k of pvpQueues.keys()) tryMatch(k); }, 2000);                       // 待つほどレート差の許容が広がるので、定期的にも組み直す
setInterval(() => { broadcastPresence(); pushSpecList(true); }, 5000);
setInterval(() => { const t = now(); for (const [k, l] of pairHistory) { const r = l.filter(x => t - x < 3600 * 1000); if (r.length) pairHistory.set(k, r); else pairHistory.delete(k); } }, 600000);

async function start() {
  try { await loadState(); }
  catch (e) {
    console.error('state load failed — magical trade disabled until storage works', e);
    storageOk = false;
    const retry = setInterval(async () => { try { await loadState(); storageOk = true; clearInterval(retry); } catch (e2) { console.error('state retry failed', e2.message); } }, 15000);
  }
  server.listen(PORT, '0.0.0.0', () => console.log(`trade+online relay listening on :${PORT} (durable=${DURABLE && storageOk}, storage=${USE_REDIS ? 'redis' : DATA_DIR ? 'file' : 'none'})`));
}
process.on('unhandledRejection', e => console.error('unhandledRejection', e));    // 1回のエラーでサーバーが落ちないように
process.on('uncaughtException', e => console.error('uncaughtException', e));
if (require.main === module) start();
module.exports = { handle, clients, getDeposits: () => deposits, getResults: () => results, onPlayerGone, ranks, battles, lobbies, pvpQueues, tryMatch, presence, topList };   // （動作テスト用）
