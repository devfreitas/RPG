const express = require('express');
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const COLS = 21, ROWS = 12;
const MASTER = process.env.MASTER_PASSWORD || 'mestre123'; // senha do mestre
const UP_URL = process.env.UPSTASH_REDIS_REST_URL;
const UP_TOK = process.env.UPSTASH_REDIS_REST_TOKEN;
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const MAX_ROOMS = 50, MAX_SCENES = 10, MAX_TOKENS = 60;
const MAX_SCENE_IMG = 900000, MAX_TOKEN_IMG = 20000;

// armazenamento: Upstash Redis (se configurado) ou arquivos
const fileOf = k => path.join(DATA_DIR, k.replace(/[^\w.-]/g, '_') + '.json');
const store = (UP_URL && UP_TOK) ? {
  kind: 'upstash',
  async cmd(c) {
    const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOK }, body: JSON.stringify(c) });
    if (!r.ok) throw new Error('Upstash HTTP ' + r.status);
    return (await r.json()).result;
  },
  async get(k) { return (await this.cmd(['GET', k])) ?? null; },
  async set(k, v) { await this.cmd(['SET', k, v]); }
} : {
  kind: 'arquivo',
  async get(k) { try { return await fs.promises.readFile(fileOf(k), 'utf8'); } catch { return null; } },
  async set(k, v) { await fs.promises.mkdir(DATA_DIR, { recursive: true }); await fs.promises.writeFile(fileOf(k), v); }
};

const KEY = n => `rpg:v1:${n}`;
const IMG = (n, id) => `rpg:v1:${n}:img:${id}`;
const uid = () => crypto.randomUUID();

// app
const app = express();
app.use('/dados', express.static(path.join(__dirname,'public','dados'),{maxAge:'7d'}));
app.use(express.static('public'));
app.get('/healthz', (_, res) => res.send('ok'));
const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 3 * 1024 * 1024 });

const rooms = new Map();
function getRoom(name) {
  let r = rooms.get(name);
  if (r) return r;
  r = { name, clients: new Set(), scenes: [], current: null, tokens: [],
        init: { list: [], turnId: null, round: 1 }, images: new Map(), saveT: null, undo: [], rolls: [] };
  r.ready = load(r);
  rooms.set(name, r);
  return r;
}
async function load(r) {
  try {
    const raw = await store.get(KEY(r.name));
    if (raw) {
      const d = JSON.parse(raw);
      r.scenes = d.scenes || []; r.current = d.current; r.tokens = d.tokens || [];
      r.init = d.init || r.init;
    }
  } catch (e) { console.error('load', e.message); }
  if (!r.scenes.length) { const s = { id: uid(), name: 'Cenário 1', fog: [], tokens: [] }; r.scenes = [s]; r.current = s.id; }
  r.scenes.forEach(s => { if (!Array.isArray(s.tokens)) s.tokens = []; });
  if (!r.scenes.some(s => s.id === r.current)) r.current = r.scenes[0].id;
  if (r.tokens && r.tokens.length && !sceneOf(r).tokens.length) {
    sceneOf(r).tokens = r.tokens;
  }
  r.tokens = [];
  await loadImage(r, r.current);
}
async function loadImage(r, id) {
  if (r.images.has(id)) return r.images.get(id);
  let v = null; try { v = await store.get(IMG(r.name, id)); } catch (e) { console.error('img', e.message); }
  r.images.set(id, v || null); return v || null;
}
function save(r) { clearTimeout(r.saveT); r.saveT = setTimeout(() => flush(r), 800); }
async function flush(r) {
  clearTimeout(r.saveT);
  try { await store.set(KEY(r.name), JSON.stringify({ scenes: r.scenes.map(sc => sc.areas ? { ...sc, areas: sc.areas.filter(a => !a.exp) } : sc), current: r.current, tokens: r.tokens, init: r.init })); }
  catch (e) { console.error('save', e.message); }
}

const send = (ws, m) => ws.readyState === 1 && ws.send(JSON.stringify(m));
const broadcast = (r, m) => r.clients.forEach(c => send(c, m));
const clamp = (n, a, b) => Math.max(a, Math.min(b, Math.floor(Number(n) || 0)));
const clean = s => String(s || '').slice(0, 24).trim();
const okColor = c => /^#[0-9a-f]{6}$/i.test(c);
const okImg = (s, max) => typeof s === 'string' && s.startsWith('data:image/') && s.length < max;
const sceneOf = r => r.scenes.find(s => s.id === r.current);
const sceneTokens = r => { const s = sceneOf(r); return s ? (s.tokens || (s.tokens = [])) : []; };
const sceneList = (r, ws) => r.scenes.map(s => ({
  id: s.id, name: s.name,
  notes: ws && isMaster(ws) ? (s.notes || '') : undefined,
  tokens: ws && isMaster(ws) ? (s.tokens || []).map(t => ({ id: t.id, gid: t.gid || t.id, name: t.name, color: t.color })) : undefined
}));
const isMaster = ws => !MASTER || ws.master;
const sha = s => crypto.createHash('sha256').update(String(s)).digest();

const COND_OK = ['🤢','💀','😵','🔥','❄️','😴','🙈','🛡️','🩸','😱','⛓️','✨'];
const hashPid = p => crypto.createHash('sha256').update('pid:' + String(p || '')).digest('hex').slice(0, 24);
const canControl = (ws, t) => isMaster(ws) || !t.owner || t.owner === ws.pidHash;
// neblina real: peão nas casas cobertas não é enviado aos jogadores (o dono sempre vê o próprio peão)
const inFog = (r, t) => {
  const fog = sceneOf(r).fog; if (!fog || !fog.length) return false;
  const f = new Set(fog), z = t.size || 1;
  for (let dx = 0; dx < z; dx++) for (let dy = 0; dy < z; dy++) if (!f.has((t.row + dy) * COLS + t.col + dx)) return false;
  return true;
};
const canSee = (r, ws, t) => isMaster(ws) || t.owner === ws.pidHash || (!t.hidden && !inFog(r, t));
const visIds = (r, ws) => sceneTokens(r).filter(t => canSee(r, ws, t)).map(t => t.id).join(',');
const tokensFor = (r, ws, rec = true) => { if (rec) ws.visKey = visIds(r, ws); return sceneTokens(r).filter(t => canSee(r, ws, t)); };
// depois de mover peão ou mexer na neblina: quem passou a ver/deixou de ver recebe a lista nova
function syncVisibility(r, movedTok) {
  r.clients.forEach(c => {
    if (isMaster(c)) { if (movedTok) send(c, { type: 'moved', id: movedTok.id, col: movedTok.col, row: movedTok.row }); return; }
    if (visIds(r, c) !== c.visKey) { sendTokensTo(c, r); return; }
    if (movedTok && canSee(r, c, movedTok)) send(c, { type: 'moved', id: movedTok.id, col: movedTok.col, row: movedTok.row });
  });
}
function initFor(r, ws) {
  if (isMaster(ws)) return r.init;
  const vis = new Set(tokensFor(r, ws, false).map(t => t.id));
  return { ...r.init, list: r.init.list.filter(e => vis.has(e.id)), turnId: vis.has(r.init.turnId) ? r.init.turnId : null };
}
const sendTokensTo = (ws, r) => send(ws, { type: 'tokens', tokens: tokensFor(r, ws), init: initFor(r, ws) });
const sendScenes = r => r.clients.forEach(c => send(c, { type: 'scenes', scenes: sceneList(r, c), current: r.current }));
const sendTokens = r => { r.clients.forEach(c => sendTokensTo(c, r)); sendScenes(r); };
const sendInit = r => r.clients.forEach(c => send(c, { type: 'init', init: initFor(r, c) }));
const sendMoved = (r, t) => syncVisibility(r, t);
const pushUndo = (r, ws, e) => { r.undo.push({ actor: ws.pidHash, ...e }); if (r.undo.length > 80) r.undo.shift(); };
const tokSize = t => t.size || 1;

function rollDice(expr) {
  const s = String(expr || '').toLowerCase().replace(/\s+/g, '');
  if (!s || s.length > 60) return null;
  const re = /([+-]?)(?:(\d*)d(\d+)(?:k([hl])(\d+))?|(\d+))/y;
  let i = 0, total = 0, terms = 0, mod = 0; const parts = [], dice = [];
  while (i < s.length) {
    re.lastIndex = i; const m = re.exec(s);
    if (!m || m.index !== i) return null;
    i = re.lastIndex;
    if (++terms > 10 || (parts.length && !m[1])) return null;
    const sign = m[1] === '-' ? -1 : 1, pre = sign < 0 ? '-' : (parts.length ? '+' : '');
    if (m[3]) {
      const n = m[2] === '' ? 1 : +m[2], sides = +m[3];
      if (n < 1 || n > 50 || sides < 2 || sides > 1000) return null;
      const rolls = Array.from({ length: n }, () => crypto.randomInt(1, sides + 1));
      let keptIdx = rolls.map((_, x) => x);
      if (m[4]) { const k = +m[5]; if (k < 1 || k > n) return null; keptIdx = [...keptIdx].sort((a, b) => m[4] === 'h' ? rolls[b] - rolls[a] : rolls[a] - rolls[b]).slice(0, k); }
      total += sign * keptIdx.reduce((a, x) => a + rolls[x], 0);
      dice.push({ sides, rolls, kept: keptIdx, sign });
      parts.push(`${pre}${n}d${sides}${m[4] ? 'k' + m[4] + m[5] : ''}[${rolls.join(',')}]`);
    } else { const v = +m[6]; total += sign * v; mod += sign * v; parts.push(pre + v); }
  }
  return { total, detail: parts.join(' '), dice, mod };
}

const sendScene = r => r.clients.forEach(c => send(c, {
  type: 'scene', scenes: sceneList(r, c), current: r.current,
  image: r.images.get(r.current) || null, fog: sceneOf(r).fog, areas: sceneOf(r).areas || [],
  tokens: tokensFor(r, c), init: initFor(r, c)
}));

async function handle(r, ws, m) {
  const master = isMaster(ws);
  const find = id => sceneTokens(r).find(t => t.id === id);
  switch (m.type) {
    case 'auth': {
      if (!MASTER) return send(ws, { type: 'auth', master: true });
      if (++ws.tries > 8) return ws.close();
      const pw = typeof m.password === 'string' ? m.password : '';
      if (crypto.timingSafeEqual(sha(pw), sha(MASTER))) {
        ws.tries = 0; ws.master = true;
        send(ws, { type: 'auth', master: true });
        send(ws, stateMsg(r, ws));                       // envia tudo que só o mestre vê
      } else {
        const wasMaster = !!ws.master;
        ws.master = false;                                // senha errada nunca mantém/concede mestre
        send(ws, { type: 'auth', master: false });
        if (wasMaster) send(ws, stateMsg(r, ws));         // volta a visão de jogador
      }
      return;
    }

    case 'sessionStart':
      if (!master) return;
      r.sessionActive = true;
      broadcast(r, { type: 'session', active: true });
      return;

    case 'sessionEnd':
      if (!master) return;
      r.sessionActive = false;
      r.tokens = [];
      r.undo = [];
      r.scenes.forEach(s => { s.fog = []; s.tokens = []; });
      save(r);
      broadcast(r, { type: 'session', active: false });
      sendTokens(r);
      broadcast(r, { type: 'fog', fog: [] });
      return;

    // peões
    case 'addToken': {
      const toks = sceneTokens(r);
      if (!master && toks.some(t => t.owner === ws.pidHash)) return send(ws, { type: 'error', msg: 'Você já possui um personagem neste cenário.' });
      if (toks.length >= MAX_TOKENS) return send(ws, { type: 'error', msg: 'Limite de personagens atingido.' });
      const t = { id: uid(), name: clean(m.name) || '?', color: okColor(m.color) ? m.color : '#e74c3c',
                  col: 0, row: 0, size: 1, owner: ws.pidHash, ownerName: clean(m.owner) || 'Jogador' };
      t.gid = t.id;
      t.col = clamp(m.col, 0, COLS - 1); t.row = clamp(m.row, 0, ROWS - 1);
      if (okImg(m.img, MAX_TOKEN_IMG)) t.img = m.img;
      if (Number(m.hp) > 0) t.hp = t.maxHp = clamp(m.hp, 1, 9999);
      if (Number(m.pe) > 0) t.pe = t.maxPe = clamp(m.pe, 1, 9999);
      toks.push(t); sendTokens(r); save(r); return;
    }
    case 'moveToken': {
      const t = find(m.id); if (!t || !canControl(ws, t)) return;
      const pc = t.col, pr = t.row;
      t.col = clamp(m.col, 0, COLS - tokSize(t)); t.row = clamp(m.row, 0, ROWS - tokSize(t));
      if (pc !== t.col || pr !== t.row) pushUndo(r, ws, { t: 'move', id: t.id, col: pc, row: pr });
      sendMoved(r, t); save(r); return;
    }
    case 'editToken': {
      const t = find(m.id); if (!t || !canControl(ws, t)) return;
      if (m.name !== undefined) t.name = clean(m.name) || t.name;
      if (okColor(m.color)) t.color = m.color;
      if ('img' in m) { if (m.img === null) delete t.img; else if (okImg(m.img, MAX_TOKEN_IMG)) t.img = m.img; }
      if ('hp' in m) {
        pushUndo(r, ws, { t: 'hp', id: t.id, hp: t.hp, maxHp: t.maxHp });
        if (m.hp === null) { delete t.hp; delete t.maxHp; }
        else {
          t.hp = clamp(m.hp, -999, 9999);
          if (m.maxHp != null) t.maxHp = clamp(m.maxHp, 1, 9999);
          if (t.maxHp == null) t.maxHp = Math.max(1, t.hp);
        }
      }
      if ('pe' in m) {
        pushUndo(r, ws, { t: 'pe', id: t.id, pe: t.pe, maxPe: t.maxPe });
        if (m.pe === null) { delete t.pe; delete t.maxPe; }
        else {
          t.pe = clamp(m.pe, 0, 9999);
          if (m.maxPe != null) t.maxPe = clamp(m.maxPe, 1, 9999);
          if (t.maxPe == null) t.maxPe = Math.max(1, t.pe);
        }
      }
      if (Array.isArray(m.conds)) t.conds = [...new Set(m.conds)].filter(c => COND_OK.includes(c)).slice(0, 6);
      if ('size' in m) { t.size = clamp(m.size, 1, 3) || 1; t.col = clamp(t.col, 0, COLS - t.size); t.row = clamp(t.row, 0, ROWS - t.size); }
      sendTokens(r); save(r); return;
    }
    case 'hideToken': {
      if (!master) return; const t = find(m.id); if (!t) return;
      t.hidden = !!m.hidden; if (!t.hidden) delete t.hidden;
      sendTokens(r); save(r); return;
    }
    case 'freeToken': {
      if (!master) return; const t = find(m.id); if (!t) return;
      t.owner = null; t.ownerName = null; sendTokens(r); save(r); return;
    }
    case 'undo': {
      for (let i = r.undo.length - 1; i >= 0; i--) {
        const u = r.undo[i]; if (u.actor !== ws.pidHash) continue;
        r.undo.splice(i, 1);
        if (u.t === 'move') {
          const t = find(u.id); if (!t || !canControl(ws, t)) continue;
          t.col = u.col; t.row = u.row; sendMoved(r, t); save(r); return;
        }
        if (u.t === 'fog') {
          const sc = r.scenes.find(x => x.id === u.sid); if (!sc) continue;
          sc.fog = u.fog; if (sc.id === r.current) { broadcast(r, { type: 'fog', fog: sc.fog }); syncVisibility(r); } save(r); return;
        }
        if (u.t === 'pe') {
          const t = find(u.id); if (!t || !canControl(ws, t)) continue;
          if (u.pe === undefined) { delete t.pe; delete t.maxPe; } else { t.pe = u.pe; t.maxPe = u.maxPe; }
          sendTokens(r); save(r); return;
        }
        if (u.t === 'hp') {
          const t = find(u.id); if (!t || !canControl(ws, t)) continue;
          if (u.hp === undefined) { delete t.hp; delete t.maxHp; } else { t.hp = u.hp; t.maxHp = u.maxHp; }
          sendTokens(r); save(r); return;
        }
      }
      return send(ws, { type: 'toast', msg: 'Nada para desfazer.' });
    }
    case 'roll': {
      const res = rollDice(m.expr);
      if (!res) return send(ws, { type: 'error', msg: 'Expressão inválida. Exemplos: 1d20+5, 2d6+3, 2d20kh1' });
      const secret = !!m.secret && master;
      const entry = { id: uid(), who: clean(m.name) || 'Jogador', expr: String(m.expr).slice(0, 60), detail: res.detail, total: res.total, dice: res.dice, mod: res.mod, secret, ts: Date.now() };
      r.rolls.push(entry); if (r.rolls.length > 40) r.rolls.shift();
      r.clients.forEach(c => (!secret || isMaster(c)) && send(c, { type: 'roll', roll: entry }));
      return;
    }
    case 'ping': {
      const now = Date.now(); if (now - (ws.lastPing || 0) < 400) return; ws.lastPing = now;
      const fx = Math.max(0, Math.min(1, Number(m.fx) || 0)), fy = Math.max(0, Math.min(1, Number(m.fy) || 0));
      broadcast(r, { type: 'ping', fx, fy, who: clean(m.name) || 'Jogador' }); return;
    }

    // só mestre
    case 'removeToken': {
      if (!master) return;
      const sc = sceneOf(r);
      if (sc) sc.tokens = (sc.tokens || []).filter(t => t.id !== m.id);
      removeInit(r, m.id); sendTokens(r); save(r); return;
    }
    case 'setImage': {
      if (!master) return;
      if (!okImg(m.image, MAX_SCENE_IMG)) return send(ws, { type: 'error', msg: 'Imagem muito grande.' });
      r.images.set(r.current, m.image);
      broadcast(r, { type: 'image', id: r.current, image: m.image });
      try { await store.set(IMG(r.name, r.current), m.image); } catch (e) { console.error(e.message); send(ws, { type: 'error', msg: 'Não consegui salvar a imagem (ela some se o servidor reiniciar).' }); }
      return;
    }
    case 'clearImage': {
      if (!master) return;
      r.images.set(r.current, null); broadcast(r, { type: 'image', id: r.current, image: null });
      try { await store.set(IMG(r.name, r.current), ''); } catch {}
      return;
    }
    case 'addScene': {
      if (!master) return;
      if (r.scenes.length >= MAX_SCENES) return send(ws, { type: 'error', msg: 'Limite de cenários atingido.' });
      const s = { id: uid(), name: clean(m.name) || 'Cenário ' + (r.scenes.length + 1), fog: [], tokens: [] };
      r.scenes.push(s); r.current = s.id; r.images.clear(); r.images.set(s.id, null);
      sendScene(r); save(r); return;
    }
    case 'addArea': {
      if (!r.sessionActive && !master) return;
      const sc = sceneOf(r); const A = sc.areas || (sc.areas = []);
      const shape = ['circle', 'cone', 'line', 'square'].includes(m.shape) ? m.shape : null; if (!shape) return;
      const num = (v, lo, hi) => Math.max(lo, Math.min(hi, Math.round(Number(v) * 100) / 100 || 0));
      const a = { id: uid(), shape, x: num(m.x, 0, COLS), y: num(m.y, 0, ROWS), color: okColor(m.color) ? m.color : '#ff5c5c', owner: ws.pidHash, who: clean(m.who || '').slice(0, 20) };
      if (shape === 'square') { a.w = num(m.w, -COLS, COLS); a.h = num(m.h, -ROWS, ROWS); if (!a.w || !a.h) return; }
      else { a.len = num(m.len, 1, 30); if (!a.len) return; if (shape !== 'circle') a.a = num(m.a, -7, 7); }
      if (A.length >= 40) A.shift();
      if (m.ttl) { a.exp = Date.now() + 8000; setTimeout(() => { const i = A.findIndex(x => x.id === a.id); if (i >= 0) { A.splice(i, 1); if (sc.id === r.current) broadcast(r, { type: 'areas', areas: A }); } }, 8000); }
      A.push(a); broadcast(r, { type: 'areas', areas: A }); if (!m.ttl) save(r); return;
    }
    case 'clearAreas': {
      const sc = sceneOf(r); if (!sc.areas) return;
      sc.areas = sc.areas.filter(a => !master && a.owner !== ws.pidHash);       // mestre limpa tudo; jogador só as suas
      broadcast(r, { type: 'areas', areas: sc.areas }); save(r); return;
    }
    case 'setNotes': {
      if (!master) return;
      const s = r.scenes.find(s => s.id === m.id); if (!s) return;
      s.notes = String(m.notes || '').slice(0, 8000); if (!s.notes) delete s.notes;
      save(r); return;                                       // sem eco: quem digitou já tem o texto
    }
    case 'renameScene': {
      if (!master) return;
      const s = r.scenes.find(s => s.id === m.id); if (!s) return;
      s.name = clean(m.name) || s.name; sendScenes(r); save(r); return;
    }
    case 'deleteScene': {
      if (!master || r.scenes.length <= 1) return;
      const i = r.scenes.findIndex(s => s.id === m.id); if (i < 0) return;
      r.scenes.splice(i, 1);
      try { await store.set(IMG(r.name, m.id), ''); } catch {}
      if (r.current === m.id) { r.current = r.scenes[Math.max(0, i - 1)].id; r.images.clear(); await loadImage(r, r.current); sendScene(r); }
      else sendScenes(r);
      save(r); return;
    }
    case 'switchScene': {
      if (!master) return;
      const s = r.scenes.find(s => s.id === m.id); if (!s || s.id === r.current) return;
      r.current = s.id;
      await loadImage(r, s.id);
      for (const k of [...r.images.keys()]) if (k !== r.current) r.images.delete(k);
      sendScene(r); save(r); return;
    }
    case 'importTokens': {
      if (!master) return;
      const src = r.scenes.find(s => s.id === m.fromSceneId);
      const dst = sceneOf(r);
      if (!src || !dst || src.id === dst.id) return;
      const srcToks = src.tokens || [];
      const wanted = Array.isArray(m.ids) && m.ids.length ? new Set(m.ids) : null;
      const picked = wanted ? srcToks.filter(t => wanted.has(t.id)) : [...srcToks];
      if (!picked.length) return send(ws, { type: 'toast', msg: 'Nenhum personagem selecionado para trazer.' });
      const mode = ['duplicate', 'replace', 'move'].includes(m.mode) ? m.mode : 'duplicate';
      // identidade da persona entre cenários: gid (a mesma persona nunca aparece 2x no mesmo cenário)
      for (const t of srcToks) if (!t.gid) t.gid = t.id;
      dst.tokens = dst.tokens || [];
      for (const t of dst.tokens) if (!t.gid) t.gid = t.id;
      const cloneTok = t => ({ ...t, id: uid(), conds: Array.isArray(t.conds) ? [...t.conds] : undefined });
      let added = 0, updated = 0, skipped = 0;
      const movedIds = new Set();
      for (const t of picked) {
        const ex = dst.tokens.find(x => x.gid === t.gid);
        if (ex) {
          if (mode === 'replace') { Object.assign(ex, { ...cloneTok(t), id: ex.id }); updated++; }
          else skipped++;
          continue;
        }
        if (dst.tokens.length >= MAX_TOKENS) { skipped++; continue; }
        dst.tokens.push(mode === 'move' ? t : cloneTok(t));
        if (mode === 'move') movedIds.add(t.id);
        added++;
      }
      if (mode === 'move') src.tokens = srcToks.filter(t => !movedIds.has(t.id));
      sendTokens(r); save(r);
      send(ws, { type: 'toast', msg: [added && `${added} trazido(s)`, updated && `${updated} atualizado(s)`, skipped && `${skipped} já estava(m) neste cenário`].filter(Boolean).join(' · ') + ` (de "${src.name}")` });
      return;
    }
    case 'fog': {
      if (!master || !Array.isArray(m.cells)) return;
      pushUndo(r, ws, { t: 'fog', sid: r.current, fog: [...sceneOf(r).fog] });
      const set = new Set(sceneOf(r).fog);
      for (const c of m.cells.slice(0, COLS * ROWS)) { const i = clamp(c, 0, COLS * ROWS - 1); m.hidden ? set.add(i) : set.delete(i); }
      sceneOf(r).fog = [...set]; broadcast(r, { type: 'fog', fog: sceneOf(r).fog }); syncVisibility(r); save(r); return;
    }
    case 'fogAll': {
      if (!master) return;
      pushUndo(r, ws, { t: 'fog', sid: r.current, fog: [...sceneOf(r).fog] });
      sceneOf(r).fog = m.hidden ? Array.from({ length: COLS * ROWS }, (_, i) => i) : [];
      broadcast(r, { type: 'fog', fog: sceneOf(r).fog }); syncVisibility(r); save(r); return;
    }

    // iniciativa (só mestre)
    case 'initAdd': {
      if (!master || !find(m.id)) return;
      const v = Number(m.v); if (!Number.isFinite(v)) return;
      const L = r.init.list, e = L.find(e => e.id === m.id);
      if (e) e.v = v; else L.push({ id: m.id, v });
      L.sort((a, b) => b.v - a.v);
      if (!r.init.started || !r.init.turnId || !L.some(e => e.id === r.init.turnId)) r.init.turnId = L[0].id;
      sendInit(r); save(r); return;
    }
    case 'initRemove': if (!master) return; removeInit(r, m.id); sendInit(r); save(r); return;
    case 'initNext': {
      if (!master) return;
      const L = r.init.list; if (!L.length) return;
      const i = L.findIndex(e => e.id === r.init.turnId), n = (i + 1) % L.length;
      if (i >= 0 && n === 0) r.init.round++;
      r.init.started = true; r.init.turnId = L[n].id; sendInit(r); save(r); return;
    }
    case 'initClear':
      if (!master) return;
      r.init = { list: [], turnId: null, round: 1, started: false }; sendInit(r); save(r); return;
  }
}
function removeInit(r, id) {
  const L = r.init.list, i = L.findIndex(e => e.id === id); if (i < 0) return;
  L.splice(i, 1);
  if (r.init.turnId === id) r.init.turnId = L.length ? L[i % L.length].id : null;
  if (!L.length) { r.init.round = 1; r.init.started = false; }
}

const stateMsg = (room, ws) => ({ type: 'state', master: isMaster(ws), needsAuth: !!MASTER, sessionActive: !!room.sessionActive, scenes: sceneList(room, ws), current: room.current,
  image: room.images.get(room.current) || null, fog: sceneOf(room).fog, areas: sceneOf(room).areas || [], tokens: tokensFor(room, ws), init: initFor(room, ws), me: ws.pidHash,
  rolls: room.rolls.filter(x => !x.secret || isMaster(ws)) });

wss.on('connection', (ws, req) => {
  const raw = new URL(req.url, 'http://x').searchParams.get('sala') || 'mesa';
  const name = raw.replace(/[^\w-]/g, '').slice(0, 40) || 'mesa';
  if (!rooms.has(name) && rooms.size >= MAX_ROOMS) return ws.close(1013, 'cheio');
  ws.tries = 0; ws.master = false;
  ws.pidHash = hashPid(new URL(req.url, 'http://x').searchParams.get('pid') || uid());
  const room = getRoom(name);

  room.ready.then(() => {
    room.clients.add(ws);
    send(ws, stateMsg(room, ws));
  });
  ws.on('message', async raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    try { await room.ready; await handle(room, ws, m); } catch (e) { console.error('handle', e); }
  });
  ws.on('close', async () => {
    room.clients.delete(ws);
    if (room.clients.size === 0) { await flush(room); if (room.clients.size === 0 && rooms.get(name) === room) rooms.delete(name); }
  });
});
setInterval(() => wss.clients.forEach(c => c.readyState === 1 && c.ping()), 30000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Board na porta ${PORT} | armazenamento: ${store.kind} | mestre: ${MASTER ? 'com senha' : 'aberto'}`));
