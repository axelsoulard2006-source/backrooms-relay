// =====================================================================
//  Serveur Backrooms : comptes (sauvegardés dans un dépôt GitHub),
//  salons multijoueur (WebSocket) et, en option, le jeu lui-même.
//  Dépendance unique : ws.   Démarrage : npm start
//
//  Variables d'environnement (Render > Environment) :
//    GITHUB_TOKEN   jeton GitHub (fine-grained, accès "Contents: read & write" au dépôt de données)
//    GITHUB_REPO    ex. "pseudo/backrooms-comptes"   (dépôt PRIVÉ conseillé)
//    GITHUB_BRANCH  ex. "main" (défaut)
//    GITHUB_PATH    ex. "accounts.json" (défaut)
//    AUTH_SECRET    (optionnel) secret de signature des sessions
//    PORT           fourni par Render
//  Sans GITHUB_TOKEN, les comptes sont gardés dans data/accounts.json (local).
// =====================================================================
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const VERSION = 4;     // 4 : mode classé de la Bousculade (rang par saison, classement mondial)
//                       3 : reprise de session après une coupure (plus de joueur en double dans un salon)
const PORT = process.env.PORT || 8080;
const GH = {
  token: process.env.GITHUB_TOKEN || '',
  repo: process.env.GITHUB_REPO || '',
  branch: process.env.GITHUB_BRANCH || 'main',
  path: process.env.GITHUB_PATH || 'accounts.json',
};
const LOCAL_FILE = path.join(__dirname, 'data', 'accounts.json');
const GAME_DIR = (() => {
  const c = [process.env.GAME_DIR, path.join(__dirname, '..')].filter(Boolean);
  for (const d of c) if (fs.existsSync(path.join(d, 'index.html')) && fs.existsSync(path.join(d, 'js'))) return path.resolve(d);
  return null;
})();
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

/* ===================================================================
   STOCKAGE DES COMPTES
   =================================================================== */
const Store = {
  data: { v: 1, secret: '', users: {} },
  sha: null, dirty: false, saving: false, timer: null, mode: 'local', lastError: '', lastSave: 0,

  async load() {
    if (GH.token && GH.repo) {
      this.mode = 'github';
      try {
        const r = await ghGet();
        if (r) { this.data = r.json; this.sha = r.sha; log(`Comptes chargés depuis GitHub (${Object.keys(this.data.users || {}).length})`); }
        else log('Aucun fichier de comptes sur GitHub : il sera créé.');
      } catch (e) {
        this.lastError = String(e.message || e);
        log('ERREUR GitHub au chargement :', this.lastError);
        // on ne démarre pas avec une base vide qui écraserait la vraie : nouvel essai régulier
        this.blocked = true;
        setTimeout(() => this.retryLoad(), 15000);
      }
    } else {
      try { if (fs.existsSync(LOCAL_FILE)) this.data = JSON.parse(fs.readFileSync(LOCAL_FILE, 'utf8')); } catch (e) { log('Fichier local illisible :', e.message); }
      log(`Mode LOCAL (pas de GITHUB_TOKEN) : ${LOCAL_FILE}`);
    }
    this.data.users = this.data.users || {};
    if (!this.data.secret) { this.data.secret = crypto.randomBytes(32).toString('hex'); this.touch(); }
  },
  async retryLoad() {
    try { const r = await ghGet(); if (r) { this.data = r.json; this.sha = r.sha; } this.data.users = this.data.users || {}; if (!this.data.secret) this.data.secret = crypto.randomBytes(32).toString('hex'); this.blocked = false; this.lastError = ''; log('GitHub de nouveau accessible : comptes chargés.'); }
    catch (e) { this.lastError = String(e.message || e); setTimeout(() => this.retryLoad(), 30000); }
  },
  touch() { this.dirty = true; clearTimeout(this.timer); this.timer = setTimeout(() => this.flush(), 4000); },
  async flush() {
    if (!this.dirty || this.saving || this.blocked) return;
    this.saving = true; this.dirty = false;
    const body = JSON.stringify(this.data, null, 1);
    try {
      if (this.mode === 'github') {
        try { this.sha = await ghPut(body, this.sha); }
        catch (e) {
          if (e.status === 409 || e.status === 422) { const cur = await ghGet(); this.sha = cur ? cur.sha : null; this.sha = await ghPut(body, this.sha); }
          else throw e;
        }
      } else {
        fs.mkdirSync(path.dirname(LOCAL_FILE), { recursive: true });
        fs.writeFileSync(LOCAL_FILE + '.tmp', body); fs.renameSync(LOCAL_FILE + '.tmp', LOCAL_FILE);
      }
      this.lastSave = Date.now(); this.lastError = '';
    } catch (e) {
      this.lastError = String(e.message || e); log('ERREUR sauvegarde :', this.lastError);
      this.dirty = true; clearTimeout(this.timer); this.timer = setTimeout(() => this.flush(), 15000);
    } finally { this.saving = false; if (this.dirty && !this.timer) this.touch(); }
  },
};

const ghHeaders = extra => Object.assign({ Authorization: 'Bearer ' + GH.token, 'User-Agent': 'backrooms-server', 'X-GitHub-Api-Version': '2022-11-28' }, extra || {});
const ghUrl = () => `https://api.github.com/repos/${GH.repo}/contents/${encodeURIComponent(GH.path).replace(/%2F/g, '/')}`;
async function ghGet() {
  const r = await fetch(ghUrl() + '?ref=' + encodeURIComponent(GH.branch), { headers: ghHeaders({ Accept: 'application/vnd.github+json' }) });
  if (r.status === 404) return null;
  if (!r.ok) { const e = new Error('GitHub GET ' + r.status + ' ' + (await r.text()).slice(0, 200)); e.status = r.status; throw e; }
  const j = await r.json();
  let text;
  if (j.content && j.encoding === 'base64') text = Buffer.from(j.content, 'base64').toString('utf8');
  else { // fichier > 1 Mo : contenu brut
    const raw = await fetch(ghUrl() + '?ref=' + encodeURIComponent(GH.branch), { headers: ghHeaders({ Accept: 'application/vnd.github.raw' }) });
    if (!raw.ok) throw new Error('GitHub RAW ' + raw.status);
    text = await raw.text();
  }
  return { json: JSON.parse(text), sha: j.sha };
}
async function ghPut(body, sha) {
  const payload = { message: 'Sauvegarde des comptes ' + new Date().toISOString(), content: Buffer.from(body, 'utf8').toString('base64'), branch: GH.branch };
  if (sha) payload.sha = sha;
  const r = await fetch(ghUrl(), { method: 'PUT', headers: ghHeaders({ Accept: 'application/vnd.github+json', 'Content-Type': 'application/json' }), body: JSON.stringify(payload) });
  if (!r.ok) { const e = new Error('GitHub PUT ' + r.status + ' ' + (await r.text()).slice(0, 200)); e.status = r.status; throw e; }
  const j = await r.json();
  return j.content && j.content.sha;
}

/* ===================================================================
   COMPTES
   =================================================================== */
const secret = () => process.env.AUTH_SECRET || Store.data.secret;
const b64u = b => Buffer.from(b).toString('base64').replace(/=+$/, '').replace(/\+/g, '-').replace(/\//g, '_');
function makeToken(key, gen) { const p = b64u(JSON.stringify({ u: key, g: gen || 0, t: Date.now() })); return p + '.' + b64u(crypto.createHmac('sha256', secret()).update(p).digest()); }
function readToken(tok) {
  if (typeof tok !== 'string' || tok.indexOf('.') < 0) return null;
  const [p, s] = tok.split('.');
  const exp = b64u(crypto.createHmac('sha256', secret()).update(p).digest());
  if (s.length !== exp.length || !crypto.timingSafeEqual(Buffer.from(s), Buffer.from(exp))) return null;
  try { const o = JSON.parse(Buffer.from(p.replace(/-/g, '+').replace(/_/g, '/'), 'base64').toString('utf8')); const u = Store.data.users[o.u]; if (!u || (u.gen || 0) !== (o.g || 0)) return null; return o.u; } catch (e) { return null; }
}
const hashPass = (pass, salt) => new Promise((res, rej) => crypto.scrypt(pass, salt, 32, { N: 16384, r: 8, p: 1 }, (e, k) => e ? rej(e) : res(k.toString('hex'))));
const NAME_RE = /^[A-Za-z0-9_\-À-ÿ]{3,16}$/;
const keyOf = n => String(n).trim().toLowerCase();

function cleanProfile(p, name) {
  // garde-fous : la forme est contrôlée, les valeurs bornées
  p = (p && typeof p === 'object') ? p : {};
  const num = (v, a, b, d) => { v = Number(v); return Number.isFinite(v) ? Math.max(a, Math.min(b, Math.floor(v))) : d; };
  const strArr = (a, max) => Array.isArray(a) ? a.filter(x => typeof x === 'string' && x.length < 32).slice(0, max) : [];
  const st = p.stats && typeof p.stats === 'object' ? p.stats : {};
  const stats = {};
  for (const k of ['games', 'escapes', 'deaths', 'fuses', 'revives', 'downs', 'time', 'wins', 'items', 'solo', 'multi']) stats[k] = num(st[k], 0, 1e9, 0);
  stats.best = {}; if (st.best && typeof st.best === 'object') for (const k of Object.keys(st.best).slice(0, 90)) { const v = num(st.best[k], 0, 1e7, 0); if (v) stats.best[k.slice(0, 24)] = v; }
  const look = p.look && typeof p.look === 'object' ? p.look : {};
  const lk = {}; for (const k of ['skin', 'aura']) lk[k] = typeof look[k] === 'string' && look[k].length < 32 ? look[k] : null;
  if (!lk.skin) lk.skin = 'survivor';
  const inv = {}; if (p.inv && typeof p.inv === 'object') for (const k of Object.keys(p.inv).slice(0, 20)) if (k.length < 20) inv[k] = num(p.inv[k], 0, 99, 0);
  return {
    v: 1, name, points: num(p.points, 0, 1e8, 300), xp: num(p.xp, 0, 1e9, 0),
    stats, look: lk, ownedSkins: Array.from(new Set(['survivor', ...strArr(p.ownedSkins, 40)])), ownedAcc: strArr(p.ownedAcc, 60),
    inv, loadout: strArr(p.loadout, 3), title: typeof p.title === 'string' ? p.title.slice(0, 24) : '', created: num(p.created, 0, 1e14, Date.now()),
    daily: num(p.daily, 0, 1e14, 0), streak: num(p.streak, 0, 1000, 0), achievements: strArr(p.achievements, 80),
    arena: cleanArena(p.arena, num, strArr),
    asc: cleanAsc(p.asc, num),
    bz: cleanBz(p.bz, num, strArr),
  };
}
// BOUSCULADE : cosmétiques, quêtes du jour, passe de saison (le rang classé, lui, est calculé par le serveur)
function cleanBz(b, num, strArr) {
  b = b && typeof b === 'object' ? b : {};
  const sid = v => typeof v === 'string' && /^[a-z_0-9]{2,24}$/.test(v) ? v : '';
  const q = b.q && typeof b.q === 'object' ? b.q : {};
  return { hat: sid(b.hat), trail: sid(b.trail), win: sid(b.win), own: strArr(b.own, 120).filter(sid),
    q: { day: typeof q.day === 'string' ? q.day.slice(0, 10) : '', l: Array.isArray(q.l) ? q.l.slice(0, 4).filter(x => x && sid(x.id)).map(x => ({ id: x.id, p: num(x.p, 0, 1e6, 0), c: x.c ? 1 : 0 })) : [] },
    dj: (() => { const d = b.dj && typeof b.dj === 'object' ? b.dj : {}; return { day: typeof d.day === 'string' ? d.day.slice(0, 10) : '', t: num(d.t, 0, 1e7, 0), m: num(d.m, 0, 999, 0), n: num(d.n, 0, 1e6, 0) }; })(),
    sx: num(b.sx, 0, 1e9, 0), ss: typeof b.ss === 'string' ? b.ss.slice(0, 7) : '', got: num(b.got, 0, 1000, 0), st: (() => { const o = {}; if (b.st && typeof b.st === 'object') for (const k of Object.keys(b.st).slice(0, 30)) if (sid(k)) o[k] = num(b.st[k], 0, 1e9, 0); return o; })() };
}
/* ---------- BOUSCULADE : rang classé (saisons mensuelles) ---------- */
const SEASON = () => new Date().toISOString().slice(0, 7);
function partyRank(u) {
  const s = SEASON(); let p = u.party;
  if (!p || typeof p !== 'object') p = u.party = { rp: 0, w: 0, g: 0, best: 0, s };
  if (p.s !== s) { p.prev = { s: p.s, rp: p.rp }; p.rp = Math.floor(p.rp * 0.4); p.w = 0; p.g = 0; p.s = s; }   // nouvelle saison : on garde 40 % des points
  return p;
}
function rankView(u) { const p = partyRank(u); return { rp: p.rp, w: p.w, g: p.g, best: p.best, s: p.s, prev: p.prev || null }; }
function rankDelta(pos, tot, won) { if (won) return 45; tot = Math.max(2, Math.min(12, tot)); return Math.round(30 - (pos - 1) * (55 / (tot - 1))); }

// COLOSSES : L'ASCENSION — éclats d'âme, déblocages, paliers, records (formes et bornes contrôlées)
function cleanAsc(a, num) {
  a = a && typeof a === 'object' ? a : {};
  const u = {}; if (a.u && typeof a.u === 'object') for (const k of Object.keys(a.u).slice(0, 30)) if (/^[a-z_0-9]{2,16}$/.test(k)) u[k] = num(a.u[k], 0, 5, 0);
  const best = {}; if (a.best && typeof a.best === 'object') for (let p = 0; p <= 10; p++) if (a.best[p]) best[p] = num(a.best[p], 0, 15, 0);
  // niveau de chaque classe (xp) et nœuds de son arbre de compétences ; build choisi au village
  const ASC_CLS = ['chevalier', 'mage', 'archer', 'berserk', 'mutant'];   // garder synchro avec Q.CLASSES (js/arena/asc-classes.js du jeu)
  const sid = v => typeof v === 'string' && /^[a-z_0-9]{2,24}$/.test(v) ? v : null;
  const cls = {}, C = a.cls && typeof a.cls === 'object' ? a.cls : {};
  for (const k of ASC_CLS) { const c = C[k] && typeof C[k] === 'object' ? C[k] : {}, nodes = {}; if (c.nodes && typeof c.nodes === 'object') for (const id of Object.keys(c.nodes).slice(0, 200)) if (sid(id)) nodes[id] = num(c.nodes[id], 0, 5, 0); const pw = Array.isArray(c.pw) ? Array.from(new Set(c.pw.filter(sid))).slice(0, 80) : []; cls[k] = { xp: num(c.xp, 0, 1e9, 0), nodes, pw }; }
  const s = a.sel && typeof a.sel === 'object' ? a.sel : {};
  const sel = { cls: ASC_CLS.includes(s.cls) ? s.cls : null, kit: [0, 1, 2, 3].map(i => Array.isArray(s.kit) ? sid(s.kit[i]) : null), ult: sid(s.ult) };
  const qs = a.q && typeof a.q === 'object' ? a.q : {}, ql = L => Array.isArray(L) ? L.slice(0, 6).filter(x => x && sid(x.id)).map(x => ({ id: x.id, p: num(x.p, 0, 1e6, 0), c: x.c ? 1 : 0 })) : [];
  const q = { day: typeof qs.day === 'string' ? qs.day.slice(0, 10) : '', week: typeof qs.week === 'string' ? qs.week.slice(0, 10) : '', d: ql(qs.d), w: ql(qs.w) };
  const nmap = (x, max, lim) => { const out = {}; if (x && typeof x === 'object') for (const k of Object.keys(x).slice(0, lim)) if (sid(k)) out[k] = num(x[k], 0, max, 0); return out; };
  const wk0 = a.wk && typeof a.wk === 'object' ? a.wk : {}, wk = { key: typeof wk0.key === 'string' ? wk0.key.slice(0, 10) : '', fl: num(wk0.fl, 0, 9999, 0), t: num(wk0.t, 0, 1e7, 0) };
  return { sh: num(a.sh, 0, 1e8, 0), u, pal: num(a.pal, 0, 10, 0), best, runs: num(a.runs, 0, 1e8, 0), wins: num(a.wins, 0, 1e8, 0), fast: num(a.fast, 0, 1e7, 0), cls, sel, q,
    inf: num(a.inf, 0, 9999, 0), st: nmap(a.st, 1e9, 200), bes: nmap(a.bes, 1e9, 80), ach: nmap(a.ach, 1, 400), title: sid(a.title) || '', wk,
    vu: Array.isArray(a.vu) ? Array.from(new Set(a.vu.filter(sid))).slice(0, 120) : [] };   // pouvoirs essayés en course (réduction au Marchand d'Arcanes)
}

// jeu 2 (COLOSSES) : compétences possédées, équipement, statistiques (formes et bornes contrôlées)
function cleanArena(a, num, strArr) {
  a = a && typeof a === 'object' ? a : {};
  const id = v => typeof v === 'string' && /^[a-z_0-9]{2,24}$/.test(v) ? v : null;
  const owned = {}; if (a.owned && typeof a.owned === 'object') for (const k of Object.keys(a.owned).slice(0, 60)) { if (!id(k)) continue; const v = a.owned[k] || {}; owned[k] = { lv: num(v.lv, 1, 5, 1), xp: num(v.xp, 0, 100000, 0) }; }
  const equip = [0, 1, 2, 3].map(i => Array.isArray(a.equip) ? id(a.equip[i]) : null);
  const st = a.st && typeof a.st === 'object' ? a.st : {}, obj = (o, max) => { const out = {}; if (o && typeof o === 'object') for (const k of Object.keys(o).slice(0, max)) if (k.length < 32) out[k] = num(o[k], 0, 1e7, 0); return out; };
  return { owned, equip, ult: id(a.ult), weapon: id(a.weapon), free: num(a.free, 0, 5, 0), st: { boss: obj(st.boss, 10), best: obj(st.best, 40), duelW: num(st.duelW, 0, 1e7, 0), duelL: num(st.duelL, 0, 1e7, 0), botW: num(st.botW, 0, 1e7, 0) } };
}

const rate = new Map();
function limited(ip, kind, max, perMs) {
  const k = ip + '|' + kind, now = Date.now(); let r = rate.get(k);
  if (!r || now - r.t > perMs) { r = { t: now, n: 0 }; rate.set(k, r); }
  return ++r.n > max;
}
setInterval(() => { const now = Date.now(); for (const [k, r] of rate) if (now - r.t > 600000) rate.delete(k); }, 60000);

async function apiRegister(body, ip) {
  if (Store.blocked) return [503, { error: 'Base de comptes momentanément indisponible, réessaie dans une minute.' }];
  if (limited(ip, 'reg', 6, 600000)) return [429, { error: 'Trop de comptes créés, patiente un peu.' }];
  const name = String(body.name || '').trim(), pass = String(body.pass || '');
  if (!NAME_RE.test(name)) return [400, { error: 'Pseudo : 3 à 16 caractères (lettres, chiffres, _ ou -).' }];
  if (pass.length < 4 || pass.length > 72) return [400, { error: 'Mot de passe : 4 caractères minimum.' }];
  const key = keyOf(name);
  if (Store.data.users[key]) return [409, { error: 'Ce pseudo est déjà pris.' }];
  const salt = crypto.randomBytes(16).toString('hex');
  const hash = await hashPass(pass, salt);
  if (Store.data.users[key]) return [409, { error: 'Ce pseudo est déjà pris.' }];
  const profile = cleanProfile(body.profile || {}, name);
  Store.data.users[key] = { name, salt, hash, gen: 0, created: Date.now(), seen: Date.now(), profile };
  Store.touch();
  log('Nouveau compte :', name);
  return [200, { token: makeToken(key, 0), profile }];
}
async function apiLogin(body, ip) {
  if (Store.blocked) return [503, { error: 'Base de comptes momentanément indisponible, réessaie dans une minute.' }];
  if (limited(ip, 'login', 12, 300000)) return [429, { error: 'Trop d\'essais, patiente quelques minutes.' }];
  const key = keyOf(body.name || ''), u = Store.data.users[key];
  if (!u) return [404, { error: 'Compte introuvable.' }];
  const h = await hashPass(String(body.pass || ''), u.salt);
  if (h !== u.hash) return [401, { error: 'Mot de passe incorrect.' }];
  u.seen = Date.now(); Store.touch();
  return [200, { token: makeToken(key, u.gen || 0), profile: u.profile }];
}
function apiMe(key) { const u = Store.data.users[key]; u.seen = Date.now(); return [200, { profile: u.profile, rk: rankView(u) }]; }
function apiSave(key, body) {
  const u = Store.data.users[key];
  const s = JSON.stringify(body.profile || {}); if (s.length > 60000) return [413, { error: 'Profil trop gros.' }];
  u.profile = cleanProfile(body.profile, u.name); u.seen = Date.now(); Store.touch();
  return [200, { ok: true, profile: u.profile }];
}
async function apiPassword(key, body) {
  const u = Store.data.users[key];
  if ((await hashPass(String(body.old || ''), u.salt)) !== u.hash) return [401, { error: 'Ancien mot de passe incorrect.' }];
  const np = String(body.pass || ''); if (np.length < 4 || np.length > 72) return [400, { error: 'Mot de passe : 4 caractères minimum.' }];
  u.salt = crypto.randomBytes(16).toString('hex'); u.hash = await hashPass(np, u.salt); u.gen = (u.gen || 0) + 1; Store.touch();
  return [200, { token: makeToken(key, u.gen) }];
}
let lbCache = null, lbTime = 0;
function apiLeaderboard() {
  if (lbCache && Date.now() - lbTime < 20000) return [200, lbCache];
  const all = Object.values(Store.data.users).map(u => ({ name: u.name, xp: u.profile.xp || 0, escapes: (u.profile.stats || {}).escapes || 0, games: (u.profile.stats || {}).games || 0, fuses: (u.profile.stats || {}).fuses || 0, revives: (u.profile.stats || {}).revives || 0, skin: (u.profile.look || {}).skin || 'survivor' }));
  const top = k => all.slice().sort((a, b) => b[k] - a[k]).slice(0, 50);
  const now = new Date(), wd = (now.getUTCDay() + 6) % 7, mon = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() - wd)), wkey = mon.toISOString().slice(0, 10);
  const ascU = Object.values(Store.data.users).map(u => ({ name: u.name, a: (u.profile && u.profile.asc) || {} }));
  const ascInf = ascU.filter(x => x.a.inf > 0).map(x => ({ name: x.name, fl: x.a.inf })).sort((p, q) => q.fl - p.fl).slice(0, 30);
  const ascWk = ascU.filter(x => x.a.wk && x.a.wk.key === wkey && x.a.wk.fl > 0).map(x => ({ name: x.name, fl: x.a.wk.fl, t: x.a.wk.t })).sort((p, q) => q.fl - p.fl || p.t - q.t).slice(0, 30);
  const ss = SEASON(), bz = Object.values(Store.data.users).filter(u => u.party && u.party.s === ss && u.party.g > 0).map(u => ({ name: u.name, rp: u.party.rp, w: u.party.w, g: u.party.g, skin: (u.profile.look || {}).skin || 'survivor' })).sort((a, b) => b.rp - a.rp || b.w - a.w).slice(0, 50);
  const today = new Date().toISOString().slice(0, 10), bzDay = Object.values(Store.data.users).filter(u => u.profile && u.profile.bz && u.profile.bz.dj && u.profile.bz.dj.day === today && u.profile.bz.dj.t > 0).map(u => ({ name: u.name, t: u.profile.bz.dj.t })).sort((a, b) => a.t - b.t).slice(0, 30);
  lbCache = { bzDay: { day: today, top: bzDay }, bz: { season: ss, top: bz }, xp: top('xp'), escapes: top('escapes'), revives: top('revives'), total: all.length, asc: { week: wkey, inf: ascInf, wk: ascWk } }; lbTime = Date.now();
  return [200, lbCache];
}

/* ===================================================================
   HTTP (API + fichiers du jeu)
   =================================================================== */
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'application/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg', '.webp': 'image/webp', '.gif': 'image/gif', '.svg': 'image/svg+xml', '.json': 'application/json', '.ico': 'image/x-icon', '.mp3': 'audio/mpeg', '.ogg': 'audio/ogg', '.wav': 'audio/wav', '.woff2': 'font/woff2' };
function cors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  res.setHeader('Access-Control-Max-Age', '86400');
}
function json(res, code, obj) { cors(res); res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }); res.end(JSON.stringify(obj)); }
function readBody(req) {
  return new Promise((resolve, reject) => {
    let size = 0; const chunks = [];
    req.on('data', c => { size += c.length; if (size > 64000) { reject(new Error('trop gros')); req.destroy(); } else chunks.push(c); });
    req.on('end', () => { try { resolve(chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) : {}); } catch (e) { reject(e); } });
    req.on('error', reject);
  });
}
function serveStatic(req, res, urlPath) {
  if (!GAME_DIR) { cors(res); res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' }); res.end('Backrooms server OK (v' + VERSION + ')'); return; }
  let p = decodeURIComponent(urlPath.split('?')[0]);
  if (p === '/' || p === '') p = '/index.html';
  const parts = p.split('/').filter(Boolean);
  if (parts.some(s => s.startsWith('.') || s === 'server' || s === 'node_modules')) { res.writeHead(404); res.end('404'); return; }
  const file = path.join(GAME_DIR, ...parts);
  if (!file.startsWith(GAME_DIR)) { res.writeHead(403); res.end(); return; }
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) { res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('404'); return; }
    const ext = path.extname(file).toLowerCase();
    res.writeHead(200, { 'Content-Type': MIME[ext] || 'application/octet-stream', 'Cache-Control': ['.html', '.js', '.css', '.json'].includes(ext) ? 'no-cache' : 'public, max-age=3600', 'Last-Modified': st.mtime.toUTCString(), 'Access-Control-Allow-Origin': '*' });
    fs.createReadStream(file).pipe(res);
  });
}

const server = http.createServer(async (req, res) => {
  const url = req.url || '/', ip = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
  if (req.method === 'OPTIONS') { cors(res); res.writeHead(204); res.end(); return; }
  try {
    if (url.startsWith('/health')) return json(res, 200, { ok: true, v: VERSION, online: clients.size, rooms: rooms.size, playing: [...rooms.values()].filter(r => r.state === 'game').length, accounts: Object.keys(Store.data.users).length, storage: Store.mode, storageOk: !Store.lastError, game: !!GAME_DIR });
    if (url.startsWith('/api/')) {
      const route = url.split('?')[0];
      if (req.method === 'GET' && route === '/api/leaderboard') { const [c, o] = apiLeaderboard(); return json(res, c, o); }
      const auth = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
      if (req.method === 'GET' && route === '/api/me') { const k = readToken(auth); if (!k) return json(res, 401, { error: 'Session expirée, reconnecte-toi.' }); const [c, o] = apiMe(k); return json(res, c, o); }
      if (req.method !== 'POST') return json(res, 405, { error: 'Méthode non autorisée' });
      const body = await readBody(req);
      if (route === '/api/register') { const [c, o] = await apiRegister(body, ip); return json(res, c, o); }
      if (route === '/api/login') { const [c, o] = await apiLogin(body, ip); return json(res, c, o); }
      const k = readToken(auth); if (!k) return json(res, 401, { error: 'Session expirée, reconnecte-toi.' });
      if (route === '/api/save') { const [c, o] = apiSave(k, body); return json(res, c, o); }
      if (route === '/api/password') { const [c, o] = await apiPassword(k, body); return json(res, c, o); }
      return json(res, 404, { error: 'Route inconnue' });
    }
    if (req.method !== 'GET' && req.method !== 'HEAD') { res.writeHead(405); res.end(); return; }
    serveStatic(req, res, url);
  } catch (e) {
    log('Erreur HTTP', e.message);
    json(res, 500, { error: 'Erreur serveur' });
  }
});

/* ===================================================================
   SALONS (WebSocket)
   =================================================================== */
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });
const clients = new Map();          // id -> client
const rooms = new Map();            // code -> room
const CODE_CH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
// les cartes et difficultés sont décrites côté client : le serveur accepte tout identifiant simple
// (ainsi, ajouter une carte, un boss ou un mode ne demande plus de redéployer le serveur)
const ID_RE = /^[a-z0-9_]{1,24}$/;
const MAPS = { includes: v => typeof v === 'string' && ID_RE.test(v) }, DIFFS = { includes: v => typeof v === 'string' && ID_RE.test(v) };
let nextId = 1;

const send = (c, o) => { try { if (c && c.ws.readyState === 1) c.ws.send(typeof o === 'string' ? o : JSON.stringify(o)); } catch (e) {} };
function newCode() { for (;;) { let s = ''; for (let i = 0; i < 4; i++) s += CODE_CH[crypto.randomInt(CODE_CH.length)]; if (!rooms.has(s)) return s; } }
const cleanName = n => (String(n || '').replace(/[^\wÀ-ÿ \-.]/g, '').trim().slice(0, 16) || 'Survivant');
const cleanLook = l => { const o = {}; l = l && typeof l === 'object' ? l : {}; for (const k of ['skin', 'aura']) o[k] = typeof l[k] === 'string' && l[k].length < 32 ? l[k] : null; o.skin = o.skin || 'survivor'; return o; };

function roomView(r) {
  return {
    code: r.code, name: r.name, host: r.host, state: r.state, map: r.map, amap: r.amap || null, diff: r.diff, max: r.max, priv: r.priv, round: r.round, teams: r.teams || {}, ranked: !!r.ranked, created: r.created, now: Date.now(),
    players: r.order.map(id => { const c = clients.get(id); return c ? { id, name: c.name, look: c.look, level: c.level, ready: !!r.ready[id], acc: !!c.account } : null; }).filter(Boolean),
  };
}
function roomList() {
  return [...rooms.values()].filter(r => !r.priv).map(r => ({ code: r.code, name: r.name, hostName: (clients.get(r.host) || {}).name || '?', n: r.order.length, max: r.max, map: r.map, diff: r.diff, state: r.state, ranked: !!r.ranked }))
    .sort((a, b) => (a.state === 'lobby' ? 0 : 1) - (b.state === 'lobby' ? 0 : 1) || b.n - a.n).slice(0, 60);
}
/* présence par jeu (écran d'accueil) : qui joue à quoi. Un joueur dans un salon compte pour le jeu du salon,
   sinon pour le jeu dont il parcourt les menus (message « where »). */
const GAMES = ['backrooms', 'colosses', 'portes', 'bousculade', 'blocs'];
// salons : map « a_… » COLOSSES, « d_… » Les Portes, « p_… » Bousculade, « b_… » Blocaria, le reste Backrooms
const gameOfRoom = r => /^a_/.test(r.map) ? 'colosses' : (/^d_/.test(r.map) || String(r.name || '').includes('⁣')) ? 'portes' : /^p_/.test(r.map) ? 'bousculade' : /^b_/.test(r.map) ? 'blocs' : 'backrooms';
function presence() {
  const out = {}; for (const g of GAMES) out[g] = [];
  for (const c of clients.values()) {
    if (c.gone || !c.hello) continue;
    const r = c.room && rooms.get(c.room), g = r ? gameOfRoom(r) : c.game;
    if (!g || !out[g]) continue;
    out[g].push({ n: c.name, s: r ? (r.state === 'game' ? 'game' : 'lobby') : 'menu' });
  }
  for (const g of GAMES) out[g] = out[g].sort((a, b) => a.n.localeCompare(b.n)).slice(0, 60);
  return out;
}
function broadcastRoom(r, extra) { const v = { t: 'room', room: roomView(r) }; if (extra) Object.assign(v, extra); const s = JSON.stringify(v); r.order.forEach(id => send(clients.get(id), s)); }
function toRoom(r, o, exceptId) { const s = JSON.stringify(o); r.order.forEach(id => { if (id !== exceptId) send(clients.get(id), s); }); }

function leaveRoom(c, reason) {
  const r = c.room && rooms.get(c.room); c.room = null;
  if (!r) return;
  r.order = r.order.filter(id => id !== c.id); delete r.ready[c.id]; if (r.teams) delete r.teams[c.id];
  if (!r.order.length) { rooms.delete(r.code); log('Salon fermé', r.code); return; }
  toRoom(r, { t: 'left', id: c.id, name: c.name, reason: reason || 'quit' });
  if (r.host === c.id) {
    r.host = r.order[0];
    if (r.state === 'game') { r.state = 'lobby'; r.ready = {}; toRoom(r, { t: 'abort', msg: 'L\'hôte a quitté la partie.' }); }
    toRoom(r, { t: 'sys', m: (clients.get(r.host) || {}).name + ' est maintenant l\'hôte.' });
  }
  broadcastRoom(r);
}
function joinRoom(c, r) {
  if (c.room) leaveRoom(c);
  if (r.order.length >= r.max) return send(c, { t: 'error', code: 'full', msg: 'Ce salon est plein.' });
  if (r.state === 'game') return send(c, { t: 'error', code: 'ingame', msg: 'Partie en cours : attends la fin de la manche.' });
  if (r.banned.has(c.ip + '|' + c.name)) return send(c, { t: 'error', code: 'kicked', msg: 'Tu as été exclu de ce salon.' });
  r.order.push(c.id); c.room = r.code;
  broadcastRoom(r);
  toRoom(r, { t: 'sys', m: c.name + ' a rejoint le salon.' }, c.id);
}

/* reprise de session : chaque onglet envoie un identifiant stable (sid). Une coupure réseau ne fait plus quitter le salon
   tout de suite : le joueur garde sa place GRACE_MS ; s'il se reconnecte à temps (même sid), il reprend le même identifiant,
   le même salon et la partie continue. Avant : il était retiré aussitôt, puis revenait comme un NOUVEAU joueur — et si
   l'ancienne connexion « fantôme » n'était pas encore détectée, il apparaissait deux fois dans le salon. */
const GRACE_MS = 25000;
const cleanSid = s => (typeof s === 'string' && /^[A-Za-z0-9]{8,40}$/.test(s)) ? s : null;
/* ---------- le village (accueil de l'Ascension) : tous les joueurs présents s'y voient ---------- */
const village = new Map();         // id -> client présent au village
const VMAX = 40;
const vnum = (v, a, b) => { v = Number(v); return Number.isFinite(v) ? Math.max(a, Math.min(b, Math.round(v * 100) / 100)) : 0; };
const vview = c => ({ id: c.id, n: c.name, look: c.look, lv: c.level, x: c.vil.x, y: c.vil.y, z: c.vil.z, r: c.vil.r, a: c.vil.a });
// plusieurs « mondes » partagés : le village de l'Ascension ('asc') et la ville des jeux ('city')
function vbroadcast(from, o) { const s = JSON.stringify(o), w = (clients.get(from) || {}).vw; village.forEach((v, id) => { if (id !== from && v.vw === w) send(v, s); }); }
function villageLeave(c) { if (!village.has(c.id)) return; village.delete(c.id); c.vil = null; vbroadcast(c.id, { t: 'vleave', id: c.id }); }
function dropClient(c, reason) { clearTimeout(c.goneTimer); c.goneTimer = null; villageLeave(c); leaveRoom(c, reason); clients.delete(c.id); }

wss.on('connection', (ws, req) => {
  let c = { id: 'p' + (nextId++).toString(36), ws, name: 'Survivant', look: cleanLook(), level: 1, account: false, room: null, alive: true, ip: (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim(), bucket: 200, bt: Date.now(), sid: null };
  clients.set(c.id, c);
  ws.on('pong', () => { c.alive = true; });
  ws.on('message', raw => {
    c.alive = true;
    // limitation de débit (jeton seau : 200 msg, +90/s)
    const now = Date.now(); c.bucket = Math.min(200, c.bucket + (now - c.bt) * 0.09); c.bt = now;
    if (--c.bucket < 0) return;
    let m; try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    const r = c.room ? rooms.get(c.room) : null;
    switch (m.t) {
      case 'hello': {
        const sid = cleanSid(m.sid);
        // même onglet déjà connu (connexion précédente coupée ou fantôme) : on reprend sa place au lieu d'en créer une 2e
        let resumed = false;
        if (sid) for (const o of clients.values()) {
          if (o === c || o.sid !== sid) continue;
          const oldWs = o.ws;
          clearTimeout(o.goneTimer); o.goneTimer = null; o.gone = 0;
          clients.delete(c.id);
          o.ws = ws; o.alive = true; o.ip = c.ip; o.bucket = c.bucket; o.bt = c.bt;
          c = o; resumed = !!o.room;
          if (oldWs && oldWs !== ws) { try { oldWs.terminate(); } catch (e) {} }
          break;
        }
        c.sid = sid; c.hello = true;
        c.name = cleanName(m.name); c.look = cleanLook(m.look); c.level = Math.max(1, Math.min(999, m.level | 0 || 1));
        if (m.token) { const k = readToken(m.token); if (k) { c.account = true; c.key = k; c.name = Store.data.users[k].name; } }
        send(c, { t: 'welcome', id: c.id, v: VERSION, online: clients.size, rooms: roomList(), resumed, rk: c.key && Store.data.users[c.key] ? rankView(Store.data.users[c.key]) : null });
        if (resumed) { const rr = rooms.get(c.room); if (rr) { send(c, { t: 'room', room: roomView(rr) }); toRoom(rr, { t: 'sys', m: c.name + ' est de retour.' }, c.id); } }
        break;
      }
      case 'ping': send(c, { t: 'pong', c: m.c, online: clients.size }); break;
      case 'api': {   // même API que /api/* mais par le WebSocket (réseaux d'école où le fetch HTTPS est filtré)
        const q = m.q, route = String(m.path || ''), body = (m.body && typeof m.body === 'object') ? m.body : {}, k = m.token ? readToken(String(m.token)) : null;
        const reply = ([code, o]) => send(c, { t: 'apir', q, c: code, o });
        (async () => {
          if (route === '/api/leaderboard') return reply(apiLeaderboard());
          if (route === '/api/register') return reply(await apiRegister(body, c.ip));
          if (route === '/api/login') return reply(await apiLogin(body, c.ip));
          if (!k) return reply([401, { error: 'Session expirée, reconnecte-toi.' }]);
          if (route === '/api/me') return reply(apiMe(k));
          if (route === '/api/save') return reply(apiSave(k, body));
          if (route === '/api/password') return reply(await apiPassword(k, body));
          reply([404, { error: 'Route inconnue' }]);
        })().catch(e => { log('Erreur API ws', e.message); reply([500, { error: 'Erreur serveur' }]); });
        break;
      }
      case 'list': send(c, { t: 'rooms', list: roomList(), online: clients.size }); break;
      case 'where': c.game = GAMES.includes(m.g) ? m.g : null; break;
      case 'presence': send(c, { t: 'presence', p: presence(), online: clients.size }); break;
      case 'profile': c.look = cleanLook(m.look); if (m.level) c.level = Math.max(1, Math.min(999, m.level | 0)); if (r) broadcastRoom(r); break;
      case 'create': {
        const nr = { code: newCode(), name: String(m.name || (c.name + ' — salon')).replace(/[<>]/g, '').slice(0, 28), host: c.id, state: 'lobby', map: MAPS.includes(m.map) ? m.map : 'backrooms', diff: DIFFS.includes(m.diff) ? m.diff : 'normal', max: Math.max(1, Math.min(8, m.max | 0 || 6)), priv: !!m.priv, order: [], ready: {}, round: 0, banned: new Set(), created: Date.now() };
        rooms.set(nr.code, nr); log('Salon créé', nr.code, 'par', c.name);
        joinRoom(c, nr);
        break;
      }
      case 'join': {
        const code = String(m.code || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
        const tr = rooms.get(code);
        if (!tr) { send(c, { t: 'error', code: 'notfound', msg: 'Aucun salon avec le code ' + (code || '?') + '.' }); break; }
        joinRoom(c, tr); break;
      }
      case 'quick': {
        const cand = [...rooms.values()].filter(x => !x.priv && !x.ranked && x.state === 'lobby' && x.order.length < x.max).sort((a, b) => b.order.length - a.order.length)[0];
        if (cand) joinRoom(c, cand);
        else send(c, { t: 'error', code: 'noquick', msg: 'Aucun salon public ouvert : crée le tien !' });
        break;
      }
      case 'rquick': {   // file classée de la Bousculade : on rejoint un salon classé ouvert, sinon on en ouvre un
        if (!c.key || !Store.data.users[c.key]) { send(c, { t: 'error', code: 'needacc', msg: 'Le mode classé demande un compte (menu Compte).' }); break; }
        if (r) leaveRoom(c);
        const cand = [...rooms.values()].filter(x => x.ranked && x.state === 'lobby' && x.order.length < x.max && !x.banned.has(c.ip + '|' + c.name)).sort((a, b) => b.order.length - a.order.length)[0];
        if (cand) { joinRoom(c, cand); break; }
        const nr = { code: newCode(), name: '🏆 Classé', host: c.id, state: 'lobby', map: 'p_bousc', diff: 'normal', max: 8, priv: false, ranked: true, order: [], ready: {}, round: 0, banned: new Set(), created: Date.now() };
        rooms.set(nr.code, nr); log('Salon classé', nr.code, 'par', c.name); joinRoom(c, nr);
        break;
      }
      case 'leave': leaveRoom(c); send(c, { t: 'rooms', list: roomList(), online: clients.size }); break;
      case 'settings': {
        if (!r || r.host !== c.id || r.state !== 'lobby') break;
        if (MAPS.includes(m.map)) r.map = m.map; if (DIFFS.includes(m.diff)) r.diff = m.diff;
        if (m.max) r.max = Math.max(r.order.length, Math.min(8, m.max | 0));
        if (typeof m.amap === 'string' && /^[a-z]{2,16}$/.test(m.amap)) r.amap = m.amap;   // Colosses : carte du donjon choisie par l'hôte
        if (m.priv != null) r.priv = !!m.priv; if (m.name) r.name = String(m.name).replace(/[<>]/g, '').slice(0, 28);
        // équipes du mode duel : { idJoueur: 0..5 } (seulement les joueurs du salon)
        if (m.teams && typeof m.teams === 'object') { const t = {}; for (const id of r.order) { const v = m.teams[id]; if (Number.isInteger(v) && v >= 0 && v < 6) t[id] = v; } r.teams = t; }
        broadcastRoom(r); break;
      }
      case 'ready': if (r && r.state === 'lobby') { r.ready[c.id] = !!m.v; broadcastRoom(r); } break;
      case 'kick': {
        if (!r || r.host !== c.id || m.id === c.id) break;
        const k = clients.get(m.id); if (!k || k.room !== r.code) break;
        r.banned.add(k.ip + '|' + k.name); leaveRoom(k, 'kick'); send(k, { t: 'kicked', msg: 'L\'hôte t\'a exclu du salon.' }); break;
      }
      case 'start': {
        if (!r || r.host !== c.id || r.state !== 'lobby') break;
        r.state = 'game'; r.round++; r.startAt = Date.now();
        if (r.ranked) { r.rk = {}; for (const id of r.order) { const k = clients.get(id); if (k && k.key) r.rk[id] = k.key; } }
        const seed = (m.seed >>> 0) || crypto.randomInt(1, 2 ** 31);
        toRoom(r, { t: 'start', seed, map: m.map || r.map, diff: r.diff, round: r.round, room: roomView(r), cfg: m.cfg || null });
        break;
      }
      case 'end': if (r && r.host === c.id && r.state === 'game') {
        if (r.ranked && r.rk && m.res && Array.isArray(m.res.rank) && Date.now() - r.startAt > 45000) {
          const rank = m.res.rank.slice(0, 16).map(String), win = Array.isArray(m.res.win) ? m.res.win.map(String) : [];
          for (const [id, key] of Object.entries(r.rk)) {
            const u = Store.data.users[key], pos = rank.indexOf(id) + 1; if (!u || pos < 1) continue;
            const p = partyRank(u), won = win.includes(id); let d = rankDelta(pos, rank.length, won);
            if (Object.keys(r.rk).length < 2 && d > 0) d = Math.round(d * 0.6);   // seul contre des bots : gains réduits
            p.rp = Math.max(0, p.rp + d); p.g++; if (won) p.w++; p.best = Math.max(p.best || 0, p.rp);
            const k = clients.get(id); if (k) send(k, { t: 'rk', d, pos, tot: rank.length, ...rankView(u) });
          }
          r.rk = null; Store.touch(); lbTime = 0;
        }
        r.state = 'lobby'; r.ready = {}; toRoom(r, { t: 'end', res: m.res || null }); broadcastRoom(r); } break;
      case 'r': {   // relais de jeu
        if (!r) break;
        const out = JSON.stringify({ t: 'r', f: c.id, d: m.d });
        if (m.to === '*' || (m.to == null && r.host === c.id)) r.order.forEach(id => { if (id !== c.id) send(clients.get(id), out); });
        else send(clients.get(m.to == null ? r.host : m.to), out);
        break;
      }
      case 'vjoin': {
        if (!village.has(c.id) && village.size >= VMAX) break;
        c.vw = m.w === 'city' ? 'city' : 'asc';
        c.vil = { x: vnum(m.x, -300, 300), y: vnum(m.y, -20, 400), z: vnum(m.z, -300, 300), r: vnum(m.r, -10, 10), a: typeof m.a === 'string' ? m.a.slice(0, 32) : '' };
        const was = village.has(c.id); village.set(c.id, c);
        send(c, { t: 'vlist', p: [...village.values()].filter(v => v !== c && v.vil && v.vw === c.vw).map(vview) });
        if (!was) vbroadcast(c.id, Object.assign({ t: 'vjoin' }, vview(c)));
        break;
      }
      case 'vpos': {
        if (!c.vil || !village.has(c.id)) break;
        c.vil.x = vnum(m.x, -300, 300); c.vil.y = vnum(m.y, -20, 400); c.vil.z = vnum(m.z, -300, 300); c.vil.r = vnum(m.r, -10, 10); if (typeof m.a === 'string') c.vil.a = m.a.slice(0, 32);
        vbroadcast(c.id, { t: 'vpos', id: c.id, x: c.vil.x, y: c.vil.y, z: c.vil.z, r: c.vil.r, a: c.vil.a });
        break;
      }
      case 'vleave': villageLeave(c); break;
      case 'vemote': if (village.has(c.id)) vbroadcast(c.id, { t: 'vemote', id: c.id, e: String(m.e || '').slice(0, 16) }); break;
      case 'vchat': {
        if (!village.has(c.id)) break;
        const txt = String(m.m || '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, 120); if (!txt) break;
        const o = JSON.stringify({ t: 'vchat', id: c.id, n: c.name, m: txt }); village.forEach(v => { if (v.vw === c.vw) send(v, o); });
        break;
      }
      case 'chat': {
        if (!r) break;
        const txt = String(m.m || '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, 160); if (!txt) break;
        toRoom(r, { t: 'chat', f: c.id, n: c.name, m: txt, q: m.q ? 1 : 0 });
        break;
      }
    }
  });
  ws.on('close', () => {
    if (c.ws !== ws) return;                       // connexion remplacée par une reprise : rien à faire
    if (!c.room || !c.sid) { dropClient(c, 'disconnect'); return; }
    // coupure : on garde la place quelques secondes, le temps que le client se reconnecte
    c.gone = Date.now(); clearTimeout(c.goneTimer);
    const r = rooms.get(c.room); if (r) toRoom(r, { t: 'sys', m: c.name + ' a perdu la connexion… (reprise possible pendant ' + Math.round(GRACE_MS / 1000) + ' s)' }, c.id);
    const me = c; c.goneTimer = setTimeout(() => { if (me.ws === ws) dropClient(me, 'disconnect'); }, GRACE_MS);
  });
  ws.on('error', () => {});
});
setInterval(() => {
  for (const c of clients.values()) {
    if (c.gone || !c.ws || c.ws.readyState !== 1) continue;   // en attente de reprise : pas de ping
    if (!c.alive) { try { c.ws.terminate(); } catch (e) {} continue; }
    c.alive = false; try { c.ws.ping(); } catch (e) {}
  }
}, 15000);

/* ===================================================================
   DÉMARRAGE / ARRÊT
   =================================================================== */
async function shutdown(sig) {
  log('Arrêt (' + sig + '), sauvegarde…');
  try { clearTimeout(Store.timer); if (Store.dirty) await Store.flush(); } catch (e) {}
  process.exit(0);
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));

Store.load().then(() => {
  server.listen(PORT, () => {
    log(`Serveur Backrooms v${VERSION} sur le port ${PORT}`);
    log(GAME_DIR ? 'Jeu servi depuis ' + GAME_DIR : 'API seule (le jeu n\'est pas dans ce dossier)');
    if (Store.mode === 'local') log('ATTENTION : sans GITHUB_TOKEN, sur Render les comptes seront perdus à chaque redémarrage.');
  });
});
