// Servidor de missatges de Temacle (Cloudflare Worker + Durable Object, pla gratuït).
// Una sala per partida: reenvia els missatges als altres mòbils i guarda l'últim estat 24 hores per a qui entra tard.
// De les partides en joc no en pot llegir res: els missatges arriben xifrats i el nom de la sala surt del codi, que aquí no hi arriba mai.
import { DurableObject } from 'cloudflare:workers';

const ORIGINS = ['https://temacle.github.io'];
const KINDS = ['state', 'act', 'hb'];
const MAX_SOCKETS = 40, MAX_BYTES = 65536, DAY = 24 * 3600e3;

export class Sala extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong')); // no desperta la sala
  }
  async fetch() {
    if (this.ctx.getWebSockets().length >= MAX_SOCKETS) return new Response('Sala plena', { status: 429 });
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    const last = await this.ctx.storage.get('state');
    if (last) server.send(last);
    return new Response(null, { status: 101, webSocket: client });
  }
  async webSocketMessage(ws, msg) {
    if (typeof msg !== 'string' || msg.length > MAX_BYTES) { ws.close(1009, 'Missatge massa gran'); return; }
    let m; try { m = JSON.parse(msg); } catch (e) { return; }
    if (!m || !KINDS.includes(m.k) || typeof m.d !== 'string') return;
    const out = JSON.stringify({ k: m.k, d: m.d });
    for (const s of this.ctx.getWebSockets()) if (s !== ws) try { s.send(out); } catch (e) {}
    if (m.k !== 'state') return;
    this.ctx.storage.put('state', out);
    const alarm = await this.ctx.storage.getAlarm();
    if (!alarm || alarm < Date.now() + DAY / 2) this.ctx.storage.setAlarm(Date.now() + DAY);
  }
  webSocketClose(ws, code) { try { ws.close(code === 1005 || code === 1006 ? 1000 : code); } catch (e) {} }
  webSocketError() {}
  async alarm() { await this.ctx.storage.deleteAll(); }
}

/* ====== Comptes (opcional): l'historial de partides de qui entra amb Google ======
   Un objecte per compte. Només guarda les partides, el progrés del mode sol i les sessions obertes: ni el correu, ni el nom, ni la foto. */
const MAX_GAMES = 200, MAX_SESSIONS = 10, YEAR = 365 * DAY;
const hex = u => [...new Uint8Array(u)].map(x => x.toString(16).padStart(2, '0')).join('');
const hash = async t => hex(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(t)));
const okGame = g => g && typeof g === 'object' && /^[a-z0-9]{1,16}$/.test(g.id) && Number.isFinite(g.d) && Number.isInteger(g.us) && Array.isArray(g.win) && Array.isArray(g.log) && Array.isArray(g.teams) && JSON.stringify(g).length <= 16000;

/* ====== Motor del mode sol ======
   Aquest bloc és idèntic a index.html i a servidor/worker.js: sense compte, la partida es juga al mòbil; amb compte, la porta el servidor.
   deck: [[id de Deezer, any], …]. g.ph: guess (sona una cançó), reveal (es veu el resultat) o over (3 errors, o no queden cançons). */
const SOLO = { errs: 3, secs: 60, grace: 15, skips: 8, hint: .5 }; // grace: segons de marge perquè la cançó es carregui
const soloDay = t => new Intl.DateTimeFormat('en-CA', { timeZone: 'Europe/Madrid', year: 'numeric', month: '2-digit', day: '2-digit' }).format(t);
function soloHash(t) { let h = 2166136261; for (let i = 0; i < t.length; i++) h = Math.imul(h ^ t.charCodeAt(i), 16777619); h = Math.imul(h ^ h >>> 16, 2246822507); return (h ^ h >>> 13) >>> 0; }
const soloDeck = (songs, seed) => songs.map(([d, y]) => [soloHash(seed + ':' + d), d, y]).sort((a, b) => a[0] - b[0] || (a[1] < b[1] ? -1 : 1)).map(x => [x[1], x[2]]); // la mateixa llavor dona el mateix ordre a tothom
const soloNew = (deck, mode, day, id) => ({ id, mode, day, n: 0, k: 1, tl: [deck[0]], hits: 0, errs: 0, skips: 0, ms: 0, h: '', ph: 'reveal', cur: null, at: 0, last: null });
const soloCanHint = g => g.ph === 'guess' && !g.hint && g.errs + SOLO.hint < SOLO.errs; // una per cançó, i mai si acabaria la partida
const soloLate = (g, now) => g.ph === 'guess' && now - g.at > (SOLO.secs + SOLO.grace) * 1000;
const soloSame = (g, b) => !b.d || b.d === g.cur[0]; // un altre aparell pot haver canviat la cançó mentrestant
function soloStep(g, deck, what, b, now) { // b.n: la cançó a què es refereix l'acció, perquè repetir-la no compti dos cops
  if (what === 'seguent' && g.ph === 'reveal' && b.n === g.n) { g.cur = deck[g.k++]; g.n++; g.at = now; g.ph = 'guess'; }
  else if (what === 'salta' && g.ph === 'guess' && b.d === g.cur[0] && g.skips < SOLO.skips && g.k < deck.length) { g.skips++; if (g.hint) { g.errs -= SOLO.hint; g.hint = 0; } g.cur = deck[g.k++]; g.at = now; } // sense àudio: se'n posa una altra
  else if (what === 'pista' && g.ph === 'guess' && b.n === g.n && soloSame(g, b) && soloCanHint(g) && !soloLate(g, now)) { g.hint = Math.floor(g.cur[1] / 10) * 10; g.errs += SOLO.hint; } // la dècada, a canvi de mig error
  else if (what === 'juga' && g.ph === 'guess' && b.n === g.n && soloSame(g, b)) {
    const y = g.cur[1], n = g.tl.length, s = !soloLate(g, now) && Number.isInteger(b.s) && b.s >= 0 && b.s <= n ? b.s : null;
    const ok = s != null && (s === 0 || g.tl[s - 1][1] <= y) && (s === n || y <= g.tl[s][1]), at = ok ? s : g.tl.filter(c => c[1] < y).length;
    g.ms += Math.max(0, Math.min(now - g.at, SOLO.secs * 1000)); g.last = { c: g.cur, s, ok, at }; g.h += ok ? g.hint ? '2' : '1' : '0'; g.hint = 0; // 2: encertada amb pista
    if (ok) { g.tl.splice(s, 0, g.cur); g.hits++; } else g.errs++;
    g.cur = null; g.ph = g.errs >= SOLO.errs || g.k >= deck.length ? 'over' : 'reveal';
  } else return false;
  return true;
}
const soloView = (g, now) => ({ ...g, cur: g.cur && g.cur[0], left: (SOLO.secs + SOLO.grace) * 1000 - (now - g.at) }); // sense l'any de la cançó que sona
function soloStreak(days, today) { // dies seguits fent el repte; si el d'avui encara no està fet, la ratxa d'ahir continua viva
  const prev = d => new Date(Date.parse(d + 'T12:00:00Z') - 864e5).toISOString().slice(0, 10); let d = days.includes(today) ? today : prev(today), n = 0;
  while (days.includes(d)) { n++; d = prev(d); } return n;
}
/* ====== Fi del motor ====== */

const FREE_CAP = 1000; // punts que es poden guanyar cada dia amb partides lliures
const INSULTS = /^(put[ae]s?|polla|porno|cabron?|marico)$|filldeputa|hijodeputa|gilipoll|imbecil|subnormal|nazi|hitler/;
const aliasKey = a => a.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/[^\p{L}\p{N}]/gu, '');

export class Compte extends DurableObject {
  async streak(today) { return soloStreak([...(await this.ctx.storage.list({ prefix: 'dia:', reverse: true, limit: 400 })).keys()].map(k => k.slice(4)), today); }
  ranking() { return this.env.RANKING.get(this.env.RANKING.idFromName('global')); }
  /* Mode sol: el servidor reparteix les cançons d'una en una, corregeix i controla el temps. Els punts només surten d'aquí. */
  async solo(token, what, b, songs) { // null: la sessió no val
    const S = this.ctx.storage, at = await S.get('s:' + await hash(token)); if (!at || Date.now() - at > YEAR) return null;
    const now = Date.now(), today = soloDay(now), me = this.ctx.id.toString(), mode = b.mode === 'dia' ? 'dia' : 'lliure';
    const p = await S.get('p') || { xp: 0, best: 0, alias: '', free: ['', 0] }, prof = () => ({ xp: p.xp, best: p.best, alias: p.alias });
    if (what === 'perfil') {
      const D = await S.get('j:dia'), L = await S.get('j:lliure');
      return { p: prof(), ratxa: await this.streak(today), dia: await S.get('dia:' + today) || null, mig: { dia: !!D && D.day === today && D.ph !== 'over', lliure: !!L && L.ph !== 'over' } };
    }
    if (what === 'insignies') { // les reconeix cada aparell i aquí només s'ajunten: no donen punts ni surten enlloc
      const have = await S.get('ins') || {}; let n = Object.keys(have).length, more = false;
      for (const [k, d] of Object.entries(b.ins && typeof b.ins === 'object' ? b.ins : {}).slice(0, 60)) if (/^[a-z0-9]{2,12}$/.test(k) && /^\d{4}-\d\d-\d\d$/.test(d) && (have[k] ? d < have[k] : n < 60)) { if (!have[k]) n++; have[k] = d; more = true; }
      if (more) await S.put('ins', have); return { ins: have };
    }
    if (what === 'alies') {
      const a = String(b.alies || '').replace(/\s+/g, ' ').trim(), k = aliasKey(a);
      if (!a) { p.alias = ''; await S.put('p', p); await this.ranking().fora(me); return { p: prof() }; }
      if (!/^[\p{L}\p{M}\p{N} ._·'’-]{2,16}$/u.test(a) || k.length < 2 || INSULTS.test(k)) return { error: 'format' };
      const r = await S.get('dia:' + today); if (!await this.ranking().posa(me, a, k, p.xp, p.best, r ? [today, r.hits, r.ms] : null)) return { error: 'agafat' };
      p.alias = a; await S.put('p', p); return { p: prof() };
    }
    let g = await S.get('j:' + mode), deck;
    if (what === 'comenca') {
      if (mode === 'dia') { const done = await S.get('dia:' + today); if (done) return { p: prof(), dia: done }; }
      if (g && g.ph !== 'over' && !(mode === 'dia' ? g.day !== today : b.nova)) { deck = await S.get('d:' + mode); if (soloLate(g, now)) soloStep(g, deck, 'juga', { n: g.n, s: null }, now); }
      else { deck = soloDeck(mode === 'dia' ? songs.filter(x => !x[2] || x[2] < today) : songs, mode === 'dia' ? 'dia:' + today : hex(crypto.getRandomValues(new Uint8Array(8)))); g = soloNew(deck, mode, today, hex(crypto.getRandomValues(new Uint8Array(6)))); soloStep(g, deck, 'seguent', { n: 0 }, now); await S.put('d:' + mode, deck); }
    } else {
      if (!g || g.id !== b.id) return { error: 'partida' };
      deck = await S.get('d:' + mode); if (!soloStep(g, deck, what, b, now)) return { p: prof(), g: soloView(g, now) }; // ja estava feta: es torna el mateix resultat
    }
    if (g.ph === 'over' && g.gain == null) { // s'ha acabat ara: punts, rècord i classificació
      let gain = g.hits * 10;
      if (mode === 'dia') { gain = g.hits * 20 + 20; await S.put('dia:' + g.day, { hits: g.hits, ms: g.ms, h: g.h }); }
      else { const used = p.free && p.free[0] === today ? p.free[1] : 0; gain = Math.min(gain, Math.max(0, FREE_CAP - used)); p.free = [today, used + gain]; }
      g.gain = gain; g.rec = g.hits > p.best; p.xp += gain; p.best = Math.max(p.best, g.hits); await S.put('p', p);
    }
    await S.put('j:' + mode, g);
    if (g.ph === 'over' && p.alias) await this.ranking().posa(me, p.alias, aliasKey(p.alias), p.xp, p.best, mode === 'dia' ? [g.day, g.hits, g.ms] : null).catch(() => {});
    return { p: prof(), g: soloView(g, now), ...(g.ph === 'over' && mode === 'dia' ? { ratxa: await this.streak(g.day) } : {}) };
  }
  async open() { // obre una sessió nova; al servidor només en queda l'empremta
    const now = Date.now(), t = hex(crypto.getRandomValues(new Uint8Array(32)));
    const all = [...await this.ctx.storage.list({ prefix: 's:' })].sort((a, b) => a[1] - b[1]);
    const old = all.filter(([, at], i) => now - at > YEAR || i <= all.length - MAX_SESSIONS).map(x => x[0]);
    if (old.length) await this.ctx.storage.delete(old);
    await this.ctx.storage.put('s:' + await hash(t), now);
    return t;
  }
  async run(token, what, games) { // null: la sessió no val
    const key = 's:' + await hash(token), at = await this.ctx.storage.get(key);
    if (!at || Date.now() - at > YEAR) return null;
    if (what === 'surt') { await this.ctx.storage.delete(key); return []; }
    if (what === 'esborra') { await this.ranking().fora(this.ctx.id.toString()); await this.ctx.storage.deleteAll(); return []; }
    if (what === 'buida') { const all = [...(await this.ctx.storage.list({ prefix: 'g:' })).keys()]; while (all.length) await this.ctx.storage.delete(all.splice(0, 128)); await this.ctx.storage.put('buidat', Date.now()); }
    const since = await this.ctx.storage.get('buidat') || 0; // les partides d'abans de buidar no tornen, encara que un altre aparell les tingui
    const have = new Map([...await this.ctx.storage.list({ prefix: 'g:' })].map(([k, g]) => [k.slice(2), g]).filter(([, g]) => g.d > since));
    for (const g of Array.isArray(games) ? games.slice(0, MAX_GAMES) : []) {
      if (!okGame(g)) continue;
      g.d = Math.min(g.d, Date.now()); if (g.d <= since) continue; // un aparell amb el rellotge avançat
      const h = have.get(g.id); if (h && !(h.us < 0 && g.us >= 0)) continue;
      have.set(g.id, g); await this.ctx.storage.put('g:' + g.id, g);
    }
    const list = [...have.values()].sort((a, b) => b.d - a.d), extra = list.splice(MAX_GAMES);
    for (const g of extra) await this.ctx.storage.delete('g:' + g.id);
    return list;
  }
}

/* ====== Classificació pública del mode sol ======
   Un sol objecte per a tothom. Només hi ha qui ha triat un àlies. */
export class Ranking extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env); this.sql = ctx.storage.sql;
    this.sql.exec('CREATE TABLE IF NOT EXISTS jug (id TEXT PRIMARY KEY, alias TEXT, clau TEXT UNIQUE, xp INTEGER, best INTEGER)');
    this.sql.exec('CREATE INDEX IF NOT EXISTS per_xp ON jug (xp DESC)'); this.sql.exec('CREATE INDEX IF NOT EXISTS per_best ON jug (best DESC, xp DESC)');
    this.sql.exec('CREATE TABLE IF NOT EXISTS dia (dia TEXT, id TEXT, hits INTEGER, ms INTEGER, PRIMARY KEY (dia, id))');
    // propostes de cançons: st és p (pendent), si o no. extra: les aprovades, en ordre d'aprovació; no se n'esborra cap (off), perquè el joc les coneix per la posició
    this.sql.exec('CREATE TABLE IF NOT EXISTS prop (id TEXT PRIMARY KEY, a TEXT, t TEXT, y INTEGER, at INTEGER, st TEXT)');
    this.sql.exec('CREATE TABLE IF NOT EXISTS extra (n INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE, a TEXT, t TEXT, y INTEGER, dia TEXT, off INTEGER)');
    this.sql.exec('CREATE TABLE IF NOT EXISTS avis (n INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER, m TEXT, c TEXT)'); // errors que explica la gent: el text i en quin moment del joc era
    this.sql.exec('CREATE TABLE IF NOT EXISTS lim (k TEXT PRIMARY KEY, dia TEXT, n INTEGER)'); this.sql.exec('CREATE TABLE IF NOT EXISTS conf (k TEXT PRIMARY KEY, v TEXT)');
  }
  extres() { return this.sql.exec('SELECT * FROM extra ORDER BY n').toArray().map(x => [x.id, x.a, x.t, x.y, x.dia, x.off]); }
  pendents() { return this.sql.exec("SELECT COUNT(*) AS n FROM prop WHERE st = 'p'").one().n; }
  feina() { return this.pendents() + this.sql.exec('SELECT COUNT(*) AS n FROM avis').one().n; }
  avisa(who, m, c) {
    const today = soloDay(Date.now()), k = 'avis' + who; this.sql.exec('DELETE FROM lim WHERE dia <> ?', today);
    if (this.sql.exec('SELECT COUNT(*) AS n FROM avis').one().n >= 500) return { error: 'ple' };
    const n = (this.sql.exec('SELECT n FROM lim WHERE k = ?', k).toArray()[0] || { n: 0 }).n; if (n >= 20) return { error: 'massa' };
    this.sql.exec('INSERT OR REPLACE INTO lim VALUES (?, ?, ?)', k, today, n + 1); this.sql.exec('INSERT INTO avis (at, m, c) VALUES (?, ?, ?)', Date.now(), m, c); return { ok: 1 };
  }
  fet(n) { this.sql.exec('DELETE FROM avis WHERE n = ?', n); }
  proposa(who, d, a, t, y) {
    const today = soloDay(Date.now()); this.sql.exec('DELETE FROM lim WHERE dia <> ?', today);
    const old = this.sql.exec('SELECT st FROM prop WHERE id = ?', d).toArray()[0]; if (old) return { error: old.st === 'si' ? 'hi es' : 'ja' };
    if (this.pendents() >= 300) return { error: 'ple' };
    const n = (this.sql.exec('SELECT n FROM lim WHERE k = ?', who).toArray()[0] || { n: 0 }).n; if (n >= 30) return { error: 'massa' };
    this.sql.exec('INSERT OR REPLACE INTO lim VALUES (?, ?, ?)', who, today, n + 1); this.sql.exec("INSERT INTO prop VALUES (?, ?, ?, ?, ?, 'p')", d, a, t, y, Date.now()); return { ok: 1 };
  }
  admin(id, claim) { // qui aprova les cançons: el primer que hi entra amb l'enllaç secret
    const v = (this.sql.exec("SELECT v FROM conf WHERE k = 'admin'").toArray()[0] || {}).v; if (!v && claim) { this.sql.exec("INSERT INTO conf VALUES ('admin', ?)", id); return true; } return v === id;
  }
  propostes() { return { pend: this.sql.exec("SELECT id, a, t, y FROM prop WHERE st = 'p' ORDER BY at").toArray(), extres: this.extres(), avisos: this.sql.exec('SELECT * FROM avis ORDER BY n DESC').toArray() }; }
  resol(d, ok, a, t, y) {
    if (!this.sql.exec("SELECT 1 FROM prop WHERE id = ? AND st = 'p'", d).toArray().length) return;
    this.sql.exec('UPDATE prop SET st = ? WHERE id = ?', ok ? 'si' : 'no', d);
    if (ok) this.sql.exec('INSERT OR IGNORE INTO extra (id, a, t, y, dia, off) VALUES (?, ?, ?, ?, ?, 0)', d, a, t, y, soloDay(Date.now()));
  }
  treu(d, off) { this.sql.exec('UPDATE extra SET off = ? WHERE id = ?', off ? 1 : 0, d); }
  posa(id, alias, key, xp, best, day) { // false: l'àlies ja és d'algú altre
    if (this.sql.exec('SELECT 1 FROM jug WHERE clau = ? AND id <> ?', key, id).toArray().length) return false;
    this.sql.exec('INSERT INTO jug VALUES (?, ?, ?, ?, ?) ON CONFLICT (id) DO UPDATE SET alias = excluded.alias, clau = excluded.clau, xp = excluded.xp, best = excluded.best', id, alias, key, xp, best);
    if (day) { this.sql.exec('INSERT OR REPLACE INTO dia VALUES (?, ?, ?, ?)', day[0], id, day[1], day[2]); this.sql.exec('DELETE FROM dia WHERE dia < ?', soloDay(Date.now() - 30 * DAY)); }
    return true;
  }
  fora(id) { this.sql.exec('DELETE FROM jug WHERE id = ?', id); this.sql.exec('DELETE FROM dia WHERE id = ?', id); }
  llista(id) { // els 50 primers de cada llista i, si no hi surt, la posició de qui ho demana
    const day = soloDay(Date.now()), top = (q, ...a) => { const all = this.sql.exec(q, ...a).toArray(), at = all.findIndex(r => r.id === id); return { top: all.slice(0, 50).map(r => ({ a: r.alias, v: r.v, ...(r.ms != null ? { ms: r.ms } : {}), ...(r.id === id ? { jo: 1 } : {}) })), pos: at + 1, total: all.length }; };
    return { dia: top('SELECT d.id, j.alias, d.hits AS v, d.ms FROM dia d JOIN jug j ON j.id = d.id WHERE d.dia = ? ORDER BY d.hits DESC, d.ms LIMIT 2000', day),
      xp: top('SELECT id, alias, xp AS v FROM jug WHERE xp > 0 ORDER BY xp DESC LIMIT 2000'), rec: top('SELECT id, alias, best AS v FROM jug WHERE best > 0 ORDER BY best DESC, xp DESC LIMIT 2000') };
  }
}
const rank = env => env.RANKING.get(env.RANKING.idFromName('global'));
let songs = null, songsUntil = 0;
async function songList(env) { // la llista de cançons surt de la mateixa web, i així sempre és la bona
  if (songs && Date.now() < songsUntil) return songs;
  try {
    const t = await (await fetch(env.WEB || 'https://temacle.github.io/')).text(), l = t.split('const RAW = `')[1].split('`')[0].trim().split('\n').map(x => x.split('|')).filter(x => /^\d+$/.test(x[3]) && /^\d{4}$/.test(x[2])).map(x => [x[3], +x[2]]);
    if (l.length < 100) throw new Error('llista');
    const have = new Set(l.map(x => x[0])); for (const x of await rank(env).extres()) if (!x[5] && !have.has(x[0])) l.push([x[0], x[3], x[4]]); songs = l; songsUntil = Date.now() + 600e3;
  } catch (e) { if (!songs) throw e; }
  return songs;
}

let keys = null, keysUntil = 0;
async function googleKeys(env, fresh) {
  if (keys && !fresh && Date.now() < keysUntil) return keys;
  const r = await fetch(env.JWKS || 'https://www.googleapis.com/oauth2/v3/certs'); if (!r.ok) throw new Error('claus');
  keys = (await r.json()).keys; keysUntil = Date.now() + 1000 * (+(/max-age=(\d+)/.exec(r.headers.get('cache-control') || '') || [])[1] || 3600);
  return keys;
}
const clean = t => String(t || '').replace(/[|`\s]+/g, ' ').trim().slice(0, 90), okYear = y => Number.isInteger(y) && y >= 1900 && y <= +soloDay(Date.now()).slice(0, 4);
const whoAsks = async req => (await hash(soloDay(Date.now()) + (req.headers.get('CF-Connecting-IP') || ''))).slice(0, 24);
async function propose(req, env, b) { // el títol i l'artista surten de Deezer, no del que escriu la gent
  const d = String(b.d || ''); if (!/^\d{1,14}$/.test(d) || !okYear(b.y)) return { error: 'format' };
  if ((await songList(env)).some(x => x[0] === d)) return { error: 'hi es' };
  const t = await (await fetch((env.DEEZER || 'https://api.deezer.com') + '/track/' + d)).json(); if (!t || !t.title || !t.artist) return { error: 'deezer' };
  return rank(env).proposa(await whoAsks(req), d, clean(t.artist.name), clean(t.title), b.y);
}
const unb64 = t => Uint8Array.from(atob(t.replace(/-/g, '+').replace(/_/g, '/')), c => c.charCodeAt(0));
async function googleUser(jwt, env) { // comprova la signatura, el destinatari, l'emissor i la caducitat; retorna l'identificador del compte
  try {
    const [h, p, s] = jwt.split('.'), read = x => JSON.parse(new TextDecoder().decode(unb64(x))), head = read(h), who = read(p);
    if (head.alg !== 'RS256' || !env.GOOGLE_CLIENT_ID || who.aud !== env.GOOGLE_CLIENT_ID || !['accounts.google.com', 'https://accounts.google.com'].includes(who.iss) || !(who.exp * 1000 > Date.now()) || !who.sub) return null;
    const find = l => l.find(k => k.kid === head.kid), jwk = find(await googleKeys(env)) || find(await googleKeys(env, true)); if (!jwk) return null;
    const key = await crypto.subtle.importKey('jwk', jwk, { name: 'RSASSA-PKCS1-v1_5', hash: 'SHA-256' }, false, ['verify']);
    return await crypto.subtle.verify('RSASSA-PKCS1-v1_5', key, unb64(s), new TextEncoder().encode(h + '.' + p)) ? String(who.sub) : null;
  } catch (e) { return null; }
}
async function account(req, env, what) {
  const origin = req.headers.get('Origin'); if (!ORIGINS.includes(origin)) return new Response('Origen no permès', { status: 403 });
  const cors = { 'Access-Control-Allow-Origin': origin, 'Access-Control-Allow-Headers': 'authorization,content-type', 'Access-Control-Max-Age': '86400', 'Vary': 'Origin', 'Cache-Control': 'no-store' };
  const say = (o, status = 200) => Response.json(o, { status, headers: cors });
  if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers: cors });
  if (req.method !== 'POST') return say({ error: 'mètode' }, 405);
  const txt = await req.text(); if (txt.length > 1.7e6) return say({ error: 'massa gran' }, 413);
  let b; try { b = JSON.parse(txt || '{}') || {}; } catch (e) { return say({ error: 'format' }, 400); }
  if (what === 'entra') {
    const sub = typeof b.credential === 'string' && await googleUser(b.credential, env); if (!sub) return say({ error: 'google' }, 401);
    const id = env.COMPTE.idFromName('google:' + sub); return say({ token: id + '.' + await env.COMPTE.get(id).open() });
  }
  if (what === 'llista' && !req.headers.get('Authorization')) return say(await env.RANKING.get(env.RANKING.idFromName('global')).llista(''));
  if (what === 'extres') return say({ extres: await rank(env).extres() });
  if (what === 'proposa') try { return say(await propose(req, env, b)); } catch (e) { return say({ error: 'deezer' }, 503); }
  if (what === 'avisa') { const m = String(b.m || '').trim().slice(0, 600); return m ? say(await rank(env).avisa(await whoAsks(req), m, JSON.stringify(b.c || {}).slice(0, 800))) : say({ error: 'format' }, 400); }
  const m = /^Bearer ([0-9a-f]{64})\.([0-9a-f]{64})$/.exec(req.headers.get('Authorization') || ''); if (!m) return say({ error: 'sessió' }, 401);
  let id; try { id = env.COMPTE.idFromString(m[1]); } catch (e) { return say({ error: 'sessió' }, 401); }
  if (what === 'llista') { const ok = await env.COMPTE.get(id).solo(m[2], 'perfil', {}); return ok ? say(await env.RANKING.get(env.RANKING.idFromName('global')).llista(m[1])) : say({ error: 'sessió' }, 401); }
  if (['perfil', 'insignies', 'alies', 'comenca', 'juga', 'pista', 'seguent', 'salta'].includes(what)) {
    let l = null; if (what === 'comenca') try { l = await songList(env); } catch (e) { return say({ error: 'cançons' }, 503); }
    const o = await env.COMPTE.get(id).solo(m[2], what, b, l); if (o && what === 'perfil' && await rank(env).admin(m[1])) o.adm = await rank(env).feina(); return o ? say(o) : say({ error: 'sessió' }, 401);
  }
  if (['admin', 'propostes', 'resol', 'treu', 'fet'].includes(what)) {
    if (!await env.COMPTE.get(id).solo(m[2], 'perfil', {})) return say({ error: 'sessió' }, 401);
    const R = rank(env), key = what === 'admin' && !!env.ADMIN_HASH && await hash(String(b.codi || '')) === env.ADMIN_HASH;
    if (!await R.admin(m[1], key)) return say({ error: 'permís' }, 403);
    if (what === 'resol') { const a = clean(b.a), t = clean(b.t); if (b.ok && (!a || !t || !okYear(b.y))) return say({ error: 'format' }, 400); await R.resol(String(b.d), !!b.ok, a, t, b.y); songs = null; }
    if (what === 'treu') { await R.treu(String(b.d), !!b.off); songs = null; }
    if (what === 'fet') await R.fet(+b.n || 0);
    return say(await R.propostes());
  }
  const games = await env.COMPTE.get(id).run(m[2], what, b.games);
  return games ? say({ games }) : say({ error: 'sessió' }, 401);
}

export default {
  async fetch(req, env) {
    const c = /^\/compte\/(entra|partides|buida|surt|esborra|perfil|insignies|alies|comenca|juga|pista|seguent|salta|llista|extres|proposa|avisa|admin|propostes|resol|treu|fet)$/.exec(new URL(req.url).pathname);
    if (c) return account(req, env, c[1]);
    const m = /^\/s\/([0-9a-f]{32})$/.exec(new URL(req.url).pathname);
    if (!m) return new Response('Temacle', { status: new URL(req.url).pathname === '/' ? 200 : 404 });
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('Cal WebSocket', { status: 426 });
    if (!ORIGINS.includes(req.headers.get('Origin'))) return new Response('Origen no permès', { status: 403 });
    return env.SALA.get(env.SALA.idFromName(m[1])).fetch(req);
  },
};
