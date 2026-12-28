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
   Un objecte per compte. Només guarda les partides i les sessions obertes: ni el correu, ni el nom, ni la foto. */
const MAX_GAMES = 200, MAX_SESSIONS = 10, YEAR = 365 * DAY;
const hex = u => [...new Uint8Array(u)].map(x => x.toString(16).padStart(2, '0')).join('');
const hash = async t => hex(await crypto.subtle.digest('SHA-256', new TextEncoder().encode(t)));
const okGame = g => g && typeof g === 'object' && /^[a-z0-9]{1,16}$/.test(g.id) && Number.isFinite(g.d) && Number.isInteger(g.us) && Array.isArray(g.win) && Array.isArray(g.log) && Array.isArray(g.teams) && JSON.stringify(g).length <= 16000;

export class Compte extends DurableObject {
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
    if (what === 'esborra') { await this.ctx.storage.deleteAll(); return []; }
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

let keys = null, keysUntil = 0;
async function googleKeys(env, fresh) {
  if (keys && !fresh && Date.now() < keysUntil) return keys;
  const r = await fetch(env.JWKS || 'https://www.googleapis.com/oauth2/v3/certs'); if (!r.ok) throw new Error('claus');
  keys = (await r.json()).keys; keysUntil = Date.now() + 1000 * (+(/max-age=(\d+)/.exec(r.headers.get('cache-control') || '') || [])[1] || 3600);
  return keys;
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
  const m = /^Bearer ([0-9a-f]{64})\.([0-9a-f]{64})$/.exec(req.headers.get('Authorization') || ''); if (!m) return say({ error: 'sessió' }, 401);
  let id; try { id = env.COMPTE.idFromString(m[1]); } catch (e) { return say({ error: 'sessió' }, 401); }
  const games = await env.COMPTE.get(id).run(m[2], what, b.games);
  return games ? say({ games }) : say({ error: 'sessió' }, 401);
}

export default {
  async fetch(req, env) {
    const c = /^\/compte\/(entra|partides|buida|surt|esborra)$/.exec(new URL(req.url).pathname);
    if (c) return account(req, env, c[1]);
    const m = /^\/s\/([0-9a-f]{32})$/.exec(new URL(req.url).pathname);
    if (!m) return new Response('Temacle', { status: new URL(req.url).pathname === '/' ? 200 : 404 });
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('Cal WebSocket', { status: 426 });
    if (!ORIGINS.includes(req.headers.get('Origin'))) return new Response('Origen no permès', { status: 403 });
    return env.SALA.get(env.SALA.idFromName(m[1])).fetch(req);
  },
};
