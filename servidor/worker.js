// Servidor de missatges de Temacle (Cloudflare Worker + Durable Object, pla gratuït).
// Una sala per partida: reenvia els missatges als altres mòbils i guarda l'últim estat 24 hores per a qui entra tard.
// No pot llegir res: els missatges arriben xifrats i el nom de la sala surt del codi, que aquí no hi arriba mai.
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

export default {
  async fetch(req, env) {
    const m = /^\/s\/([0-9a-f]{32})$/.exec(new URL(req.url).pathname);
    if (!m) return new Response('Temacle', { status: new URL(req.url).pathname === '/' ? 200 : 404 });
    if (req.headers.get('Upgrade') !== 'websocket') return new Response('Cal WebSocket', { status: 426 });
    if (!ORIGINS.includes(req.headers.get('Origin'))) return new Response('Origen no permès', { status: 403 });
    return env.SALA.get(env.SALA.idFromName(m[1])).fetch(req);
  },
};
