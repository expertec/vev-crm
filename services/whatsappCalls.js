import { Readable } from 'node:stream';
import { WebSocketServer } from 'ws';
import { createIncomingCallRegistry } from './whatsappIncomingCalls.js';
import { callOutcome } from './whatsappCallOutcome.js';

// One operator owns the audio bridge. Tokens travel in the first frame, never URLs.
export function createWhatsAppCaller({ getSocket, readUser, readLead, canAccess, resolveTarget, loadVoip = () => import('baileys-voip'), loadRelay = () => import('node-datachannel'), enabled = () => process.env.WA_CALLS_ENABLED !== 'false', setupTimeoutMs = 45000, findCaller, saveCall, readCall, listCalls = async () => [] }) {
  let manager, managerSocket, owner = null;
  let pendingManager;
  const incoming = createIncomingCallRegistry({ findCaller, saveCall, readCall, readLead, canAccess,
    onError: error => console.error('[WA calls]', error?.message || error) });
  async function getManager() {
    if (!enabled()) throw Error('Las llamadas están desactivadas en este servidor.');
    const socket = getSocket();
    if (!socket) throw Error('WhatsApp está desconectado.');
    if (manager && managerSocket === socket) return manager;
    if (pendingManager) return pendingManager;
    pendingManager = (async () => {
      await manager?.destroy();
      manager = null;
      const api = await loadVoip();
      // Detect missing native relay binaries before accepting a call.
      await loadRelay();
      if (socket !== getSocket()) throw Error('La sesión de WhatsApp cambió. Intenta de nuevo.');
      manager = api.createCallManager(socket);
      incoming.attach(manager);
      managerSocket = socket;
      return manager;
    })();
    try { return await pendingManager; } finally { pendingManager = null; }
  }

  async function capability() {
    await incoming.sweep();
    try { await getManager(); incoming.availability(true); return { available: true }; }
    catch (error) { incoming.availability(false, error.message); return { available: false, reason: error.message }; }
  }

  function connectClient(ws) {
    let authenticated = false, starting = false, closed = false, call, player, resource, receiver, timeout;
    let user;
    let answeredAt = null, connectedAt = null;
    const timing = () => ({ answeredAt, connectedAt, elapsedMs: answeredAt === null ? 0 : Math.max(0, Date.now() - answeredAt) });
    const send = value => { if (ws.readyState === 1) ws.send(JSON.stringify(value)); };
    const authTimer = setTimeout(() => ws.close(1008, 'Autenticación requerida'), 10000);
    authTimer.unref?.();
    const cleanup = () => {
      if (closed) return;
      closed = true;
      incoming.unwatch(ws);
      clearTimeout(authTimer);
      clearTimeout(timeout);
      receiver?.destroy();
      player?.stop();
      resource?.destroy();
      if (call && call.state.status !== 'ended') Promise.resolve().then(() => call.hangup()).catch(() => {});
      // A pending place() still owns the reservation until it settles.
      if (!starting && owner === ws) owner = null;
    };
    ws.on('close', cleanup);
    ws.on('error', cleanup);
    ws.on('message', async (data, binary) => {
      try {
        if (closed) return;
        if (binary) {
          if (authenticated && owner === ws && resource && data.length <= 16384 && data.length % 2 === 0) resource.pushPcm(data);
          return;
        }
        const command = JSON.parse(String(data));
        if (!authenticated) {
          if (starting || command.type !== 'auth') return ws.close(1008, 'Autenticación requerida');
          starting = true;
          try {
            user = await readUser({ headers: { authorization: `Bearer ${String(command.token || '')}` } });
            if (closed) return;
            if (!user || user.active === false || !['admin', 'superadmin', 'salesagent'].includes(String(user.role).toLowerCase().replace(/_/g, ''))) return ws.close(1008, 'Sin acceso');
            authenticated = true;
            clearTimeout(authTimer);
            send({ type: 'ready' });
          } finally { starting = false; }
          return;
        }
        if (command.type === 'watch') {
          await getManager();
          if (!closed) { await incoming.watch(ws, user); send({ type: 'watching' }); }
          return;
        }
        if (command.type === 'reject') {
          await incoming.claim(String(command.callId || ''), user, 'reject');
          return;
        }
        if (command.type === 'hangup') {
          cleanup();
          send({ type: 'state', status: 'ended', outcome: answeredAt === null ? 'cancelled' : 'completed', ...timing() });
          ws.close();
          return;
        }
        if (command.type === 'mute' && owner === ws) { call?.setMuted(Boolean(command.muted)); return; }
        if (!['place', 'accept'].includes(command.type) || starting || call) return;
        if (owner) throw Error('Ya hay una llamada en curso.');
        const leadId = String(command.leadId || '');
        if (command.type === 'place' && (!leadId || leadId.includes('/') || leadId.length > 200)) throw Error('Lead inválido.');
        // Reserve before awaits so two operators cannot dial at the same time.
        owner = ws;
        starting = true;
        try {
          let jid;
          if (command.type === 'place') {
            const lead = await readLead(leadId);
            if (!lead || !canAccess(user, lead)) throw Error('No tienes acceso a este lead.');
            if (lead.activeBusinessUnitChannelId === 'dedicated') throw Error('Las llamadas del CRM están disponibles en el número principal.');
            jid = await resolveTarget(leadId);
          }
          const calls = await getManager();
          const api = await loadVoip();
          if (closed) return;
          class Microphone extends api.AudioResource {
            frames = []; pending = Buffer.alloc(0);
            constructor() { super(new Readable({ read() {} }), { metadata: undefined }); }
            get ended() { return false; }
            get readable() { return true; }
            pushPcm(bytes) {
              const joined = Buffer.concat([this.pending, bytes]);
              const frameBytes = api.FRAME_SAMPLES * 2;
              let offset = 0;
              for (; offset + frameBytes <= joined.length; offset += frameBytes) {
                const frame = new Int16Array(api.FRAME_SAMPLES);
                for (let i = 0; i < frame.length; i++) frame[i] = joined.readInt16LE(offset + i * 2);
                this.frames.push(frame);
              }
              this.pending = Buffer.from(joined.subarray(offset));
              if (this.frames.length > 5) this.frames.splice(0, this.frames.length - 5);
            }
            read() { return this.frames.shift() || new Int16Array(api.FRAME_SAMPLES); }
          }
          resource = new Microphone();
          player = api.createAudioPlayer();
          player.on('error', error => { send({ type: 'error', message: error.message }); cleanup(); ws.close(); });
          player.play(resource);
          send({ type: 'state', status: command.type === 'accept' ? 'answering' : 'offering', ...timing() });
          // Also bound setup if the engine never returns a Call.
          timeout = setTimeout(() => {
            const noAnswer = answeredAt === null && call?.state.status === 'ringing';
            send({ type: 'state', status: 'ended', outcome: noAnswer ? 'no_answer' : 'failed',
              message: noAnswer ? 'El cliente no respondió a tiempo.' : 'No se pudo conectar el audio a tiempo.', ...timing() });
            cleanup(); ws.close();
          }, setupTimeoutMs);
          call = command.type === 'accept' ? await incoming.claim(String(command.callId || ''), user, 'accept') : await calls.place(jid);
          if (closed) { await call.hangup(); return; }
          call.subscribe(player);
          let receiverPeer;
          const attachReceiver = () => {
            if (receiver && receiverPeer === call.peer) return;
            receiverPeer = call.peer;
            receiver?.destroy();
            receiver = call.receiver.subscribe(call.peer);
            receiver.on('error', () => {});
            receiver.on('data', chunk => {
              if (ws.readyState === 1 && ws.bufferedAmount < 64000) ws.send(chunk, { binary: true });
            });
          };
          const state = () => {
            if (['connecting', 'active'].includes(call.state.status) && answeredAt === null) answeredAt = Date.now();
            if (call.state.status === 'active' && connectedAt === null) connectedAt = Date.now();
            send({ type: 'state', status: call.state.status, endReason: call.state.endReason, ...timing(),
              ...(call.state.status === 'ended' ? { outcome: callOutcome(call.state.endReason, answeredAt !== null) } : {}) });
            if (call.state.status === 'active') { clearTimeout(timeout); attachReceiver(); }
            if (call.state.status === 'ended') { cleanup(); ws.close(); }
          };
          call.on('stateChange', state);
          call.on('error', error => { send({ type: 'error', message: error.message }); cleanup(); ws.close(); });
          state();
        } finally {
          starting = false;
          if ((closed || !call) && owner === ws) owner = null;
        }
      } catch (error) {
        send({ type: 'error', message: error.message || 'No se pudo iniciar la llamada.' });
        cleanup();
        ws.close();
      }
    });
    return cleanup;
  }
  async function history(user) {
    await incoming.sweep();
    const records = await listCalls();
    const permissions = new Map();
    const allowed = await Promise.all(records.map(record => {
      const key = record.leadId || '__unknown__';
      if (!permissions.has(key)) permissions.set(key, incoming.visibleRecord(user, record));
      return permissions.get(key);
    }));
    return records.filter((_record, index) => allowed[index]);
  }
  return { capability, connectClient, history };

}

export function registerWhatsAppCalls({ app, server, ...dependencies }) {
  const caller = createWhatsAppCaller(dependencies);
  app.get('/api/whatsapp/calls/status', async (req, res) => {
    const user = await dependencies.readUser(req);
    if (!user || user.active === false || !['admin', 'superadmin', 'salesagent'].includes(String(user.role).toLowerCase().replace(/_/g, ''))) return res.status(401).json({ error: 'Sin acceso.' });
    res.json(await caller.capability());
  });
  app.get('/api/whatsapp/calls/history', async (req, res) => {
    try {
      const user = await dependencies.readUser(req);
      if (!user || user.active === false || !['admin', 'superadmin', 'salesagent'].includes(String(user.role).toLowerCase().replace(/_/g, ''))) return res.status(401).json({ error: 'Sin acceso.' });
      res.set('Cache-Control', 'no-store');
      res.json({ calls: await caller.history(user) });
    } catch (error) { res.status(500).json({ error: 'No se pudo cargar el historial de llamadas.' }); }
  });
  // Initialize without a browser and follow socket replacements after reconnecting.
  const monitor = setInterval(() => { void caller.capability(); }, 2000);
  monitor.unref?.();
  void caller.capability();
  server.once('close', () => clearInterval(monitor));
  const wss = new WebSocketServer({ noServer: true, maxPayload: 32768, perMessageDeflate: false });
  server.on('upgrade', (req, socket, head) => {
    if (req.url?.split('?')[0] !== '/api/whatsapp/calls/stream') return;
    wss.handleUpgrade(req, socket, head, ws => {
      let alive = true;
      ws.on('pong', () => { alive = true; });
      const heartbeat = setInterval(() => {
        if (!alive) return ws.terminate();
        alive = false; ws.ping();
      }, 15000);
      heartbeat.unref?.();
      ws.on('close', () => clearInterval(heartbeat));
      caller.connectClient(ws);
    });
  });
  return caller;
}
