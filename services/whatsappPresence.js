import { setTimeout as delay } from 'node:timers/promises';
import { currentMessageOrigin } from './hybridConversation.js';

export function outgoingPresence(content = {}) {
  if (content.audio) return 'recording';
  if (content.text || content.image || content.video || content.document || content.sticker || content.contacts || content.location) return 'composing';
  return '';
}

const decorated = Symbol('outgoing-presence');
export function outgoingPresenceDelay(content = {}) {
  const type = outgoingPresence(content);
  if (type === 'recording') {
    const seconds = Number(content.seconds);
    // Metadata is preferred. Byte-based estimation is only a fallback.
    const bytes = Buffer.isBuffer(content.audio) ? content.audio.length : 0;
    const estimatedMs = bytes ? bytes * 8 / (/ogg|opus/i.test(content.mimetype || '') ? 32 : 128) : 2000;
    return Math.round(Math.min(45000, Math.max(1200, Number.isFinite(seconds) && seconds > 0 ? seconds * 1000 : estimatedMs)));
  }
  if (type !== 'composing') return 0;
  const text = String(content.text || content.caption || '').replace(/https?:\/\/\S+/g, 'enlace').trim();
  return Math.min(14000, Math.max(1000, 700 + Array.from(text).length * 35));
}

export function attachWhatsAppPresence(socket, withPresence, { prepareAudio = async content => content, isManual = () => currentMessageOrigin() === 'advisor' } = {}) {
  if (socket[decorated]) return socket;
  const send = socket.sendMessage.bind(socket);
  socket.sendMessage = (jid, content, options) => {
    // The advisor already typed/recorded in the browser. Do not simulate it again,
    // download audio for timing metadata, or wait on optional presence updates.
    if (isManual()) return send(jid, content, options);
    const type = outgoingPresence(content);
    const deliver = async () => {
      let prepared = content;
      if (type === 'recording') {
        try { prepared = await prepareAudio(content); } catch { /* Sending can still succeed without metadata. */ }
      }
      return withPresence(jid, type, () => send(jid, prepared, options), { minimumMs: outgoingPresenceDelay(prepared) });
    };
    return type === 'recording' ? withPresence(jid, type, deliver) : deliver();
  };
  socket[decorated] = true;
  return socket;
}

// Track overlapping sends per chat so finishing one cannot clear another's status.
export function createWhatsAppPresence({ getSocket, sleep = delay, refreshMs = 4000, updateTimeoutMs = 1000 }) {
  const chats = new Map();
  async function update(chat, type) {
    if (getSocket() !== chat.socket) return;
    let timer;
    try {
      await Promise.race([
        Promise.resolve().then(() => chat.socket.sendPresenceUpdate(type, chat.jid)),
        new Promise(resolve => { timer = setTimeout(resolve, updateTimeoutMs); }),
      ]);
    } catch { /* Presence is optional; it must never prevent a message. */ }
    finally { clearTimeout(timer); }
  }
  const state = chat => [...chat.operations.values()].includes('recording') ? 'recording' : 'composing';
  return async function withPresence(jid, type, work, { minimumMs = 0 } = {}) {
    if (currentMessageOrigin() === 'advisor') return work();
    const socket = getSocket();
    if (!socket?.sendPresenceUpdate || !jid || !['composing', 'recording'].includes(type)) return work();
    let chat = chats.get(jid);
    if (!chat || chat.socket !== socket) {
      if (chat) clearInterval(chat.timer);
      chat = { jid, socket, operations: new Map(), refreshing: false };
      chats.set(jid, chat);
      chat.timer = setInterval(async () => {
        if (chat.refreshing || !chat.operations.size) return;
        chat.refreshing = true;
        try { await update(chat, state(chat)); } finally { chat.refreshing = false; }
      }, refreshMs);
      chat.timer.unref?.();
    }
    const token = Symbol();
    chat.operations.set(token, type);
    try {
      await update(chat, state(chat));
      if (minimumMs) await sleep(minimumMs);
      return await work();
    } finally {
      chat.operations.delete(token);
      if (chat.operations.size) await update(chat, state(chat));
      else {
        clearInterval(chat.timer);
        if (chats.get(jid) === chat) chats.delete(jid);
        await update(chat, 'paused');
      }
    }
  };
}
