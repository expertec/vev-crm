import { setTimeout as delay } from 'node:timers/promises';

export function outgoingPresence(content = {}) {
  if (content.audio) return 'recording';
  if (content.text || content.image || content.video || content.document || content.sticker || content.contacts || content.location) return 'composing';
  return '';
}

const decorated = Symbol('outgoing-presence');
export function attachWhatsAppPresence(socket, withPresence) {
  if (socket[decorated]) return socket;
  const send = socket.sendMessage.bind(socket);
  socket.sendMessage = (jid, content, options) => {
    const type = outgoingPresence(content);
    return withPresence(jid, type, () => send(jid, content, options), {
      minimumMs: type === 'recording' ? 1200 : type ? 650 : 0,
    });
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
