import { normalizeConversationPhone } from './manualConversation.js';

export async function verifyManualWhatsAppRecipient(socket, phone, { timeoutMs = 8000 } = {}) {
  if (typeof socket?.onWhatsApp !== 'function') throw Object.assign(Error('No se puede verificar el destinatario. Revisa la conexión de WhatsApp.'), { status: 503 });
  const normalized = normalizeConversationPhone(phone);
  const candidates = [...new Set([normalized.canonical, normalized.whatsapp])];
  let timer;
  try {
    const matches = await Promise.race([
      socket.onWhatsApp(...candidates),
      new Promise((_, reject) => { timer = setTimeout(() => reject(Object.assign(Error('WhatsApp no respondió al verificar el número. Intenta de nuevo.'), { status: 503 })), timeoutMs); }),
    ]);
    if (!Array.isArray(matches)) throw Object.assign(Error('WhatsApp no confirmó el número. Intenta verificarlo de nuevo.'), { status: 503 });
    const registered = matches.filter(match => {
      const jid = String(match.jid || '').replace(/:\d+(?=@)/, '');
      return match.exists === true && /^\d+@(s\.whatsapp\.net|lid)$/.test(jid)
        && (jid.endsWith('@lid') || candidates.includes(jid.split('@')[0]));
    });
    const found = registered.find(match => match.jid === `${normalized.canonical}@s.whatsapp.net`) || registered[0];
    if (!found) throw Object.assign(Error('El número no aparece registrado en WhatsApp. Revisa el teléfono del contacto.'), { status: 422 });
    return found.jid.replace(/:\d+(?=@)/, '');
  } finally { clearTimeout(timer); }
}
