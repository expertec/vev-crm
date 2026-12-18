import { getMessageTimestampMs } from '../utils/whatsappInboundPolicy.js';

function millis(value) {
  if (typeof value?.toMillis === 'function') return value.toMillis();
  return value ? new Date(value).getTime() || 0 : 0;
}

// Imports received history without calling senders, agents or sequence queues.
export function createWhatsAppHistoryRecovery({ db, messageDocIdFromWaId, normalizeMessageContent }) {
  return async ({ leadRef, msg, baseLead = {}, receivedAt = new Date(), recoveredFromHistory = true }) => {
    const docId = messageDocIdFromWaId(msg?.key?.id);
    if (!docId) return { ignored: true };
    const inner = normalizeMessageContent(msg.message || {}) || {};
    const sender = msg.key.fromMe ? 'business' : 'lead';
    const mediaType = ['image', 'video', 'audio', 'document'].find(type => inner[`${type}Message`]);
    const media = mediaType ? inner[`${mediaType}Message`] : null;
    const content = String(inner.conversation || inner.extendedTextMessage?.text || media?.caption || '').trim();
    const placeholder = !msg.message || Object.keys(msg.message).length === 0;
    if (!content && !media && !placeholder) return { ignored: true };
    const timestampMs = getMessageTimestampMs(msg);
    const timestamp = timestampMs ? new Date(timestampMs) : receivedAt;
    const preview = content.slice(0, 160) || (placeholder ? 'Mensaje pendiente de descifrar' : `[${mediaType}]`);
    const messageRef = leadRef.collection('messages').doc(docId);
    return db.runTransaction(async tx => {
      const previous = (await tx.get(messageRef)).data();
      if (previous && (!previous.recoveryPlaceholder || placeholder)) return { duplicate: true, placeholder: previous.recoveryPlaceholder === true };
      const snapshot = await tx.get(leadRef);
      const lead = snapshot.data() || {};
      const isNew = !snapshot.exists;
      if (isNew && sender === 'business') return { ignored: true };
      const lastAt = millis(lead.lastMessageAt);
      const outboundAt = Math.max(millis(lead.lastOutboundAt), lead.lastMessageSender === 'business' ? lastAt : 0);
      const needsReview = sender === 'lead' && (placeholder || !timestampMs || timestampMs > outboundAt);
      const tags = [...new Set([...(lead.etiquetas || []), ...(needsReview ? ['WhatsAppRecuperado'] : [])])];
      const patch = {
        ...(isNew ? { ...baseLead, fecha_creacion: timestamp, estado: 'nuevo', unreadCount: 0 } : {}),
        ...(needsReview ? {
          whatsappRecoveryNeedsReview: true, whatsappRecoveredAt: receivedAt,
          etiquetas: tags,
          // Upgrading an encrypted placeholder must not increment twice.
          unreadCount: Number(lead.unreadCount || 0) + (previous ? 0 : 1),
        } : {}),
        ...(!lastAt || (timestampMs && timestampMs >= lastAt) ? {
          lastMessageAt: timestamp, lastMessage: preview, lastMessageText: preview,
          lastMessagePreview: preview, ultimoMensaje: preview,
          lastMessageSender: sender, lastMessageMediaType: mediaType || 'text',
        } : {}),
      };
      tx.set(messageRef, {
        sender, origin: sender === 'lead' ? 'customer' : 'history',
        content: placeholder ? 'Mensaje pendiente de descifrar' : content,
        mediaType: mediaType || (placeholder ? 'unknown' : 'text'), mediaUrl: null,
        ...(media ? { mediaPending: true, fileName: String(media.fileName || ''), mimeType: String(media.mimetype || '') } : {}),
        timestamp, receivedAt, recoveredFromHistory, recoveryPlaceholder: placeholder,
        sourceTimestampMissing: !timestampMs, waMessageId: String(msg.key.id),
        businessUnitId: lead.activeBusinessUnitId || lead.businessUnitId || 'web',
      }, { merge: true });
      if (Object.keys(patch).length) tx.set(leadRef, patch, { merge: true });
      return { recovered: true, needsReview, placeholder };
    });
  };
}
