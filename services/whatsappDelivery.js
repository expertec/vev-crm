import { createHash } from 'node:crypto';

const states = { 0: 'failed', 1: 'pending', 2: 'sent', 3: 'delivered', 4: 'read', 5: 'played' };
export function nextDeliveryStatus(previous, incoming) {
  if (!Number.isInteger(incoming) || !(incoming in states)) return previous;
  if (previous === undefined || previous === null) return incoming;
  if (incoming === 0) return previous >= 3 ? previous : 0;
  if (previous === 0 && incoming < 3) return 0;
  return Math.max(previous, incoming);
}

// Resolve receipts by WA message ID, including after the process restarts.
export function createWhatsAppDeliveryTracker({ db, now = () => new Date(), onError = error => console.warn('[WA delivery]', error?.message || error) }) {
  const pending = new Map(), indexes = db.collection('whatsappOutboundMessageIndex');
  const indexRef = id => indexes.doc(createHash('sha256').update(String(id)).digest('hex'));
  const remember = (id, status) => {
    pending.set(id, nextDeliveryStatus(pending.get(id), status));
    if (pending.size > 1000) pending.delete(pending.keys().next().value);
  };
  async function apply(id, status) {
    const index = (await indexRef(id).get()).data();
    if (!index) { remember(id, status); return; }
    const ref = db.collection('leads').doc(index.leadId).collection('messages').doc(index.messageDocId);
    const applied = await db.runTransaction(async tx => {
      const snapshot = await tx.get(ref);
      if (!snapshot.exists) return false;
      const previous = snapshot.data();
      const next = nextDeliveryStatus(previous.waDeliveryStatus, status);
      if (next !== undefined && next !== previous.waDeliveryStatus) tx.update(ref, {
        waDeliveryStatus: next, deliveryStatus: states[next], deliveryUpdatedAt: now(),
      });
      return true;
    });
    if (!applied) remember(id, status);
    else if (pending.get(id) === status) pending.delete(id);
  }
  async function register({ leadRef, messageRef, waMessageId, message }) {
    if (!waMessageId || message.sender !== 'business') return;
    try {
      await db.runTransaction(async tx => {
        const snapshot = await tx.get(messageRef);
        if (!snapshot.exists) return;
        tx.set(indexRef(waMessageId), { leadId: leadRef.id, messageDocId: messageRef.id, createdAt: now() }, { merge: true });
        if (!snapshot.data().deliveryStatus) tx.update(messageRef, { deliveryStatus: 'submitted' });
      });
      if (pending.has(waMessageId)) {
        const status = pending.get(waMessageId); pending.delete(waMessageId);
        await apply(waMessageId, status);
      }
    } catch (error) { onError(error); }
  }
  const handleStatus = async updates => {
    for (const item of updates || []) {
      const status = item.update?.status;
      if (!item.key?.id || item.key.fromMe === false || !Number.isInteger(status) || !(status in states)) continue;
      remember(item.key.id, status);
      try { await apply(item.key.id, status); } catch (error) { onError(error); }
    }
  };
  const handleReceipts = async updates => {
    for (const item of updates || []) {
      if (!item.key?.id || item.key.fromMe === false) continue;
      const receipt = item.receipt || {};
      const validTime = value => Number.isFinite(Number(value)) && Number(value) > 0;
      const status = validTime(receipt.playedTimestamp) ? 5 : validTime(receipt.readTimestamp) ? 4 : validTime(receipt.receiptTimestamp) ? 3 : null;
      if (status !== null) {
        remember(item.key.id, status);
        try { await apply(item.key.id, status); } catch (error) { onError(error); }
      }
    }
  };
  return { register, handleStatus, handleReceipts,
    attach: socket => { socket.ev.on('messages.update', handleStatus); socket.ev.on('message-receipt.update', handleReceipts); },
  };
}
