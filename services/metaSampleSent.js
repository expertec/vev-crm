import { createHash } from 'node:crypto';

export const META_SAMPLE_SENT_EVENT = 'MuestraEnviada';
const MINUTE = 60_000;
const millis = value => value?.toMillis?.() || new Date(value || 0).getTime();
const initialConversion = (negocioId, sentAt, source, attemptAt) => ({
  eventId: `sample_sent:${createHash('sha256').update(negocioId).digest('hex')}`,
  eventName: META_SAMPLE_SENT_EVENT, eventTime: Math.floor(millis(sentAt) / 1000),
  deliveredAt: sentAt, source, pending: true, attempts: 0, nextAttemptAt: attemptAt,
});

// The delivery receipt and pending conversion are saved together. Meta failures
// must never cause WhatsApp to send the sample again.
export function createMetaSampleSentTracker({ db, postEvent, buildEventData, now = () => new Date(), logger = console }) {
  async function recordDelivery({ negocioRef, inputHash, sampleUrl, sentAt = now(), source = 'ai_sample_delivery' }) {
    if (!inputHash || !sampleUrl) throw new Error('Falta el comprobante de envío de la muestra.');
    await db.runTransaction(async tx => {
      const data = (await tx.get(negocioRef)).data() || {};
      const conversion = data.metaConversions?.sampleSent;
      tx.set(negocioRef, {
        status: 'Web enviada', aiSampleLastSentHash: inputHash,
        siteSentAt: sentAt, sampleLinkSentAt: sentAt, sampleLinkSentUrl: sampleUrl, updatedAt: sentAt,
        ...(!conversion?.eventId && !conversion?.sentAt ? {
          metaConversions: { sampleSent: initialConversion(negocioRef.id, sentAt, source, sentAt) },
        } : {}),
      }, { merge: true });
    });
  }

  async function enqueueExistingDelivery(negocioRef) {
    return db.runTransaction(async tx => {
      const data = (await tx.get(negocioRef)).data() || {};
      if (data.metaConversions?.sampleSent?.eventId || data.metaConversions?.sampleSent?.sentAt) return false;
      const sentAt = data.sampleLinkSentAt;
      const age = +now() - millis(sentAt);
      if (data.source !== 'whatsapp_sample_agent' || !data.aiSampleLastSentHash || !data.sampleLinkSentUrl
        || !sentAt || !Number.isFinite(age) || age < 0 || age >= 7 * 24 * 60 * MINUTE) return false;
      // Historical uploads must not change the business status, last delivery
      // date, or agent state. Only the conversion queue is added.
      tx.set(negocioRef, {
        metaConversions: { sampleSent: initialConversion(negocioRef.id, sentAt, data.source, now()) },
      }, { merge: true });
      return true;
    });
  }

  async function send(negocioRef) {
    // A lease prevents concurrent application replicas from sending the same
    // pending event. A stable event ID is retained if a request must be retried.
    const claimed = await db.runTransaction(async tx => {
      const data = (await tx.get(negocioRef)).data() || {};
      const conversion = data.metaConversions?.sampleSent;
      const time = now();
      if (!conversion?.pending || conversion.sentAt || !data.aiSampleLastSentHash || !data.sampleLinkSentAt
        || millis(conversion.nextAttemptAt) > +time || millis(conversion.leaseUntil) > +time) return null;
      tx.update(negocioRef, {
        'metaConversions.sampleSent.leaseUntil': new Date(+time + 2 * MINUTE),
        'metaConversions.sampleSent.lastAttemptAt': time,
        'metaConversions.sampleSent.attempts': Number(conversion.attempts || 0) + 1,
      });
      return { data, conversion };
    });
    if (!claimed) return { ok: false, skipped: true };

    const { data, conversion } = claimed;
    try {
      if (+now() - conversion.eventTime * 1000 >= 7 * 24 * 60 * MINUTE) {
        throw new Error('MuestraEnviada superó la ventana de envío de siete días.');
      }
      const eventData = await buildEventData({ negocioId: negocioRef.id, negocio: data, source: conversion.source });
      const result = await postEvent({
        ...eventData, eventName: META_SAMPLE_SENT_EVENT,
        eventId: conversion.eventId, eventTime: conversion.eventTime,
      });
      if (!result?.ok || !(Number(result.body?.events_received) >= 1)) {
        throw new Error(result?.reason || 'Meta no confirmó la recepción de MuestraEnviada.');
      }
      await negocioRef.update({
        'metaConversions.sampleSent.sentAt': now(),
        'metaConversions.sampleSent.pending': false,
        'metaConversions.sampleSent.nextAttemptAt': null,
        'metaConversions.sampleSent.leaseUntil': new Date(0),
        'metaConversions.sampleSent.lastError': '',
        'metaConversions.sampleSent.fbtraceId': String(result.body?.fbtrace_id || ''),
      });
      logger.info?.('[meta-capi/sample-sent] enviado', { negocioId: negocioRef.id, eventId: conversion.eventId });
      return { ok: true, eventId: conversion.eventId };
    } catch (error) {
      const expired = +now() - conversion.eventTime * 1000 >= 7 * 24 * 60 * MINUTE;
      const delay = Math.min(60, 2 ** Math.min(Number(conversion.attempts || 0), 6)) * MINUTE;
      await negocioRef.update({
        'metaConversions.sampleSent.pending': !expired,
        'metaConversions.sampleSent.leaseUntil': new Date(0),
        'metaConversions.sampleSent.nextAttemptAt': expired ? null : new Date(+now() + delay),
        'metaConversions.sampleSent.lastError': String(error?.message || error).slice(0, 1000),
      });
      logger.warn('[meta-capi/sample-sent]', error?.message || error);
      return { ok: false, error: String(error?.message || error) };
    }
  }

  async function retryPending() {
    // A single range filter uses Firestore's automatic field index. Completed
    // and expired events have a null nextAttemptAt and are outside this range.
    const pending = await db.collection('Negocios')
      .where('metaConversions.sampleSent.nextAttemptAt', '<=', now()).limit(20).get();
    for (const doc of pending.docs) await send(doc.ref);
  }

  return { recordDelivery, enqueueExistingDelivery, send, retryPending };
}
