import test from 'node:test';
import assert from 'node:assert/strict';
import { createMetaSampleSentTracker } from '../services/metaSampleSent.js';

function fixture(postEvent = async () => ({ ok: true, body: { events_received: 1, fbtrace_id: 'trace' } })) {
  let data = { leadId: 'lead-1', source: 'whatsapp_sample_agent' };
  let time = new Date('2026-11-22T18:00:00Z');
  const sent = [];
  const merge = (target, patch) => {
    for (const [key, value] of Object.entries(patch)) {
      if (value && typeof value === 'object' && !(value instanceof Date)) {
        target[key] ||= {};
        merge(target[key], value);
      } else target[key] = value;
    }
  };
  const ref = {
    id: 'business-1',
    async get() { return { data: () => structuredClone(data) }; },
    async update(patch) {
      for (const [path, value] of Object.entries(patch)) {
        const keys = path.split('.');
        let target = data;
        for (const key of keys.slice(0, -1)) target = target[key] ||= {};
        target[keys.at(-1)] = value;
      }
    },
  };
  let transaction = Promise.resolve();
  const db = {
    runTransaction(fn) {
      const next = transaction.then(() => fn({
        get: r => r.get(),
        set: (r, patch) => merge(data, patch),
        update: (r, patch) => r.update(patch),
      }));
      transaction = next.catch(() => {});
      return next;
    },
    collection(name) {
      assert.equal(name, 'Negocios');
      return { where(field, op, cutoff) {
        assert.equal(field, 'metaConversions.sampleSent.nextAttemptAt');
        assert.equal(op, '<=');
        return { limit() { return { async get() {
          const next = data.metaConversions?.sampleSent?.nextAttemptAt;
          return { docs: next instanceof Date && +next <= +cutoff ? [{ ref }] : [] };
        } }; } };
      } };
    },
  };
  const tracker = createMetaSampleSentTracker({
    db, now: () => time, logger: { warn() {} },
    buildEventData: async ({ negocioId, negocio, source }) => ({
      userData: { external_id: 'hashed-lead' },
      customData: { negocio_id: negocioId, lead_id: negocio.leadId, source },
    }),
    postEvent: async event => { sent.push(event); return postEvent(event); },
  });
  const deliver = (overrides = {}) => tracker.recordDelivery({
    negocioRef: ref, inputHash: 'design-1', sampleUrl: 'https://negociosweb.mx/demo',
    sentAt: time, source: 'whatsapp_sample_agent', ...overrides,
  });
  return { tracker, ref, sent, deliver, data: () => data, advance: ms => { time = new Date(+time + ms); } };
}

test('no envía eventos para muestras sin comprobante de entrega', async () => {
  const f = fixture();
  await f.tracker.send(f.ref);
  assert.equal(f.sent.length, 0);
});

test('guarda la entrega y envía MuestraEnviada con la hora original y la identidad del contacto', async () => {
  const f = fixture();
  await f.deliver();
  assert.equal(f.data().metaConversions.sampleSent.pending, true);
  assert.equal(f.sent.length, 0);
  await f.tracker.send(f.ref);
  assert.equal(f.sent[0].eventName, 'MuestraEnviada');
  assert.equal(f.sent[0].eventTime, Date.parse('2026-11-22T18:00:00Z') / 1000);
  assert.equal(f.sent[0].customData.source, 'whatsapp_sample_agent');
  assert.equal(f.sent[0].customData.lead_id, 'lead-1');
  assert.equal(f.sent[0].userData.external_id, 'hashed-lead');
  assert.equal(f.data().metaConversions.sampleSent.pending, false);
  assert.equal(f.data().metaConversions.sampleSent.fbtraceId, 'trace');
});

test('no duplica el evento al reintentar la entrega o regenerar la muestra', async () => {
  const f = fixture();
  await f.deliver();
  await f.tracker.send(f.ref);
  f.advance(60_000);
  await f.deliver({ inputHash: 'design-2' });
  await f.tracker.send(f.ref);
  await f.tracker.retryPending();
  assert.equal(f.sent.length, 1);
  assert.equal(f.data().aiSampleLastSentHash, 'design-2');
});

test('un error de Meta conserva la entrega y reintenta con el mismo ID y hora', async () => {
  let calls = 0;
  const f = fixture(async () => {
    if (++calls === 1) throw new Error('Meta temporalmente inaccesible');
    return { ok: true, body: { events_received: 1 } };
  });
  await f.deliver();
  const first = await f.tracker.send(f.ref);
  assert.equal(first.ok, false);
  assert.equal(f.data().aiSampleLastSentHash, 'design-1');
  assert.equal(f.data().metaConversions.sampleSent.pending, true);
  assert.equal(f.data().metaConversions.sampleSent.sentAt, undefined);
  await f.tracker.retryPending();
  assert.equal(f.sent.length, 1);
  f.advance(60_000);
  await f.tracker.retryPending();
  assert.equal(f.sent.length, 2);
  assert.equal(f.sent[0].eventId, f.sent[1].eventId);
  assert.equal(f.sent[0].eventTime, f.sent[1].eventTime);
  assert.equal(f.data().metaConversions.sampleSent.pending, false);
});

test('no marca como enviado un evento omitido o sin recepción confirmada', async () => {
  for (const response of [{ ok: false, skipped: true, reason: 'not-configured' }, { ok: true, body: { events_received: 0 } }]) {
    const f = fixture(async () => response);
    await f.deliver();
    await f.tracker.send(f.ref);
    assert.equal(f.data().metaConversions.sampleSent.sentAt, undefined);
    assert.equal(f.data().metaConversions.sampleSent.pending, true);
    assert.ok(f.data().metaConversions.sampleSent.lastError);
  }
});

test('dos workers concurrentes envían una sola solicitud', async () => {
  const f = fixture();
  await f.deliver();
  await Promise.all([f.tracker.send(f.ref), f.tracker.send(f.ref)]);
  assert.equal(f.sent.length, 1);
});

test('no envía ni reintenta eventos fuera de la ventana de siete días', async () => {
  const f = fixture(async () => { throw new Error('Evento antiguo'); });
  await f.deliver();
  f.advance(8 * 86_400_000);
  await f.tracker.retryPending();
  assert.equal(f.data().metaConversions.sampleSent.pending, false);
  assert.equal(f.data().metaConversions.sampleSent.sentAt, undefined);
  await f.tracker.retryPending();
  assert.equal(f.sent.length, 0);
});

test('recupera una entrega reciente sin modificar sus fechas ni estado comercial', async () => {
  const f = fixture();
  const original = new Date('2026-11-21T18:00:00Z');
  Object.assign(f.data(), { status: 'Cliente', aiSampleLastSentHash: 'design-1',
    sampleLinkSentAt: original, sampleLinkSentUrl: 'https://negociosweb.mx/demo', updatedAt: original });
  assert.equal(await f.tracker.enqueueExistingDelivery(f.ref), true);
  assert.equal(f.data().status, 'Cliente');
  assert.equal(+f.data().sampleLinkSentAt, +original);
  assert.equal(+f.data().updatedAt, +original);
  await f.tracker.send(f.ref);
  assert.equal(f.sent[0].eventTime, +original / 1000);
  assert.equal(await f.tracker.enqueueExistingDelivery(f.ref), false);
});

test('no recupera solicitudes sin entrega ni entregas antiguas o de otro flujo', async () => {
  for (const patch of [
    {},
    { sampleLinkSentAt: new Date('2026-11-01T18:00:00Z') },
    { source: 'form', sampleLinkSentAt: new Date('2026-11-21T18:00:00Z') },
    { sampleLinkSentAt: new Date('2026-11-23T18:00:00Z') },
  ]) {
    const f = fixture();
    Object.assign(f.data(), { aiSampleLastSentHash: 'design-1', sampleLinkSentUrl: 'https://negociosweb.mx/demo', ...patch });
    assert.equal(await f.tracker.enqueueExistingDelivery(f.ref), false);
    assert.equal(f.data().metaConversions, undefined);
    assert.equal(f.sent.length, 0);
  }
});
