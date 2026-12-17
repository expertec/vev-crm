import test from 'node:test';
import assert from 'node:assert/strict';
import { createWhatsAppDeliveryTracker, nextDeliveryStatus } from '../services/whatsappDelivery.js';
import { createConversationMessagePersister, asAdvisorMessage } from '../services/hybridConversation.js';
import { closingDb } from './helpers/closingDb.js';

function fixture() {
  const memory = closingDb({ 'leads/client': { sampleAgent: { inboxRevision: 0 } } });
  const collection = path => {
    const query = memory.db.collection(path);
    return { ...query, doc: id => ({ ...query.doc(id), collection: name => collection(`${path}/${id}/${name}`) }) };
  };
  const db = { ...memory.db, collection }, errors = [];
  const tracker = createWhatsAppDeliveryTracker({ db, onError: error => errors.push(error) });
  const leadRef = db.collection('leads').doc('client');
  const persist = createConversationMessagePersister({ db, messageDocIdFromWaId: id => `wa_${id}`, onPersisted: tracker.register });
  return { ...memory, db, tracker, leadRef, persist, errors };
}
const status = (id, value) => [{ key: { id, fromMe: true }, update: { status: value } }];

test('un envío sin acuse no se presenta como entregado', async () => {
  const h = fixture();
  await asAdvisorMessage(() => h.persist(h.leadRef, { sender: 'business', mediaType: 'audio', mediaUrl: 'https://example.com/voice.ogg' }, 'audio-1'));
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'submitted');
  assert.equal(h.read('leads/client').sampleAgent.inboxRevision, 1);
});
test('un acuse recibido antes de guardar el audio se aplica al registrarlo', async () => {
  const h = fixture();
  await h.tracker.handleStatus(status('audio-1', 3));
  await h.persist(h.leadRef, { sender: 'business', content: '' }, 'audio-1');
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'delivered');
});
test('los acuses tardíos o fuera de orden no hacen retroceder leído o escuchado', async () => {
  const h = fixture(); await h.persist(h.leadRef, { sender: 'business', content: '' }, 'audio-1');
  await Promise.all([h.tracker.handleStatus(status('audio-1', 4)), h.tracker.handleStatus(status('audio-1', 3))]);
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'read');
  await h.tracker.handleReceipts([{ key: { id: 'audio-1', fromMe: true }, receipt: { playedTimestamp: 123 } }]);
  await h.tracker.handleStatus(status('audio-1', 0));
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'played');
});
test('después de reiniciar sigue encontrando el mensaje por el ID de WhatsApp', async () => {
  const h = fixture(); await h.persist(h.leadRef, { sender: 'business', content: '' }, 'audio-1');
  const restarted = createWhatsAppDeliveryTracker({ db: h.db });
  await restarted.handleStatus(status('audio-1', 3));
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'delivered');
});
test('conserva un error de envío hasta recibir evidencia real de entrega y descarta eventos entrantes', async () => {
  const h = fixture(); await h.persist(h.leadRef, { sender: 'business', content: '' }, 'audio-1');
  await h.tracker.handleStatus(status('audio-1', 0)); await h.tracker.handleStatus(status('audio-1', 2));
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'failed');
  await h.tracker.handleStatus([{ key: { id: 'audio-1', fromMe: false }, update: { status: 5 } }]);
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'failed');
  await h.tracker.handleStatus(status('audio-1', 3));
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'delivered');
  assert.deepEqual(h.errors, []);
});
test('los estados de Baileys son monotónicos y descartan códigos desconocidos', () => {
  let previous;
  for (const value of [1, 2, 3, 2, 4, 3, 5, 0, 99]) previous = nextDeliveryStatus(previous, value);
  assert.equal(previous, 5);
});
test('un recibo vacío o con fechas cero no confirma entrega', async () => {
  const h = fixture(); await h.persist(h.leadRef, { sender: 'business', content: '' }, 'audio-1');
  await h.tracker.handleReceipts([{ key: { id: 'audio-1', fromMe: true }, receipt: { playedTimestamp: 0, readTimestamp: '0', receiptTimestamp: null } }]);
  assert.equal(h.read('leads/client/messages/wa_audio-1').deliveryStatus, 'submitted');
});
