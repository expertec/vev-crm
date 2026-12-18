import test from 'node:test';
import assert from 'node:assert/strict';
import { closingDb } from './helpers/closingDb.js';
import { createWhatsAppHistoryRecovery } from '../services/whatsappHistoryRecovery.js';
import { classifyWhatsAppMessage, hasPersistedWhatsAppMessage } from '../utils/whatsappInboundPolicy.js';

const original = Date.UTC(2026, 11, 10, 12);
const receivedAt = new Date(original + 6 * 86400000);
const message = (patch = {}) => ({ key: { id: 'old-1', fromMe: false }, messageTimestamp: original / 1000,
  message: { conversation: 'Vi el anuncio y quiero cotizar' }, ...patch });

function setup(seed = {}) {
  const memory = closingDb(seed);
  const leadRef = { ...memory.db.collection('leads').doc('contact'), collection: name => memory.db.collection(`leads/contact/${name}`) };
  const recover = createWhatsAppHistoryRecovery({ db: memory.db, messageDocIdFromWaId: id => `wa_${id}`,
    normalizeMessageContent: content => content.ephemeralMessage?.message || content });
  return { ...memory, leadRef, receive: msg => recover({ leadRef, msg, receivedAt, baseLead: { telefono: '5218112345678' } }) };
}

test('un prospecto entregado con días de retraso se recupera con su fecha y queda para revisión', async () => {
  const s = setup();
  assert.equal(classifyWhatsAppMessage(message(), 'notify', { nowMs: receivedAt.getTime() }).route, 'recovery');
  const result = await s.receive(message());
  assert.equal(result.needsReview, true);
  assert.equal(s.read('leads/contact').whatsappRecoveryNeedsReview, true);
  assert.equal(s.read('leads/contact').unreadCount, 1);
  assert.deepEqual(s.read('leads/contact').etiquetas, ['WhatsAppRecuperado']);
  const saved = s.read('leads/contact/messages/wa_old-1');
  assert.equal(saved.timestamp.getTime(), original);
  assert.equal(saved.receivedAt.getTime(), receivedAt.getTime());
  assert.equal(saved.content, 'Vi el anuncio y quiero cotizar');
  assert.equal(saved.recoveredFromHistory, true);
});

test('historial repetido, simultáneo o tras reiniciar no duplica mensajes ni no leídos', async () => {
  const s = setup();
  await Promise.all([s.receive(message()), s.receive(message())]);
  assert.equal(s.read('leads/contact').unreadCount, 1);
  const restarted = setup(Object.fromEntries(s.rows()));
  assert.equal((await restarted.receive(message())).duplicate, true);
  assert.equal(restarted.read('leads/contact').unreadCount, 1);
});

test('recuperar un mensaje anterior a una respuesta no revive la conversación ni cambia su etapa', async () => {
  const last = new Date(original + 60000);
  const s = setup({ 'leads/contact': { estado: 'cerrado', archived: true, lastOutboundAt: last, lastMessageAt: last,
    lastMessage: 'Gracias por tu compra', unreadCount: 0, sampleAgent: { enabled: false } } });
  assert.equal((await s.receive(message())).needsReview, false);
  const lead = s.read('leads/contact');
  assert.equal(lead.estado, 'cerrado'); assert.equal(lead.archived, true);
  assert.equal(lead.lastMessage, 'Gracias por tu compra'); assert.equal(lead.unreadCount, 0);
  assert.equal(lead.whatsappRecoveryNeedsReview, undefined);
  assert.equal(lead.sampleAgent.enabled, false);
  assert.equal(s.read('leads/contact/messages/wa_old-1').content, 'Vi el anuncio y quiero cotizar');
});

test('mensajes sin descifrar admiten su contenido posterior sin duplicar el contador', async () => {
  const s = setup();
  await s.receive(message({ message: undefined }));
  assert.equal(await hasPersistedWhatsAppMessage(s.leadRef, 'wa_old-1'), false);
  assert.equal((await s.receive(message({ message: undefined }))).placeholder, true);
  assert.equal((await s.receive(message())).recovered, true);
  assert.equal(s.read('leads/contact').unreadCount, 1);
  assert.equal(await hasPersistedWhatsAppMessage(s.leadRef, 'wa_old-1'), true);
});

test('conserva mensajes sin fecha para revisión en vez de descartarlos', async () => {
  const s = setup();
  await s.receive(message({ messageTimestamp: undefined }));
  assert.equal(s.read('leads/contact/messages/wa_old-1').sourceTimestampMissing, true);
  assert.equal(s.read('leads/contact').whatsappRecoveryNeedsReview, true);
});

test('no crea prospectos por ecos propios ni eventos de protocolo y conserva adjuntos pendientes', async () => {
  const s = setup();
  assert.equal((await s.receive(message({ key: { id: 'echo', fromMe: true } }))).ignored, true);
  assert.equal((await s.receive(message({ message: { protocolMessage: {} } }))).ignored, true);
  assert.equal(s.read('leads/contact'), undefined);
  await s.receive(message({ message: { documentMessage: { fileName: 'cotizacion.pdf', mimetype: 'application/pdf' } } }));
  const saved = s.read('leads/contact/messages/wa_old-1');
  assert.equal(saved.mediaType, 'document');
  assert.equal(saved.mediaPending, true);
  assert.equal(saved.fileName, 'cotizacion.pdf');
});

test('una recuperación no sobrescribe mensajes existentes del CRM', async () => {
  const s = setup({ 'leads/contact': { unreadCount: 0 },
    'leads/contact/messages/wa_old-1': { content: 'Ya atendido', timestamp: new Date(original), origin: 'customer' } });
  assert.equal((await s.receive(message())).duplicate, true);
  assert.equal(s.read('leads/contact/messages/wa_old-1').content, 'Ya atendido');
  assert.equal(s.read('leads/contact').unreadCount, 0);
});


test('un primer mensaje en vivo sin descifrar deja historial visible y los reintentos no lo duplican', async () => {
  const s = setup();
  const recover = createWhatsAppHistoryRecovery({ db: s.db, messageDocIdFromWaId: id => `wa_${id}`,
    normalizeMessageContent: content => content });
  const input = { leadRef: s.leadRef, msg: message({ message: {} }), receivedAt, recoveredFromHistory: false };
  await recover(input);
  await recover(input);
  const saved = s.read('leads/contact/messages/wa_old-1');
  assert.equal(saved.content, 'Mensaje pendiente de descifrar');
  assert.equal(saved.recoveryPlaceholder, true);
  assert.equal(saved.recoveredFromHistory, false);
  assert.equal(s.read('leads/contact').lastMessage, saved.content);
  assert.equal(s.read('leads/contact').unreadCount, 1);
  assert.equal(await hasPersistedWhatsAppMessage(s.leadRef, 'wa_old-1'), false);
});

test('el contenido en vivo reemplaza el pendiente y queda deduplicable tras reiniciar', async () => {
  const { createConversationMessagePersister } = await import('../services/hybridConversation.js');
  const s = setup();
  await s.receive(message({ message: undefined }));
  const persist = createConversationMessagePersister({ db: s.db, messageDocIdFromWaId: id => `wa_${id}` });
  await persist(s.leadRef, { sender: 'lead', content: 'Quiero información', mediaType: 'text' }, 'old-1');
  const saved = s.read('leads/contact/messages/wa_old-1');
  assert.equal(saved.content, 'Quiero información');
  assert.equal(saved.recoveryPlaceholder, false);
  assert.equal(await hasPersistedWhatsAppMessage(s.leadRef, 'wa_old-1'), true);
  assert.equal((await s.receive(message())).duplicate, true);
});
