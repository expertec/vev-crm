import test from 'node:test';
import assert from 'node:assert/strict';
import { makeEventBuffer, normalizeMessageContent, proto } from 'baileys';
import Pino from 'pino';
import { classifyWhatsAppMessage, getMessageTimestampMs } from '../utils/whatsappInboundPolicy.js';

const nowMs = Date.UTC(2026, 11, 16, 20);
function message(id, ageMs = 0, content = { conversation: 'Quiero información de la campaña' }) {
  // Use Baileys' real wire decoder: timestamps arrive as protobuf Long values.
  return proto.WebMessageInfo.decode(proto.WebMessageInfo.encode({
    key: { id, remoteJid: '5218112345678@s.whatsapp.net', fromMe: false },
    messageTimestamp: (nowMs - ageMs) / 1000, message: content,
  }).finish());
}
function fixture(t) {
  const events = makeEventBuffer(Pino({ level: 'silent' })), received = [];
  events.on('messages.upsert', frame => received.push(frame));
  t.after(() => events.destroy());
  return { events, received };
}

test('7.2.3 entrega una copia recuperada con requestId y elimina su placeholder anterior', t => {
  const { events, received } = fixture(t);
  const old = message('recovered', 2 * 86400000);
  const placeholder = message('recovered', 2 * 86400000, undefined);
  delete placeholder.message;
  events.buffer();
  events.emit('messages.upsert', { type: 'notify', messages: [placeholder] });
  events.emit('messages.upsert', { type: 'notify', requestId: 'phone-request-1', messages: [old] });
  events.emit('messages.upsert', { type: 'notify', messages: [message('fresh')] });
  events.flush();
  assert.equal(received.length, 2);
  assert.equal(received[0].requestId, 'phone-request-1');
  assert.equal(received[0].messages[0].message.conversation, 'Quiero información de la campaña');
  assert.deepEqual(received.flatMap(frame => frame.messages.map(msg => msg.key.id)), ['recovered', 'fresh']);
  assert.equal(classifyWhatsAppMessage(old, received[0].type, { nowMs }).route, 'recovery');
  assert.equal(classifyWhatsAppMessage(received[1].messages[0], received[1].type, { nowMs }).route, 'live');
});

test('la sincronización y los mensajes nuevos conservan su tipo cuando llegan en el mismo lote', t => {
  const { events, received } = fixture(t);
  events.buffer();
  events.emit('messages.upsert', { type: 'append', messages: [message('history')] });
  events.emit('messages.upsert', { type: 'notify', messages: [message('customer')] });
  events.flush();
  assert.deepEqual(received.map(frame => frame.type), ['append', 'notify']);
  assert.deepEqual(received.map(frame => classifyWhatsAppMessage(frame.messages[0], frame.type, { nowMs }).route), ['recovery', 'live']);
});

test('el CRM interpreta fechas y mensajes envueltos usando el normalizador de la nueva versión', () => {
  const wrapped = message('ephemeral', 60000, { ephemeralMessage: { message: {
    extendedTextMessage: { text: 'Hola, vengo del anuncio' },
  } } });
  assert.equal(getMessageTimestampMs(wrapped), nowMs - 60000);
  assert.equal(normalizeMessageContent(wrapped.message).extendedTextMessage.text, 'Hola, vengo del anuncio');
  assert.equal(classifyWhatsAppMessage(wrapped, 'notify', { nowMs }).route, 'live');
});

test('el historial emitido por Baileys conserva los mensajes originales y no crea una notificación nueva', t => {
  const { events, received } = fixture(t);
  const history = [];
  events.on('messaging-history.set', frame => history.push(frame));
  events.buffer();
  events.emit('messaging-history.set', { chats: [], contacts: [], messages: [message('past', 86400000)], isLatest: true, progress: 100 });
  events.flush();
  assert.equal(received.length, 0);
  assert.equal(history.length, 1);
  assert.equal(history[0].messages[0].key.id, 'past');
  assert.equal(getMessageTimestampMs(history[0].messages[0]), nowMs - 86400000);
});
