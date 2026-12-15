import test from 'node:test';
import assert from 'node:assert/strict';
import { setTimeout as delay, setImmediate as nextTick } from 'node:timers/promises';
import { attachWhatsAppPresence, createWhatsAppPresence, outgoingPresence, outgoingPresenceDelay } from '../services/whatsappPresence.js';
import { asAdvisorMessage } from '../services/hybridConversation.js';

test('el asesor envía texto y audio sin simulación, esperas ni preparación adicional de metadatos', async () => {
  const events = [];
  const socket = {
    sendPresenceUpdate: async () => { throw Error('No debe esperar presencia'); },
    sendMessage: async (jid, content) => { events.push(content); return { key: { id: 'manual' } }; },
  };
  const presence = createWhatsAppPresence({ getSocket: () => socket, sleep: async () => { throw Error('No debe simular escritura'); } });
  attachWhatsAppPresence(socket, presence, { prepareAudio: async () => { throw Error('No debe descargar para medir'); } });
  const audio = { audio: { url: 'voice.ogg' }, seconds: 120 };
  const result = await asAdvisorMessage(() => presence('client', 'recording', () => socket.sendMessage('client', audio)));
  await asAdvisorMessage(() => socket.sendMessage('client', { text: 'a'.repeat(1000) }));
  assert.equal(result.key.id, 'manual');
  assert.equal(events[0], audio);
  assert.equal(events.length, 2);
});

function setup(options = {}) {
  const events = [];
  const socket = {
    sendPresenceUpdate: async (type, jid) => events.push([type, jid]),
    sendMessage: async (jid, content, opts) => { events.push(['message', jid, content, opts]); return { key: { id: 'sent' } }; },
  };
  const sleeps = [];
  const presence = createWhatsAppPresence({ getSocket: () => socket, sleep: async ms => sleeps.push(ms), ...options });
  attachWhatsAppPresence(socket, presence);
  return { socket, events, sleeps, presence };
}
test('texto, archivos y notas de voz usan el indicador correspondiente; controles no lo activan', () => {
  assert.equal(outgoingPresence({ text: 'Hola' }), 'composing');
  assert.equal(outgoingPresence({ audio: { url: 'recording.ogg' }, ptt: true }), 'recording');
  for (const kind of ['image', 'video', 'document', 'contacts', 'location', 'sticker']) assert.equal(outgoingPresence({ [kind]: {} }), 'composing');
  assert.equal(outgoingPresence({ delete: { id: 'message' } }), '');
});
test('envíos directos del socket muestran estado antes de enviar y lo limpian después', async () => {
  const h = setup();
  attachWhatsAppPresence(h.socket, h.presence); // Installing twice must not duplicate sends.
  const content = { text: 'Hola, Adrian' }, options = { quoted: { key: { id: 'quoted' } } };
  const result = await h.socket.sendMessage('client@lid', content, options);
  assert.deepEqual(h.events, [['composing', 'client@lid'], ['message', 'client@lid', content, options], ['paused', 'client@lid']]);
  assert.equal(result.key.id, 'sent');
  assert.deepEqual(h.sleeps, [1120]);
  h.events.length = 0;
  await h.socket.sendMessage('client@lid', { audio: { url: 'welcome.ogg' }, ptt: true });
  assert.equal(h.events[0][0], 'recording');
  assert.equal(h.events.at(-1)[0], 'paused');
  assert.deepEqual(h.sleeps, [1120, 2000]);
});

test('escribiendo crece con el texto y el pie de imagen, sin inflar enlaces firmados', () => {
  assert.equal(outgoingPresenceDelay({ text: 'Hola' }), 1000);
  assert.equal(outgoingPresenceDelay({ text: 'a'.repeat(200) }), 7700);
  assert.equal(outgoingPresenceDelay({ text: 'a'.repeat(400) }), 14000);
  assert.equal(outgoingPresenceDelay({ image: { url: 'image' }, caption: 'a'.repeat(200) }), 7700);
  assert.equal(outgoingPresenceDelay({ text: `Revisa https://example.com/${'x'.repeat(500)}` }), outgoingPresenceDelay({ text: 'Revisa enlace' }));
  assert.equal(outgoingPresenceDelay({ delete: { id: 'message' } }), 0);
});
test('grabando sigue la duración real del audio y mantiene límites para archivos largos', () => {
  assert.equal(outgoingPresenceDelay({ audio: Buffer.alloc(10), seconds: 5 }), 5000);
  assert.equal(outgoingPresenceDelay({ audio: Buffer.alloc(10), seconds: 20 }), 20000);
  assert.equal(outgoingPresenceDelay({ audio: Buffer.alloc(10), seconds: 120 }), 45000);
  assert.equal(outgoingPresenceDelay({ audio: Buffer.alloc(40000), mimetype: 'audio/ogg' }), 10000);
  assert.equal(outgoingPresenceDelay({ audio: Buffer.alloc(80000), mimetype: 'audio/ogg' }), 20000);
});
test('el envío de audio mide su duración con grabando activo y envía el contenido preparado', async () => {
  const events = [], sleeps = [], bytes = Buffer.from('voice');
  const socket = { sendPresenceUpdate: async type => events.push(type), sendMessage: async (_jid, content) => { assert.equal(content.seconds, 12); assert.equal(content.audio, bytes); events.push('sent'); } };
  const presence = createWhatsAppPresence({ getSocket: () => socket, sleep: async ms => sleeps.push(ms) });
  attachWhatsAppPresence(socket, presence, { prepareAudio: async content => { assert.equal(events.at(-1), 'recording'); return { ...content, audio: bytes, seconds: 12 }; } });
  await socket.sendMessage('client', { audio: { url: 'https://example.com/voice.ogg' } });
  assert.deepEqual(sleeps, [12000]);
  assert.equal(events.at(-1), 'paused');
});
test('audio mantiene grabando durante preparación y envío, sin pausa intermedia', async () => {
  const h = setup();
  await h.presence('client', 'recording', async () => {
    h.events.push(['preparing']);
    await h.socket.sendMessage('client', { audio: Buffer.from('voice'), ptt: true });
    assert.equal(h.events.filter(event => event[0] === 'paused').length, 0);
  });
  assert.equal(h.events[0][0], 'recording');
  assert.equal(h.events[1][0], 'preparing');
  assert.equal(h.events.filter(event => event[0] === 'paused').length, 1);
});
test('si falla el envío limpia el estado y conserva el error original', async () => {
  const events = [], failure = new Error('WhatsApp desconectado');
  const socket = { sendPresenceUpdate: async type => events.push(type), sendMessage: async () => { throw failure; } };
  attachWhatsAppPresence(socket, createWhatsAppPresence({ getSocket: () => socket, sleep: async () => {} }));
  await assert.rejects(socket.sendMessage('client', { text: 'Hola' }), error => error === failure);
  assert.deepEqual(events, ['composing', 'paused']);
});
test('errores o tiempos de espera del indicador nunca bloquean el mensaje', async () => {
  for (const sendPresenceUpdate of [async () => { throw Error('No disponible'); }, () => new Promise(() => {})]) {
    let sent = 0;
    const socket = { sendPresenceUpdate, sendMessage: async () => { sent++; } };
    attachWhatsAppPresence(socket, createWhatsAppPresence({ getSocket: () => socket, sleep: async () => {}, updateTimeoutMs: 5 }));
    await socket.sendMessage('client', { audio: Buffer.from('voice') });
    assert.equal(sent, 1);
  }
});
test('refresca envíos largos y deja de refrescar al terminar', async () => {
  const h = setup({ refreshMs: 5 });
  await h.presence('client', 'recording', () => delay(25));
  assert.ok(h.events.filter(event => event[0] === 'recording').length >= 2);
  assert.equal(h.events.at(-1)[0], 'paused');
  const count = h.events.length;
  await delay(15);
  assert.equal(h.events.length, count);
});
test('envíos simultáneos del mismo chat mantienen grabando y no limpian el otro envío', async () => {
  const h = setup();
  let finishText, finishAudio;
  const text = h.presence('client', 'composing', () => new Promise(resolve => { finishText = resolve; }));
  await nextTick();
  const audio = h.presence('client', 'recording', () => new Promise(resolve => { finishAudio = resolve; }));
  await nextTick();
  finishText(); await text;
  assert.equal(h.events.at(-1)[0], 'recording');
  assert.equal(h.events.filter(event => event[0] === 'paused').length, 0);
  finishAudio(); await audio;
  assert.equal(h.events.at(-1)[0], 'paused');
});
test('una reconexión no recibe presencia pendiente de la conexión anterior', async () => {
  const old = [], fresh = [];
  let socket = { sendPresenceUpdate: async type => old.push(type) };
  const presence = createWhatsAppPresence({ getSocket: () => socket });
  await presence('client', 'composing', async () => { socket = { sendPresenceUpdate: async type => fresh.push(type) }; });
  assert.deepEqual(old, ['composing']);
  assert.deepEqual(fresh, []);
});
