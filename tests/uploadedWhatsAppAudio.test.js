import test from 'node:test';
import assert from 'node:assert/strict';
import { sendUploadedWhatsAppAudio } from '../services/uploadedWhatsAppAudio.js';
import { createConversationMessagePersister, asAdvisorMessage } from '../services/hybridConversation.js';
import { closingDb } from './helpers/closingDb.js';

function storage(options = {}) {
  const operations = [], files = new Map();
  const bucket = { file: path => ({
    save: async (bytes, metadata) => { operations.push('save'); if (options.saveError) throw Error('Storage unavailable'); files.set(path, { bytes, metadata }); },
    getSignedUrl: async () => { operations.push('url'); return options.noUrl ? [] : ['https://storage.example/audio.ogg']; },
  }) };
  return { bucket, files, operations };
}

test('guarda el audio antes de enviarlo y conserva una URL después de eliminar el temporal', async () => {
  const h = storage(), bytes = Buffer.from('ogg-audio'), temporary = new Map([['/upload.ogg', bytes]]);
  const result = await sendUploadedWhatsAppAudio({ bucket: h.bucket, target: 'lead', sourcePath: '/upload.ogg', id: () => 'file-1',
    readFile: path => temporary.get(path), ptt: false, forwarded: true,
    send: async (target, url, options) => {
      h.operations.push('send');
      assert.equal(target, 'lead'); assert.equal(url, 'https://storage.example/audio.ogg');
      assert.equal(options.audioSource, '/upload.ogg'); assert.equal(options.ptt, false); assert.equal(options.forwarded, true);
      assert.equal(h.files.size, 1);
      return { success: true, waMessageId: 'message-1' };
    } });
  temporary.clear();
  assert.deepEqual(h.operations, ['save', 'url', 'send']);
  assert.equal(result.mediaUrl, 'https://storage.example/audio.ogg');
  assert.equal(result.waMessageId, 'message-1');
  assert.deepEqual(h.files.get('audios/outbound/file-1.ogg').bytes, bytes);
});

test('no envía a WhatsApp si el audio está vacío o no puede guardarse con URL reproducible', async () => {
  for (const options of [{ empty: true }, { saveError: true }, { noUrl: true }]) {
    const h = storage(options); let sent = false;
    await assert.rejects(sendUploadedWhatsAppAudio({ bucket: h.bucket, target: 'lead', sourcePath: '/upload.ogg',
      readFile: () => options.empty ? Buffer.alloc(0) : Buffer.from('audio'),
      send: async () => { sent = true; } }));
    assert.equal(sent, false);
  }
});

test('si WhatsApp falla, el archivo guardado sigue existiendo y la solicitud informa del error', async () => {
  const h = storage();
  await assert.rejects(sendUploadedWhatsAppAudio({ bucket: h.bucket, target: 'lead', sourcePath: '/upload.ogg',
    readFile: () => Buffer.from('audio'), send: async () => { throw Error('WhatsApp unavailable'); } }), /WhatsApp unavailable/);
  assert.equal(h.files.size, 1);
});

test('el envío enriquece un eco previo sin URL, conserva un solo mensaje y registra al asesor una sola vez', async () => {
  const h = storage();
  const memory = closingDb({ 'leads/contact': { sampleAgent: { enabled: true, inboxRevision: 2 } },
    'leads/contact/messages/wa_sent-1': { sender: 'business', origin: 'history', content: '', mediaType: 'audio',
      mediaUrl: null, mediaPending: true, recoveryPlaceholder: false } });
  const leadRef = { ...memory.db.collection('leads').doc('contact'), collection: name => memory.db.collection(`leads/contact/${name}`) };
  const persist = createConversationMessagePersister({ db: memory.db, messageDocIdFromWaId: id => `wa_${id}` });
  await asAdvisorMessage(() => sendUploadedWhatsAppAudio({ bucket: h.bucket, target: 'contact', sourcePath: '/upload.ogg',
    readFile: () => Buffer.from('audio'), send: async (_target, mediaUrl) => {
      await persist(leadRef, { sender: 'business', content: '', mediaType: 'audio_ptt', mediaUrl }, 'sent-1');
      return { waMessageId: 'sent-1' };
    } }));
  const message = memory.read('leads/contact/messages/wa_sent-1');
  assert.equal(message.mediaUrl, 'https://storage.example/audio.ogg');
  assert.equal(message.mediaPending, false); assert.equal(message.origin, 'advisor');
  assert.equal(memory.read('leads/contact').sampleAgent.inboxRevision, 3);
  assert.equal(memory.rows().size, 2);
  // A later echo lacking the file must not remove the URL or duplicate activity.
  for (const mediaUrl of [null, '', '  ', undefined]) {
    await persist(leadRef, { sender: 'business', origin: 'advisor', mediaType: 'audio', mediaUrl }, 'sent-1');
  }
  assert.equal(memory.read('leads/contact/messages/wa_sent-1').mediaUrl, 'https://storage.example/audio.ogg');
  assert.equal(memory.read('leads/contact').sampleAgent.inboxRevision, 3);
});
