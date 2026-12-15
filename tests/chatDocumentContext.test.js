import test from 'node:test';
import assert from 'node:assert/strict';
import { enrichChatDocument, mergeDocumentMemory, rememberedDocumentContext } from '../services/chatDocumentContext.js';
import { compactSampleContext } from '../services/sampleAgentContext.js';

test('lee incluso cuando un documento tiene caption y conserva el resultado en el mensaje', async () => {
  let stored, reads = 0;
  const message = { mediaType: 'document', fileName: 'Catálogo.pdf', mediaUrl: 'stored-file', content: 'Estos son nuestros servicios' };
  const options = { leadId: 'customer-a', messageRef: { update: async patch => { stored = patch.documentAnalysis; } }, readDocument: async (file, { leadId }) => {
    reads++; assert.equal(file.content, message.content); assert.equal(leadId, 'customer-a');
    return { sourceUrl: file.mediaUrl, text: 'Instalación de cámaras frigoríficas.', warnings: [] };
  } };
  const first = await enrichChatDocument(message, options);
  assert.match(first.documentText, /Estos son nuestros servicios/);
  assert.match(first.documentText, /cámaras frigoríficas/);
  assert.equal(stored.status, 'ready');
  await enrichChatDocument({ ...message, documentAnalysis: stored }, options);
  assert.equal(reads, 1);
});

test('fallo de lectura se hace explícito y no se reintenta indefinidamente en cada turno', async () => {
  let reads = 0;
  const message = { mediaType: 'document', mediaUrl: 'protected-file', fileName: 'Presentación.ppt' };
  const options = { now: () => 1000, readDocument: async () => { reads++; throw Error('Protected'); } };
  const failed = await enrichChatDocument(message, options);
  assert.equal(failed.documentStatus, 'failed');
  assert.match(failed.documentText, /PDF o imágenes/);
  await enrichChatDocument(failed, options);
  assert.equal(reads, 1);
  await enrichChatDocument(failed, { ...options, now: () => 301001 });
  assert.equal(reads, 2);
});

test('un documento reemplazado no reutiliza el contenido del archivo anterior', async () => {
  const result = await enrichChatDocument({ mediaType: 'pdf', mediaUrl: 'new', documentAnalysis: { sourceUrl: 'old', text: 'Dato anterior' } }, { readDocument: async message => ({ sourceUrl: message.mediaUrl, text: 'Dato nuevo' }) });
  assert.match(result.documentText, /Dato nuevo/);
  assert.doesNotMatch(result.documentText, /Dato anterior/);
});

test('un error al persistir no se presenta falsamente como fallo del documento', async () => {
  await assert.rejects(enrichChatDocument({ mediaType: 'document', mediaUrl: 'file' }, { readDocument: async () => ({ text: 'Datos legibles', sourceUrl: 'file' }), messageRef: { update: async () => { throw Error('Database unavailable'); } } }), /Database unavailable/);
});

test('los documentos se mantienen en contexto después de más de doce mensajes, dentro de límites', () => {
  const memory = mergeDocumentMemory([], Array.from({ length: 6 }, (_, i) => ({ id: `file-${i}`, mediaType: 'document', fileName: `Catálogo ${i}`, mediaUrl: `url-${i}`, documentAnalysis: { text: 'Hecho comercial '.repeat(1000), warnings: [] } })));
  assert.equal(memory.length, 4);
  assert.ok(memory.every(item => item.text.length <= 6000));
  const context = [...rememberedDocumentContext(memory), ...Array.from({ length: 20 }, (_, i) => ({ role: 'customer', messageId: `text-${i}`, text: `Pregunta ${i}` }))];
  const compact = compactSampleContext([], context).conversationContext;
  assert.equal(compact.length, 12);
  assert.equal(compact.filter(item => item.mediaType === 'document').length, 4);
  assert.equal(compact.at(-1).text, 'Pregunta 19');
});
