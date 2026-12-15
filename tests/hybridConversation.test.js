import test from 'node:test';
import assert from 'node:assert/strict';
import { asAdvisorMessage, currentMessageOrigin, advisorRevisionPatch } from '../services/hybridConversation.js';
import { buildWebsiteSalesTurn, extractWebsiteSalesTurn } from '../services/websiteSalesConversation.js';

test('los envíos humanos conservan origen en llamadas anidadas y no contaminan automatizaciones simultáneas', async () => {
  await Promise.all([
    asAdvisorMessage(async () => { await Promise.resolve(); assert.equal(currentMessageOrigin(), 'advisor'); }),
    (async () => { await Promise.resolve(); assert.equal(currentMessageOrigin(), 'automation'); })(),
  ]);
  assert.equal(currentMessageOrigin(), 'automation');
});

test('una comparación complementa el alcance explicado manualmente sin sustituirlo con un audio genérico', () => {
  const reply = 'Como te comentaba, el Básico usa la plantilla; el Premium permite personalizar las secciones.';
  const turn = buildWebsiteSalesTurn({ agent: { sales: { contactName: 'Juan', basicExamplesSent: true } }, decision: { planComparison: true, reply }, images: [], batchKey: '1',
    conversationContext: [{ origin: 'advisor', text: 'El Básico está basado en plantilla fija.' }], audioOptions: [{ moment: 'plan_comparison', script: 'Diseño personalizado en ambos planes' }] });
  assert.equal(turn.reply, reply);
  assert.equal(turn.audioMoment, '');
});

test('la extracción comercial recibe reglas híbridas y el contexto como datos', async () => {
  const context = [{ origin: 'advisor', text: 'Máximo 2 días' }];
  await extractWebsiteSalesTurn({ conversationContext: context, text: '¿Y el anticipo?' }, async (_path, body) => {
    assert.match(body.instructions, /resumeShouldReply=false/);
    assert.match(body.instructions, /no prometas «24 horas»/);
    assert.deepEqual(JSON.parse(body.input[0].content[0].text).conversationContext, context);
    return { output_text: JSON.stringify({ reply: 'El anticipo es del 50%.', resumeShouldReply: true }) };
  });
});

test('intervención manual invalida el turno sin activar un asistente pausado', () => {
  const patch = advisorRevisionPatch({ sampleAgent: { enabled: false, inboxRevision: 4 } }, new Date(1000));
  assert.equal(patch['sampleAgent.inboxRevision'], 5);
  assert.equal(patch['sampleAgent.enabled'], undefined);
  assert.deepEqual(advisorRevisionPatch({}), {});
});

test('persistencia atómica: ecos no duplican revisiones ni cambian envíos automáticos a humanos', async () => {
  const { closingDb } = await import('./helpers/closingDb.js');
  const { createConversationMessagePersister } = await import('../services/hybridConversation.js');
  const memory = closingDb({ 'leads/juan': { sampleAgent: { enabled: true, inboxRevision: 2 } } });
  const leadRef = { ...memory.db.collection('leads').doc('juan'), collection: name => memory.db.collection(`leads/juan/${name}`) };
  const persist = createConversationMessagePersister({ db: memory.db, messageDocIdFromWaId: id => id });
  await persist(leadRef, { sender: 'business', content: 'Automático' }, 'bot');
  await persist(leadRef, { sender: 'business', origin: 'advisor', content: 'Automático' }, 'bot');
  assert.equal(memory.read('leads/juan/messages/bot').origin, 'automation');
  assert.equal(memory.read('leads/juan').sampleAgent.inboxRevision, 2);
  await asAdvisorMessage(() => persist(leadRef, { sender: 'business', content: 'Máximo 2 días' }, 'manual'));
  await persist(leadRef, { sender: 'business', origin: 'advisor', content: 'Máximo 2 días' }, 'manual');
  assert.equal(memory.read('leads/juan/messages/manual').origin, 'advisor');
  assert.equal(memory.read('leads/juan').sampleAgent.inboxRevision, 3);
  assert.equal(memory.read('leads/juan').sampleAgent.enabled, true);
});

test('la respuesta del asesor resuelve la alerta sin reactivar respuestas automáticas', () => {
  const at = new Date(1000);
  const patch = advisorRevisionPatch({ sampleAgent: { enabled: false, review: { status: 'pending', reason: 'ai_identity_question' } } }, at);
  assert.equal(patch['sampleAgent.review.status'], 'resolved');
  assert.equal(patch['sampleAgent.review.resolvedAt'], at);
  assert.equal(patch['sampleAgent.enabled'], undefined);
});
