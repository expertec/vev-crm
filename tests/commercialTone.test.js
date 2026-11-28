import test from 'node:test';
import assert from 'node:assert/strict';
import { COMMERCIAL_TONE_INSTRUCTIONS, CONVERSATION_CONTINUITY_INSTRUCTIONS, customerReviewReply } from '../services/commercialTone.js';
import { extractWebsiteSalesTurn } from '../services/websiteSalesConversation.js';
import { extractConversationBrief, normalizeConversationBrief } from '../services/sampleConversationAgent.js';
import { interpretClosing, closingReply, conversationalClosingReply } from '../services/closingAgent.js';

test('la duda de Adrián se responde con valor concreto durante venta, muestra y cierre', async () => {
  const request = output => async (_resource, body) => {
    assert.ok(body.instructions.includes(COMMERCIAL_TONE_INSTRUCTIONS));
    assert.ok(body.instructions.includes(CONVERSATION_CONTINUITY_INSTRUCTIONS));
    assert.match(body.instructions, /catálogo que puedes compartir/);
    assert.match(body.instructions, /honestidad y precisión/);
    return { output_text: JSON.stringify(output) };
  };
  await extractWebsiteSalesTurn({ sales: { contactName: 'Adrián', activity: 'Puertas de acero' }, text: '¿Con esto voy a vender más o en qué me ayuda?' }, request({ reply: 'Te ayuda a mostrar tus modelos y recibir cotizaciones.', stop: false }));
  await extractConversationBrief({ message: { text: '¿En qué me ayuda?' } }, request({ action: 'respond', brief: normalizeConversationBrief({}), reply: 'Puedes compartir tu catálogo y recibir consultas.', audioMoment: 'none' }));
  await interpretClosing({ messages: [{ role: 'customer', text: '¿En qué me ayuda?' }], offer: {}, state: {} , request: request({ action: 'google' }) });
});

test('la revisión conserva continuidad y descarta anuncios de transferencia aunque los proponga el modelo', () => {
  for (const reply of ['Te paso con una persona del equipo.', 'Te transfiero con un asesor.', 'Voy a ponerte en contacto con otro agente.', 'Otra persona se pondrá en contacto contigo.']) {
    const result = customerReviewReply({ name: 'Marcos', reason: 'other_service', context: 'Página y acompañamiento en publicidad', reply });
    assert.match(result, /Entiendo, Marcos/);
    assert.match(result, /acompañamiento en publicidad/);
    assert.doesNotMatch(result, /te paso|transfiero|otro agente|otra persona/i);
  }
  const personal = 'Entiendo, Marcos. Reviso una propuesta para tu página y publicidad y seguimos por aquí.';
  assert.equal(customerReviewReply({ reason: 'other_service', reply: personal }), personal);
  assert.doesNotMatch(customerReviewReply({ reason: 'paid_claim', reply: 'Tu pago ya está confirmado.' }), /ya está confirmado/);
  assert.doesNotMatch(closingReply('handoff', {}, []), /paso con|asesor|persona del equipo/i);
});
test('la respuesta alternativa de Google explica beneficios sin añadir objeciones', () => {
  const reply = closingReply('google', {}, []);
  assert.match(reply, /presencia propia/);
  assert.match(reply, /consultar o cotizar/);
  assert.doesNotMatch(reply, /no podemos|no garantiza|no incluye|ventas aseguradas/i);
});

test('cierre comparte Nosotros al resolver confianza sin bloquear el enlace oficial', () => {
  const reply = conversationalClosingReply({ action: 'other', trustConcern: true, reply: 'Respuesta demasiado larga.' }, {}, []);
  assert.match(reply, /https:\/\/negociosweb.mx\/nosotros/);
  assert.ok(reply.length < 160);
});
