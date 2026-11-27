import test from 'node:test';
import assert from 'node:assert/strict';
import { WEBSITE_CAMPAIGN, WEBSITE_WELCOME, buildWebsiteSalesTurn, extractWebsiteSalesTurn } from '../services/websiteSalesConversation.js';

const turn = (sales, decision = {}, extra = {}) => buildWebsiteSalesTurn({ agent: { version: 'v1', sales, history: [{ role: 'assistant', text: WEBSITE_WELCOME }], ...extra }, decision, images: [], batchKey: 'batch' });
test('campaña distingue pago inicial, renovación y anuncio de 24 horas', () => {
  assert.equal(WEBSITE_CAMPAIGN.price, '$990 MXN');
  assert.equal(WEBSITE_CAMPAIGN.renewal, '$590 MXN al año, sin aumento');
  assert.equal(WEBSITE_CAMPAIGN.premiumPrice, '$1,690 MXN');
  assert.equal(WEBSITE_CAMPAIGN.delivery, '24 horas');
});
test('conserva nombre y espera negocio y objetivo antes de mostrar ejemplos', () => {
  assert.match(turn({ contactName: 'Ana' }).reply, /Ana.*negocio/);
  const objective = turn({ contactName: 'Ana', activity: 'Florería' });
  assert.match(objective.reply, /Para qué/);
  assert.deepEqual(objective.messages, []);
  const basic = turn({ contactName: 'Ana', activity: 'Florería', objective: 'Vender arreglos' });
  assert.equal(basic.messages.length, 3);
  assert.match(basic.messages.join('\n'), /crumamultiservicios/);
  assert.match(basic.messages.join('\n'), /renovación anual es de \$590/);
  assert.doesNotMatch(basic.messages.join('\n'), /ripesa|1,690/);
  assert.equal(basic.sales.basicExamplesSent, true);
});
test('no envía Premium después de un ok; lo ofrece por interés explícito después de Básicos', () => {
  const sales = { contactName: 'Ana', activity: 'Florería', objective: 'Vender', basicExamplesSent: true };
  assert.deepEqual(turn(sales, { reply: '¿Te gustaría continuar con el Básico?' }).messages, []);
  const premium = turn(sales, { wantsPremium: true });
  assert.match(premium.messages.join('\n'), /ripesa.mx/);
  assert.match(premium.messages.join('\n'), /1,690/);
  assert.deepEqual(turn(premium.sales, { wantsPremium: true }).messages, []);
});
test('rechazo y contratación no disparan ejemplos aunque los datos estén completos', () => {
  const sales = { contactName: 'Ana', activity: 'Florería', objective: 'Vender' };
  assert.equal(turn(sales, { stop: true }).action, 'pause');
  assert.equal(turn(sales, { needsHuman: true }).action, 'handoff');
  assert.deepEqual(turn(sales, { needsHuman: true }).messages, []);
});
test('el modelo recibe información de la agencia y el anuncio, sin paquetes antiguos', async () => {
  const result = await extractWebsiteSalesTurn({ sales: { contactName: 'Ana' }, text: '¿Dónde están?' }, async (_path, body) => {
    assert.match(body.instructions, /Ciudad Mante/);
    assert.match(body.instructions, /Correos corporativos ilimitados/);
    assert.match(body.instructions, /No generes ni ofrezcas muestras/);
    assert.match(body.instructions, /no reiniciar el plazo/);
    return { output_text: JSON.stringify({ contactName: '', companyName: '', activity: '', objective: '', reply: 'Estamos en Ciudad Mante y atendemos todo México.', wantsPremium: false, needsHuman: false, stop: false }) };
  });
  assert.equal(result.contactName, 'Ana');
});
