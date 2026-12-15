import test from 'node:test';
import assert from 'node:assert/strict';
import { WEBSITE_CAMPAIGN, WEBSITE_WELCOME, buildWebsiteSalesTurn, extractWebsiteSalesTurn } from '../services/websiteSalesConversation.js';
import { isReturningWebsiteCampaign } from '../utils/websiteCampaignContext.js';

const turn = (sales, decision = {}, extra = {}) => buildWebsiteSalesTurn({ agent: { version: 'v1', sales, history: [{ role: 'assistant', text: WEBSITE_WELCOME }], ...extra }, decision, images: [], batchKey: 'batch' });

test('reconoce ambos saludos de campaña solo si ya hubo atención del negocio', () => {
  for (const text of ['¡Hola! Quiero más información de la oferta de pagina web.', 'Hola, tengo un negocio y quiero información sobre la página web de $990 al año.']) {
    assert.equal(isReturningWebsiteCampaign({ text }), false);
    assert.equal(isReturningWebsiteCampaign({ text, history: [{ role: 'customer', text }] }), false);
    assert.equal(isReturningWebsiteCampaign({ text, history: [{ role: 'assistant', text: 'Cuéntame de tu negocio' }] }), true);
    assert.equal(isReturningWebsiteCampaign({ text, conversationContext: [{ role: 'business', text: 'Audio anterior', mediaType: 'audio' }] }), true);
  }
  assert.equal(isReturningWebsiteCampaign({ text: 'Mi negocio es una florería', history: [{ role: 'assistant', text: WEBSITE_WELCOME }] }), false);
});

test('contacto que vuelve recibe reconocimiento y solo preguntas pendientes sin audio de presentación', () => {
  const build = sales => buildWebsiteSalesTurn({ agent: { sales }, decision: {}, images: [], batchKey: 'return', returningCampaign: true,
    audioOptions: [{ moment: 'welcome', script: WEBSITE_WELCOME }] });
  const unknown = build({});
  assert.match(unknown.reply, /ya habíamos platicado.*página web.*Con quién/s);
  assert.doesNotMatch(unknown.reply, /Mi nombre es Sergio/);
  assert.equal(unknown.audioMoment, '');
  const known = build({ contactName: 'Ana', activity: 'Florería' });
  assert.match(known.reply, /Qué tal, Ana.*ya habíamos platicado.*Para qué/s);
  assert.doesNotMatch(known.reply, /Con quién|a qué se dedica/i);
  const examples = build({ contactName: 'Ana', activity: 'Florería', objective: 'Catálogo' });
  assert.match(examples.reply, /ya habíamos platicado/);
  assert.equal(examples.messages.length, 1);
  assert.deepEqual(build(examples.sales).messages, []);
});

test('continuidad de campaña llega al modelo con los datos anteriores', async () => {
  await extractWebsiteSalesTurn({ sales: { contactName: 'Ana', activity: 'Florería' }, returningCampaign: true }, async (_resource, body) => {
    const input = JSON.parse(body.input[0].content[0].text);
    assert.equal(input.returningCampaign, true);
    assert.equal(input.sales.activity, 'Florería');
    assert.match(body.instructions, /pregunta solo lo que falte/);
    return { output_text: '{}' };
  });
});

test('oportunidad de muestra se aplica a cualquier negocio conocido que ya revisó ejemplos', () => {
  for (const activity of ['Carrocerías y remolques', 'Florería', 'Despacho contable', 'Tienda de aceites']) {
    for (const sampleOpportunity of ['design_doubt', 'visualize_business']) {
      const sales = { contactName: 'Cliente', activity, objective: 'Catálogo y cotizaciones', basicExamplesSent: true, premiumExamplesSent: true };
      const result = turn(sales, { nextStep: 'offer_sample', sampleOpportunity });
      assert.equal(result.action, 'ask');
      assert.match(result.reply, /muestra gratuita.*tu negocio/s);
      assert.match(result.reply, /¿Te gustaría que empecemos por la muestra/);
      assert.doesNotMatch(result.reply, /anticipo|\$|te paso|asesor/i);
      assert.equal(result.sales.sampleOfferSent, true);
      assert.equal(result.sales.sampleOfferReason, sampleOpportunity);
      assert.equal(result.sales.sampleAccepted, undefined);
      assert.equal(result.payment, undefined);
      assert.equal(turn(result.sales, { nextStep: 'accept_sample' }).action, 'start_sample');
    }
  }
});
test('muestra por diseño no se dispara en bienvenida, dudas normales, rechazos ni pagos directos', () => {
  const qualified = { contactName: 'Ana', activity: 'Florería', objective: 'Catálogo', basicExamplesSent: true };
  for (const sales of [{}, { contactName: 'Ana' }, { ...qualified, basicExamplesSent: false }, { ...qualified, sampleDeclined: true }, { ...qualified, sampleOfferSent: true }]) {
    const result = turn(sales, { nextStep: 'offer_sample', sampleOpportunity: 'design_doubt' });
    assert.doesNotMatch(result.reply, /te propongo preparar una muestra gratuita/);
  }
  assert.doesNotMatch(turn(qualified, { sampleOpportunity: 'none', reply: 'Con gusto.' }).reply, /muestra gratuita/);
  assert.doesNotMatch(turn(qualified, { sampleOpportunity: 'design_doubt', nextStep: 'pay' }).reply, /muestra gratuita/);
  assert.equal(turn(qualified, { sampleOpportunity: 'design_doubt', stop: true }).action, 'pause');
  assert.equal(turn(qualified, { sampleOpportunity: 'design_doubt', needsHuman: true, handoffReason: 'explicit_human' }).action, 'handoff');
  assert.equal(turn(qualified, { sampleOpportunity: 'design_doubt', nextStep: 'paid_claim' }).action, 'handoff');
});
test('necesidad visual y publicidad mantiene muestra activa y revisión publicitaria separada', () => {
  const sales = { contactName: 'Marcos', activity: 'Carrocerías y remolques', objective: 'Catálogo y publicidad', basicExamplesSent: true };
  const result = turn(sales, { sampleOpportunity: 'design_doubt', advertisingSupportRequested: true, needsHuman: true, handoffReason: 'other_service' });
  assert.equal(result.action, 'ask');
  assert.equal(result.reviewPending, 'advertising_support');
  assert.match(result.reply, /muestra gratuita/);
  assert.match(result.reply, /revisar el acompañamiento en publicidad/);
  const declined = turn(result.sales, { nextStep: 'decline_sample' });
  assert.equal(declined.sales.sampleDeclined, true);
  assert.equal(declined.action, 'ask');
  assert.doesNotMatch(declined.reply, /anticipo|OXXO|muestra gratuita/);
  assert.doesNotMatch(turn(declined.sales, { sampleOpportunity: 'design_doubt' }).reply, /te propongo preparar una muestra/);
});
test('una duda real de diseño puede acompañar la comparación, sin ofrecer muestra en comparaciones simples', () => {
  const sales = { contactName: 'Ana', activity: 'Florería', objective: 'Catálogo', basicExamplesSent: true };
  const visual = turn(sales, { planComparison: true, sampleOpportunity: 'design_doubt' });
  assert.match(visual.reply, /más secciones personalizadas/);
  assert.match(visual.reply, /muestra gratuita/);
  assert.doesNotMatch(turn(sales, { planComparison: true, sampleOpportunity: 'none' }).reply, /muestra gratuita/);
});

test('Marcos recibe comparación útil sin escogerle un plan ni iniciar pago o muestra', () => {
  const sales = { contactName: 'Marcos', activity: 'Venta de carrocerías y remolques', basicExamplesSent: true, premiumExamplesSent: true, paymentStage: 'method' };
  const result = turn(sales, { planComparison: true, asksAboutAdvertising: true, nextStep: 'pay', selectedPlan: 'basic', needsHuman: true, handoffReason: 'unverified_terms' });
  assert.equal(result.action, 'ask');
  assert.match(result.reply, /presentación más amplia/);
  assert.match(result.reply, /publicidad se trabaja por separado/);
  assert.match(result.reply, /\$990.*\$1,690.*\$590/s);
  assert.doesNotMatch(result.reply, /No es más publicidad|Básico te funciona|plantilla|campañas incluidas|¿Te gustaría avanzar/);
  assert.equal(result.sales.selectedPlan, undefined);
  assert.equal(result.payment, undefined);
  assert.deepEqual(result.messages, []);
});
test('comparar planes no añade una exclusión de publicidad si no se preguntó por ella', () => {
  const result = turn({ contactName: 'Marcos' }, { planComparison: true });
  assert.doesNotMatch(result.reply, /publicidad|anuncios/);
});
test('Andrés recibe una respuesta breve y el enlace oficial antes de seguir con venta o pago', () => {
  const result = turn({ contactName: 'Andres', activity: 'Reventa', objective: 'Tienda online', basicExamplesSent: true, paymentStage: 'method' }, {
    trustConcern: true, needsHuman: true, handoffReason: 'unverified_terms', reply: 'Una explicación muy larga del negocio.',
  });
  assert.equal(result.action, 'ask');
  assert.match(result.reply, /Claro, Andres/);
  assert.match(result.reply, /https:\/\/negociosweb.mx\/nosotros/);
  assert.ok(result.reply.length < 160);
  assert.deepEqual(result.messages, []);
  assert.equal(result.payment, undefined);
  assert.equal(result.sales.trustInfoShared, true);
});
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
  assert.equal(basic.messages.length, 1);
  assert.match(basic.messages.join('\n'), /crumamultiservicios/);
  assert.match(basic.messages.join('\n'), /renovación anual es de \$590/);
  assert.match(basic.messages[0], /ripesa.*trevaarquitectura.*tafer-web.*orga-vid/s);
  assert.match(basic.messages[0], /Pro \/ Premium — \$1,690/);
  assert.equal((basic.messages[0].match(/https:\/\//g) || []).length, 8);
  assert.equal(basic.sales.basicExamplesSent, true);
  assert.equal(basic.sales.premiumExamplesSent, true);
  assert.equal(basic.sales.selectedPlan, undefined);
  assert.deepEqual(turn(basic.sales, { wantsPremium: true }).messages, []);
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
  assert.equal(turn(sales, { needsHuman: true, handoffReason: 'purchase' }).action, 'handoff');
  assert.deepEqual(turn(sales, { needsHuman: true, handoffReason: 'purchase' }).messages, []);
});
test('el objetivo de Adrián no se deriva por un flag sin motivo o una función por confirmar', () => {
  for (const handoffReason of [undefined, 'none', 'unverified_capability', 'unverified_terms']) {
    const result = turn({ contactName: 'Adrian', activity: 'Impermeabilizantes para casa' }, {
      objective: 'Quisiera tener un catálogo en línea y poder subir productos.',
      needsHuman: true, handoffReason, reply: 'Te paso con una persona del equipo para continuar con tu solicitud.',
    });
    assert.equal(result.action, 'ask');
    assert.equal(result.sales.basicExamplesSent, true);
    assert.match(result.messages.join('\n'), /Adrian.*aquí/);
    assert.match(result.messages.join('\n'), /crumamultiservicios/);
    assert.doesNotMatch(result.reply, /persona del equipo/);
  }
});
test('petición de asesor se respeta antes de ejemplos y dudas no confirmadas pueden derivarse después', () => {
  assert.equal(turn({}, { needsHuman: true, handoffReason: 'explicit_human' }).action, 'handoff');
  assert.equal(turn({ basicExamplesSent: true }, { needsHuman: true, handoffReason: 'unverified_capability' }).action, 'handoff');
});
test('el modelo recibe información de la agencia y el anuncio, sin paquetes antiguos', async () => {
  const result = await extractWebsiteSalesTurn({ sales: { contactName: 'Ana' }, text: '¿Dónde están?' }, async (_path, body) => {
    assert.match(body.instructions, /Ciudad Mante/);
    assert.match(body.instructions, /Correos corporativos ilimitados/);
    assert.match(body.instructions, /MUESTRA SEGÚN LA NECESIDAD/);
    assert.match(body.instructions, /no reiniciar el plazo/);
    assert.match(body.instructions, /Quisiera tener un catálogo en línea y poder subir productos/);
    return { output_text: JSON.stringify({ contactName: '', companyName: '', activity: '', objective: '', reply: 'Estamos en Ciudad Mante y atendemos todo México.', wantsPremium: false, needsHuman: false, stop: false }) };
  });
  assert.equal(result.contactName, 'Ana');
});

test('al preguntar cómo iniciar ofrece muestra opcional con anticipo exacto del plan elegido', () => {
  for (const [selectedPlan, amount] of [['basic', '$495'], ['premium', '$845']]) {
    const result = turn({ contactName: 'Adrián', activity: 'Cercas de metal', objective: 'Catálogo', basicExamplesSent: true, selectedPlan }, {
      nextStep: 'start', needsHuman: true, handoffReason: 'purchase',
    });
    assert.equal(result.action, 'ask');
    assert.equal(result.sales.sampleOfferSent, true);
    assert.match(result.reply, /anticipo del 50%/);
    assert.ok(result.reply.includes(amount));
    assert.match(result.reply, /muestra gratuita.*¿Te gustaría verla/s);
    assert.deepEqual(result.messages, []);
  }
});
test('ver Premium no cambia el anticipo del Básico sin elegir ese plan', () => {
  const result = turn({ contactName: 'Ana', basicExamplesSent: true, premiumExamplesSent: true }, { nextStep: 'start' });
  assert.match(result.reply, /\$495/);
  assert.doesNotMatch(result.reply, /\$845/);
});
test('aceptar muestra requiere invitación previa, y el rechazo permite continuar con el anticipo', () => {
  const sales = { contactName: 'Ana', activity: 'Florería', objective: 'Vender', basicExamplesSent: true };
  assert.equal(turn(sales, { nextStep: 'accept_sample' }).action, 'ask');
  const offered = turn(sales, { nextStep: 'start' });
  const accepted = turn(offered.sales, { nextStep: 'accept_sample' });
  assert.equal(accepted.action, 'start_sample');
  assert.equal(accepted.sales.sampleAccepted, true);
  const declined = turn(offered.sales, { nextStep: 'decline_sample' });
  assert.equal(declined.action, 'ask');
  assert.equal(declined.sales.sampleDeclined, true);
  assert.match(declined.reply, /anticipo del 50% es de \$495/);
  assert.match(declined.reply, /OXXO.*SPEI/);
  assert.doesNotMatch(declined.reply, /muestra gratuita/);
  assert.notEqual(turn(declined.sales, { nextStep: 'start' }).sales.sampleAccepted, true);
});
test('pago directo, humano y cancelación tienen prioridad sobre la invitación a muestra', () => {
  const sales = { contactName: 'Ana', basicExamplesSent: true, sampleOfferSent: true };
  assert.equal(turn(sales, { nextStep: 'pay' }).action, 'ask');
  assert.equal(turn(sales, { nextStep: 'accept_sample', needsHuman: true, handoffReason: 'explicit_human' }).action, 'handoff');
  assert.equal(turn(sales, { nextStep: 'accept_sample', stop: true }).action, 'pause');
});

test('OXXO recopila nombre completo y correo antes de preparar la ficha sin inventarlos', () => {
  const sales = { contactName: 'Adrián', basicExamplesSent: true, sampleOfferSent: true };
  const first = turn(sales, { nextStep: 'pay', paymentMethod: 'oxxo' });
  assert.equal(first.action, 'ask');
  assert.match(first.reply, /nombre y apellido.*correo/);
  assert.equal(first.payment, undefined);
  const ready = turn(first.sales, { paymentCustomerName: 'Adrián López', paymentEmail: 'adrian@example.com' });
  assert.equal(ready.action, 'prepare_payment');
  assert.equal(ready.payment.method, 'oxxo');
  assert.equal(ready.payment.customerName, 'Adrián López');
  assert.equal(ready.payment.email, 'adrian@example.com');
  assert.equal(ready.payment.amount, '495.00');
  assert.equal(ready.sales.paymentStage, 'awaiting_payment');
});
test('SPEI prepara exactamente el 50% del plan y un saludo posterior no crea otra referencia', () => {
  for (const [selectedPlan, amount] of [['basic', '495.00'], ['premium', '845.00']]) {
    const ready = turn({ contactName: 'Adrián', basicExamplesSent: true, selectedPlan }, { nextStep: 'pay', paymentMethod: 'spei' });
    assert.equal(ready.action, 'prepare_payment');
    assert.equal(ready.payment.amount, amount);
    assert.equal(ready.payment.customerName, 'Adrián');
    assert.equal(ready.payment.email, '');
    assert.equal(turn(ready.sales, { reply: 'Gracias a ti.' }).payment, undefined);
    assert.equal(turn(ready.sales, { nextStep: 'paid_claim' }).action, 'handoff');
  }
});
