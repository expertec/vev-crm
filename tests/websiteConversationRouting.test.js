import test from 'node:test';
import assert from 'node:assert/strict';
import { needsWebsiteSalesRouting, resolveLegacyWebsiteMode, recoverWebsiteSales } from '../services/websiteConversationRouting.js';
import { WEBSITE_SALES_MODE } from '../services/websiteSalesConversation.js';

test('solo revisa campañas antiguas sin paso definido y contactos nuevos; protege muestras aceptadas o avanzadas', () => {
  assert.equal(needsWebsiteSalesRouting({}), true);
  const agent = { source: 'campaign_context', status: 'collecting', brief: { companyName: 'Prokleen', activity: 'Limpieza', objective: 'Captar clientes' } };
  assert.equal(needsWebsiteSalesRouting({ sampleAgent: agent }), true);
  for (const patch of [{ mode: WEBSITE_SALES_MODE }, { mode: 'sample_brief' }, { sales: { sampleAccepted: true } }, { confirmationHash: 'summary' }, { status: 'generating' }, { negocioId: 'site' }, { regenerationId: 'renewal' }]) {
    assert.equal(needsWebsiteSalesRouting({ sampleAgent: { ...agent, ...patch } }), false);
  }
});
test('el clasificador exige aceptación del cliente; bienvenida antigua y datos no equivalen a consentimiento', async () => {
  const mode = await resolveLegacyWebsiteMode({ history: [{ role: 'assistant', text: 'Voy a ayudarte con tu muestra' }, { role: 'customer', text: 'Vendemos productos de limpieza' }] }, async (_path, body) => {
    assert.match(body.instructions, /NO prueban aceptación/);
    assert.match(body.instructions, /CLIENTE/);
    return { output_text: JSON.stringify({ mode: WEBSITE_SALES_MODE }) };
  });
  assert.equal(mode, WEBSITE_SALES_MODE);
  await assert.rejects(resolveLegacyWebsiteMode({}, async () => ({ status: 'incomplete' })), /comprobar/);
});
test('recupera datos y ejemplos enviados sin confundir enlaces del cliente con una entrega', () => {
  const lead = { sampleAgent: { brief: { companyName: 'Prokleen', activity: 'Limpieza', objective: 'Clientes' } } };
  const inbound = recoverWebsiteSales(lead, [{ role: 'customer', text: 'Vi https://ripesa.mx/' }]);
  assert.equal(inbound.premiumExamplesSent, undefined);
  const sent = recoverWebsiteSales(lead, [{ role: 'assistant', text: 'https://crumamultiservicios.com/ https://ripesa.mx/' }]);
  assert.equal(sent.companyName, 'Prokleen');
  assert.equal(sent.basicExamplesSent, true);
  assert.equal(sent.premiumExamplesSent, true);
  assert.equal(sent.sampleAccepted, undefined);
});
