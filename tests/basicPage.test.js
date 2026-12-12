import test from 'node:test';
import assert from 'node:assert/strict';
import { prepareBasicPage, registerBasicPageRoutes } from '../services/basicPage.js';

function harness({ user = { uid: 'seller', role: 'salesAgent' }, business = {}, lead = {} } = {}) {
  const handlers = new Map();
  let queued;
  let runs = 0;
  const leadRef = { id: 'lead', get: async () => ({ exists: true, data: () => ({ assignedTo: 'seller', telefono: '528112345678', ...lead }) }) };
  registerBasicPageRoutes({ post: (path, handler) => handlers.set(`POST ${path}`, handler), get: (path, handler) => handlers.set(`GET ${path}`, handler) }, {
    db: { collection: () => ({ doc: () => leadRef }) }, readUser: async () => user,
    resolveBusiness: async () => ({ negocioRef: { id: 'shop' }, negocioData: { plan: 'basic', leadId: 'lead', slug: 'shop', ...business } }),
    extract: async () => assert.fail('No debe extraer al generar'),
    uploadLogo: async () => 'https://storage.googleapis.com/test/new-logo.png',
    createSlug: async () => 'taller-nuevo',
    queue: async (_db, _ref, patch) => { queued = patch; return { queued: true }; },
    run: async () => { runs++; },
  });
  return {
    queued: () => queued, runs: () => runs,
    async call(path = 'generate', body = {}, method = 'POST') {
      const response = { code: 200, status(code) { this.code = code; return this; }, json(body) { this.body = body; } };
      await handlers.get(`${method} /api/crm/basic-page/${path}`)({ body: { leadId: 'lead', ...body }, query: { leadId: 'lead' } }, response);
      return response;
    },
  };
}
const draft = { companyInfo: 'Taller', businessStory: 'Reparamos bicicletas', contactWhatsapp: '528112345678', colorPreference: 'Propón colores' };

test('la ruta independiente fuerza ai-page-v1 y conserva dirección y suscripción del negocio', async () => {
  const h = harness();
  const result = await h.call('generate', { draft: { ...draft, sampleGenerator: 'legacy', slug: 'otro', plan: 'pro', source: 'otro' } });
  assert.equal(result.code, 202);
  assert.equal(h.queued().sampleGenerator, 'ai-page-v1');
  assert.equal(h.queued().designVersion, 'ai-page-v1');
  assert.equal(h.queued().generationPurpose, 'basic-page');
  assert.equal(h.queued().source, 'crm_basic_page');
  assert.equal(h.queued().slug, 'shop');
  assert.equal(h.queued().plan, undefined);
  assert.equal(h.runs(), 1);
});

test('exige sesión, acceso al contacto y plan básico', async () => {
  assert.equal((await harness({ user: null }).call()).code, 401);
  assert.equal((await harness({ user: { role: 'salesAgent', uid: 'other' } }).call()).code, 403);
  assert.equal((await harness({ business: { leadId: 'other' } }).call()).code, 403);
  assert.equal((await harness({ business: { plan: 'pro' } }).call()).code, 409);
  assert.equal((await harness({ business: { plan: 'pending' } }).call()).code, 409);
});

test('un negocio recién contratado obtiene su dirección aunque aún no tenga muestra', async () => {
  const h = harness({ business: { slug: '' } });
  const result = await h.call('generate', { draft });
  assert.equal(result.code, 202);
  assert.equal(h.queued().slug, 'taller-nuevo');
});

test('valida datos y rechaza trabajos simultáneos antes de consumir el generador', async () => {
  const h = harness();
  assert.equal((await h.call()).code, 400);
  assert.equal((await h.call('generate', { draft: { ...draft, colorPreference: '' } })).code, 400);
  for (const state of ['queued', 'running', 'sending', 'paused']) {
    const busy = harness({ business: { aiSampleJob: { state } } });
    assert.equal((await busy.call('generate', { draft })).code, 409);
    assert.equal(busy.runs(), 0);
  }
  assert.equal(h.queued(), undefined);
});

test('permite sustituir el logo y quitarlo explícitamente sin recuperar el anterior', async () => {
  const h = harness({ business: { logoURL: 'https://storage.googleapis.com/test/old-logo.png' } });
  await h.call('generate', { draft, logoBase64: 'data:image/png;base64,aGVsbG8=' });
  assert.equal(h.queued().logoURL, 'https://storage.googleapis.com/test/new-logo.png');
  await h.call('generate', { draft: { ...draft, logoURL: '' } });
  assert.equal(h.queued().logoURL, '');
  assert.equal((await h.call('generate', { draft, logoBase64: 'data:text/html;base64,aGVsbG8=' })).code, 400);
});

test('el estado de las muestras no se presenta como generación de página básica', async () => {
  const result = await harness({ business: { aiSampleJob: { state: 'failed', error: 'Muestra fallida' } } }).call('status', {}, 'GET');
  assert.equal(result.body.state, '');
  const basic = await harness({ business: { aiSampleJob: { purpose: 'basic-page', state: 'completed' } } }).call('status', {}, 'GET');
  assert.equal(basic.body.state, 'completed');
});

test('recupera el historial completo por páginas y aplica correcciones al brief acumulado', async () => {
  const messages = Array.from({ length: 125 }, (_, index) => ({ id: String(index), data: () => ({ sender: 'lead', content: `Mensaje ${index}`, timestamp: index }) }));
  const batches = [];
  const leadRef = { id: 'lead', collection() {
    let offset = 0;
    return { orderBy: () => ({ limit: () => ({
      startAfter(cursor) { offset = Number(cursor.id) + 1; return this; },
      get: async () => ({ docs: messages.slice(offset, offset + 120) }),
    }) }) };
  } };
  const result = await prepareBasicPage({ leadRef, lead: { telefono: '528112345678' }, business: { templateId: 'ecommerce' },
    extract: async ({ brief, conversationContext }) => {
      batches.push(conversationContext.map(m => m.text));
      return { brief: { ...brief, companyName: 'Taller', activity: conversationContext.at(-1).text, images: [], offerings: ['Reparación'] } };
    },
  });
  assert.equal(result.messageCount, 125);
  assert.equal(batches.flat().length, 125);
  assert.equal(batches[0][0], 'Mensaje 0');
  assert.match(result.draft.businessStory, /^Mensaje 124/);
  assert.equal(result.draft.templateId, 'ecommerce');
});

test('incorpora presentaciones antes de las correcciones posteriores y señala los documentos no leídos', async () => {
  const messages = [
    { sender: 'lead', mediaType: 'document', fileName: 'empresa.pdf', mediaUrl: 'https://storage.googleapis.com/test/docs/empresa.pdf' },
    { sender: 'lead', mediaType: 'document', fileName: 'archivo.ppt', mediaUrl: 'https://storage.googleapis.com/test/docs/archivo.ppt' },
    { sender: 'lead', mediaType: 'text', content: 'Ahora atendemos también en Saltillo' },
    { sender: 'business', mediaType: 'document', fileName: 'precios.pdf', mediaUrl: 'https://storage.googleapis.com/test/docs/precios.pdf' },
  ];
  let context;
  const result = await prepareBasicPage({
    leadRef: { id: 'lead', collection: () => ({ orderBy: () => ({ limit: () => ({ get: async () => ({ docs: messages.map((message, index) => ({ id: String(index), data: () => message })) }) }) }) }) },
    lead: {}, business: {},
    readDocument: async message => {
      if (message.fileName === 'archivo.ppt') throw Error('Envía la presentación como PDF.');
      assert.equal(message.fileName, 'empresa.pdf');
      return { text: 'Instalaciones industriales en Monterrey', warnings: [] };
    },
    extract: async ({ brief, conversationContext }) => {
      context = conversationContext;
      return { brief: { ...brief, companyName: 'Jiga', activity: 'Instalaciones industriales', serviceArea: 'Monterrey y Saltillo', images: [] } };
    },
  });
  assert.match(context[0].text, /Instalaciones industriales en Monterrey/);
  assert.match(context[1].text, /Documento no leído/);
  assert.match(context[2].text, /Saltillo/);
  assert.match(result.draft.businessStory, /Monterrey y Saltillo/);
  assert.equal(result.documents.length, 2);
  assert.equal(result.documents[1].status, 'unread');
});
