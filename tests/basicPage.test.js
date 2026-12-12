import test from 'node:test';
import assert from 'node:assert/strict';
import sharp from 'sharp';
import { prepareBasicPage, registerBasicPageRoutes } from '../services/basicPage.js';

function harness({ user = { uid: 'seller', role: 'salesAgent' }, business = {}, lead = {} } = {}) {
  const handlers = new Map();
  let queued;
  let runs = 0;
  let created = 0;
  let savedDraft;
  let messageReads = 0;
  let uploaded;
  const leadData = { assignedTo: 'seller', telefono: '528112345678', ...lead };
  const records = new Map(business === null ? [] : [['shop', { plan: 'basic', leadId: 'lead', slug: 'shop', ...business }]]);
  const businessRef = id => ({ id, get: async () => ({ exists: records.has(id), data: () => records.get(id) }) });
  const draftRef = { id: 'current', get: async () => ({ exists: Boolean(savedDraft), data: () => savedDraft }) };
  const leadRef = { id: 'lead', get: async () => ({ exists: true, data: () => leadData }),
    collection: name => name === 'basicPageDrafts' ? { doc: () => draftRef } : { orderBy: () => ({ limit: () => ({ get: async () => { messageReads++; return { docs: [] }; } }) }) },
  };
  const db = {
    collection: name => name === 'leads' ? { doc: () => leadRef } : {
      doc: (id = 'new-shop') => businessRef(id),
      where: (_field, _op, leadId) => ({ limit: () => ({ get: async () => ({ docs: [...records].filter(([, data]) => data.leadId === leadId).map(([id, data]) => ({ ref: businessRef(id), data: () => data })) }) }) }),
    },
    runTransaction: async callback => callback({
      get: ref => ref.get(), create: (ref, data) => { created++; records.set(ref.id, data); },
      update: (_ref, patch) => Object.assign(leadData, patch),
      set: (ref, data) => { assert.equal(ref, draftRef); savedDraft = structuredClone(data); },
    }),
  };
  registerBasicPageRoutes({ post: (path, handler) => handlers.set(`POST ${path}`, handler), get: (path, handler) => handlers.set(`GET ${path}`, handler) }, {
    db, readUser: async () => user,
    resolveBusiness: async () => {
      const found = [...records][0];
      return found ? { negocioRef: businessRef(found[0]), negocioData: found[1] } : {};
    },
    extract: async () => assert.fail('No debe extraer al generar'),
    uploadLogo: async (base64, folder, kind) => { uploaded = { base64, folder, kind }; return 'https://storage.googleapis.com/test/new-logo.png'; },
    createSlug: async () => 'taller-nuevo',
    queue: async (_db, ref, patch) => { queued = patch; records.set(ref.id, { ...records.get(ref.id), ...patch }); return { queued: true }; },
    run: async () => { runs++; },
  });
  return {
    queued: () => queued, runs: () => runs,
    created: () => created, records, leadData,
    saved: () => savedDraft, messageReads: () => messageReads, uploaded: () => uploaded,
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

test('exige sesión y acceso al contacto', async () => {
  assert.equal((await harness({ user: null }).call()).code, 401);
  assert.equal((await harness({ user: { role: 'salesAgent', uid: 'other' } }).call()).code, 403);
  assert.equal((await harness({ business: { leadId: 'other' } }).call()).code, 403);
});

test('genera antes de activar el plan y conserva cualquier suscripción existente', async () => {
  for (const plan of ['', 'pending', 'trial', 'pro', 'basic']) {
    const h = harness({ business: { plan, subscriptionStatus: 'pending', pin: '1234' } });
    assert.equal((await h.call('generate', { draft })).code, 202);
    assert.equal(h.records.get('shop').plan, plan);
    assert.equal(h.records.get('shop').subscriptionStatus, 'pending');
    assert.equal(h.records.get('shop').pin, '1234');
    assert.equal(h.queued().plan, undefined);
  }
});

test('sin negocio puede consultar estado y preparar datos sin crear ni activar nada', async () => {
  const h = harness({ business: null, lead: { nombre: 'Taller' } });
  const status = await h.call('status', {}, 'GET');
  assert.equal(status.code, 200);
  assert.equal(status.body.state, '');
  const prepared = await h.call('prepare');
  assert.equal(prepared.code, 200);
  assert.equal(prepared.body.draft.companyInfo, 'Taller');
  assert.equal(h.created(), 0);
  assert.equal(h.records.size, 0);
});

test('crea y reutiliza el negocio al generar sin conceder plan, PIN ni acceso contratado', async () => {
  const h = harness({ business: null });
  const result = await h.call('generate', { draft });
  assert.equal(result.code, 202);
  assert.equal(result.body.negocioId, 'new-shop');
  assert.equal(h.created(), 1);
  assert.equal(h.leadData.basicPageNegocioId, 'new-shop');
  const saved = h.records.get('new-shop');
  assert.equal(saved.sampleGenerator, 'ai-page-v1');
  for (const field of ['plan', 'subscriptionStatus', 'planActivatedAt', 'planStartDate', 'planRenewalDate', 'pin']) assert.equal(saved[field], undefined);
  assert.equal((await h.call('generate', { draft })).code, 202);
  assert.equal(h.created(), 1);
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

test('guarda descripción, logo y fotos del borrador y al reabrir no vuelve a analizar el historial', async () => {
  const h = harness({ business: null });
  const initial = await h.call('prepare');
  assert.equal(initial.body.revision, 1);
  const photo = 'https://storage.googleapis.com/test/photo.webp';
  const logo = 'https://storage.googleapis.com/test/logo.webp';
  const prepared = { ...initial.body, draft: { ...initial.body.draft, businessStory: 'Mi descripción editada\n', logoURL: logo, photoURLs: [photo], keyItems: ['Servicio A', ''] }, images: [{ url: photo, uploaded: true }] };
  const saved = await h.call('draft', { prepared, expectedRevision: 1 });
  assert.equal(saved.code, 200);
  assert.equal(saved.body.revision, 2);
  const reopened = await h.call('prepare');
  assert.equal(reopened.body.restored, true);
  assert.equal(reopened.body.draft.businessStory, 'Mi descripción editada\n');
  assert.equal(reopened.body.draft.logoURL, logo);
  assert.deepEqual(reopened.body.draft.photoURLs, [photo]);
  assert.deepEqual(reopened.body.draft.keyItems, ['Servicio A', '']);
  assert.equal(reopened.body.images[0].uploaded, true);
  assert.equal(h.messageReads(), 1);
  assert.equal(h.created(), 0);
});

test('rechaza un guardado antiguo para no perder cambios de otra ventana', async () => {
  const h = harness();
  const initial = await h.call('prepare');
  const prepared = { ...initial.body, draft: { ...draft, businessStory: 'Cambios recientes' } };
  assert.equal((await h.call('draft', { prepared, expectedRevision: 1 })).code, 200);
  const stale = await h.call('draft', { prepared: initial.body, expectedRevision: 1 });
  assert.equal(stale.code, 409);
  assert.equal(h.saved().prepared.draft.businessStory, 'Cambios recientes');
  assert.equal((await harness({ user: null }).call('draft', { prepared, expectedRevision: 0 })).code, 401);
});

test('dos aperturas simultáneas comparten la preparación sin reprocesar el historial', async () => {
  const h = harness();
  const opened = await Promise.all([h.call('prepare'), h.call('prepare')]);
  assert.ok(opened.every(result => result.code === 200 && result.body.revision === 1));
  assert.equal(h.messageReads(), 1);
});

test('actualizar el contexto es explícito y conserva los cambios manuales', async () => {
  const h = harness({ lead: { nombre: 'Nombre del chat' } });
  const initial = await h.call('prepare');
  await h.call('draft', { expectedRevision: 1, prepared: { ...initial.body, draft: { ...initial.body.draft, companyInfo: 'Nombre corregido', photoURLs: ['https://storage.googleapis.com/test/own.webp'] } } });
  h.leadData.nombre = 'Nuevo nombre en el chat';
  h.leadData.telefono = '528112340000';
  const refresh = await h.call('prepare', { refresh: true, expectedRevision: 2 });
  assert.equal(refresh.code, 200);
  assert.equal(refresh.body.draft.companyInfo, 'Nombre corregido');
  assert.deepEqual(refresh.body.draft.photoURLs, ['https://storage.googleapis.com/test/own.webp']);
  assert.equal(refresh.body.contextDraft.companyInfo, 'Nuevo nombre en el chat');
  assert.equal(refresh.body.draft.contactWhatsapp, '528112340000');
  assert.equal(h.messageReads(), 2);
});

test('sube fotos válidas sin activar un negocio y rechaza archivos disfrazados', async () => {
  const h = harness({ business: null });
  const png = await sharp({ create: { width: 4, height: 4, channels: 3, background: '#00ff00' } }).png().toBuffer();
  const upload = await h.call('upload-image', { image: `data:image/png;base64,${png.toString('base64')}`, kind: 'photo' });
  assert.equal(upload.code, 200);
  assert.match(upload.body.url, /^https:/);
  assert.equal(h.uploaded().kind, 'photo');
  assert.match(h.uploaded().base64, /^data:image\/webp;base64,/);
  assert.match(h.uploaded().folder, /^basic-drafts\/[a-f0-9]{24}$/);
  assert.equal(h.created(), 0);
  assert.equal((await h.call('upload-image', { image: 'data:image/png;base64,aGVsbG8=' })).code, 400);
  assert.equal((await harness({ user: { uid: 'other', role: 'salesAgent' } }).call('upload-image', { image: `data:image/png;base64,${png.toString('base64')}` })).code, 403);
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
