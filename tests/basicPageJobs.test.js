import test from 'node:test';
import assert from 'node:assert/strict';
import { queueBasicPageJob, runBasicPageJob } from '../services/basicPageJobs.js';
import { aiSampleInputHash } from '../services/aiSampleGenerator.js';
import { isBasicPage, isBasicPageAvailable, basicPageJobOf } from '../services/basicPagePolicy.js';
import { registerBasicPageRoutes } from '../services/basicPage.js';

const input = { companyInfo: 'SIDIR', businessStory: 'Diseño y maquinados industriales', slug: 'sidir', colorPreference: 'Proponer colores', contactWhatsapp: '528112345678' };
const page = data => ({ aiPage: { version: 'ai-page-v1', title: 'SIDIR', html: '<h1>SIDIR</h1>', css: '', assets: [], inputHash: aiSampleInputHash(data) } });
function memory(initial = {}) {
  let data = structuredClone(initial);
  const update = patch => {
    for (const [key, value] of Object.entries(patch)) {
      let node = data;
      const parts = key.split('.');
      for (const part of parts.slice(0, -1)) node = node[part] ||= {};
      node[parts.at(-1)] = structuredClone(value);
    }
  };
  const ref = { id: 'business', get: async () => ({ data: () => structuredClone(data) }) };
  const db = { runTransaction: async fn => fn({ get: () => ref.get(), set: (_ref, patch) => update(patch), update: (_ref, patch) => update(patch) }) };
  return { db, ref, read: () => data, update };
}

test('genera una página básica con trabajo propio sin plan, tokens ni mensajes de muestra', async () => {
  const h = memory({ plan: 'pending', pin: '1234' });
  await queueBasicPageJob(h.db, h.ref, input);
  assert.equal(h.read().basicPageJob.state, 'queued');
  assert.equal(h.read().aiSampleJob, undefined);
  h.update({ leadId: 'lead' });
  await runBasicPageJob({ db: h.db, negocioRef: h.ref, bucket: {}, generate: async data => page(data), sendReady: () => assert.fail('No debe enviar mensajes') });
  assert.equal(h.read().basicPageJob.state, 'completed');
  assert.equal(h.read().pageType, 'basic');
  assert.equal(h.read().plan, 'pending');
  assert.equal(h.read().pin, '1234');
  assert.equal(h.read().sampleOpenTracking, undefined);
  assert.equal(h.read().aiSampleJob, undefined);
  assert.equal(isBasicPageAvailable(h.read()), true);
});

test('reutiliza las primeras páginas básicas ya generadas, sin pagar otra generación', async () => {
  const h = memory({ source: 'crm_basic_page', schema: page(input), aiSampleJob: { purpose: 'basic-page', state: 'completed' } });
  assert.equal(basicPageJobOf(h.read()).state, 'completed');
  const queued = await queueBasicPageJob(h.db, h.ref, input);
  assert.equal(queued.ready, true);
  assert.equal(h.read().basicPageJob.state, 'completed');
  await runBasicPageJob({ db: h.db, negocioRef: h.ref, bucket: {}, generate: () => assert.fail('El diseño existe') });
  assert.equal(h.read().schema.aiPage.html, '<h1>SIDIR</h1>');
});

test('un fallo conserva la página anterior y el borrador de diseño para reintentar', async () => {
  const h = memory({ schema: { aiPage: { html: 'Anterior', inputHash: 'old' } } });
  await queueBasicPageJob(h.db, h.ref, input);
  await runBasicPageJob({ db: h.db, negocioRef: h.ref, bucket: {}, logger: { warn() {} }, generate: async (_data, options) => { await options.saveDesign({ html: 'Diseño nuevo' }); throw Error('Fallo en imágenes'); } });
  assert.equal(h.read().basicPageJob.state, 'failed');
  assert.equal(h.read().schema.aiPage.html, 'Anterior');
  assert.equal(h.read().aiSampleJob, undefined);
  await queueBasicPageJob(h.db, h.ref, input);
  await runBasicPageJob({ db: h.db, negocioRef: h.ref, bucket: {}, generate: async (data, options) => { assert.equal(options.savedDesign.html, 'Diseño nuevo'); return page(data); } });
  assert.equal(h.read().basicPageJob.state, 'completed');
});

test('el tipo básico es explícito y no depende de activar un plan ni de un código de muestra', () => {
  assert.equal(isBasicPage({ plan: 'basic' }), false);
  assert.equal(isBasicPage({ source: 'whatsapp_sample_agent' }), false);
  for (const marker of [{ pageType: 'basic' }, { source: 'crm_basic_page' }, { generationPurpose: 'basic-page' }, { aiSampleJob: { purpose: 'basic-page' } }]) {
    assert.equal(isBasicPage({ ...marker, plan: '', createdAt: new Date(0) }), true);
    assert.equal(isBasicPageAvailable({ ...marker, schema: page(input), trialActive: true, trialEndDate: new Date(0) }), true);
  }
});

test('la ruta pública abre SIDIR por slug sin autenticación ni publicCode y elimina noindex de muestra', async () => {
  let handler;
  let record = { source: 'crm_basic_page', aiSampleJob: { purpose: 'basic-page', state: 'completed' }, schema: page(input) };
  registerBasicPageRoutes({ post() {}, get(path, fn) { if (path === '/api/web/basic-page/:slug') handler = fn; } }, {
    db: { collection: () => ({ where: () => ({ limit: () => ({ get: async () => ({ docs: [{ data: () => record }] }) }) }) }) },
    readUser: () => assert.fail('Una página pública no exige sesión'),
  });
  const call = async slug => {
    const res = { code: 200, setHeader() {}, status(code) { this.code = code; return this; }, json(body) { this.body = body; return this; } };
    await handler({ params: { slug } }, res);
    return res;
  };
  const result = await call('sidir-disenos-y-maquinados-sid');
  assert.equal(result.code, 200);
  assert.equal(result.body.pageType, 'basic');
  assert.match(result.body.document, /<h1>SIDIR<\/h1>/);
  assert.doesNotMatch(result.body.document, /noindex,nofollow|24 horas|publicCode/);
  record = { source: 'whatsapp_sample_agent', schema: page(input) };
  assert.equal((await call('sample')).code, 404);
  record = { pageType: 'basic', basicPageJob: { state: 'queued' } };
  assert.equal((await call('sidir')).code, 202);
  assert.equal((await call('../private')).code, 400);
});
