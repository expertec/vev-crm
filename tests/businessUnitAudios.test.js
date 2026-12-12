import test from 'node:test';
import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { businessUnitDb } from './helpers/businessUnitDb.js';
import { createBusinessUnitStore } from '../services/businessUnits.js';
import { loadBusinessUnitAudioOptions, resolveBusinessUnitAudio, registerBusinessUnitAudioRoutes } from '../services/businessUnitAudios.js';

function harness() {
  const h = businessUnitDb(), files = new Map(), routes = new Map();
  const store = createBusinessUnitStore({ db: h.db });
  const bucket = { file: name => ({ save: async bytes => files.set(name, bytes), getSignedUrl: async () => [`https://storage.googleapis.com/test/${name}`], delete: async () => files.delete(name) }) };
  const app = Object.fromEntries(['get', 'post', 'patch', 'delete'].map(method => [method, (url, ...handlers) => routes.set(`${method} ${url}`, handlers)]));
  registerBusinessUnitAudioRoutes(app, { db: h.db, bucket, store, readUser: async req => req.user, prepare: async buffer => ({ buffer, duration: 3 }) });
  const call = async (method, { unitId = 'venbo', moment = 'welcome', user = { uid: 'admin', role: 'admin' }, body = {}, form } = {}) => {
    const payload = form ? new Response(form) : null;
    const bytes = payload ? Buffer.from(await payload.arrayBuffer()) : Buffer.alloc(0);
    const req = Object.assign(Readable.from(bytes.length ? [bytes] : []), { user, params: { unitId, moment }, body, headers: payload ? { 'content-type': payload.headers.get('content-type'), 'content-length': String(bytes.length) } : {} });
    return new Promise((resolve, reject) => {
      const res = { code: 200, status(code) { this.code = code; return this; }, json(value) { resolve({ status: this.code, body: value }); } };
      const handlers = routes.get(`${method} /api/crm/business-units/:unitId/audios${method === 'get' ? '' : '/:moment'}`);
      let index = 0;
      const next = () => { try { Promise.resolve(handlers[index++](req, res, next)).catch(reject); } catch (error) { reject(error); } };
      next();
    });
  };
  return { ...h, files, store, call };
}
const form = () => {
  const data = new FormData();
  data.append('audio', new Blob(['voice'], { type: 'audio/webm' }), 'grabacion.webm');
  data.append('title', 'Saludo Venbo'); data.append('script', 'Hola, gracias por tu interés en Venbo.'); data.append('enabled', 'true');
  return data;
};

test('graba/sube, lista, desactiva y elimina un audio de Venbo sin usar la biblioteca web', async () => {
  const h = harness(), saved = await h.call('post', { form: form() });
  assert.equal(saved.status, 200); assert.equal(saved.body.audio.duration, 3);
  assert.match(saved.body.audio.storagePath, /^business-unit-audio\/venbo\/welcome\/[a-f0-9-]+\.ogg$/);
  assert.equal((await h.call('get')).body.audios.length, 1);
  const options = await loadBusinessUnitAudioOptions(h.db, 'venbo');
  assert.equal(options[0].script, 'Hola, gracias por tu interés en Venbo.');
  assert.equal(h.rows().filter(([path]) => path.startsWith('sampleAgentAudios/')).length, 0);
  const args = { db: h.db, unitId: 'venbo', moment: 'welcome', expectedStoragePath: options[0].storagePath };
  assert.ok(await resolveBusinessUnitAudio(args));
  await h.call('patch', { body: { enabled: false } });
  assert.equal(await resolveBusinessUnitAudio(args), null);
  assert.deepEqual(await loadBusinessUnitAudioOptions(h.db, 'venbo'), []);
  await h.call('delete'); assert.equal(h.files.size, 0);
  assert.equal((await h.call('get')).body.audios.length, 0);
});

test('biblioteca de cada unidad queda aislada y un reemplazo invalida la selección preparada', async () => {
  const h = harness();
  await h.store.save('otro', { name: 'Otro' }, { uid: 'admin' });
  const first = await h.call('post', { form: form() });
  await h.call('post', { unitId: 'otro', form: form() });
  assert.equal((await loadBusinessUnitAudioOptions(h.db, 'venbo')).length, 1);
  assert.equal((await loadBusinessUnitAudioOptions(h.db, 'otro')).length, 1);
  assert.equal(await resolveBusinessUnitAudio({ db: h.db, unitId: 'otro', moment: 'welcome', expectedStoragePath: first.body.audio.storagePath }), null);
  await h.call('post', { form: form() });
  assert.equal(await resolveBusinessUnitAudio({ db: h.db, unitId: 'venbo', moment: 'welcome', expectedStoragePath: first.body.audio.storagePath }), null);
  await h.call('delete');
  assert.equal((await h.call('get', { unitId: 'otro' })).body.audios.length, 1);
});

test('requiere administrador, archivo y transcripción; rechaza rutas y momentos ajenos', async () => {
  const h = harness();
  assert.equal((await h.call('get', { user: null })).status, 401);
  assert.equal((await h.call('post', { user: { role: 'salesAgent' } })).status, 403);
  assert.equal((await h.call('post', { unitId: '../otro' })).status, 400);
  assert.equal((await h.call('post', { unitId: 'web' })).status, 400);
  assert.equal((await h.call('post', { moment: 'generating' })).status, 400);
  assert.equal((await h.call('post')).status, 400);
  const invalid = form(); invalid.set('script', '');
  assert.equal((await h.call('post', { form: invalid })).status, 400);
  assert.equal(h.files.size, 0);
});
