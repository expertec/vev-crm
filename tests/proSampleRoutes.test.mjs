import test from 'node:test';
import assert from 'node:assert/strict';
import { authorizeProSamples, registerProSampleRoutes } from '../services/proSampleRoutes.mjs';
const request = token => new Request('https://core.local/api/admin/pro-samples', { headers: token ? { authorization: `Bearer ${token}` } : {} });
function deps({ role, claimRole, active, superAdmin = false, revoked = false } = {}) {
  const calls = [];
  return { calls, admin: { auth: () => ({ verifyIdToken: async (...args) => { calls.push(args); if (revoked) throw new Error('revoked'); return { uid: 'u1', role: claimRole, superAdmin }; } }) }, db: { collection: name => { assert.equal(name, 'users'); return { doc: id => { assert.equal(id, 'u1'); return { get: async () => ({ data: () => ({ role, active }) }) }; } }; } } };
}
test('Core authorizes super admin from verified claims or its existing users collection', async () => {
  for (const config of [{ role: 'superadmin' }, { role: 'super_admin' }, { claimRole: 'super_admin' }, { superAdmin: true }]) {
    const d = deps(config); const result = await authorizeProSamples(request('signed-token'), d);
    assert.equal(result.ok, true); assert.equal(result.uid, 'u1'); assert.deepEqual(d.calls, [['signed-token', true]]);
  }
});
test('Core rejects missing, revoked, inactive, customer and sales-agent sessions', async () => {
  assert.equal((await authorizeProSamples(request(), deps())).response.status, 401);
  for (const config of [{ revoked: true }, { role: 'cliente' }, { role: 'salesagent' }, { role: 'admin' }, { role: 'superadmin', active: false }]) {
    const result = await authorizeProSamples(request('signed-token'), deps(config)); assert.equal(result.ok, false);
    assert.equal(result.response.status, config.revoked ? 401 : 403);
  }
});
test('Express registration exposes authenticated GET and POST and preserves status/cache', async () => {
  const mounted = new Map(); const app = { get: (path, handler) => mounted.set('GET ' + path, handler), post: (path, handler) => mounted.set('POST ' + path, handler) };
  registerProSampleRoutes(app, deps());
  assert.equal(mounted.size, 2);
  for (const method of ['GET', 'POST']) {
    const res = { status(value) { this.code = value; return this; }, set(key, value) { this[key] = value; return this; }, json(value) { this.payload = value; return this; } };
    await mounted.get(method + ' /api/admin/pro-samples')({ method, headers: {}, body: {} }, res);
    assert.equal(res.code, 401); assert.equal(res['Cache-Control'], 'no-store'); assert.equal(res.payload.success, false);
  }
});
