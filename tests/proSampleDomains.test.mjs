import test from 'node:test';
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createProSampleHandler, createProSampleService, createSampleRepository, publicSample } from '../services/proSampleDomains.mjs';
import { normalizeSampleLabel, parseVercelSource, suggestSampleLabel } from '../services/proSampleDomainInput.mjs';

function memoryDb() {
  const records = new Map(); let queue = Promise.resolve();
  const snap = path => ({ data: () => records.has(path) ? structuredClone(records.get(path)) : undefined });
  function collection(path) {
    const query = (filters = [], max = 100, order = '') => ({
      doc: id => ({ path: `${path}/${id}`, get: async () => snap(`${path}/${id}`) }),
      where: (field, op, value) => query([...filters, [field, value]], max, order),
      limit: count => query(filters, count, order),
      orderBy: field => query(filters, max, field),
      get: async () => {
        let values = [...records].filter(([key, value]) => key.startsWith(path + '/') && filters.every(([field, expected]) => value[field] === expected));
        if (order) values.sort((a, b) => b[1][order].localeCompare(a[1][order]));
        const docs = values.slice(0, max).map(([key]) => snap(key)); return { docs, empty: !docs.length };
      },
    });
    return query();
  }
  return { records, collection, runTransaction: callback => {
    const run = queue.then(async () => {
      const writes = [];
      const result = await callback({ get: async ref => { assert.equal(writes.length, 0); return snap(ref.path); }, set: (ref, value) => writes.push([ref.path, structuredClone(value)]) });
      writes.forEach(([path, value]) => records.set(path, value)); return result;
    }); queue = run.catch(() => {}); return run;
  } };
}
function fixture(options = {}) {
  const db = memoryDb(); const calls = []; let domain = null; const dnsRecords = options.dnsRecords || [];
  const env = { VERCEL_TOKEN: 'test-private-token', VERCEL_TEAM_ID: 'team_fixture', VERCEL_PROJECT_ID: 'prj_platform' };
  const fetchImpl = async (address, init = {}) => {
    const url = new URL(address); calls.push({ url, ...init });
    const json = (body, status = 200) => Response.json(body, { status });
    if (url.hostname !== 'api.vercel.com') {
      assert.equal(init.headers, undefined, 'Never forward admin or Vercel tokens to a sample');
      assert.equal(url.hostname, 'universidad-cristiana.negociosweb.mx');
      if (options.httpsUnavailable) throw new Error('TLS not ready');
      return new Response('', { status: options.httpStatus || 200, ...(options.redirect ? { headers: { location: options.redirect } } : {}) });
    }
    assert.equal(init.headers.Authorization, 'Bearer test-private-token');
    assert.equal(url.searchParams.get('teamId'), 'team_fixture');
    if (options.upstream403) return json({ error: { message: 'do not expose upstream secrets' } }, 403);
    if (url.pathname.startsWith('/v4/aliases/')) return json({ projectId: 'prj_astro', deploymentId: 'dpl_production' });
    if (url.pathname.startsWith('/v13/deployments/')) return json({ projectId: 'prj_astro', target: options.preview ? 'preview' : 'production', readyState: 'READY' });
    if (url.pathname === '/v9/projects/prj_astro') return json({ id: 'prj_astro', name: 'universidad-cristiana' });
    if (url.pathname.startsWith('/v10/projects/')) {
      assert.equal(init.method, 'POST'); assert.deepEqual(JSON.parse(init.body), { name: 'universidad-cristiana.negociosweb.mx' });
      if (options.taken) return json({ error: { code: 'domain_already_in_use' } }, 409);
      domain = { name: 'universidad-cristiana.negociosweb.mx', verified: !options.unverified, ...(options.unverified ? { verification: [{ type: 'TXT', domain: '_vercel.negociosweb.mx', value: 'verification-value' }] } : {}) };
      if (options.failAfterAttach) throw new Error('Simulated network interruption after external commit');
      return json(domain);
    }
    if (url.pathname.endsWith('/verify')) return json(domain || {}, 200);
    if (url.pathname.startsWith('/v9/projects/prj_astro/domains/')) return domain ? json(domain) : json({}, 404);
    if (url.pathname.startsWith('/v6/domains/')) {
      if (options.configFails) return json({}, 500);
      return json({ misconfigured: Boolean(options.misconfigured), recommendedCNAME: [{ rank: 1, value: 'abc.vercel-dns-017.com' }] });
    }
    if (url.pathname.startsWith('/v5/domains/')) return json({ records: dnsRecords, pagination: {} });
    if (url.pathname.startsWith('/v2/domains/')) { dnsRecords.push(JSON.parse(init.body)); return json({ id: 'dns_test' }); }
    throw new Error(`Unexpected call: ${url.pathname}`);
  };
  const repository = createSampleRepository(db);
  const service = createProSampleService({ repository, env, fetchImpl, resolveNs: async () => options.externalDns ? ['ns1.other-provider.example'] : ['ns1.vercel-dns.com', 'ns2.vercel-dns.com'] });
  return { db, calls, env, repository, service, fetchImpl, dnsRecords };
}
const input = { sourceUrl: 'https://universidad-cristiana.vercel.app', label: 'universidad-cristiana', name: 'Universidad Cristiana' };

test('accepts only Vercel HTTPS roots and rejects credential, port, lookalike and reserved inputs', () => {
  assert.equal(parseVercelSource('universidad-cristiana.vercel.app').sourceUrl, input.sourceUrl);
  assert.equal(suggestSampleLabel(input.sourceUrl), input.label);
  for (const value of ['https://vercel.app.evil.example', 'https://x.vercel.app@evil.example', 'http://x.vercel.app', 'https://x.vercel.app:444', 'https://x.vercel.app/path', 'https://x.vercel.app?x=1', 'https://a.b.vercel.app', 'https://127.0.0.1', 'https://plataforma-nw.vercel.app']) assert.throws(() => parseVercelSource(value));
  for (const value of ['www', 'api', 'mail', 'cliente', '../x', 'a.b', '-x', 'x-', 'x'.repeat(64), 'xn--abc']) assert.throws(() => normalizeSampleLabel(value));
});

test('creates a native domain on the source project, probes HTTPS without tokens and remains idempotent', async () => {
  const f = fixture(); const first = await f.service.configure(input, 'staff');
  assert.equal(first.url, 'https://universidad-cristiana.negociosweb.mx'); assert.equal(first.status, 'ready');
  assert.equal(first.projectId, 'prj_astro'); assert.equal(first.lease, undefined); assert.equal(first.createdBy, undefined);
  await f.service.configure(input, 'staff');
  assert.equal(f.db.records.size, 1);
  assert.equal(f.calls.filter(call => call.url.pathname.startsWith('/v10/')).length, 1);
  assert.equal((await f.service.list()).length, 1);
  assert.ok(f.calls.every(call => !call.url.pathname.includes('edge-config')));
});

test('retries safely when Vercel attached the domain before a network interruption', async () => {
  const f = fixture({ failAfterAttach: true });
  await assert.rejects(f.service.configure(input, 'staff'));
  assert.equal((await f.repository.get(input.label)).status, 'error');
  const result = await f.service.recheck(input.label, 'staff'); assert.equal(result.status, 'ready');
  assert.equal(f.calls.filter(call => call.url.pathname.startsWith('/v10/')).length, 1);
});

test('an existing business, a competing project, or an active reservation cannot be overwritten', async () => {
  const f = fixture(); f.db.records.set('Negocios/existing', { dominio: 'universidad-cristiana.negociosweb.mx' });
  await assert.rejects(f.service.configure(input, 'staff'), error => error.code === 'DOMAIN_IN_USE');
  assert.equal(f.calls.filter(call => call.method === 'POST').length, 0);
  f.db.records.clear();
  const record = { ...input, projectId: 'other', teamId: 'team_fixture', domain: 'universidad-cristiana.negociosweb.mx' };
  await f.repository.reserve(record, 'staff');
  await assert.rejects(f.service.configure(input, 'staff'), error => error.code === 'DOMAIN_IN_USE');
  await assert.rejects(f.repository.reserve(record, 'other-staff'), error => error.code === 'SAMPLE_BUSY');
});

test('concurrent requests and expired workers cannot overwrite the newest reservation', async () => {
  const f = fixture(); const record = { ...input, domain: 'universidad-cristiana.negociosweb.mx', projectId: 'prj_astro', teamId: 'team_fixture' };
  const results = await Promise.allSettled([f.repository.reserve(record, 'a'), f.repository.reserve(record, 'b')]);
  assert.equal(results.filter(result => result.status === 'fulfilled').length, 1);
  const oldLease = results.find(result => result.status === 'fulfilled').value;
  f.db.records.get('ProSampleDomainsPrivate/' + input.label).leaseUntil = '2000-01-01T00:00:00.000Z';
  const newLease = await f.repository.reserve(record, 'c');
  await assert.rejects(f.repository.finish(input.label, oldLease, { status: 'ready' }), error => error.code === 'SAMPLE_CHANGED');
  await f.repository.finish(input.label, newLease, { status: 'ready' });
});

test('does not transfer a domain from a different Vercel project or publish preview deployments', async () => {
  const f = fixture({ taken: true });
  await assert.rejects(f.service.configure(input, 'staff'), error => error.code === 'VERCEL_DOMAIN_IN_USE');
  assert.ok(f.calls.every(call => !['DELETE', 'PATCH'].includes(call.method)));
  const preview = fixture({ preview: true });
  await assert.rejects(preview.service.configure(input, 'staff'), error => error.code === 'PRODUCTION_REQUIRED');
  assert.equal(preview.db.records.size, 0);
});

test('DNS is created only at the authoritative Vercel provider, never replacing existing records', async () => {
  const f = fixture({ misconfigured: true }); const record = await f.service.configure(input, 'staff');
  assert.equal(record.status, 'pending_dns'); assert.equal(record.dnsAction, 'created');
  assert.deepEqual(f.dnsRecords, [{ name: 'universidad-cristiana', type: 'CNAME', value: 'abc.vercel-dns-017.com', ttl: 60 }]);
  const conflict = fixture({ misconfigured: true, dnsRecords: [{ name: input.label, type: 'A', value: '192.0.2.1' }] });
  assert.equal((await conflict.service.configure(input, 'staff')).dnsAction, 'conflict');
  assert.equal(conflict.calls.filter(call => call.url.pathname.startsWith('/v2/')).length, 0);
  const external = fixture({ misconfigured: true, externalDns: true });
  assert.equal((await external.service.configure(input, 'staff')).dnsAction, 'manual');
  assert.equal(external.calls.filter(call => call.url.pathname.includes('/records')).length, 0);
});

test('no ready state on verification, HTTPS/access errors or a redirect back to vercel.app', async () => {
  for (const options of [{ unverified: true }, { httpsUnavailable: true }, { httpStatus: 403 }, { httpStatus: 302, redirect: 'https://universidad-cristiana.vercel.app' }]) {
    const f = fixture(options); assert.notEqual((await f.service.configure(input, 'staff')).status, 'ready');
  }
  const f = fixture({ configFails: true }); await assert.rejects(f.service.configure(input, 'staff'));
  assert.equal((await f.repository.get(input.label)).status, 'error');
});

test('a team configuration change cannot reassign an existing sample', async () => {
  const f = fixture(); await f.service.configure(input, 'staff');
  const otherTeam = createProSampleService({ repository: f.repository, env: { ...f.env, VERCEL_TEAM_ID: 'team_other' }, fetchImpl: () => { throw new Error('Must not call Vercel'); } });
  await assert.rejects(otherTeam.recheck(input.label, 'staff'), error => error.code === 'TEAM_CHANGED');
  assert.equal((await f.repository.get(input.label)).status, 'ready');
});

test('API authenticates reads and writes before invoking storage or Vercel; rejects invalid actions', async () => {
  let storageTouched = false;
  for (const status of [401, 403]) {
    const handler = createProSampleHandler({ authorize: async () => ({ ok: false, response: { status, body: { success: false } } }), getRepository: () => { storageTouched = true; } });
    for (const method of ['GET', 'POST']) assert.equal((await handler(new Request('https://example.com/api/admin/pro-samples', { method }))).status, status);
  }
  assert.equal(storageTouched, false);
  const f = fixture(); const handler = createProSampleHandler({ authorize: async () => ({ ok: true, uid: 'staff' }), getRepository: () => f.repository, env: f.env, fetchImpl: f.fetchImpl });
  const request = body => new Request('https://example.com/api/admin/pro-samples', { method: 'POST', body });
  assert.equal((await handler(request('broken'))).status, 400);
  assert.equal((await handler(request(JSON.stringify({ action: 'delete' })))).status, 400);
  assert.equal((await handler(request('x'.repeat(4097)))).status, 413);
  assert.equal(f.calls.length, 0);
  const result = await handler(request(JSON.stringify({ action: 'create', ...input })));
  assert.equal(result.status, 200); assert.equal((await result.json()).sample.status, 'ready');
});

test('missing or denied Vercel credentials fail closed and do not leak provider details', async () => {
  const f = fixture(); const auth = async () => ({ ok: true, uid: 'staff' });
  const handler = createProSampleHandler({ authorize: auth, getRepository: () => f.repository, env: {}, fetchImpl: f.fetchImpl });
  const result = await handler(new Request('https://example.com', { method: 'POST', body: JSON.stringify({ action: 'create', ...input }) }));
  assert.equal(result.status, 503); assert.equal(f.calls.length, 0);
  const denied = fixture({ upstream403: true }); await assert.rejects(denied.service.configure(input, 'staff'), error => !error.message.includes('secrets'));
  assert.equal(publicSample({ label: 'x', lease: 'secret', leaseUntil: 'private', teamId: 'team', updatedBy: 'uid', createdBy: 'uid' }).lease, undefined);
});

