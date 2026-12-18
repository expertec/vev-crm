import test from 'node:test';
import assert from 'node:assert/strict';
import { createManualConversationService, normalizeConversationPhone, registerManualConversationRoute } from '../services/manualConversation.js';
import { opportunityId } from '../services/businessUnits.js';
import { closingDb } from './helpers/closingDb.js';

const user = { uid: 'agent', role: 'salesAgent' };
const input = { user, name: '  Ana   Pérez ', phone: '81 1234 5678' };
const jid = '5218112345678@s.whatsapp.net';
const canAccess = (user, lead) => user.role === 'admin' || lead.assignedTo === user.uid;
function fixture(seed = {}, overrides = {}) {
  const memory = closingDb(seed);
  const create = createManualConversationService({ db: memory.db, canAccess,
    resolveLead: async () => null,
    readUnit: async id => ['web', 'venbo'].includes(id) ? { id, active: true, channel: id === 'venbo' ? 'dedicated' : 'shared' } : null,
    now: () => new Date('2026-12-16T20:00:00Z'), ...overrides });
  return { ...memory, create };
}

test('normaliza las variantes mexicanas al mismo contacto y admite códigos internacionales', () => {
  for (const phone of ['81 1234 5678', '+52 (81) 1234-5678', '528112345678', '5218112345678', '+5218112345678', '00528112345678']) {
    assert.equal(normalizeConversationPhone(phone).jid, jid);
  }
  assert.equal(normalizeConversationPhone('+1 415 555 2671').jid, '14155552671@s.whatsapp.net');
  for (const phone of ['', '123', '259192770322572@lid', 'hola 8112345678', '+0008112345678']) {
    assert.throws(() => normalizeConversationPhone(phone), error => error.status === 400);
  }
});

test('crea el contacto del asesor sin inventar mensajes ni activar automatizaciones', async () => {
  const h = fixture(); const result = await h.create(input);
  assert.deepEqual(result, { leadId: jid, created: true });
  const lead = h.read(`leads/${jid}`);
  assert.equal(lead.nombre, 'Ana Pérez'); assert.equal(lead.telefono, '5218112345678');
  assert.equal(lead.assignedTo, user.uid); assert.equal(lead.salesOwner, user.uid);
  assert.equal(lead.source, 'manual'); assert.equal(lead.unreadCount, 0);
  assert.equal(lead.sampleAgent.enabled, false); assert.equal(lead.stopSequences, true);
  assert.equal(lead.manualAutomationPending, true);
  assert.equal(lead.lastMessage, undefined); assert.equal(lead.lastInboundAt, undefined);
  assert.equal(h.rows().size, 1);
});

test('dos solicitudes simultáneas o con otro formato de teléfono crean un solo contacto', async () => {
  const h = fixture();
  const results = await Promise.all([h.create(input), h.create({ ...input, phone: '+52 81 1234 5678' })]);
  assert.equal(results.filter(result => result.created).length, 1);
  assert.equal(h.rows().size, 1);
});

test('reutiliza el historial existente y conserva nombre, dueño, estado y automatizaciones', async () => {
  const original = { nombre: 'Nombre guardado', assignedTo: 'agent', estado: 'cliente',
    unreadCount: 5, sampleAgent: { enabled: true }, activeBusinessUnitId: 'venbo' };
  const h = fixture({ [`leads/${jid}`]: original });
  assert.equal((await h.create(input)).created, false);
  assert.deepEqual(h.read(`leads/${jid}`), original);
});

test('respeta la identidad canónica cuando el teléfono ya está asociado a un LID', async () => {
  const canonical = '123456789012345@lid';
  const h = fixture({ [`leads/${canonical}`]: { assignedTo: 'agent' } });
  const create = createManualConversationService({ db: h.db, canAccess,
    resolveLead: async () => ({ leadRef: h.db.collection('leads').doc(canonical) }),
    readUnit: async () => ({ id: 'web', active: true }) });
  assert.equal((await create(input)).leadId, canonical);
  assert.equal(h.rows().size, 1);
});

test('no permite crear ni apropiarse de contactos sin autorización', async () => {
  const h = fixture({ [`leads/${jid}`]: { assignedTo: 'other' } });
  await assert.rejects(h.create(input), error => error.status === 403);
  for (const invalid of [null, { uid: 'x', role: 'client' }, { ...user, active: false }]) {
    await assert.rejects(h.create({ ...input, user: invalid }), error => [401, 403].includes(error.status));
  }
  assert.equal(h.read(`leads/${jid}`).assignedTo, 'other');
});

test('valida nombre y unidad, y crea la oportunidad para conversar desde un número dedicado', async () => {
  const h = fixture();
  await assert.rejects(h.create({ ...input, name: '  ' }), error => error.status === 400);
  await assert.rejects(h.create({ ...input, unitId: 'missing' }), error => error.status === 400);
  await h.create({ ...input, unitId: 'venbo' });
  const lead = h.read(`leads/${jid}`);
  assert.equal(lead.activeBusinessUnitId, 'venbo'); assert.equal(lead.activeBusinessUnitChannelId, 'dedicated');
  const opportunity = h.read(`BusinessUnitOpportunities/${opportunityId(jid, 'venbo')}`);
  assert.equal(opportunity.channelTarget, jid); assert.equal(opportunity.agentState, 'human');
});

test('la ruta exige autenticación y devuelve el identificador para abrir el chat', async () => {
  const h = fixture(); let handler;
  registerManualConversationRoute({ post: (path, fn) => { assert.equal(path, '/api/crm/conversations'); handler = fn; } }, {
    db: h.db, resolveLead: async () => null, readUnit: async () => ({ id: 'web', active: true }), canAccess,
    readUser: async req => req.headers.authorization === 'valid' ? user : null,
  });
  const response = () => ({ code: 0, status(code) { this.code = code; return this; }, json(body) { this.body = body; } });
  const denied = response(); await handler({ headers: {}, body: input }, denied); assert.equal(denied.code, 401);
  const created = response(); await handler({ headers: { authorization: 'valid' }, body: input }, created);
  assert.equal(created.code, 201); assert.equal(created.body.leadId, jid);
});
