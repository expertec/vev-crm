import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { setImmediate as tick } from 'node:timers/promises';
import { createIncomingCallRegistry } from '../services/whatsappIncomingCalls.js';
import { createWhatsAppCallStore } from '../services/whatsappCallStore.js';
import { closingDb } from './helpers/closingDb.js';

function fixture(options = {}) {
  const records = new Map(), events = [], manager = new EventEmitter();
  const registry = createIncomingCallRegistry({
    findCaller: async () => ({ id: 'lead', lead: { assignedTo: 'agent' } }),
    readLead: async () => ({ assignedTo: 'agent' }), canAccess: (user, lead) => user.uid === lead.assignedTo,
    saveCall: async entry => records.set(entry.id, structuredClone(entry)),
    readCall: async id => records.get(id), onError: error => events.push(error), ...options,
  });
  registry.attach(manager);
  const ws = { readyState: 1, send: text => events.push(JSON.parse(text)) };
  const incoming = (id = 'call-1', patch = {}) => ({ id, caller: '5218111111111@s.whatsapp.net',
    accept: async () => Object.assign(new EventEmitter(), { state: { status: 'active' } }), reject: async () => {}, ...patch });
  const emit = async (...args) => { manager.emit(...args); await tick(); };
  return { records, events, registry, manager, ws, incoming, emit };
}

test('contestar desde el teléfono se registra como atendida en otro dispositivo, no perdida', async () => {
  const h = fixture();
  await h.emit('incoming', h.incoming());
  await h.emit('endedElsewhere', 'call-1', 'accepted', {});
  await h.emit('missed', 'call-1', 'remote', {});
  assert.equal(h.records.get('call-1').status, 'answered_elsewhere');
  assert.equal('call' in h.records.get('call-1'), false);
  assert.equal('lead' in h.records.get('call-1'), false);
});

test('el rechazo manual no aparece como llamada perdida y bloquea una aceptación posterior', async () => {
  const h = fixture();
  let rejected = 0;
  await h.emit('incoming', h.incoming('call-1', { reject: async () => rejected++ }));
  await h.registry.claim('call-1', { uid: 'agent' }, 'reject');
  await h.emit('missed', 'call-1', 'remote', {});
  assert.equal(rejected, 1);
  assert.equal(h.records.get('call-1').status, 'declined');
  await assert.rejects(h.registry.claim('call-1', { uid: 'agent' }, 'accept'), /disponible/);
});

test('dos asesores con permiso no pueden contestar la misma llamada', async () => {
  const h = fixture({ canAccess: () => true });
  let count = 0;
  await h.emit('incoming', h.incoming('call-1', { accept: async () => {
    count++; return Object.assign(new EventEmitter(), { state: { status: 'active' } });
  } }));
  const results = await Promise.allSettled([
    h.registry.claim('call-1', { uid: 'first' }, 'accept'), h.registry.claim('call-1', { uid: 'second' }, 'accept'),
  ]);
  assert.equal(count, 1);
  assert.equal(results.filter(result => result.status === 'rejected').length, 1);
});

test('la llamada atendida se registra al colgar y conserva al asesor que contestó', async () => {
  const h = fixture(); await h.emit('incoming', h.incoming());
  const call = await h.registry.claim('call-1', { uid: 'agent' }, 'accept');
  call.state.status = 'ended'; call.emit('stateChange'); await tick();
  assert.equal(h.records.get('call-1').status, 'ended');
  assert.equal(h.records.get('call-1').answeredBy, 'agent');
  assert.ok(h.records.get('call-1').answeredAt);
});

test('un aviso atrasado tras reiniciar no convierte una llamada atendida en perdida', async () => {
  const h = fixture({ readCall: async () => ({ id: 'call-1', leadId: 'lead', status: 'answered_elsewhere', startedAt: 12345 }) });
  await h.emit('missed', 'call-1', 'offline', {});
  assert.equal(h.records.size, 0);
});

test('las llamadas desconocidas solo se muestran a administradores; se retira el observador al desconectar', async () => {
  const h = fixture({ findCaller: async () => null });
  await h.registry.watch(h.ws, { uid: 'agent', role: 'salesAgent' });
  await h.emit('incoming', h.incoming());
  assert.equal(h.events.length, 0);
  await h.registry.watch(h.ws, { uid: 'admin', role: 'admin' });
  assert.equal(h.events.at(-1).call.status, 'ringing');
  h.registry.unwatch(h.ws);
  const count = h.events.length;
  await h.emit('missed', 'call-1', 'remote', {});
  assert.equal(h.events.length, count);
});

test('videollamadas y llamadas grupales avisan pero no se aceptan con el puente de voz', async () => {
  for (const patch of [{ isVideo: true }, { isGroup: true }]) {
    const h = fixture(); await h.emit('incoming', h.incoming('call-1', patch));
    await assert.rejects(h.registry.claim('call-1', { uid: 'agent' }, 'accept'), /voz individuales/);
    assert.equal(h.records.get('call-1').status, 'ringing');
  }
});

test('una llamada que quedó sonando tras una interrupción se reconcilia como perdida', async () => {
  const h = fixture({ readCall: async () => ({ startedAt: Date.now() - 180000, status: 'ringing' }) });
  await h.emit('incoming', h.incoming()); await h.registry.sweep();
  assert.equal(h.records.get('call-1').status, 'missed');
  assert.equal(h.records.get('call-1').reason, 'reception_interrupted');
});

test('Firestore conserva las llamadas tras crear otra instancia del almacén y reconcilia reinicios', async () => {
  const memory = closingDb();
  const store = createWhatsAppCallStore(memory.db);
  await store.saveCall({ id: 'call/unsafe-id', status: 'ringing', startedAt: Date.now() - 180000 });
  const restarted = createWhatsAppCallStore(memory.db);
  assert.equal((await restarted.readCall('call/unsafe-id')).status, 'ringing');
  assert.equal((await restarted.listCalls())[0].status, 'missed');
  assert.equal((await restarted.readCall('call/unsafe-id')).status, 'missed');
});

test('resuelve al cliente por JID de dispositivo y por variantes del número mexicano', async () => {
  const memory = closingDb({ 'leads/client': { telefono: '528111111111' } });
  const store = createWhatsAppCallStore(memory.db);
  assert.equal((await store.findCaller('5218111111111:2@s.whatsapp.net')).id, 'client');
  assert.equal(await store.findCaller('123@g.us'), null);
});
