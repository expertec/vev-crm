import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { PassThrough, Readable } from 'node:stream';
import { setImmediate as nextTick, setTimeout as delay } from 'node:timers/promises';
import { createWhatsAppCaller } from '../services/whatsappCalls.js';
import { callOutcome } from '../services/whatsappCallOutcome.js';

class Client extends EventEmitter {
  readyState = 1; bufferedAmount = 0; frames = [];
  send(value) { this.frames.push(typeof value === 'string' ? JSON.parse(value) : value); }
  close() { this.readyState = 3; this.emit('close'); }
  async command(value, binary = false) { this.emit('message', binary ? value : JSON.stringify(value), binary); await nextTick(); }
}
function fixture(options = {}) {
  let socket = {}, managers = 0, destroyed = 0, placed = [], hangups = 0, resource;
  const calls = [];
  let currentManager;
  const createCall = () => {
    const call = new EventEmitter();
    Object.assign(call, {
      peer: '5218111111111@s.whatsapp.net', state: { status: 'active' }, receiver: { subscribe: () => new PassThrough() },
      subscribe: () => {}, setMuted: value => { call.muted = value; },
      hangup: async () => { hangups++; call.state = { status: 'ended' }; },
    });
    calls.push(call); return call;
  };
  class AudioResource {
    constructor(input) { assert.ok(input instanceof Readable); resource = this; }
    destroy() {}
  }
  const api = {
    FRAME_SAMPLES: 960, AudioResource,
    createAudioPlayer: () => Object.assign(new EventEmitter(), { play() {}, stop() {} }),
    createCallManager: () => {
      managers++;
      currentManager = Object.assign(new EventEmitter(), { destroy: async () => { destroyed++; }, place: async jid => { placed.push(jid); return options.place ? options.place(createCall) : createCall(); } });
      return currentManager;
    },
  };
  const caller = createWhatsAppCaller({
    getSocket: () => socket, readUser: async req => req.headers.authorization === 'Bearer valid' ? { uid: 'agent', role: 'salesAgent' } : null,
    readLead: async id => ({ assignedTo: id === 'mine' ? 'agent' : 'other' }), canAccess: (user, lead) => user.uid === lead.assignedTo,
    resolveTarget: async () => '5218111111111@s.whatsapp.net', loadVoip: async () => api, loadRelay: async () => ({}),
    ...options,
  });
  const client = async () => { const ws = new Client(); caller.connectClient(ws); await ws.command({ type: 'auth', token: 'valid' }); return ws; };
  return { caller, client, calls, ring: async () => {
    await caller.capability();
    currentManager.emit('incoming', { id: 'incoming-1', caller: '5218111111111@s.whatsapp.net', name: 'Cliente', accept: async () => createCall(), reject: async () => {} });
    await nextTick();
  }, missed: async () => { currentManager.emit('missed', 'incoming-1', 'remote', {}); await nextTick(); }, replaceSocket: () => { socket = {}; }, stats: () => ({ managers, destroyed, placed, hangups, resource }) };
}

test('requires authentication and checks ownership before dialing', async () => {
  const h = fixture(), unauthenticated = new Client(); h.caller.connectClient(unauthenticated);
  await unauthenticated.command({ type: 'place', leadId: 'mine' });
  assert.equal(unauthenticated.readyState, 3);
  const ws = await h.client(); await ws.command({ type: 'place', leadId: 'other' });
  assert.match(ws.frames.at(-1).message, /acceso/);
  assert.equal(h.stats().placed.length, 0);
});
test('outgoing audio bridge relays PCM and hangs up on disconnect', async () => {
  const h = fixture(), ws = await h.client();
  await ws.command({ type: 'place', leadId: 'mine' });
  assert.deepEqual(h.stats().placed, ['5218111111111@s.whatsapp.net']);
  assert.ok(ws.frames.some(frame => frame.status === 'active'));
  const bytes = Buffer.alloc(1920); bytes.writeInt16LE(1234, 0);
  await ws.command(bytes, true);
  assert.equal(h.stats().resource.read()[0], 1234);
  await ws.command({ type: 'mute', muted: true });
  assert.equal(h.calls[0].muted, true);
  ws.close(); await nextTick();
  assert.equal(h.stats().hangups, 1);
});
test('reservation blocks concurrent operators, including while dial is pending', async () => {
  let finish;
  const h = fixture({ place: create => new Promise(resolve => { finish = () => resolve(create()); }) });
  const first = await h.client(), second = await h.client();
  await first.command({ type: 'place', leadId: 'mine' });
  await second.command({ type: 'place', leadId: 'mine' });
  assert.match(second.frames.at(-1).message, /en curso/);
  assert.equal(h.stats().placed.length, 1);
  first.close(); finish(); await nextTick();
  assert.equal(h.stats().hangups, 1);
  const third = await h.client(); await third.command({ type: 'place', leadId: 'mine' });
  assert.equal(h.stats().placed.length, 2);
  third.close(); finish(); await nextTick();
});
test('permission failure releases the reservation for another operator', async () => {
  const h = fixture(), denied = await h.client(); await denied.command({ type: 'place', leadId: 'other' });
  const ws = await h.client(); await ws.command({ type: 'place', leadId: 'mine' });
  assert.equal(h.stats().placed.length, 1); ws.close();
});
test('capability reports missing relay and disabled calls without dialing', async () => {
  const missing = fixture({ loadRelay: async () => { throw Error('Relay missing'); } });
  assert.deepEqual(await missing.caller.capability(), { available: false, reason: 'Relay missing' });
  const disabled = fixture({ enabled: () => false });
  assert.equal((await disabled.caller.capability()).available, false);
  assert.equal(disabled.stats().managers, 0);
});
test('reconnection rebuilds the manager attached to the current WhatsApp socket', async () => {
  const h = fixture(); await h.caller.capability(); await h.caller.capability();
  assert.equal(h.stats().managers, 1);
  h.replaceSocket(); await h.caller.capability();
  assert.equal(h.stats().managers, 2); assert.equal(h.stats().destroyed, 1);
});
test('an unanswered call is closed when setup times out', async () => {
  const h = fixture({ setupTimeoutMs: 15, place: create => { const call = create(); call.state = { status: 'ringing' }; return call; } });
  const ws = await h.client(); await ws.command({ type: 'place', leadId: 'mine' });
  await delay(35);
  assert.equal(ws.readyState, 3);
  assert.ok(ws.frames.some(frame => /tiempo/.test(frame.message || '')));
  assert.ok(ws.frames.some(frame => frame.status === 'ended' && frame.outcome === 'no_answer' && frame.elapsedMs === 0));
  assert.equal(h.stats().hangups, 1);
});

test('ringing is not reported as answered; connecting starts the elapsed time and hangup preserves it', async () => {
  const h = fixture({ place: create => { const call = create(); call.state = { status: 'ringing' }; return call; } });
  const ws = await h.client(); await ws.command({ type: 'place', leadId: 'mine' });
  const ringing = ws.frames.find(frame => frame.status === 'ringing');
  assert.equal(ringing.answeredAt, null); assert.equal(ringing.elapsedMs, 0);
  h.calls[0].state = { status: 'connecting' }; h.calls[0].emit('stateChange');
  const connecting = ws.frames.at(-1);
  assert.ok(connecting.answeredAt); assert.equal(connecting.connectedAt, null);
  h.calls[0].state = { status: 'active' }; h.calls[0].emit('stateChange');
  assert.equal(ws.frames.at(-1).answeredAt, connecting.answeredAt);
  assert.ok(ws.frames.at(-1).connectedAt);
  await delay(5);
  await ws.command({ type: 'hangup' });
  assert.equal(ws.frames.at(-1).outcome, 'completed');
  assert.ok(ws.frames.at(-1).elapsedMs > 0);
});

test('peer busy, rejection, timeouts and transport errors have distinct outcomes', () => {
  for (const [reason, outcome] of [['busy', 'busy'], ['rejected', 'declined'], ['timeout', 'no_answer'], ['unknown', 'not_connected']]) {
    assert.equal(callOutcome({ by: 'peer', reason }), outcome);
  }
  assert.equal(callOutcome({ by: 'peer' }), 'not_connected');
  assert.equal(callOutcome({ by: 'peer' }, true), 'completed');
  assert.equal(callOutcome({ by: 'connection' }, true), 'connection_lost');
  assert.equal(callOutcome({ by: 'media', reason: 'timeout' }), 'failed');
  assert.equal(callOutcome({ by: 'local' }), 'cancelled');
});

test('a remote rejection ends the browser call with its actual reason', async () => {
  const h = fixture({ place: create => { const call = create(); call.state = { status: 'ringing' }; return call; } });
  const ws = await h.client(); await ws.command({ type: 'place', leadId: 'mine' });
  h.calls[0].state = { status: 'ended', endReason: { by: 'peer', reason: 'busy' } };
  h.calls[0].emit('stateChange');
  assert.equal(ws.frames.at(-1).outcome, 'busy');
  assert.equal(ws.frames.at(-1).answeredAt, null);
  assert.equal(ws.readyState, 3);
});

test('incoming call can be answered from the authenticated browser and uses the PCM bridge', async () => {
  const records = new Map();
  const h = fixture({ findCaller: async () => ({ id: 'mine', lead: { assignedTo: 'agent' } }),
    saveCall: async record => records.set(record.id, structuredClone(record)) });
  const watcher = await h.client(); await watcher.command({ type: 'watch' });
  await h.ring();
  assert.ok(watcher.frames.some(frame => frame.type === 'call_event' && frame.call.status === 'ringing'));
  const audio = await h.client(); await audio.command({ type: 'accept', callId: 'incoming-1' });
  assert.ok(audio.frames.some(frame => frame.status === 'active'));
  assert.equal(records.get('incoming-1').status, 'answered');
  assert.equal(h.stats().placed.length, 0);
  await h.missed();
  assert.equal(records.get('incoming-1').status, 'answered');
  audio.close(); watcher.close();
});

test('missed calls are recorded without any connected browser', async () => {
  const records = [];
  const h = fixture({ saveCall: async record => records.push(structuredClone(record)) });
  await h.ring(); await h.missed();
  assert.equal(records.at(-1).status, 'missed');
  assert.equal(records.at(-1).direction, 'incoming');
});

test('watch and history do not expose another agent’s calls', async () => {
  const h = fixture({ findCaller: async () => ({ id: 'other', lead: { assignedTo: 'other' } }),
    listCalls: async () => [{ id: 'mine-call', leadId: 'mine' }, { id: 'other-call', leadId: 'other' }, { id: 'unknown', leadId: null }] });
  const ws = await h.client(); await ws.command({ type: 'watch' }); await h.ring();
  assert.equal(ws.frames.filter(frame => frame.type === 'call_event').length, 0);
  const history = await h.caller.history({ uid: 'agent', role: 'salesAgent' });
  assert.deepEqual(history.map(call => call.id), ['mine-call']);
  await ws.command({ type: 'accept', callId: 'incoming-1' });
  assert.ok(ws.frames.some(frame => /acceso/.test(frame.message || '')));
  assert.equal(h.calls.length, 0);
});
