import test from 'node:test';
import assert from 'node:assert/strict';
import { DEFAULT_BUSINESS_UNITS, normalizeBusinessUnit, routeBusinessUnit, createBusinessUnitStore, unitSessionId, opportunityId, sharedUnitId } from '../services/businessUnits.js';
import { createBusinessUnitAgent, interpretBusinessUnitTurn } from '../services/businessUnitAgent.js';
import { createBusinessUnitChannels } from '../services/businessUnitChannels.js';
import { registerBusinessUnitRoutes } from '../routes/businessUnitRoutes.js';
import { businessUnitDb } from './helpers/businessUnitDb.js';
import { createSampleConversationContextLoader } from '../services/sampleConversationAgent.js';
import { readReactivationMessages } from '../services/sampleAgentReactivation.js';
import { VENBO_PROFILE } from '../services/businessUnitProfiles/venbo.js';

const unit = DEFAULT_BUSINESS_UNITS.find(u => u.id === 'venbo');
const reply = { action: 'answer', stage: 'qualifying', reply: '¿Cuántas personas trabajan en tu empresa?', facts: { name: 'Ana', company: 'Taller', teamSize: '', need: 'Control de asistencia' } };
const admin = { uid: 'admin', role: 'admin' };

test('configuración admite múltiples unidades, valida horarios y mantiene el motor web', async () => {
  const h = businessUnitDb(), store = createBusinessUnitStore({ db: h.db });
  assert.deepEqual((await store.list()).map(u => u.id), ['web', 'venbo']);
  assert.equal(normalizeBusinessUnit({ ...unit, engine: 'legacy-web' }, 'otro').engine, 'conversation');
  assert.equal(normalizeBusinessUnit({ ...unit, engine: 'conversation' }, 'web').engine, 'legacy-web');
  assert.throws(() => normalizeBusinessUnit(unit, '../venbo'));
  assert.throws(() => normalizeBusinessUnit({ ...unit, followup: { hours: [0] } }, 'venbo'));
  assert.throws(() => normalizeBusinessUnit({ ...unit, timezone: 'Invalid' }, 'venbo'));
  await store.save('venbo', { ...unit, active: false }, admin);
  assert.equal((await store.get('venbo')).active, false);
  await store.save('tercero', { ...unit, name: 'Tercero' }, admin);
  assert.equal((await store.list()).length, 3);
  assert.equal(unitSessionId('venbo'), 'crm-unit-venbo');
});

test('Venbo toma su comportamiento del código incluso ante una configuración anterior guardada', async () => {
  const old = { ...unit, revision: 9, channel: 'dedicated', active: false,
    agent: { ...unit.agent, enabled: false, instructions: 'Instrucciones antiguas del panel', knowledge: 'Precio antiguo' },
    followup: { enabled: false, hours: [99], message: 'Mensaje antiguo' } };
  const h = businessUnitDb({ 'BusinessUnits/venbo': old }), store = createBusinessUnitStore({ db: h.db });
  const current = await store.get('venbo');
  assert.equal(current.configurationMode, 'code');
  assert.equal(current.agent.instructions, VENBO_PROFILE.agent.instructions);
  assert.equal(current.agent.knowledge, VENBO_PROFILE.agent.knowledge);
  assert.deepEqual(current.followup.hours, VENBO_PROFILE.followup.hours);
  assert.equal(current.agent.enabled, false); assert.equal(current.followup.enabled, false);
  assert.equal(current.active, false); assert.equal(current.channel, 'dedicated');
  const saved = await store.save('venbo', { ...old, active: true, agent: { ...old.agent, enabled: true } }, admin);
  assert.equal(saved.agent.instructions, VENBO_PROFILE.agent.instructions);
  assert.equal(saved.agent.enabled, true); assert.equal(saved.active, true);
  assert.equal(saved.behaviorRevision, current.behaviorRevision);
  const other = normalizeBusinessUnit({ ...old, agent: { ...old.agent, instructions: 'Reglas de otra unidad' } }, 'otro');
  assert.equal(other.agent.instructions, 'Reglas de otra unidad');
  assert.equal(other.configurationMode, undefined);
});

test('ruteo usa campaña o intención explícita, conserva contexto y pregunta si es ambiguo', () => {
  const route = options => routeBusinessUnit({ units: DEFAULT_BUSINESS_UNITS, ...options });
  assert.equal(route({ text: 'Información de VENBO', lead: { activeBusinessUnitId: 'web' } }).unitId, 'venbo');
  assert.equal(route({ text: 'Necesito control de asistencia' }).unitId, 'venbo');
  assert.equal(route({ text: 'Quiero una página web', lead: { activeBusinessUnitId: 'venbo' } }).unitId, 'web');
  assert.equal(route({ text: 'Son 20 empleados', lead: { activeBusinessUnitId: 'venbo' } }).unitId, 'venbo');
  assert.deepEqual(route({ text: 'hola', existing: false }).choices, ['web', 'venbo']);
  assert.equal(route({ text: '2', lead: { businessUnitChoice: ['web', 'venbo'] } }).unitId, 'venbo');
  assert.equal(route({ text: 'hola', existing: true }).unitId, 'web');
  assert.deepEqual(route({ text: 'Venbo y página web' }).choices, ['web', 'venbo']);
  assert.equal(route({ dedicatedUnitId: 'venbo', text: 'hola' }).unitId, 'venbo');
  const configured = DEFAULT_BUSINESS_UNITS.map(u => u.id === 'venbo' ? { ...u, campaignIds: ['ad-venbo'] } : u);
  assert.equal(routeBusinessUnit({ units: configured, text: 'hola', campaignIds: ['ad-venbo'] }).unitId, 'venbo');
  assert.equal(sharedUnitId({ activeBusinessUnitId: 'venbo', activeBusinessUnitChannelId: 'dedicated' }), 'web');
});

function fixture(options = {}) {
  const h = businessUnitDb({ 'leads/a': { nombre: 'Ana', telefono: '528112345678', estado: 'compro', planDeposit: { status: 'paid' }, sampleAgent: { enabled: false, history: [{ role: 'assistant', text: 'Página web $990' }] } } });
  let at = Date.parse('2026-12-09T18:00:00Z');
  const sends = [], store = createBusinessUnitStore({ db: h.db, now: () => at });
  const agent = createBusinessUnitAgent({ db: h.db, store, now: () => at, wakeDelayMs: false, send: async input => { sends.push(input); }, interpret: async () => reply, interpretReminder: async () => null, logger: { warn: () => {} }, ...options });
  const leadRef = h.db.collection('leads').doc('a');
  const receive = (text, id = 'in-1', channelId = 'shared') => agent.receive({ leadRef, unit, message: { content: text }, messageId: id, channelId, channelTarget: '528112345678@s.whatsapp.net' });
  return { ...h, agent, sends, store, leadRef, receive, advance: ms => { at += ms; }, tick: async () => { at += 5000; await agent.tick(); } };
}

test('un comprador web puede contratar Venbo; oportunidad, memoria y seguimientos quedan separados', async () => {
  const h = fixture();
  await h.receive('Quiero información de Venbo'); await h.tick();
  const oppId = opportunityId('a', 'venbo');
  assert.equal(h.sends.length, 1);
  assert.equal(h.read(`BusinessUnitOpportunities/${oppId}`).facts.company, 'Taller');
  assert.equal(h.read('leads/a').estado, 'compro');
  assert.equal(h.read('leads/a').planDeposit.status, 'paid');
  assert.deepEqual(h.read('leads/a').businessUnitIds, ['web', 'venbo']);
  assert.equal(h.read(`BusinessUnitJobs/${oppId}`).kind, 'followup');
  await h.receive('Quiero información de Venbo', 'in-1'); await h.tick();
  assert.equal(h.sends.length, 1);
  h.advance(24 * 3600000); await h.tick();
  assert.equal(h.sends.length, 2); assert.match(h.sends[1].text, /Venbo/);
  await h.agent.change({ leadRef: h.leadRef, unit, action: 'stage', stage: 'won', userId: 'admin' });
  assert.equal(h.read(`BusinessUnitJobs/${oppId}`), undefined);
  assert.equal(h.read('leads/a').estado, 'compro');
});

test('agente recibe solo el conocimiento de su unidad y nunca el historial web', async () => {
  let input;
  const h = fixture({ interpret: async value => { input = value; return reply; } });
  await h.receive('Somos un taller'); await h.tick();
  assert.equal(input.unit.id, 'venbo');
  assert.deepEqual(input.opportunity.history, []);
  assert.doesNotMatch(JSON.stringify(input), /Página web \$990/);
  const turn = await interpretBusinessUnitTurn({ unit, opportunity: { stage: 'new' }, messages: [{ text: 'Hola' }], request: async (resource, body) => {
    assert.equal(resource, 'responses'); assert.match(body.instructions, /No inventes precios/);
    return { output_text: JSON.stringify(reply) };
  } });
  assert.equal(turn.stage, 'qualifying');
});

test('cambio de unidad o intervención mientras interpreta impide responder con contexto obsoleto', async () => {
  let h;
  h = fixture({ interpret: async () => { await h.leadRef.update({ sharedBusinessUnitId: 'web', activeBusinessUnitId: 'web' }); return reply; } });
  await h.receive('Venbo'); await h.tick(); assert.equal(h.sends.length, 0);
  const human = fixture({ interpret: async () => { await human.leadRef.update({ humanControl: true }); return reply; } });
  await human.receive('Venbo'); await human.tick(); assert.equal(human.sends.length, 0);
});

test('pausa, atención humana, rechazo y unidad desactivada detienen solo su automatización', async () => {
  for (const action of ['pause', 'handoff']) {
    const h = fixture(); await h.receive('Venbo');
    await h.agent.change({ leadRef: h.leadRef, unit, action, userId: 'admin' }); await h.tick();
    assert.equal(h.sends.length, 0); assert.equal(h.read('leads/a').stopSequences, undefined);
  }
  const stopped = fixture({ interpret: async () => ({ ...reply, action: 'stop' }) });
  await stopped.receive('No quiero Venbo'); await stopped.tick();
  assert.equal(stopped.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).stage, 'lost');
  assert.equal(stopped.read('leads/a').estado, 'compro');
  const paused = fixture(); await paused.receive('Venbo'); await paused.store.save('venbo', { ...unit, active: false }, admin); await paused.tick();
  assert.equal(paused.sends.length, 0);
});

test('recordatorio se guarda antes de confirmar; reprogramación y cancelación manual no duplican envíos', async () => {
  let reminder = { intent: 'schedule', sendAt: '2026-12-15T16:00:00.000Z', timezone: 'America/Monterrey', reply: 'Te escribiré el martes a las 10:00 a. m.' };
  const h = fixture({ interpretReminder: async () => reminder, send: async input => {
    const mirrors = h.rows().filter(([path]) => path.startsWith('sequenceQueue/'));
    assert.ok(mirrors.some(([, row]) => row.status === 'pending'));
    h.sends.push(input);
  } });
  await h.receive('Recuérdame el martes'); await h.tick();
  const oppId = opportunityId('a', 'venbo'), first = h.read(`BusinessUnitOpportunities/${oppId}`).reminderId;
  assert.equal(h.read(`sequenceQueue/${first}`).dueAt.toISOString(), reminder.sendAt);
  assert.equal(h.read(`BusinessUnitJobs/${oppId}`).kind, 'reminder');
  reminder = { ...reminder, sendAt: '2026-12-16T16:00:00.000Z' };
  await h.receive('Mejor miércoles', 'in-2'); await h.tick();
  assert.equal(h.read(`sequenceQueue/${first}`).status, 'canceled');
  const second = h.read(`BusinessUnitOpportunities/${oppId}`).reminderId;
  await h.db.collection('sequenceQueue').doc(second).update({ status: 'canceled' });
  h.advance(8 * 86400000); await h.tick();
  assert.equal(h.sends.length, 2);
});

test('un envío incierto queda para revisión y no se reintenta automáticamente', async () => {
  let attempts = 0;
  const h = fixture({ send: async () => { attempts++; throw Error('timeout'); } });
  await h.receive('Venbo'); await h.tick(); h.advance(4 * 60000); await h.tick();
  assert.equal(attempts, 1);
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).agentState, 'review');
});

test('canales comparten contacto, mantienen remitente y deduplican eventos del número propio', async () => {
  const h = fixture();
  const transport = [], messages = [];
  const channels = createBusinessUnitChannels({ db: h.db, store: h.store, agent: h.agent, sharedSend: async (...args) => transport.push(['shared', ...args]), sessionSend: async (...args) => { transport.push(['dedicated', ...args]); return { key: { id: 'out-1' } }; }, persistShared: async input => messages.push(input), now: () => Date.parse('2026-12-09T18:00:00Z') });
  const raw = { key: { id: 'd-1', remoteJid: '528112345678@s.whatsapp.net' }, message: { conversation: 'Hola' }, pushName: 'Ana' };
  assert.equal(await channels.dedicated('crm-unit-venbo', { messages: [raw], type: 'notify' }), true);
  await channels.dedicated('crm-unit-venbo', { messages: [raw], type: 'notify' });
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).inbox.length, 1);
  const opp = h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`);
  assert.equal(opp.channelId, 'dedicated');
  await channels.send({ leadId: 'a', unit, opportunity: opp, text: 'Hola de Venbo' });
  assert.equal(transport[0][1], 'crm-unit-venbo');
  assert.equal(h.rows().filter(([path]) => path.startsWith('leads/a/messages/')).length, 2);
  assert.equal(await channels.dedicated('otro-negocio', {}), false);
});

test('API exige administrador para configuración y verifica la propiedad real del contacto', async () => {
  const h = fixture(), routes = new Map();
  const app = Object.fromEntries(['get', 'post'].map(method => [method, (path, fn) => routes.set(`${method}:${path}`, fn)]));
  let user = null;
  registerBusinessUnitRoutes(app, { db: h.db, store: h.store, agent: h.agent, readUser: async () => user, sessions: { state: () => ({ connected: false }) } });
  const invoke = async (method, path, req = {}) => {
    let status = 200, body;
    await routes.get(`${method}:${path}`)({ params: {}, body: {}, ...req }, { status: value => { status = value; return { json: value => { body = value; } }; }, json: value => { body = value; } });
    return { status, body };
  };
  assert.equal((await invoke('get', '/api/crm/business-units')).status, 401);
  user = { uid: 'other', role: 'salesAgent' };
  assert.equal((await invoke('post', '/api/crm/business-units/:unitId', { params: { unitId: 'venbo' }, body: unit })).status, 403);
  assert.equal((await invoke('get', '/api/crm/business-units/contacts/:leadId', { params: { leadId: 'a' } })).status, 403);
  const visible = await invoke('get', '/api/crm/business-units');
  assert.equal(visible.body.units[1].agent, undefined);
  user = admin;
  const assigned = await invoke('post', '/api/crm/business-units/contacts/:leadId/assign', { params: { leadId: 'a' }, body: { unitId: 'venbo' } });
  assert.equal(assigned.status, 200);
  assert.equal(h.read('leads/a').activeBusinessUnitId, 'venbo');
  assert.equal((await invoke('get', '/api/crm/business-units/contacts/:leadId', { params: { leadId: 'a' } })).body.opportunities.length, 1);
});

test('selección inicial en el número compartido vincula Venbo sin caer al agente web', async () => {
  const h = fixture(), menu = [];
  const channels = createBusinessUnitChannels({ db: h.db, store: h.store, agent: h.agent, persistShared: async input => menu.push(input) });
  const leadRef = h.db.collection('leads').doc('nuevo');
  const input = { leadRef, existing: null, message: { content: 'Hola', mediaType: 'text' }, waMessageId: 'menu-1', baseLead: { telefono: '528199999999' } };
  assert.equal(await channels.shared(input), true);
  assert.equal(menu.length, 1); assert.match(menu[0].text, /1\..*Páginas.*\n2\. Venbo/s);
  assert.equal(h.read('leads/nuevo').sharedBusinessUnitId, 'routing');
  await channels.shared({ ...input, existing: h.read('leads/nuevo'), message: { content: '2', mediaType: 'text' }, waMessageId: 'menu-2' });
  assert.equal(h.read('leads/nuevo').activeBusinessUnitId, 'venbo');
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('nuevo', 'venbo')}`).inbox.length, 1);
  await channels.shared({ ...input, existing: h.read('leads/nuevo') });
  assert.equal(menu.length, 1);
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('nuevo', 'venbo')}`).inbox.length, 1);
});

test('el buzón recupera un mensaje guardado si falla su entrega al agente', async () => {
  const h = fixture(); let fail = true;
  const channels = createBusinessUnitChannels({ db: h.db, store: h.store, agent: { ...h.agent, receive: async input => { if (fail) throw Error('reinicio'); return h.agent.receive(input); } } });
  const args = { leadRef: h.leadRef, existing: h.read('leads/a'), message: { content: 'Venbo', mediaType: 'text' }, waMessageId: 'recover-1' };
  await assert.rejects(channels.shared(args), /reinicio/);
  assert.ok(h.rows().some(([path, row]) => path.startsWith('BusinessUnitDispatch/') && row.state === 'pending'));
  fail = false; await channels.recover(); await channels.recover();
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).inbox.length, 1);
  assert.equal(h.read('leads/a').unreadCount, 1);
});

test('recordatorio manual conserva el número y no reactiva al agente ni añade seguimientos', async () => {
  const h = fixture(); await h.receive('Venbo', 'manual-in', 'dedicated');
  await h.agent.change({ leadRef: h.leadRef, unit, action: 'handoff', userId: 'admin' });
  const reminder = await h.agent.scheduleManual({ leadRef: h.leadRef, unit, message: 'La demostración que acordamos', sendAt: '2026-12-10T16:00:00Z', userId: 'admin' });
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).agentState, 'human');
  h.advance(86400000); await h.tick();
  assert.equal(h.sends[0].text, 'La demostración que acordamos');
  assert.equal(h.sends[0].opportunity.channelId, 'dedicated');
  assert.equal(h.read(`sequenceQueue/${reminder.id}`).status, 'sent');
  assert.equal(h.read(`BusinessUnitJobs/${opportunityId('a', 'venbo')}`), undefined);
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).agentState, 'human');
});

test('archivos manuales usan el canal de la oportunidad y ceden la atención al asesor', async () => {
  const media = [];
  const h = fixture({ sendMedia: async input => media.push(input) });
  await h.receive('Venbo', 'media-in', 'dedicated');
  await h.agent.manualMedia({ leadRef: h.leadRef, unit, userId: 'admin', media: { mediaType: 'image', mediaUrl: 'https://storage.example.com/demo.png' } });
  assert.equal(media[0].opportunity.channelId, 'dedicated');
  assert.equal(h.read(`BusinessUnitJobs/${opportunityId('a', 'venbo')}`), undefined);
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).agentState, 'human');
  await assert.rejects(h.agent.manualMedia({ leadRef: h.leadRef, unit, userId: 'admin', media: { mediaType: 'image', mediaUrl: 'http://localhost/secreto' } }), /URL pública HTTPS/);
});

test('desconexión conocida espera y reintenta una sola respuesta al recuperar WhatsApp', async () => {
  let connected = false, calls = 0;
  const h = fixture({ send: async () => { if (!connected) throw Object.assign(Error('WhatsApp desconectado'), { code: 'WA_NOT_CONNECTED' }); calls++; } });
  await h.receive('Venbo'); await h.tick();
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).agentState, 'active');
  connected = true; h.advance(61000); await h.tick();
  assert.equal(calls, 1);
  assert.equal(h.read(`BusinessUnitJobs/${opportunityId('a', 'venbo')}`).kind, 'followup');
});

test('retomar páginas web no incorpora mensajes ni precios del historial de Venbo', async () => {
  const h = fixture();
  await h.leadRef.collection('messages').doc('web').set({ sender: 'lead', content: 'Quiero una página para mi taller', businessUnitId: 'web', timestamp: new Date('2026-12-09T15:00:00Z') });
  await h.leadRef.collection('messages').doc('venbo').set({ sender: 'business', content: 'Precio exclusivo de Venbo', origin: 'advisor', businessUnitId: 'venbo', timestamp: new Date('2026-12-09T16:00:00Z') });
  const context = await createSampleConversationContextLoader({})({ leadRef: h.leadRef });
  assert.equal(context.length, 1); assert.match(context[0].text, /página/);
  const messages = await readReactivationMessages(h.leadRef);
  assert.equal(messages.length, 1); assert.equal(messages[0].businessUnitId, 'web');
});

test('un cambio de perfil invalida una respuesta preparada con reglas anteriores sin cambiar la revisión del panel', async () => {
  let calls = 0;
  const h = fixture({ interpret: async () => { calls++; return reply; } });
  await h.receive('Venbo');
  await h.db.collection('BusinessUnitJobs').doc(opportunityId('a', 'venbo')).update({ turn: { ...reply, reply: 'Respuesta anterior' }, turnUnitRevision: '0:perfil-anterior' });
  await h.tick();
  assert.equal(calls, 1);
  assert.equal(h.sends[0].text, reply.reply);
});

test('el agente usa solo los audios de su unidad y no repite la bienvenida', async () => {
  const sent = [];
  const h = fixture({ interpret: async ({ audioOptions }) => { assert.equal(audioOptions.some(a => a.script === 'Audio ajeno'), false); return { ...reply, audioMoment: 'welcome' }; }, sendMedia: async input => sent.push(input) });
  const path = 'business-unit-audio/venbo/welcome/aabbcc.ogg';
  await h.db.collection('BusinessUnits').doc('venbo').collection('audios').doc('welcome').set({ enabled: true, script: 'Hola de Venbo', storagePath: path, url: `https://storage.googleapis.com/test/${path}` });
  await h.db.collection('BusinessUnits').doc('otro').collection('audios').doc('welcome').set({ enabled: true, script: 'Audio ajeno', storagePath: 'business-unit-audio/otro/welcome/aabbcc.ogg' });
  await h.receive('Hola Venbo'); await h.tick();
  assert.equal(sent.length, 1); assert.equal(h.sends.length, 0);
  assert.equal(sent[0].media.ptt, true); assert.equal(sent[0].manual, false);
  assert.equal(h.read(`BusinessUnitOpportunities/${opportunityId('a', 'venbo')}`).history.at(-1).text, 'Hola de Venbo');
  await h.receive('Tengo un taller', 'audio-2'); await h.tick();
  assert.equal(sent.length, 1); assert.equal(h.sends.length, 1);
});

test('si desactivan el audio durante la interpretación responde por texto', async () => {
  const h = fixture({ interpret: async () => { await audioRef.update({ enabled: false }); return { ...reply, audioMoment: 'product' }; }, sendMedia: async () => assert.fail('No debe enviar un audio desactivado') });
  const audioRef = h.db.collection('BusinessUnits').doc('venbo').collection('audios').doc('product');
  await audioRef.set({ enabled: true, script: 'Explicación', storagePath: 'business-unit-audio/venbo/product/aabbcc.ogg', url: 'https://storage.googleapis.com/test/audio.ogg' });
  await h.receive('¿Qué es Venbo?'); await h.tick();
  assert.equal(h.sends.length, 1); assert.equal(h.sends[0].text, reply.reply);
});
