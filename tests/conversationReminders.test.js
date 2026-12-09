import test from 'node:test';
import assert from 'node:assert/strict';
import { closingDb } from './helpers/closingDb.js';
import { interpretConversationReminder, normalizeReminderDecision, reminderLocalDate, saveConversationReminder, reminderHoldUntil, reminderQueueAction, finishConversationReminder } from '../services/conversationReminders.js';
import { eligibleWelcomeRecovery } from '../services/sampleWelcomeRecovery.js';

const at = Date.parse('2026-12-09T18:00:00Z');
const decide = (value) => normalizeReminderDecision(value, { at });
const scheduled = () => decide({ intent: 'schedule', date: '2026-12-15', time: '' });

test('día sin hora se guarda a las 10 de Monterrey; respeta una hora explícita', () => {
  assert.equal(scheduled().sendAt, '2026-12-15T16:00:00.000Z');
  assert.match(scheduled().reply, /martes.*15.*diciembre.*10:00/);
  assert.equal(decide({ intent: 'schedule', date: '2026-12-14', time: '16:30' }).sendAt, '2026-12-14T22:30:00.000Z');
  assert.equal(reminderLocalDate('2026-12-15', '10:00', 'America/Tijuana').toISOString(), '2026-12-15T18:00:00.000Z');
});

test('fechas inválidas, pasadas u horarios imposibles requieren aclaración', () => {
  for (const [date, time] of [['2026-02-30', '10:00'], ['2026-12-08', '10:00'], ['2026-12-10', '25:00'], ['2026-12-09', '10:00'], ['', '10:00']]) {
    assert.equal(decide({ intent: 'schedule', date, time }).intent, 'clarify');
  }
  assert.equal(reminderLocalDate('2026-03-08', '02:30', 'America/New_York'), null);
});

test('intérprete recibe fecha y contexto; la hora predeterminada la aplica el servidor', async () => {
  let calls = 0;
  const request = async (resource, body) => {
    calls++;
    assert.equal(resource, 'responses');
    const data = JSON.parse(body.input[0].content[0].text);
    assert.equal(data.localNow, '2026-12-09 12:00:00');
    assert.match(body.instructions, /10:00/);
    return { output_text: JSON.stringify({ intent: 'schedule', date: '2026-12-15', time: '', question: '' }) };
  };
  assert.equal((await interpretConversationReminder({ text: 'Recuérdame el martes', at, request })).sendAt, scheduled().sendAt);
  assert.equal(await interpretConversationReminder({ text: 'Hola', at, request }), null);
  assert.equal(calls, 1);
  await interpretConversationReminder({ text: 'El martes', previous: { awaitingDate: true }, at, request });
  assert.equal(calls, 2);
  const none = async () => ({ output_text: '{"intent":"none","date":"","time":"","question":""}' });
  assert.equal(await interpretConversationReminder({ text: 'Mi negocio abre los lunes', at, request: none }), null);
});

function fixture() {
  const h = closingDb({ 'leads/a': {}, 'sequenceQueue/manual': { leadId: 'a', jobType: 'reminder', source: 'manual-reminder', status: 'pending' } });
  return { ...h, save: (decision, key = 'turn-1', extra = {}) => saveConversationReminder({ db: h.db, leadRef: h.db.collection('leads').doc('a'), decision, key, now: () => at, ...extra }) };
}

test('agenda en la misma cola, reintenta sin duplicar y reprograma sin tocar los manuales', async () => {
  const h = fixture();
  assert.equal(await h.save(scheduled()), true);
  const first = h.read('leads/a').agentReminder.id;
  assert.equal(h.read(`sequenceQueue/${first}`).dueAt.toISOString(), scheduled().sendAt);
  assert.equal(h.read(`sequenceQueue/${first}`).jobType, 'reminder');
  await h.save(scheduled());
  assert.equal(h.rows().size, 3);
  const secondDecision = decide({ intent: 'schedule', date: '2026-12-16', time: '16:00' });
  await h.save(secondDecision, 'turn-2');
  const second = h.read('leads/a').agentReminder.id;
  assert.notEqual(first, second);
  assert.equal(h.read(`sequenceQueue/${first}`).status, 'canceled');
  assert.equal(h.read(`sequenceQueue/${second}`).status, 'pending');
  assert.equal(h.read('sequenceQueue/manual').status, 'pending');
  assert.equal(reminderHoldUntil(h.read('leads/a'), at).toISOString(), secondDecision.sendAt);
  assert.equal(reminderHoldUntil(h.read('leads/a'), Date.parse(secondDecision.sendAt) + 1), null);
  await h.save(decide({ intent: 'cancel' }), 'turn-3');
  assert.equal(h.read(`sequenceQueue/${second}`).status, 'canceled');
  assert.equal(reminderHoldUntil(h.read('leads/a'), at), null);
});

test('pregunta por fecha ambigua y reconoce que espera respuesta', async () => {
  const h = fixture();
  const question = decide({ intent: 'clarify', question: '¿Qué día te escribo?' });
  await h.save(question);
  assert.equal(h.read('leads/a').agentReminder.awaitingDate, true);
  assert.ok(reminderHoldUntil(h.read('leads/a'), at) > at);
  assert.equal(h.rows().size, 2);
  await h.save(scheduled(), 'answer');
  assert.equal(h.read('leads/a').agentReminder.awaitingDate, false);
});

test('cambio de conversación o intervención humana impide confirmar un guardado', async () => {
  const h = fixture();
  assert.equal(await h.save(scheduled(), 'stale', { guard: () => false }), false);
  await h.db.collection('leads').doc('a').update({ humanControl: true });
  assert.equal(await h.save(scheduled()), false);
  assert.equal(h.rows().size, 2);
});

test('cola respeta el plazo; un recordatorio sustituido, cancelado o con atención humana no se envía', () => {
  const lead = { agentReminder: { id: 'r1', status: 'pending', sendAt: new Date(scheduled().sendAt) } };
  const job = { id: 'r1', source: 'agent-reminder', jobType: 'reminder' };
  assert.deepEqual(reminderQueueAction(lead, job, at), {});
  assert.ok(reminderQueueAction(lead, { jobType: 'ai_followup' }, at).holdUntil > new Date(scheduled().sendAt));
  assert.deepEqual(reminderQueueAction(lead, { source: 'manual-reminder', jobType: 'reminder' }, at), {});
  for (const extra of [{ humanControl: true }, { archived: true }, { stopSequences: true }, { estado: 'compro' }, { planDeposit: { status: 'paid' } }, { sampleAgent: { deliveryPaused: true } }, { closing: { state: 'stopped' } }, { agentReminder: { id: 'r2', status: 'pending' } }, { agentReminder: { id: 'r1', status: 'canceled' } }]) {
    assert.equal(reminderQueueAction({ ...lead, ...extra }, job, at).cancel, true);
  }
  assert.ok(reminderQueueAction({ ...lead, agentReminder: { ...lead.agentReminder, awaitingDate: true } }, job, at).holdUntil > at);
});

test('la recuperación de bienvenida respeta el recordatorio solicitado', () => {
  const lead = { sampleAgent: { enabled: true, status: 'collecting' } };
  assert.equal(eligibleWelcomeRecovery(lead), true);
  assert.equal(eligibleWelcomeRecovery({ ...lead, agentReminder: { status: 'pending' } }), false);
  assert.equal(eligibleWelcomeRecovery({ ...lead, agentReminder: { awaitingDate: true } }), false);
});

test('marcar un envío antiguo no sobrescribe una reprogramación; cancelar impide confirmar en un reintento', async () => {
  const h = fixture();
  await h.save(scheduled());
  const first = h.read('leads/a').agentReminder.id;
  await h.save(scheduled(), 'turn-2');
  const second = h.read('leads/a').agentReminder.id;
  await finishConversationReminder({ db: h.db, leadId: 'a', reminderId: first, status: 'sent' });
  assert.equal(h.read('leads/a').agentReminder.id, second);
  assert.equal(h.read('leads/a').agentReminder.status, 'pending');
  await h.save(decide({ intent: 'cancel' }), 'cancel');
  assert.equal(await h.save(scheduled(), 'turn-2'), false);
});
