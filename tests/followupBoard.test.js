import test from 'node:test';
import assert from 'node:assert/strict';
import { saveBoardCommitment, summarizeFollowups } from '../services/salesQueue/followupBoard.js';
import { canShowPersonalWork } from '../services/salesQueue/eligibility.js';
import { reminderQueueAction } from '../services/conversationReminders.js';
import { evaluateLeadForReactivation } from '../services/leadReactivationService.js';

const now = Date.parse('2026-12-19T04:00:00Z'); // 22:00 del día 18 en Monterrey
const hour = 3_600_000;
const lead = (id, extra = {}) => ({ id, nombre: id, assignedTo: 'ana', ...extra });
const promise = at => ({ status: 'pending', nextAt: new Date(at), reason: 'Llamar' });

test('clasifica compromisos por hora y día de Monterrey, incluyendo fechas antiguas sin estado', () => {
  const leads = [
    lead('vencido', { followUp: { nextAt: now - hour } }),
    lead('hoy', { followUp: promise(now + hour) }),
    lead('mañana', { followUp: promise(now + 3 * hour) }),
    lead('cerrado', { followUp: promise(now), estado: 'compro' }),
    lead('completado', { followUp: { status: 'completed', nextAt: now } }),
  ];
  const { groups } = summarizeFollowups({ leads, now, jobs: [], tasks: [] });
  assert.deepEqual(groups.overdue.map(r => r.id), ['vencido']);
  assert.deepEqual(groups.today.map(r => r.id), ['hoy']);
  assert.deepEqual(groups.future.map(r => r.id), ['mañana']);
});

test('distingue señales sin acción de tareas, citas y trabajos pendientes; prioriza intención de pago', () => {
  const base = { lastSalesOutcome: { outcome: 'no_response' }, lastInboundAt: now - hour };
  const leads = ['sin-acción', 'tarea', 'programado', 'pago'].map(id => lead(id, base));
  leads[3].queue = { reasonCode: 'asked_payment_method' };
  const { groups } = summarizeFollowups({ leads, now, jobs: [{ id: 'j', leadId: 'programado', status: 'pending', jobType: 'ai_followup' }],
    tasks: [{ leadId: 'tarea', status: 'pendiente' }] });
  assert.equal(groups.waiting[0].id, 'pago');
  assert.deepEqual(groups.orphan.map(r => r.id).sort(), ['pago', 'sin-acción']);
  assert.deepEqual(groups.automatic.map(r => r.id), ['programado']);
});

test('la cohorte de catorce días distingue programaciones, envíos y bajas y cuenta cada lead en su última variante', () => {
  const common = { leadId: 'a', jobType: 'ai_followup', createdAt: now - hour * 3 };
  const job = (status, ago, variationKey) => ({ ...common, id: variationKey, status, processedAt: now - ago * hour, campaign: { variationKey } });
  const { variants, metrics } = summarizeFollowups({ now, tasks: [], leads: [lead('a', {
    lastInboundAt: now, webSales: { closing: { depositPaidAt: now } }, communicationOptOut: true,
  })], jobs: [job('sent', 2, 'a'), job('sent', 1, 'b'), job('canceled', 2, 'c'), job('pending', 0, 'd'),
    { ...job('sent', 16 * 24, 'viejo'), createdAt: now - 17 * 24 * hour }, { ...job('sent', 0, 'ajeno'), leadId: 'privado' }] });
  assert.deepEqual(metrics, { sent: 2, scheduled: 4, canceled: 1, failed: 0 });
  assert.deepEqual(variants, [{ key: 'b', stage: 'Sin etapa registrada', leads: 1, replied: 1, advanced: 0, paid: 1, optedOut: 1 }]);
});

test('una cita futura aplaza retargeting y trabajo de cola, pero deja pasar una respuesta entrante', () => {
  const at = Date.now() + hour;
  const prospect = lead('a', { queue: { status: 'followup' }, followUp: promise(at) });
  assert.equal(canShowPersonalWork(prospect, 'ana'), false);
  assert.equal(canShowPersonalWork({ ...prospect, unreadCount: 1 }, 'ana'), true);
  assert.equal(evaluateLeadForReactivation(prospect).reason, 'agent_commitment');
  assert.ok(+reminderQueueAction(prospect, { jobType: 'ai_followup' }).holdUntil >= at);
});

test('al reagendar conserva al vendedor, registra la fecha previa y rechaza cambios concurrentes o de terceros', async () => {
  const ref = { collection: () => ({ doc: () => ({}) }) };
  const leadData = lead('a', { followUp: promise(now), queue: { status: 'followup' } });
  let audit;
  const tx = {
    get: async () => ({ exists: true, data: () => leadData }),
    update: (_ref, patch) => Object.assign(leadData, patch),
    set: (_ref, event) => { audit = event; },
  };
  const db = { collection: () => ({ doc: () => ref }), runTransaction: fn => fn(tx) };
  const change = { db, leadId: 'a', action: 'schedule', expectedAt: now, date: new Date(now + hour),
    note: 'Confirmar anticipo', actor: { uid: 'ana', role: 'salesAgent' }, serverTimestamp: () => new Date(now) };
  await assert.rejects(saveBoardCommitment({ ...change, actor: { uid: 'otro', role: 'salesAgent' } }), { statusCode: 403 });
  await saveBoardCommitment(change);
  assert.equal(leadData.assignedTo, 'ana');
  assert.equal(+leadData.followUp.nextAt, now + hour);
  assert.equal(+audit.metadata.previousAt, now);
  assert.equal(audit.agentId, 'ana');
  await assert.rejects(saveBoardCommitment(change), { statusCode: 409 });
  await saveBoardCommitment({ ...change, action: 'complete', expectedAt: now + hour });
  assert.equal(leadData.followUp.status, 'completed');
  assert.equal(audit.type, 'followup_completed');
});

test('la conversación creada a mano conserva seguimiento humano aunque tenga las campañas desactivadas', () => {
  const manual = lead('directo', { manualAutomationPending: true, stopSequences: true, followUp: promise(now - hour) });
  const { groups } = summarizeFollowups({ leads: [manual, { ...manual, id: 'baja', communicationOptOut: true }], jobs: [], tasks: [], now });
  assert.deepEqual(groups.overdue.map(row => row.id), ['directo']);
});
