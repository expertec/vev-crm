import { getTerminalLeadReason } from './eligibility.js';
import { pendingPromiseAt, timeMs } from './followupTime.js';

const dayMs = 86_400_000;
const leadFields = [
  'nombre', 'businessName', 'name', 'telefono', 'phone', 'salesOwner', 'assignedTo', 'salesOwnerName', 'assignedToName',
  'estado', 'etiquetas', 'wonAt', 'archived', 'isArchived', 'archivedAt', 'mergedInto', 'communicationOptOut', 'stopSequences', 'manualAutomationPending',
  'followUp', 'agentReminder', 'lastSalesOutcome', 'queue', 'routing', 'lastInboundAt', 'lastOutboundAt', 'lastManualFollowupAt',
  'lastMessageAt', 'lastMessageSender', 'unreadCount', 'nextSequenceRunAt', 'webSales.stage', 'webSales.sample',
  'webSales.closing', 'salesBrainCurrent.routing.status', 'aiReply.interestLevel', 'sampleAgent.enabled',
];
const jobFields = ['leadId', 'jobType', 'status', 'dueAt', 'processedAt', 'createdAt', 'campaign.variationKey', 'campaign.stageAtScheduling', 'payload.contenido', 'error'];
const taskFields = ['leadId', 'leadPhone', 'active', 'status'];
const ownerOf = lead => lead.salesOwner || lead.assignedTo || '';
const phoneOf = phone => String(phone || '').replace(/\D/g, '');

function unavailableForHumanFollowup(lead) {
  // Manual conversations suppress campaigns from creation, while their owner can still schedule a call.
  const salesLead = lead.manualAutomationPending ? { ...lead, stopSequences: false } : lead;
  return lead.mergedInto || lead.communicationOptOut || lead.webSales?.closing?.paidAt || getTerminalLeadReason(salesLead);
}

function opportunityReason(lead) {
  if (lead.webSales?.closing?.paymentLinkSentAt) return 'Referencia de pago enviada';
  if (lead.webSales?.sample?.feedbackReceivedAt) return 'Comentó la muestra';
  if (lead.webSales?.sample?.openCount) return 'Abrió la muestra';
  if (lead.webSales?.sample?.sentAt) return 'Muestra enviada';
  if (lead.lastSalesOutcome?.outcome === 'no_response') return 'El vendedor registró «No respondió»';
  if (lead.lastSalesOutcome?.outcome === 'interested' || lead.aiReply?.interestLevel === 'hot') return 'Interés comercial registrado';
  return ['asked_payment_method', 'asked_price', 'ready_to_buy', 'sample_engagement', 'commercial_question'].includes(lead.queue?.reasonCode) ? lead.queue.reason || 'Señal de compra' : '';
}

export function summarizeFollowups({ leads, jobs, tasks, now = Date.now(), timezone = 'America/Monterrey' }) {
  const dateKey = new Intl.DateTimeFormat('en-CA', { timeZone: timezone, year: 'numeric', month: '2-digit', day: '2-digit' });
  const today = dateKey.format(now);
  const since = now - 14 * dayMs;
  const groups = { waiting: [], overdue: [], today: [], orphan: [], automatic: [], future: [] };
  const metrics = { scheduled: 0, sent: 0, canceled: 0, failed: 0 };
  const byId = new Map(leads.map(l => [l.id, l]));
  const pending = new Set();
  const sent = new Map();
  const taskLeads = new Set(), taskPhones = new Set();
  for (const task of tasks) {
    if (task.active === false || task.status === 'completada') continue;
    if (task.leadId) taskLeads.add(task.leadId);
    else if (phoneOf(task.leadPhone)) taskPhones.add(phoneOf(task.leadPhone));
  }

  for (const job of jobs) {
    if (!byId.has(job.leadId)) continue;
    if (job.status === 'pending') pending.add(job.leadId);
    if (job.jobType !== 'ai_followup') continue;
    const processed = timeMs(job.processedAt);
    if (timeMs(job.createdAt) >= since) metrics.scheduled++;
    if (processed >= since && ['sent', 'canceled', 'failed', 'error'].includes(job.status)) {
      if (job.status === 'sent') {
        metrics.sent++;
        if (processed > timeMs(sent.get(job.leadId)?.processedAt)) sent.set(job.leadId, job);
      } else if (job.status === 'canceled') metrics.canceled++;
      else metrics.failed++;
    }
    if (['pending', 'paused'].includes(job.status)) {
      const lead = byId.get(job.leadId);
      if (lead.mergedInto || getTerminalLeadReason(lead) || lead.communicationOptOut || lead.webSales?.closing?.paidAt) continue;
      const commitment = pendingPromiseAt(lead);
      const due = timeMs(job.dueAt);
      const reason = job.status === 'paused' ? 'Pausado' : commitment > now ? 'En espera de la cita' : 'Programado';
      groups.automatic.push({ ...rowFor(lead), key: job.id, at: due, reason, preview: String(job.payload?.contenido || '').slice(0, 520) });
    }
  }

  for (const lead of leads) {
    if (unavailableForHumanFollowup(lead)) continue;
    const row = rowFor(lead);
    const due = row.promiseAt;
    if (due) {
      const group = due <= now ? 'overdue' : dateKey.format(due) === today ? 'today' : 'future';
      groups[group].push({ ...row, at: due, reason: lead.followUp.reason || 'Seguimiento acordado' });
    }
    const reason = opportunityReason(lead);
    row.noResponse = lead.lastSalesOutcome?.outcome === 'no_response';
    const outbound = Math.max(timeMs(lead.lastOutboundAt), timeMs(lead.lastManualFollowupAt),
      lead.lastMessageSender === 'business' ? timeMs(lead.lastMessageAt) : 0);
    if (row.inbound > outbound || Number(lead.unreadCount) > 0) {
      const highIntent = ['asked_payment_method', 'ready_to_buy', 'sample_engagement'].includes(lead.queue?.reasonCode)
        || Boolean(lead.webSales?.sample?.feedbackReceivedAt || lead.webSales?.closing?.paymentLinkSentAt);
      groups.waiting.push({ ...row, urgent: highIntent, at: row.inbound, reason: reason || 'Mensaje entrante' });
    }
    if (reason && !due && !pending.has(lead.id) && !taskLeads.has(lead.id) && !taskPhones.has(phoneOf(lead.telefono || lead.phone))
      && !lead.nextSequenceRunAt && lead.agentReminder?.status !== 'pending' && !lead.sampleAgent?.enabled) {
      groups.orphan.push({ ...row, at: timeMs(lead.lastMessageAt), reason });
    }
  }
  for (const rows of Object.values(groups)) rows.sort((a, b) => a.at - b.at || a.id.localeCompare(b.id));

  groups.waiting.sort((a, b) => Number(b.urgent) - Number(a.urgent) || a.at - b.at);

  const variants = new Map();
  for (const [id, job] of sent) {
    const lead = byId.get(id), after = timeMs(job.processedAt);
    const key = job.campaign?.variationKey || 'Sin variante registrada';
    const stage = job.campaign?.stageAtScheduling || 'Sin etapa registrada';
    const segment = JSON.stringify([key, stage]);
    const stats = variants.get(segment) || { key, stage, leads: 0, replied: 0, advanced: 0, paid: 0, optedOut: 0 };
    stats.leads++;
    if (timeMs(lead.lastInboundAt) > after) stats.replied++;
    if ([lead.webSales?.sample?.firstOpenedAt, lead.webSales?.sample?.feedbackReceivedAt, lead.webSales?.closing?.paymentLinkOpenedAt].some(v => timeMs(v) > after)) stats.advanced++;
    if ([lead.webSales?.closing?.paidAt, lead.webSales?.closing?.depositPaidAt].some(v => timeMs(v) > after)) stats.paid++;
    if (lead.communicationOptOut) stats.optedOut++;
    variants.set(segment, stats);
  }
  return { asOf: now, timezone, groups, metrics, variants: [...variants.values()].sort((a, b) => b.leads - a.leads) };
}

function rowFor(lead) {
  return {
    id: lead.id, name: lead.nombre || lead.businessName || lead.name || lead.telefono || lead.id,
    owner: ownerOf(lead), ownerName: lead.salesOwnerName || lead.assignedToName || ownerOf(lead) || 'Sin asignar',
    promiseAt: pendingPromiseAt(lead), inbound: timeMs(lead.lastInboundAt),
  };
}

async function readRows(query, fields) {
  const snap = await query.select(...fields).get();
  return snap.docs.map(doc => ({ ...doc.data(), id: doc.id }));
}

export async function loadFollowupBoard(db, uid, team) {
  const now = Date.now(), since = new Date(now - 14 * dayMs);
  const collection = db.collection('leads'), queue = db.collection('sequenceQueue');
  const leadQueries = team ? [collection] : ['salesOwner', 'assignedTo'].map(field => collection.where(field, '==', uid));
  const leadSets = await Promise.all(leadQueries.map(q => readRows(q, leadFields)));
  const leads = [...new Map(leadSets.flat().filter(l => team || ownerOf(l) === uid).map(l => [l.id, l])).values()];
  if (!leads.length) return summarizeFollowups({ leads, jobs: [], tasks: [], now });
  const jobQueries = team ? [queue.where('status', 'in', ['pending', 'paused']), queue.where('createdAt', '>=', since), queue.where('processedAt', '>=', since)] : [];
  if (!team) {
    for (let i = 0; i < leads.length; i += 30) {
      jobQueries.push(queue.where('leadId', 'in', leads.slice(i, i + 30).map(lead => lead.id)));
    }
  }
  const [jobSets, tasks] = await Promise.all([
    Promise.all(jobQueries.map(q => readRows(q, jobFields))),
    readRows(db.collection('tasks').where('status', 'in', ['pendiente', 'en_progreso']), taskFields),
  ]);
  const jobs = [...new Map(jobSets.flat().map(job => [job.id, job])).values()];
  return summarizeFollowups({ leads, jobs, tasks, now });
}


export async function saveBoardCommitment({ db, leadId, actor, action, date, note, expectedAt, serverTimestamp }) {
  const ref = db.collection('leads').doc(leadId);
  await db.runTransaction(async tx => {
    const snap = await tx.get(ref);
    if (!snap.exists) throw Object.assign(new Error('Lead no encontrado.'), { statusCode: 404 });
    const lead = snap.data(), owner = lead.salesOwner || lead.assignedTo;
    if (owner !== actor.uid && actor.role === 'salesAgent') {
      throw Object.assign(new Error('El lead pertenece a otra cartera.'), { statusCode: 403 });
    }
    if (unavailableForHumanFollowup(lead) || pendingPromiseAt(lead) !== expectedAt) {
      throw Object.assign(new Error('El lead cambió. Actualiza la bandeja.'), { statusCode: 409 });
    }
    const scheduled = action === 'schedule';
    const patch = {
      followUp: { status: scheduled ? 'pending' : 'completed', nextAt: scheduled ? date : null, reason: note },
      ...(scheduled || lead.queue?.status === 'followup' ? {
        'queue.status': scheduled ? 'followup' : 'automation',
        'queue.reasonCode': scheduled ? 'agent_followup' : 'followup_completed',
        'queue.reason': scheduled ? 'Seguimiento programado por el vendedor' : 'Compromiso atendido',
      } : {}),
      ...(scheduled || lead.routing?.status === 'followup' ? { 'routing.status': scheduled ? 'followup' : 'automation' } : {}),
      'queue.updatedAt': serverTimestamp(),
    };
    if (!owner) Object.assign(patch, { assignedTo: actor.uid, salesOwner: actor.uid, assignedToName: actor.displayName || actor.email });
    tx.update(ref, patch);
    tx.set(ref.collection('salesActivity').doc(), {
      type: scheduled ? 'followup_created' : 'followup_completed', agentId: actor.uid,
      createdAt: serverTimestamp(),
      metadata: { nextAt: scheduled ? date : null, previousAt: expectedAt ? new Date(expectedAt) : null, reason: note },
    });
  });
}
