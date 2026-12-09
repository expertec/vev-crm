import { canGenerateAiSample } from '../services/aiSampleAccess.js';
import { canManageUnits, validUnitId, unitSessionId, UNIT_STAGES, millis, webOpportunityStage } from '../services/businessUnits.js';

export function registerBusinessUnitRoutes(app, { db, store, agent, readUser, sessions }) {
  const wrap = (adminOnly, fn) => async (req, res) => {
    try {
      const user = await readUser(req);
      if (!user || user.active === false) return res.status(401).json({ error: 'Inicia sesión para continuar.' });
      const role = String(user.role || '').toLowerCase().replace(/_/g, '');
      if (!['admin', 'superadmin', 'salesagent'].includes(role) || adminOnly && !canManageUnits(user)) return res.status(403).json({ error: 'No tienes acceso a esta operación.' });
      res.json(await fn(req, user));
    } catch (error) { res.status(error.status || 400).json({ error: error.message || 'No se pudo completar la operación.' }); }
  };
  const unitFor = async req => {
    const id = validUnitId(req.params.unitId || req.body?.unitId);
    const unit = await store.get(id, { fresh: true });
    if (!unit) throw Object.assign(Error('Unidad no encontrada.'), { status: 404 });
    return unit;
  };
  const contactFor = async (req, user) => {
    const id = String(req.params.leadId || '');
    if (!id || id.includes('/') || id.length > 200) throw Error('Contacto inválido.');
    const ref = db.collection('leads').doc(id), snap = await ref.get();
    if (!snap.exists) throw Object.assign(Error('Contacto no encontrado.'), { status: 404 });
    if (!canGenerateAiSample(user, snap.data())) throw Object.assign(Error('No tienes acceso a este contacto.'), { status: 403 });
    return { ref, lead: snap.data() };
  };
  const serialize = opp => ({ ...opp, updatedAt: millis(opp.updatedAt), createdAt: millis(opp.createdAt), nextAt: millis(opp.nextAt), lastInboundAt: millis(opp.lastInboundAt), lastOutboundAt: millis(opp.lastOutboundAt) });
  const project = (opp, lead) => opp.unitId === 'web' ? { ...opp, stage: webOpportunityStage(lead), agentState: ['won', 'lost'].includes(webOpportunityStage(lead)) ? 'stopped' : lead.sampleAgent?.enabled || lead.closing?.state === 'active' ? 'active' : 'human', nextAt: lead.agentReminder?.status === 'pending' ? lead.agentReminder.sendAt : null } : opp;

  app.get('/api/crm/business-units', wrap(false, async (_req, user) => ({ units: (await store.list({ fresh: true })).map(unit => canManageUnits(user) ? unit : { id: unit.id, name: unit.name, description: unit.description, active: unit.active, channel: unit.channel, engine: unit.engine }), stages: UNIT_STAGES })));
  app.post('/api/crm/business-units/:unitId', wrap(true, async (req, user) => ({ unit: await store.save(validUnitId(req.params.unitId), req.body || {}, user) })));

  app.get('/api/crm/business-units/:unitId/opportunities', wrap(false, async (req, user) => {
    const unit = await unitFor(req);
    // Single equality query: no composite Firestore index needed for the initial rollout.
    const snap = await db.collection('BusinessUnitOpportunities').where('unitId', '==', unit.id).limit(201).get();
    const rows = [];
    for (const doc of snap.docs.slice(0, 200)) {
      const opp = doc.data(), lead = (await db.collection('leads').doc(opp.leadId).get()).data();
      if (lead && canGenerateAiSample(user, lead)) rows.push(serialize(project({ ...opp, id: doc.id, leadName: lead.nombre || lead.telefono || opp.leadName }, lead)));
    }
    return { opportunities: rows.sort((a, b) => b.updatedAt - a.updatedAt), hasMore: snap.docs.length > 200 };
  }));
  app.get('/api/crm/business-units/contacts/:leadId', wrap(false, async (req, user) => {
    const { ref, lead } = await contactFor(req, user);
    const snap = await db.collection('BusinessUnitOpportunities').where('leadId', '==', ref.id).limit(100).get();
    return { activeUnitId: lead.activeBusinessUnitId || 'web', activeChannelId: lead.activeBusinessUnitChannelId || 'shared', opportunities: snap.docs.map(doc => serialize(project({ ...doc.data(), id: doc.id }, lead))) };
  }));
  app.post('/api/crm/business-units/contacts/:leadId/assign', wrap(false, async (req, user) => {
    const { ref, lead } = await contactFor(req, user), unit = await unitFor(req);
    const existing = (await agent.getRef(ref.id, unit.id).get()).data();
    const channelId = unit.id === 'web' ? 'shared' : req.body.channelId === 'shared' ? 'shared' : req.body.channelId === 'dedicated' ? 'dedicated' : existing?.channelId || unit.channel;
    const phone = String(lead.telefono || '').replace(/\D/g, '');
    const channelTarget = channelId === 'dedicated' ? existing?.channelTarget || (/^\d{10,15}$/.test(phone) ? `${phone}@s.whatsapp.net` : '') : '';
    if (channelId === 'dedicated' && !channelTarget) throw Error('Este contacto necesita un teléfono confirmado o escribir primero al WhatsApp de la unidad.');
    await agent.attach({ leadRef: ref, unit, activate: true, channelId, channelTarget, userId: user.uid });
    return { success: true, unitId: unit.id };
  }));
  app.post('/api/crm/business-units/contacts/:leadId/state', wrap(false, async (req, user) => {
    const { ref } = await contactFor(req, user), unit = await unitFor(req);
    if (unit.id === 'web') throw Error('Administra las etapas y agentes web desde sus controles habituales.');
    const action = String(req.body.action || '');
    if (!['pause', 'resume', 'handoff', 'stage'].includes(action)) throw Error('Acción inválida.');
    await agent.change({ leadRef: ref, unit, action, stage: req.body.stage, amount: req.body.amount, userId: user.uid });
    return { success: true };
  }));
  app.post('/api/crm/business-units/contacts/:leadId/send', wrap(false, async (req, user) => {
    const { ref, lead } = await contactFor(req, user), unit = await unitFor(req);
    if (lead.archived || lead.archivedAt || lead.isArchived) throw Error('Restaura el contacto antes de enviar mensajes.');
    if (unit.engine === 'legacy-web') throw Error('Usa el chat habitual para enviar mensajes de páginas web.');
    await agent.manualSend({ leadRef: ref, unit, message: req.body.message, userId: user.uid });
    return { success: true };
  }));

  app.get('/api/crm/business-units/:unitId/whatsapp', wrap(true, async req => {
    const unit = await unitFor(req);
    return { session: unit.id === 'web' ? { status: 'shared', connected: false } : sessions.state(unitSessionId(unit.id)) };
  }));
  app.post('/api/crm/business-units/:unitId/whatsapp', wrap(true, async req => {
    const unit = await unitFor(req);
    if (unit.id === 'web') throw Error('La conexión principal se administra desde WhatsApp.');
    if (req.body.action === 'connect') await sessions.connect(unitSessionId(unit.id));
    else if (req.body.action === 'disconnect') await sessions.disconnect(unitSessionId(unit.id));
    else throw Error('Acción de conexión inválida.');
    return { session: sessions.state(unitSessionId(unit.id)) };
  }));
}
