import { parsePhoneNumberFromString } from 'libphonenumber-js';
import { opportunityId } from './businessUnits.js';

const fail = (message, status = 400) => Object.assign(Error(message), { status });

export function normalizeConversationPhone(raw) {
  const input = String(raw || '').trim();
  if (!input || input.length > 50 || !/^[+\d\s().-]+$/.test(input)) throw fail('Escribe un teléfono válido con su código de país.');
  let digits = input.replace(/\D/g, '');
  if (input.startsWith('00')) digits = digits.slice(2);
  if (/^521\d{10}$/.test(digits)) digits = `52${digits.slice(3)}`;
  const value = digits.length === 10 && !input.startsWith('+') && !input.startsWith('00') ? digits : `+${digits}`;
  const phone = parsePhoneNumberFromString(value, 'MX');
  if (!phone?.isValid()) throw fail('Revisa el teléfono. Para México escribe 10 dígitos; para otro país incluye el código internacional.');
  const canonical = phone.number.slice(1);
  const whatsapp = phone.country === 'MX' ? `521${phone.nationalNumber}` : canonical;
  return { canonical, whatsapp, jid: `${whatsapp}@s.whatsapp.net` };
}

export function createManualConversationService({ db, resolveLead, readUnit, canAccess, now = () => new Date() }) {
  return async ({ user, name, phone, unitId = 'web' }) => {
    const role = String(user?.role || '').toLowerCase().replace(/_/g, '');
    if (!user?.uid || user.active === false || !['admin', 'superadmin', 'salesagent'].includes(role)) throw fail('No tienes acceso para crear conversaciones.', user ? 403 : 401);
    const nombre = String(name || '').trim().replace(/\s+/g, ' ');
    if (!nombre || nombre.length > 120) throw fail('Escribe el nombre del contacto (máximo 120 caracteres).');
    const target = normalizeConversationPhone(phone);
    const identity = await resolveLead({ phone: target.canonical });
    const leadRef = identity?.leadRef || db.collection('leads').doc(target.jid);
    const unit = await readUnit(String(unitId || 'web'));
    if (!unit || !unit.active) throw fail('Selecciona una unidad de negocio activa.');
    return db.runTransaction(async tx => {
      const snapshot = await tx.get(leadRef);
      if (snapshot.exists) {
        const existing = snapshot.data();
        if (!canAccess(user, existing)) throw fail('Este número ya está registrado y no tienes acceso al contacto. Solicita acceso a un administrador.', 403);
        if (existing.mergedInto) throw fail('El contacto cambió mientras se abría. Intenta de nuevo.', 409);
        // Opening an existing contact must not replace its identity, owner or history.
        return { leadId: snapshot.id, created: false };
      }
      const at = now(), channelId = unit.id !== 'web' && unit.channel === 'dedicated' ? 'dedicated' : 'shared';
      tx.set(leadRef, {
        nombre, telefono: target.whatsapp, jid: target.jid, resolvedJid: target.jid,
        needsJidResolution: true, estado: 'nuevo', source: 'manual', etiquetas: ['CreadoManual'],
        fecha_creacion: at, lastMessageAt: at, unreadCount: 0,
        createdBy: user.uid, assignedTo: user.uid, salesOwner: user.uid,
        activeBusinessUnitId: unit.id, activeBusinessUnitChannelId: channelId,
        businessUnitIds: [unit.id], ...(channelId === 'shared' ? { sharedBusinessUnitId: unit.id } : {}),
        // Creating a chat does not send a welcome or activate sales automations.
        hasActiveSequences: false, stopSequences: true, manualAutomationPending: true, salesBrainMode: 'off',
        sampleAgent: { enabled: false, status: 'paused', updatedAt: at },
      });
      if (unit.id !== 'web') tx.set(db.collection('BusinessUnitOpportunities').doc(opportunityId(leadRef.id, unit.id)), {
        leadId: leadRef.id, unitId: unit.id, leadName: nombre, assignedTo: user.uid,
        stage: 'new', agentState: 'human', revision: 0, history: [], facts: {},
        createdAt: at, updatedAt: at, updatedBy: user.uid, followupCount: 0,
        channelId, channelTarget: target.jid,
      });
      return { leadId: leadRef.id, created: true };
    });
  };
}

export function registerManualConversationRoute(app, { readUser, ...dependencies }) {
  const create = createManualConversationService(dependencies);
  app.post('/api/crm/conversations', async (req, res) => {
    try {
      const user = await readUser(req);
      const result = await create({ user, name: req.body?.name, phone: req.body?.phone, unitId: req.body?.unitId });
      res.status(result.created ? 201 : 200).json(result);
    } catch (error) { res.status(error.status || 500).json({ error: error.status ? error.message : 'No se pudo abrir la conversación. Intenta de nuevo.' }); }
  });
}
