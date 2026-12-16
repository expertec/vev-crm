const adminRole = user => ['admin', 'superadmin'].includes(String(user?.role || '').toLowerCase().replace(/_/g, ''));

// Signaling and missed-call storage keep running even with no browser open.
export function createIncomingCallRegistry({ findCaller = async () => null, readLead, canAccess,
  saveCall = async () => {}, readCall = async () => null, onError = console.error }) {
  const entries = new Map(), watchers = new Map(), queues = new Map();
  const send = (ws, data) => { if (ws.readyState === 1) ws.send(JSON.stringify(data)); };
  const visible = (user, entry) => entry.lead ? canAccess(user, entry.lead) : adminRole(user);
  const publicCall = entry => Object.fromEntries(Object.entries(entry).filter(([key]) => !['call', 'lead', 'claimed'].includes(key)));
  const enqueue = (id, task) => {
    const next = (queues.get(id) || Promise.resolve()).then(task);
    queues.set(id, next);
    next.catch(onError).finally(() => { if (queues.get(id) === next) queues.delete(id); });
    return next;
  };
  async function entryFor(id, info = {}) {
    if (entries.has(id)) return entries.get(id);
    const saved = await readCall(id);
    const jid = info.callerPn || info.caller || info.from || saved?.jid || '';
    const match = saved?.leadId ? { id: saved.leadId, lead: await readLead(saved.leadId) } : await findCaller(jid);
    const entry = { ...saved, id, direction: 'incoming', jid, leadId: match?.id || null,
      name: match?.lead?.nombre || info.name || saved?.name || jid.split('@')[0],
      startedAt: saved?.startedAt || (Number(info.timestamp) > 0 ? Number(info.timestamp) * 1000 : Date.now()),
      isVideo: Boolean(info.isVideo), isGroup: Boolean(info.isGroup), status: saved?.status || 'ringing',
      lead: match?.lead || null };
    entries.set(id, entry);
    // Keep ringing calls plus a bounded cache; durable records live in the DB.
    if (entries.size > 500) for (const [key, value] of entries) {
      if (value.status !== 'ringing' && !value.claimed) { entries.delete(key); break; }
    }
    return entry;
  }
  async function publish(entry) {
    entry.updatedAt = Date.now();
    // A storage outage must not interrupt an already answered audio call.
    try { await saveCall(publicCall(entry)); }
    catch (error) { onError(error); }
    for (const [ws, user] of watchers) if (visible(user, entry)) send(ws, { type: 'call_event', call: publicCall(entry) });
  }
  function attach(manager) {
    manager.on?.('incoming', call => {
      void enqueue(call.id, async () => {
        const entry = await entryFor(call.id, call);
        if (entry.status !== 'ringing') return;
        entry.call = call;
        await publish(entry);
      });
    });
    manager.on?.('missed', (id, reason, info) => {
      void enqueue(id, async () => {
        const entry = await entryFor(id, info);
        if (entry.status !== 'ringing' || entry.claimed) return;
        entry.status = 'missed'; entry.reason = String(reason || 'unknown'); entry.endedAt = Date.now();
        entry.call = null;
        await publish(entry);
      });
    });
    manager.on?.('endedElsewhere', (id, outcome, info) => {
      void enqueue(id, async () => {
        const entry = await entryFor(id, info);
        if (entry.claimed) return;
        entry.status = outcome === 'accepted' ? 'answered_elsewhere' : 'declined_elsewhere';
        entry.endedAt = Date.now(); entry.call = null;
        await publish(entry);
      });
    });
    manager.on?.('error', onError);
  }
  async function watch(ws, user) {
    watchers.set(ws, user);
    for (const entry of entries.values()) if (entry.status === 'ringing' && !entry.claimed && visible(user, entry)) {
      send(ws, { type: 'call_event', call: publicCall(entry) });
    }
  }
  async function claim(id, user, action) {
    await queues.get(id);
    const entry = entries.get(id);
    if (!entry?.call || entry.status !== 'ringing' || entry.claimed) throw Error('La llamada ya no está disponible.');
    const lead = entry.leadId ? await readLead(entry.leadId) : null;
    if (!(lead ? canAccess(user, lead) : adminRole(user))) throw Error('No tienes acceso a esta llamada.');
    // Recheck after the permission lookup; two agents may answer simultaneously.
    if (entry.claimed || entry.status !== 'ringing') throw Error('Otro asesor ya atendió esta llamada.');
    if (action === 'accept' && (entry.isGroup || entry.isVideo)) throw Error('Contesta esta llamada desde WhatsApp; el CRM admite llamadas de voz individuales.');
    entry.claimed = true;
    try {
      if (action === 'reject') {
        await entry.call.reject(); entry.status = 'declined'; entry.endedAt = Date.now();
        await publish(entry); return null;
      }
      const call = await entry.call.accept();
      entry.status = 'answered'; entry.answeredAt = Date.now(); entry.answeredBy = user.uid;
      await publish(entry);
      call.on('stateChange', () => {
        if (call.state.status === 'ended') void enqueue(id, async () => {
          entry.status = 'ended'; entry.endedAt = Date.now(); await publish(entry);
        });
      });
      return call;
    } catch (error) { entry.claimed = false; throw error; }
  }
  async function sweep() {
    await Promise.all([...entries.values()].filter(entry => entry.status === 'ringing' && !entry.claimed && entry.startedAt < Date.now() - 120000)
      .map(entry => enqueue(entry.id, async () => {
        if (entry.status !== 'ringing' || entry.claimed) return;
        entry.status = 'missed'; entry.reason = 'reception_interrupted'; entry.endedAt = Date.now(); entry.call = null;
        await publish(entry);
      })));
  }
  let availability;
  return { attach, watch, unwatch: ws => watchers.delete(ws), claim, sweep,
    availability: (available, reason) => {
      const next = JSON.stringify({ type: 'availability', available, reason: reason || null });
      if (next === availability) return;
      availability = next;
      for (const ws of watchers.keys()) if (ws.readyState === 1) ws.send(next);
    },
    visibleRecord: async (user, record) => {
      if (adminRole(user)) return true;
      const lead = record.leadId ? await readLead(record.leadId) : null;
      return record.leadId ? Boolean(lead && canAccess(user, lead)) : adminRole(user);
    },
  };
}
