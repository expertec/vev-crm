import { createHash } from 'node:crypto';

export function createWhatsAppCallStore(db) {
  const calls = db.collection('whatsappCallHistory');
  const record = id => calls.doc(createHash('sha256').update(String(id)).digest('hex'));
  const normalize = jid => String(jid || '').replace(/:\d+(?=@)/, '');
  return {
    saveCall: entry => record(entry.id).set(entry, { merge: true }),
    readCall: async id => (await record(id).get()).data() || null,
    listCalls: async () => {
      const snapshot = await calls.orderBy('startedAt', 'desc').limit(100).get();
      return Promise.all(snapshot.docs.map(async doc => {
        const record = doc.data();
        if (record.status !== 'ringing' || record.startedAt > Date.now() - 120000) return record;
        // Reconcile ringing records left behind by a process restart. Re-read in
        // the transaction so this cannot overwrite a concurrent answer.
        return db.runTransaction(async tx => {
          const current = (await tx.get(doc.ref)).data();
          if (current?.status !== 'ringing') return current || record;
          const ended = { ...current, status: 'missed', reason: 'reception_interrupted', endedAt: current.startedAt + 120000, updatedAt: Date.now() };
          tx.set(doc.ref, ended, { merge: true });
          return ended;
        });
      }));
    },
    findCaller: async raw => {
      const jid = normalize(raw);
      if (!jid || !/@(?:s\.whatsapp\.net|lid)$/.test(jid)) return null;
      for (const field of ['jid', 'resolvedJid', 'lidJid']) {
        const snap = await db.collection('leads').where(field, '==', jid).limit(1).get();
        if (snap.docs.length) return { id: snap.docs[0].id, lead: snap.docs[0].data() };
      }
      if (jid.endsWith('@s.whatsapp.net')) {
        const phone = jid.split('@')[0];
        const numbers = [...new Set([phone, ...(phone.startsWith('521') ? [`52${phone.slice(3)}`, phone.slice(3)] : phone.startsWith('52') ? [`521${phone.slice(2)}`, phone.slice(2)] : [])])];
        for (const number of numbers) {
          const snap = await db.collection('leads').where('telefono', '==', number).limit(1).get();
          if (snap.docs.length) return { id: snap.docs[0].id, lead: snap.docs[0].data() };
        }
      }
      return null;
    },
  };
}
