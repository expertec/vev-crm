// Read-only inventory. Run on the server with its Firebase credentials:
// node scripts/auditBlankLeads.js
import { db, admin } from '../firebaseAdmin.js';

const previews = ['lastMessage', 'lastMessageText', 'lastMessagePreview', 'ultimoMensaje', 'lastMessageContent'];
const totals = { scanned: 0, withoutMessages: 0, pendingDecryption: 0, missingPreview: 0 };
const cases = [];
let cursor;
try {
  while (true) {
    let query = db.collection('leads').orderBy(admin.firestore.FieldPath.documentId()).limit(250)
      .select('nombre', 'telefono', 'mergedInto', 'lastMessageAt', 'fecha_creacion', 'etiquetas', ...previews);
    if (cursor) query = query.startAfter(cursor);
    const page = await query.get();
    if (page.empty) break;
    for (const doc of page.docs) {
      totals.scanned++;
      const lead = doc.data();
      if (lead.mergedInto) continue;
      const hasPreview = previews.some(key => typeof lead[key] === 'string' && lead[key].trim());
      const tagged = (lead.etiquetas || []).includes('MensajeNoDesencriptado');
      if (hasPreview && !tagged && lead.lastMessage !== 'Mensaje pendiente de descifrar') continue;
      const messages = doc.ref.collection('messages');
      const first = await messages.limit(1).get();
      const pending = first.empty ? null : await messages.where('recoveryPlaceholder', '==', true).limit(1).get();
      const category = first.empty ? 'withoutMessages' : !pending.empty ? 'pendingDecryption' : !hasPreview ? 'missingPreview' : null;
      if (!category) continue;
      totals[category]++;
      cases.push({ id: doc.id, nombre: lead.nombre || '', telefono: lead.telefono || '', category,
        createdAt: lead.fecha_creacion?.toDate?.().toISOString() || lead.fecha_creacion || null });
    }
    cursor = page.docs.at(-1);
  }
  console.log(JSON.stringify({ totals, cases }, null, 2));
} finally {
  await admin.app().delete();
}
