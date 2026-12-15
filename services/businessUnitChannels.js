import { createHash, randomUUID } from 'node:crypto';
import { currentMessageOrigin } from './hybridConversation.js';
import { routeBusinessUnit, unitSessionId, clean, opportunityId } from './businessUnits.js';

export const unitMessageId = (unitId, id) => `wa_${unitId ? `unit_${unitId}_` : ''}${String(id).replace(/[^\w.-]/g, '_')}`;
export function extractUnitMessage(raw) {
  let body = raw || {};
  for (let i = 0; i < 5; i++) {
    const inner = body.ephemeralMessage?.message || body.viewOnceMessage?.message || body.viewOnceMessageV2?.message || body.documentWithCaptionMessage?.message;
    if (!inner) break;
    body = inner;
  }
  if (body.conversation || body.extendedTextMessage?.text) return { content: body.conversation || body.extendedTextMessage.text, mediaType: 'text' };
  for (const [key, type] of [['imageMessage', 'image'], ['audioMessage', 'audio'], ['videoMessage', 'video'], ['documentMessage', 'document']]) {
    if (body[key]) return { content: body[key].caption || (type === 'document' ? '' : body[key].fileName) || '', mediaType: type, mimetype: body[key].mimetype || '',
      ...(type === 'document' ? { fileName: body[key].fileName || 'Documento', mimeType: body[key].mimetype || 'application/octet-stream' } : {}) };
  }
  return null;
}

export function createBusinessUnitChannels({ db, store, agent, sharedSend, sessionSend, sharedMediaSend, sessionMediaSend, persistShared, downloadMedia, now = Date.now }) {
  const dispatches = db.collection('BusinessUnitDispatch');
  const dispatchRef = (unitId, messageId) => dispatches.doc(opportunityId(messageId, unitId));
  async function dispatch(ref) {
    const event = (await ref.get()).data();
    if (!event || event.state !== 'pending') return;
    const unit = await store.get(event.unitId);
    if (!unit) throw Error('La unidad del mensaje ya no existe.');
    await agent.receive({ leadRef: db.collection('leads').doc(event.leadId), unit, message: event.message, messageId: event.messageId, channelId: event.channelId, channelTarget: event.channelTarget || '' });
    await ref.update({ state: 'done', processedAt: new Date(now()) });
  }
  async function recover() {
    const snap = await dispatches.where('state', '==', 'pending').limit(25).get();
    for (const doc of snap.docs) await dispatch(doc.ref);
  }
  async function persistIncoming({ leadRef, unitId, channelId, channelTarget = '', message, messageId, baseLead = {}, fromMe = false, automated = false }) {
    const ref = leadRef.collection('messages').doc(messageId);
    return db.runTransaction(async tx => {
      const lead = (await tx.get(leadRef)).data(), previous = (await tx.get(ref)).data();
      if (previous) return false;
      const at = new Date(now());
      tx.set(ref, { ...message, sender: fromMe ? 'business' : 'lead', origin: fromMe ? automated ? 'automation' : 'advisor' : 'customer', businessUnitId: unitId || '', channelId,
        ...(unitId ? { opportunityId: opportunityId(leadRef.id, unitId) } : {}), timestamp: at });
      tx.set(leadRef, { ...(!lead ? { ...baseLead, fecha_creacion: at, estado: 'nuevo', source: 'WhatsApp', unreadCount: 0 } : {}),
        ...(!lead?.nombre && baseLead.nombre ? { nombre: baseLead.nombre } : {}),
        lastMessage: clean(message.content || `[${message.mediaType}]`, 160), lastMessageAt: at,
        ...(fromMe ? { lastOutboundAt: at, ...(!automated ? { businessUnitRevision: Number(lead?.businessUnitRevision || 0) + 1 } : {}) } : { lastInboundAt: at, unreadCount: Number(lead?.unreadCount || 0) + 1 }),
      }, { merge: true });
      if (!fromMe && unitId && unitId !== 'web') tx.set(dispatchRef(unitId, messageId), { leadId: leadRef.id, unitId, channelId, channelTarget, message, messageId, state: 'pending', createdAt: at });
      return true;
    });
  }

  async function send({ leadId, unit, opportunity, text, manual = false }) {
    if (opportunity.channelId !== 'dedicated') return sharedSend(leadId, text);
    const target = opportunity.channelTarget;
    if (!target || !/@(?:s\.whatsapp\.net|lid)$/.test(target)) throw Error('Falta un destinatario válido para este WhatsApp.');
    const result = await sessionSend(unitSessionId(unit.id), target, text);
    const leadRef = db.collection('leads').doc(leadId);
    const id = unitMessageId(unit.id, result?.key?.id || randomUUID());
    await leadRef.collection('messages').doc(id).set({ sender: 'business', origin: manual ? 'advisor' : currentMessageOrigin(), content: text, mediaType: 'text',
      businessUnitId: unit.id, opportunityId: opportunityId(leadId, unit.id), channelId: 'dedicated', waMessageId: result?.key?.id || '', timestamp: new Date(now()) });
    await leadRef.update({ lastMessage: clean(text, 160), lastMessageAt: new Date(now()), lastOutboundAt: new Date(now()) });
    return result;
  }

  async function sendMedia({ leadId, unit, opportunity, media, manual = true }) {
    if (opportunity.channelId !== 'dedicated') return sharedMediaSend(leadId, media);
    const target = opportunity.channelTarget;
    if (!target || !/@(?:s\.whatsapp\.net|lid)$/.test(target)) throw Error('Falta un destinatario válido para este WhatsApp.');
    const kind = media.mediaType === 'pdf' ? 'document' : media.mediaType;
    const content = { [kind]: { url: media.mediaUrl }, ...(media.caption && kind !== 'audio' ? { caption: media.caption } : {}),
      ...(kind === 'audio' ? { ptt: media.ptt !== false, mimetype: media.mimeType || 'audio/ogg; codecs=opus' } : {}),
      ...(kind === 'document' ? { fileName: media.fileName || 'Documento', mimetype: media.mimeType || 'application/pdf' } : {}) };
    const result = await sessionMediaSend(unitSessionId(unit.id), target, content);
    const leadRef = db.collection('leads').doc(leadId);
    await leadRef.collection('messages').doc(unitMessageId(unit.id, result?.key?.id || randomUUID())).set({ sender: 'business', origin: manual ? 'advisor' : 'automation', content: media.caption || '', mediaType: kind,
      mediaUrl: media.mediaUrl, businessUnitId: unit.id, opportunityId: opportunityId(leadId, unit.id), channelId: 'dedicated', waMessageId: result?.key?.id || '', timestamp: new Date(now()) });
    await leadRef.update({ lastMessage: clean(media.caption || `[${kind}]`, 160), lastMessageAt: new Date(now()), lastOutboundAt: new Date(now()) });
    return result;
  }

  async function shared({ leadRef, existing, message, waMessageId, baseLead, campaignIds = [] }) {
    const units = await store.list();
    const route = routeBusinessUnit({ units, lead: existing || {}, text: message.content || '', campaignIds, existing: Boolean(existing) });
    const unit = units.find(u => u.id === route.unitId);
    if (unit?.id === 'web' && unit.active) {
      if (existing && (existing.sharedBusinessUnitId !== 'web' || !existing.businessUnitIds?.includes('web'))) await agent.attach({ leadRef, unit, activate: true, channelId: 'shared' });
      return false;
    }
    const messageId = unitMessageId('', waMessageId || randomUUID());
    const isNew = await persistIncoming({ leadRef, unitId: unit?.id, channelId: 'shared', message: { ...message, waMessageId: waMessageId || '' }, messageId, baseLead });
    if (!isNew) {
      const previous = (await leadRef.collection('messages').doc(messageId).get()).data();
      if (previous?.businessUnitId && previous.businessUnitId !== 'web') await dispatch(dispatchRef(previous.businessUnitId, messageId));
      return true;
    }
    if (route.choices?.length) {
      const choices = route.choices.map(id => units.find(u => u.id === id)).filter(Boolean);
      await leadRef.update({ sharedBusinessUnitId: 'routing', businessUnitChoice: choices.map(u => u.id), businessUnitRevision: Number(existing?.businessUnitRevision || 0) + 1 });
      if (!existing?.humanControl && !existing?.salesBrainHumanControl && !existing?.communicationOptOut) {
        await persistShared({ leadId: leadRef.id, unitId: '', text: `Hola, gracias por escribir a Negocios Web MX. ¿Sobre qué servicio buscas información?\n${choices.map((u, index) => `${index + 1}. ${u.name}`).join('\n')}` });
      }
      return true;
    }
    if (unit?.id !== 'web' && unit) await dispatch(dispatchRef(unit.id, messageId));
    return true;
  }

  async function dedicated(sessionId, { messages = [], type }) {
    if (!sessionId.startsWith('crm-unit-')) return false;
    const unit = await store.get(sessionId.slice('crm-unit-'.length));
    if (!unit || unit.id === 'web') return false;
    if (type && !['notify', 'append'].includes(type)) return true;
    for (const raw of messages) {
      const key = raw.key || {}, remote = String(key.remoteJid || '');
      if (!remote.endsWith('@s.whatsapp.net') && !remote.endsWith('@lid')) continue;
      const seconds = Number(raw.messageTimestamp?.toNumber?.() ?? raw.messageTimestamp);
      if (type === 'append' && (!Number.isFinite(seconds) || now() - seconds * 1000 > 5 * 60000)) continue;
      const parsed = extractUnitMessage(raw.message);
      if (!parsed || !key.id) continue;
      const rawPn = [key.remoteJidAlt, key.remoteJid, key.senderPn, key.participantAlt].find(jid => String(jid || '').endsWith('@s.whatsapp.net'));
      const pn = rawPn ? String(rawPn).replace(/:\d+@/, '@') : '';
      const phone = pn ? pn.split('@')[0].split(':')[0].replace(/\D/g, '') : '';
      let leadRef;
      if (phone) {
        const found = await db.collection('leads').where('telefono', '==', phone).limit(2).get();
        if (found.docs.length > 1) throw Error('Hay contactos duplicados para este teléfono; consolídalos antes de responder.');
        leadRef = found.docs[0]?.ref || db.collection('leads').doc(`${phone}@s.whatsapp.net`);
      } else leadRef = db.collection('leads').doc(`unit-lid-${createHash('sha256').update(`${unit.id}:${remote}`).digest('hex').slice(0, 40)}`);
      const messageId = unitMessageId(unit.id, key.id);
      if ((await leadRef.collection('messages').doc(messageId).get()).exists) {
        if (!key.fromMe) await dispatch(dispatchRef(unit.id, messageId));
        continue;
      }
      let mediaUrl = '';
      if (parsed.mediaType !== 'text' && downloadMedia) mediaUrl = await downloadMedia(raw, unit.id, parsed);
      const message = { content: clean(parsed.content, 12000), mediaType: parsed.mediaType, mediaUrl, waMessageId: key.id };
      const fresh = await persistIncoming({ leadRef, unitId: unit.id, channelId: 'dedicated', channelTarget: pn || remote, message, messageId, fromMe: key.fromMe === true, automated: agent.isSending(leadRef.id, unit.id),
        baseLead: { telefono: phone, nombre: raw.pushName || '', ...(phone ? { jid: pn, resolvedJid: pn } : {}), needsJidResolution: !phone } });
      if (!fresh) continue;
      if (key.fromMe) {
        if ((await agent.getRef(leadRef.id, unit.id).get()).exists && !agent.isSending(leadRef.id, unit.id)) await agent.change({ leadRef, unit, action: 'handoff', userId: 'whatsapp' });
      } else await dispatch(dispatchRef(unit.id, messageId));
    }
    return true;
  }
  return { shared, dedicated, send, sendMedia, recover, isSending: agent.isSending };
}
