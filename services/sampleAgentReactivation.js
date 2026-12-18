import { sharedUnitId } from './businessUnits.js';
import { isChatDocument, enrichChatDocument } from './chatDocumentContext.js';
import { historyContactIntent, humanPreferencePatch } from './contactPreference.js';
import { createHash, randomUUID } from 'node:crypto';
import { agentCanReply, briefSummary, extractConversationBrief, missingBriefQuestion, normalizeConversationBrief, sampleBriefHash, sampleInputFromConversation } from './sampleConversationAgent.js';
import { canGenerateAiSample } from './aiSampleAccess.js';
import { publicImageUrl } from './aiSampleGenerator.js';
import { hasUnreadWebsiteCampaign, isWebsiteCampaignIntro } from '../utils/websiteCampaignContext.js';
import { mergeSampleImages } from './sampleAgentContext.js';
import { WEBSITE_SALES_MODE, WEBSITE_WELCOME, buildWebsiteSalesTurn, extractWebsiteSalesTurn } from './websiteSalesConversation.js';
import { needsWebsiteSalesRouting, resolveLegacyWebsiteMode, recoverWebsiteSales } from './websiteConversationRouting.js';

const millis = (value) => value?.toMillis?.() || (value ? new Date(value).getTime() : 0) || 0;
const hash = (value) => createHash('sha256').update(JSON.stringify(value)).digest('hex');
const error = (message, status = 409) => Object.assign(new Error(message), { status });
const internalResumeMessage = /retom(?:amos|emos) (?:tu|la|el)|reanud(?:amos|emos)|reactiv(?:amos|emos)|(?:estaba|hab[ií]amos|hemos).{0,20}pausad|(?:ya revis[eé]|revisando).{0,20}(?:historial|lo que me compartiste)/i;
const contextualReply = (reply, fallback) => reply?.trim() && !internalResumeMessage.test(reply) ? reply.trim() : fallback;
function manualReactivationPreview({ lead, history, images, failedAudios, reason = 'human_preference' }) {
  return { mode: lead.sampleAgent?.mode || WEBSITE_SALES_MODE, brief: normalizeConversationBrief(lead.sampleAgent?.brief || {}, images), images,
    history: history.slice(-24), reply: reason === 'human_preference'
      ? 'Este contacto prefiere atención personal. Puedes continuar desde el chat como asesor; el asistente no enviará respuestas automáticas.'
      : 'La intención del contacto necesita revisión. Puedes continuar personalmente desde el chat, sin cerrar la oportunidad ni enviar mensajes automáticos.',
    manualOnly: true, reviewPending: reason, sendMode: 'manual', status: 'paused', failedAudios, videoCount: 0 };
}
export function hasDeliveredSample(lead) {
  if (lead.sampleAgent?.regenerationId && lead.sampleAgent?.regenerationRequestedAt && lead.sampleAgent.status !== 'completed') return false;
  if (lead.sampleAgent?.status === 'completed' || lead.webSales?.sample?.sentAt || lead.siteSentAt) return true;
  // These legacy dates also mark form invitations and restored samples, not just delivered pages.
  if (!lead.sampleLinkSentAt && !lead.webLinkSentAt) return false;
  try {
    const url = new URL(lead.sampleLinkSentUrl || lead.sampleFlow?.sampleUrl || '');
    if (!['negociosweb.mx', 'app.negociosweb.mx'].includes(url.hostname)) return false;
    return /^\/m\/[A-Za-z0-9_-]{10,24}\/?$/.test(url.pathname)
      || (/^\/[a-z0-9][a-z0-9-]*\/?$/i.test(url.pathname) && !/^\/(muestra|brief|form|formulario|gracias)\/?$/i.test(url.pathname));
  } catch { return false; }
}
function manualCreationPause(lead, options = {}) {
  const manual = lead.source === 'manual' || (lead.etiquetas || []).includes('CreadoManual');
  // Legacy manual contacts did not record the reason for their initial pause.
  const initialPause = lead.manualAutomationPending === true
    || (lead.manualAutomationPending === undefined && !lead.sampleAgent?.version
      && !lead.sampleAgent?.mode && !lead.sampleAgent?.reactivationId);
  return options.allowManualActivation === true && manual && initialPause && lead.stopSequences === true;
}

export function assertReactivationAllowed(user, lead, options = {}) {
  if (manualCreationPause(lead, options)) lead = { ...lead, stopSequences: false };
  if (!canGenerateAiSample(user, lead)) throw error('No tienes acceso a este contacto.', 403);
  if (!agentCanReply({ ...lead, sampleAgent: { ...lead.sampleAgent, enabled: true } })) {
    const reasons = [];
    if (sharedUnitId(lead) !== 'web') reasons.push('el contacto está asignado a otra unidad de negocio');
    if (lead.communicationOptOut) reasons.push('el contacto está marcado para no recibir comunicaciones');
    if (lead.archived || lead.archivedAt || lead.isArchived) reasons.push('el contacto está archivado');
    if (lead.humanControl || lead.salesBrainHumanControl) reasons.push('la atención humana está activada');
    if (lead.stopSequences) reasons.push('el seguimiento automático está detenido');
    const state = String(lead.estado || '').trim().toLowerCase();
    if (['compro', 'cliente', 'no interesado'].includes(state)) reasons.push(`el estado del contacto es «${state}»`);
    throw error(`No se puede activar el asistente: ${reasons.join('; ') || 'el contacto tiene un bloqueo activo'}.`);
  }
  if (hasDeliveredSample(lead)) throw error('Este contacto ya recibió su muestra.');
  if (lead.sampleAgent?.status === 'generating' || millis(lead.sampleAgent?.leaseUntil) > Date.now()) throw error('El asistente está procesando este contacto. Espera a que termine.');
}

export function reactivationSource(lead, messages) {
  return hash({ version: lead.sampleAgent?.version || '', revision: lead.sampleAgent?.inboxRevision || 0, lastMessageAt: millis(lead.lastMessageAt), brief: lead.sampleAgent?.brief || {}, messages: messages.map((m) => [m.id, m.sender, m.content || '', m.mediaType || '', m.mediaUrl || '', m.transcription?.text || m.transcription || '', m.origin || '', millis(m.timestamp)]) });
}

export async function readReactivationMessages(leadRef) {
  const snap = await leadRef.collection('messages').orderBy('timestamp', 'desc').limit(80).get();
  return snap.docs.map((doc) => ({ ...doc.data(), id: doc.id, ref: doc.ref })).reverse().filter((m) => ['lead', 'business'].includes(m.sender) && (!m.businessUnitId || m.businessUnitId === 'web'));
}

export async function buildReactivationPreview({ lead, messages, transcribe, readDocument, extract = extractConversationBrief, extractSales = extractWebsiteSalesTurn, resolveLegacyMode = resolveLegacyWebsiteMode }) {
  messages = messages.filter(m => !m.businessUnitId || m.businessUnitId === 'web');
  const knownPreference = historyContactIntent(messages, lead.sampleAgent?.contactPreference);
  if (knownPreference === 'opt_out') throw error('El cliente pidió no continuar o no recibir mensajes. Revisa su solicitud antes de contactar de nuevo.');
  if (knownPreference === 'human') {
    const history = messages.map(message => ({ id: message.id || '', role: message.sender === 'lead' ? 'customer' : 'assistant', origin: message.origin || 'unknown',
      text: String(message.transcription?.text || message.transcription || message.content || '[Archivo disponible en el chat]').slice(0, 2000), mediaType: message.mediaType || 'text', timestamp: millis(message.timestamp) }));
    const incoming = messages.filter(message => message.sender === 'lead' && message.mediaType === 'image' && publicImageUrl(message.mediaUrl)).map(message => ({ url: message.mediaUrl, caption: message.content || '' }));
    const images = mergeSampleImages(lead.sampleAgent?.brief || {}, lead.sampleAgent?.images || [], incoming).images;
    return manualReactivationPreview({ lead, history, images, failedAudios: messages.filter(message => ['audio', 'audio_ptt', 'ptt'].includes(message.mediaType) && !message.transcription).length });
  }
  if (!messages.some((m) => m.sender === 'lead')) {
    if (!hasUnreadWebsiteCampaign(lead)) throw error('No hay mensajes anteriores del cliente para retomar.', 400);
    if (lead.sampleAgent?.mode === WEBSITE_SALES_MODE || needsWebsiteSalesRouting(lead)) {
      const sales = recoverWebsiteSales(lead);
      return { mode: WEBSITE_SALES_MODE, sales, seedSales: sales, brief: normalizeConversationBrief(lead.sampleAgent?.brief || {}), images: [], history: [], reply: WEBSITE_WELCOME, status: 'collecting', failedAudios: 0, videoCount: 0 };
    }
    return { brief: normalizeConversationBrief({}), images: [], history: [], reply: '¡Hola! Te ayudo a preparar una muestra de tu página web. ¿Cómo se llama tu negocio y a qué se dedica?', status: 'collecting', failedAudios: 0, videoCount: 0 };
  }
  let images = [...(lead.sampleAgent?.images || [])];
  const inbound = messages.filter((message) => message.sender === 'lead');
  const returningCampaign = inbound.length > 1 && isWebsiteCampaignIntro(inbound.at(-1)?.content);
  const returningCampaignReply = returningCampaign && messages.at(-1)?.sender === 'lead'
    && messages.slice(0, -1).some(message => message.sender === 'business');
  const history = [];
  let audioCount = 0;
  const recentBusinessAudios = new Set(messages.filter(m => m.sender === 'business' && ['audio', 'audio_ptt', 'ptt'].includes(m.mediaType)).slice(-8));
  let failedAudios = 0;
  for (const message of messages) {
    let text = String(message.content || '').slice(0, 2000);
    if (isChatDocument(message) && readDocument) {
      const enriched = await enrichChatDocument(message, { readDocument, leadId: lead.id || '', messageRef: message.ref });
      message.documentAnalysis = enriched.documentAnalysis;
      message.documentStatus = enriched.documentStatus;
      text = enriched.documentText;
    }
    if (message.sender === 'lead' && message.mediaType === 'image' && publicImageUrl(message.mediaUrl) && !images.some((image) => image.url === message.mediaUrl || image.sourceUrl === message.mediaUrl)) images.push({ url: message.mediaUrl, caption: text.slice(0, 300) });
    if (['audio', 'audio_ptt', 'ptt'].includes(message.mediaType)) {
      text = message.transcription?.text || message.transcription || '';
      if (!text && transcribe && (message.sender === 'business' ? recentBusinessAudios.has(message) : audioCount++ < 8)) {
        try {
          text = await transcribe({ mediaUrl: message.mediaUrl });
          if (text) {
            message.transcription = text;
            if (message.ref) await message.ref.update({ transcription: text });
          }
        } catch { failedAudios++; }
      } else if (!text) failedAudios++;
      if (!text) text = '[Audio sin transcribir: no inferir su contenido]';
    }
    if (text || message.mediaType) history.push({ id: message.id || '', origin: message.origin || 'unknown', timestamp: millis(message.timestamp), role: message.sender === 'lead' ? 'customer' : 'assistant', text: String(text).slice(0, isChatDocument(message) ? 10000 : 2000), ...(message.documentStatus ? { documentStatus: message.documentStatus } : {}), mediaType: message.mediaType || 'text' });
  }
  const visualContext = mergeSampleImages(lead.sampleAgent?.brief || {}, lead.sampleAgent?.images || [], images);
  images = visualContext.images;
  const conversationContext = history.map(item => ({ ...item, role: item.role === 'customer' ? 'customer' : 'business', outsideAgent: item.origin === 'advisor' }));
  const preference = historyContactIntent(history, lead.sampleAgent?.contactPreference);
  if (preference === 'opt_out') throw error('El cliente pidió no continuar o no recibir mensajes. Revisa su solicitud antes de contactar de nuevo.');
  if (preference === 'human') return manualReactivationPreview({ lead, history, images, failedAudios });
  const routedMode = lead.sampleAgent?.mode === WEBSITE_SALES_MODE ? WEBSITE_SALES_MODE
    : needsWebsiteSalesRouting(lead) ? await resolveLegacyMode({ history, conversationContext, text: '', reactivation: true }) : '';
  if (routedMode === WEBSITE_SALES_MODE) {
    const sales = recoverWebsiteSales(lead, history);
    const decision = await extractSales({ sales, history, conversationContext, text: '', reactivation: true, returningCampaign: returningCampaignReply });
    if (decision.stop) return manualReactivationPreview({ lead, history, images, failedAudios, reason: 'contact_intent_review' });
    if (decision.nextStep === 'accept_sample' && !decision.needsHuman && !returningCampaign
      && await resolveLegacyMode({ history, conversationContext, text: '', reactivation: true }) === 'sample_brief') {
      const acceptedSales = { ...sales, sampleOfferSent: true, sampleAccepted: true };
      for (const field of ['contactName', 'companyName', 'activity', 'objective']) if (decision[field]) acceptedSales[field] = decision[field];
      const brief = { ...visualContext.brief };
      for (const field of ['companyName', 'activity', 'objective']) if (acceptedSales[field]) brief[field] = acceptedSales[field];
      return buildBriefReactivationPreview({ lead, messages, extract, history, conversationContext, images,
        visualContext: { ...visualContext, brief }, routedMode: 'sample_brief', returningCampaign, failedAudios,
        acceptedSales, requireBriefConfirmation: true });
    }
    // An unrelated or obsolete historical yes must not authorize a new sample or charge.
    if (decision.nextStep === 'accept_sample') { decision.nextStep = 'none'; decision.reply = '¿Te gustaría que preparemos una muestra gratuita de tu página?'; }
    const turn = buildWebsiteSalesTurn({ agent: { ...lead.sampleAgent, history, sales }, decision, images, conversationContext, batchKey: 'reactivation', returningCampaign: returningCampaignReply });
    if (turn.action === 'handoff') throw error('Este contacto requiere tu revisión antes de retomar la automatización.');
    if (decision.resumeShouldReply === false) {
      const recoveredSales = { ...sales };
      for (const field of ['contactName', 'companyName', 'activity', 'objective']) if (decision[field]) recoveredSales[field] = decision[field];
      return { mode: WEBSITE_SALES_MODE, sales: recoveredSales, seedSales: sales, brief: normalizeConversationBrief({ ...visualContext.brief, ...Object.fromEntries(['companyName', 'activity', 'objective'].map(key => [key, recoveredSales[key] || ''])) }, images),
        images, history: history.slice(-24), reply: '', sendMode: 'silent', status: 'collecting', failedAudios, videoCount: 0 };
    }
    if (turn.payment) {
      turn.reply = '¿Te gustaría continuar con el pago o revisar alguna duda de la página?';
      turn.sales.paymentStage = sales.paymentStage || 'method';
    }
    if (turn.reply) turn.reply = contextualReply(turn.reply, '¿Qué duda te gustaría revisar de tu página?');
    return { mode: WEBSITE_SALES_MODE, sales: turn.sales, seedSales: sales, brief: normalizeConversationBrief({ ...visualContext.brief, ...turn.brief }, images), images, history: history.slice(-24),
      reply: [turn.reply, ...(turn.messages || [])].filter(Boolean).join('\n\n'), status: 'collecting', failedAudios, videoCount: 0,
      ...(turn.reviewPending ? { reviewPending: turn.reviewPending } : {}) };
  }
  return buildBriefReactivationPreview({ lead, messages, extract, history, conversationContext, images, visualContext, routedMode, returningCampaign, failedAudios });
}

async function buildBriefReactivationPreview({ lead, messages, extract, history, conversationContext, images, visualContext, routedMode, returningCampaign, failedAudios, acceptedSales, requireBriefConfirmation = false }) {
  const decision = await extract({ brief: visualContext.brief, images, history, conversationContext, audioOptions: [], message: { reactivation: true, returningCampaign, ...(acceptedSales ? { advisorSampleAccepted: true } : {}), briefReviewedByAdvisor: Boolean(lead.sampleAgent?.manualContextUpdatedAt), text: '', mediaType: 'reactivation' } });
  if (decision.action === 'pause') return manualReactivationPreview({ lead, history, images, failedAudios, reason: 'contact_intent_review' });
  if (decision.action === 'handoff') throw error('Este contacto requiere tu revisión antes de retomar la automatización.');
  const brief = normalizeConversationBrief(decision.brief, images);
  for (let index = 0; index < images.length; index++) if (!brief.images.some((image) => image.index === index)) brief.images.push({ index, role: 'unclassified', description: '' });
  let missing = missingBriefQuestion(brief);
  if (brief.photosChoice === 'pending' && images.length && missing.startsWith('Envíame hasta tres fotos')) missing = `Ya tengo ${images.length} imagen${images.length === 1 ? '' : 'es'} que compartiste. ¿Quieres añadir alguna otra o son todas?`;
  const silent = decision.resumeShouldReply === false;
  const lastCustomerText = history.filter(item => item.role === 'customer').at(-1)?.text || '';
  const waitingForMaterial = /^(?:¿Tienes logo|Envíame hasta tres fotos|¿Puedes enviarme las fotos)/.test(missing)
    && /^(?:ok|okay|vale|perfecto|gracias|muy bien)\b|(?:dame|d[eé]jame).{0,20}(?:oportunidad|tiempo)|cuando pueda/i.test(lastCustomerText);
  const fallback = waitingForMaterial ? `Claro. Cuando tengas ${missing.startsWith('¿Tienes logo') ? 'el logo' : 'las fotos'}, me lo compartes por aquí.` : missing;
  const conversationalAnswer = ['respond', 'related', 'clarify'].includes(decision.action) && decision.reply?.trim();
  const reply = silent ? '' : missing || conversationalAnswer ? contextualReply(decision.reply, fallback) : briefSummary(brief);
  const priorSummaryStillValid = lead.sampleAgent?.status === 'awaiting_confirmation' && lead.sampleAgent?.confirmationHash === sampleBriefHash(brief);
  const status = missing || (silent || conversationalAnswer) && !priorSummaryStillValid ? 'collecting' : 'awaiting_confirmation';
  return { ...(routedMode ? { mode: routedMode } : {}), ...(acceptedSales ? { sales: acceptedSales, seedSales: acceptedSales } : {}), ...(requireBriefConfirmation ? { requireBriefConfirmation: true } : {}), ...(silent ? { sendMode: 'silent' } : {}), brief, images, history: history.slice(-24), reply, status, failedAudios, videoCount: Math.min(2, messages.filter((m) => m.sender === 'lead' && m.mediaType === 'video').length) };
}

export function registerSampleReactivationRoutes(app, { db, readUser, transcribe, readDocument, send, cancelSequences = async () => {}, extract, extractSales, resolveLegacyMode, generate, loadAudioOptions = async () => [], sendFlowAudio, onWelcomeSent = async () => {} }) {
  const route = (path, handler) => app.post(path, async (req, res) => {
    try {
      const user = await readUser(req);
      if (!user) throw error('Inicia sesión para retomar conversaciones.', 401);
      await handler(req, res, user);
    } catch (err) { res.status(err.status || 500).json({ error: err.message || 'No se pudo retomar la conversación.' }); }
  });
  const contact = async (leadId, user, options = {}) => {
    if (typeof leadId !== 'string' || !leadId || leadId.includes('/')) throw error('Selecciona un contacto válido.', 400);
    const ref = db.collection('leads').doc(leadId);
    const snap = await ref.get();
    if (!snap.exists) throw error('Contacto no encontrado.', 404);
    const lead = snap.data(); assertReactivationAllowed(user, lead, options);
    return { ref, lead };
  };
  route('/api/crm/sample-agent/reactivation/candidates', async (req, res, user) => {
    const from = new Date(req.body.from), to = new Date(req.body.to);
    if (!Number.isFinite(+from) || !Number.isFinite(+to) || to < from || to - from > 7 * 86400_000) throw error('Elige un rango de hasta siete días.', 400);
    const snap = await db.collection('leads').where('lastMessageAt', '>=', from).orderBy('lastMessageAt', 'desc').limit(100).get();
    const eligible = snap.docs.filter((doc) => {
      try { assertReactivationAllowed(user, doc.data()); return true; } catch { return false; }
    }).slice(0, 50);
    const leads = [];
    // Bounded batches: check actual inbound dates, not the date of our last reply.
    for (let index = 0; index < eligible.length; index += 5) {
      const batch = await Promise.all(eligible.slice(index, index + 5).map(async (doc) => {
        const messages = await readReactivationMessages(doc.ref);
        const inbound = messages.filter((m) => m.sender === 'lead' && millis(m.timestamp) >= +from && millis(m.timestamp) <= +to).at(-1);
        const lead = doc.data();
        return inbound ? { id: doc.id, name: lead.nombre || lead.telefono || doc.id, phone: lead.telefono || '', lastMessageAt: millis(inbound.timestamp) } : null;
      }));
      leads.push(...batch.filter(Boolean));
    }
    res.json({ leads });
  });
  const prepare = async (leadId, user, options = {}) => {
    const { ref, lead } = await contact(leadId, user, options);
    const messages = await readReactivationMessages(ref);
    if (messages.some((m) => m.sender === 'lead' && ['audio', 'audio_ptt', 'ptt'].includes(m.mediaType) && !m.transcription)) {
      const inbox = await ref.collection('sampleAgentInbox').orderBy('receivedAt', 'desc').limit(80).get();
      const transcripts = new Map(inbox.docs.map((doc) => [doc.data().mediaUrl, doc.data().transcription]));
      for (const message of messages) if (message.sender === 'lead' && !message.transcription && transcripts.get(message.mediaUrl)) message.transcription = transcripts.get(message.mediaUrl);
    }
    const preview = await buildReactivationPreview({ lead, messages, transcribe, readDocument, extract, extractSales, resolveLegacyMode });
    const draft = ref.collection('sampleAgentReactivations').doc(randomUUID());
    await draft.set({ ...preview, source: reactivationSource(lead, messages), state: 'prepared', createdBy: user.uid, createdAt: new Date(), expiresAt: new Date(Date.now() + 30 * 60_000) });
    return { draftId: draft.id, ...preview, history: undefined };
  };
  const deliver = async (leadId, draftId, user, generateWhenReady = false, options = {}) => {
    const { ref, lead } = await contact(leadId, user, options);
    if (!/^[a-f0-9-]{36}$/.test(draftId || '')) throw error('Prepara primero la vista previa.', 400);
    const draftRef = ref.collection('sampleAgentReactivations').doc(draftId);
    const messages = await readReactivationMessages(ref);
    const pending = await ref.collection('sampleAgentInbox').where('state', '==', 'pending').get();
    const source = reactivationSource(lead, messages);
    const owner = randomUUID();
    const preview = await db.runTransaction(async (tx) => {
      const current = (await tx.get(ref)).data() || {};
      const draft = (await tx.get(draftRef)).data();
      if (!draft || draft.createdBy !== user.uid) throw error('Vista previa no encontrada.', 404);
      if (draft.state === 'sent') return null;
      assertReactivationAllowed(user, current, options);
      if (draft.state !== 'prepared') throw error('Este envío ya se intentó. Revisa el chat antes de volver a contactar.');
      if (millis(draft.expiresAt) < Date.now() || draft.source !== source || reactivationSource(current, messages) !== source) throw error('El chat cambió o la vista previa venció. Prepárala de nuevo.');
      if (draft.manualOnly) {
        tx.update(draftRef, { state: 'sent', sentAt: new Date(), manualOnly: true });
        for (const doc of pending.docs) if (millis(doc.data().receivedAt) <= millis(draft.createdAt)) tx.update(doc.ref, { state: 'done', recoveredBy: draftRef.id });
        tx.update(ref, { ...humanPreferencePatch({ reason: draft.reviewPending }), 'sampleAgent.version': owner, 'sampleAgent.leaseOwner': '', 'sampleAgent.leaseUntil': new Date(0) });
        return draft;
      }
      tx.update(draftRef, { state: 'sending', attemptedAt: new Date() });
      for (const doc of pending.docs) if (millis(doc.data().receivedAt) <= millis(draft.createdAt)) tx.update(doc.ref, { state: 'done', recoveredBy: draftRef.id });
      tx.update(ref, { ...(manualCreationPause(current, options) ? { stopSequences: false, manualAutomationPending: false } : {}), sampleAgent: { ...current.sampleAgent, ...(draft.mode ? { mode: draft.mode } : {}), ...(draft.seedSales ? { sales: draft.seedSales } : {}), enabled: true, version: owner, status: draft.status, brief: draft.brief, images: draft.images, history: draft.history, confirmationHash: draft.status === 'awaiting_confirmation' ? sampleBriefHash(draft.brief) : '', deliveryPaused: false, error: '', leaseOwner: owner, leaseUntil: new Date(Date.now() + 5 * 60_000) } });
      return draft;
    });
    if (!preview) return { success: true, duplicate: true, sampleAgent: lead.sampleAgent };
    if (preview.manualOnly) {
      await cancelSequences(ref.id);
      return { success: true, manualOnly: true, silent: true, generated: false, message: preview.reply, sampleAgent: (await ref.get()).data()?.sampleAgent };
    }
    let generation = null;
    let reply = preview.reply;
    let welcomeAudio = false;
    try {
      await cancelSequences(ref.id);
      const current = (await ref.get()).data() || {};
      if (!agentCanReply(current) || current.sampleAgent?.version !== owner
        || (current.sampleAgent?.inboxRevision || 0) !== (lead.sampleAgent?.inboxRevision || 0)
        || millis(current.lastMessageAt) !== millis(lead.lastMessageAt)) throw error('El contacto cambió durante la preparación del envío. Revisa el chat y prepara otra vista previa.');
      if (preview.sendMode !== 'silent' && preview.mode !== WEBSITE_SALES_MODE && generateWhenReady && !preview.requireBriefConfirmation && preview.status === 'awaiting_confirmation' && !preview.failedAudios) {
        if (!generate) throw error('No se configuró la generación de muestras.', 503);
        generation = await generate({ leadRef: ref, leadId: ref.id, lead: current, input: sampleInputFromConversation(preview.brief, preview.images, current.telefono || ref.id.replace(/\D/g, '')) });
        await draftRef.update({ generation });
        reply = 'Voy a preparar tu muestra con los datos de tu negocio. Te enviaré el enlace por aquí cuando esté lista.';
      }
      if (preview.sendMode === 'welcome') {
        welcomeAudio = Boolean(await sendFlowAudio?.({ leadId: ref.id, moment: 'welcome', isCurrent: async () => {
          const latest = (await ref.get()).data() || {};
          return latest.sampleAgent?.version === owner && agentCanReply(latest);
        } }));
        if (!welcomeAudio) throw error('No se pudo enviar el audio de bienvenida. Revisa que esté activo y que WhatsApp esté conectado.', 503);
      } else if (generation?.ready) {
        await send(ref.id, '¡Tu muestra ya está lista! Te comparto el enlace en el siguiente mensaje. 👇');
        await send(ref.id, generation.sampleUrl);
      } else if (preview.sendMode !== 'silent' && reply) await send(ref.id, reply);
      await db.runTransaction(async (tx) => {
        const current = (await tx.get(ref)).data() || {};
        tx.update(draftRef, { state: 'sent', sentAt: new Date() });
        if (current.sampleAgent?.version === owner) tx.update(ref, { ...(preview.sales ? { 'sampleAgent.sales': preview.sales, ...(preview.sales.contactName ? { nombre: preview.sales.contactName } : {}) } : {}), ...(preview.reviewPending ? { 'sampleAgent.review': { status: 'pending', reason: preview.reviewPending, customerMessage: preview.history.filter(item => item.role === 'customer').at(-1)?.text || '', createdAt: new Date() } } : {}), 'sampleAgent.history': [...preview.history, ...(reply ? [{ role: 'assistant', text: reply }] : [])].slice(-24), ...(generation ? { 'sampleAgent.status': generation.ready ? 'completed' : 'generating', 'sampleAgent.enabled': !generation.ready, 'sampleAgent.confirmationHash': '', 'sampleAgent.negocioId': generation.negocioId } : {}), ...(welcomeAudio ? { 'sampleAgent.audioMomentsSent': [...new Set([...(current.sampleAgent.audioMomentsSent || []), 'welcome'])] } : {}), 'sampleAgent.updatedAt': new Date(), 'sampleAgent.leaseOwner': '', 'sampleAgent.leaseUntil': new Date(0), 'sampleAgent.reactivationId': draftRef.id });
      });
      if (welcomeAudio) await onWelcomeSent({ leadRef: ref, version: owner, revision: lead.sampleAgent?.inboxRevision || 0, textAlreadySent: false }).catch(e => console.warn('[welcome-recovery]', e.message));
      return { success: true, silent: preview.sendMode === 'silent', welcomeAudio, generated: Boolean(generation), sampleAgent: (await ref.get()).data()?.sampleAgent };
    } catch (err) {
      await db.runTransaction(async (tx) => {
        const current = (await tx.get(ref)).data() || {};
        tx.update(draftRef, { state: 'failed', error: String(err.message).slice(0, 300) });
        if (current.sampleAgent?.version === owner) tx.update(ref, { 'sampleAgent.enabled': Boolean(generation && !generation.ready), 'sampleAgent.status': generation ? (generation.ready ? 'completed' : 'generating') : 'error', 'sampleAgent.error': generation ? 'La muestra fue solicitada, pero falló el aviso de inicio. Revisa el chat.' : 'No se pudo confirmar el envío de reactivación. Revisa el chat antes de reintentar.', 'sampleAgent.leaseOwner': '', 'sampleAgent.leaseUntil': new Date(0) });
      });
      throw err;
    }
  };
  route('/api/crm/sample-agent/reactivation/preview', async (req, res, user) => res.json(await prepare(req.body.leadId, user)));
  route('/api/crm/sample-agent/reactivation/send', async (req, res, user) => res.json(await deliver(req.body.leadId, req.body.draftId, user)));
  const activating = new Map();
  return {
    startWelcome(leadId, user) {
      const key = `${user.uid}:${leadId}`;
      if (activating.has(key)) return activating.get(key);
      const work = (async () => {
        const options = { allowManualActivation: true };
        const { ref, lead } = await contact(leadId, user, options);
        if (lead.sampleAgent?.audioMomentsSent?.includes('welcome')) return { success: true, duplicate: true, welcomeAudio: true, sampleAgent: lead.sampleAgent };
        const messages = await readReactivationMessages(ref);
        const preference = historyContactIntent(messages, lead.sampleAgent?.contactPreference);
        if (preference === 'opt_out') throw error('El cliente pidió no continuar o no recibir mensajes.');
        if (preference === 'human') {
          const preview = await prepare(leadId, user, options);
          return deliver(leadId, preview.draftId, user, false, options);
        }
        const welcome = (await loadAudioOptions()).find((audio) => audio.moment === 'welcome');
        if (!welcome || !sendFlowAudio) throw error('Graba y activa el audio en Audios del asistente → Bienvenida.', 400);

        const images = lead.sampleAgent?.images || [];
        const history = lead.sampleAgent?.history?.length ? lead.sampleAgent.history : messages.map((m) => ({ role: m.sender === 'lead' ? 'customer' : 'assistant', text: String(m.transcription?.text || m.transcription || m.content || '').slice(0, 2000), mediaType: m.mediaType || 'text' })).slice(-24);
        const draft = ref.collection('sampleAgentReactivations').doc(randomUUID());
        await draft.set({ brief: normalizeConversationBrief(lead.sampleAgent?.brief || {}, images), images, history, reply: welcome.script, status: 'collecting', sendMode: 'welcome', source: reactivationSource(lead, messages), state: 'prepared', createdBy: user.uid, createdAt: new Date(), expiresAt: new Date(Date.now() + 5 * 60_000) });
        return deliver(leadId, draft.id, user, false, options);
      })().finally(() => activating.delete(key));
      activating.set(key, work);
      return work;
    },
    activate(leadId, user, { generateWhenReady = true } = {}) {
      const key = `${user.uid}:${leadId}`;
      if (activating.has(key)) return activating.get(key);
      const work = (async () => {
        const options = { allowManualActivation: true };
        const preview = await prepare(leadId, user, options);
        return deliver(leadId, preview.draftId, user, generateWhenReady, options);
      })().finally(() => activating.delete(key));
      activating.set(key, work);
      return work;
    },
  };
}
