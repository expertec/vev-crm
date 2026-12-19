import { pendingPromiseAt, timeMs } from './services/salesQueue/followupTime.js';
import { sharedUnitId } from './services/businessUnits.js';
// queue.js
import { reminderQueueAction, finishConversationReminder } from './services/conversationReminders.js';
import { db, admin } from './firebaseAdmin.js';
import {
  sendClipMessage,
  getWhatsAppSock,
  getConnectionStatus,
  markWhatsAppSendFailure,
  sendVideoNote,
  sendAudioMessage,
} from './whatsappService.js';
import { getBuiltinSequenceDefinition } from './services/salesQueue/welcomeSequence.js';
import { recordWebSalesEvent, WEB_SALES_EVENTS } from './services/webSales/index.js';
import { shouldBlockSequenceByLeadContext } from './utils/sequenceTriggerGuards.js';
import { createLegacySequenceScanner } from './services/sequenceMaintenance.js';

const { FieldValue } = admin.firestore;
const { Timestamp } = admin.firestore;

const SEQUENCE_LOCK_TTL_MS = 2 * 60 * 1000; // 2 minutos
const MAX_SEQUENCE_BATCH = 25;
const MAX_DUE_SEQUENCE_STEPS_PER_RUN = Math.max(1, Number(process.env.MAX_DUE_SEQUENCE_STEPS_PER_RUN || 8));
const WA_UNAVAILABLE_RETRY_MS = Math.max(30_000, Number(process.env.WA_UNAVAILABLE_RETRY_MS || 120_000));

/* ----------------------------- utilidades ------------------------------ */
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const SEQUENCE_RECOVERY_TIMEZONE = 'America/Monterrey';

function getTimeZoneParts(date = new Date(), timeZone = SEQUENCE_RECOVERY_TIMEZONE) {
  const parts = new Intl.DateTimeFormat('en-US', {
    timeZone,
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  }).formatToParts(date);
  const out = {};
  for (const part of parts) {
    if (part.type !== 'literal') out[part.type] = Number(part.value);
  }
  return out;
}

function getTimeZoneOffsetMs(date = new Date(), timeZone = SEQUENCE_RECOVERY_TIMEZONE) {
  const parts = getTimeZoneParts(date, timeZone);
  const asUtc = Date.UTC(parts.year, parts.month - 1, parts.day, parts.hour, parts.minute, parts.second);
  return asUtc - date.getTime();
}

function zonedStartOfTodayUtc({ now = new Date(), timeZone = SEQUENCE_RECOVERY_TIMEZONE } = {}) {
  const parts = getTimeZoneParts(now, timeZone);
  const firstGuess = new Date(Date.UTC(parts.year, parts.month - 1, parts.day, 0, 0, 0));
  const offset = getTimeZoneOffsetMs(firstGuess, timeZone);
  return new Date(firstGuess.getTime() - offset);
}

function timestampToDate(value) {
  if (!value) return null;
  if (value instanceof Date) return value;
  if (typeof value?.toDate === 'function') return value.toDate();
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? null : parsed;
}

function isTodayOrNewerTimestamp(value, now = new Date()) {
  const date = timestampToDate(value);
  if (!date) return false;
  return date >= zonedStartOfTodayUtc({ now });
}

function createWhatsAppUnavailableError(message) {
  const err = new Error(message || 'WhatsApp no está conectado');
  err.code = 'WA_NOT_CONNECTED';
  err.isWaUnavailable = true;
  return err;
}

function isWhatsAppUnavailableError(err) {
  if (err?.code === 'WA_NOT_CONNECTED' || err?.isWaUnavailable === true) return true;
  const statusCode = Number(err?.output?.statusCode || err?.output?.payload?.statusCode || err?.statusCode);
  const msg = String(err?.message || err || '');
  return statusCode === 428 || /no hay conexión activa|socket de whatsapp no está conectado|whatsapp no está conectado|connection\s+closed|stream\s+errored|unavailableService/i.test(msg);
}

function firstName(full = '') {
  return String(full).trim().split(/\s+/)[0] || '';
}

function isLidJid(jid) {
  return /@lid$/i.test(String(jid || '').trim());
}

function isSendableJid(jid) {
  return /@s\.whatsapp\.net$/i.test(String(jid || '').trim());
}

function cleanLeadPhone(value) {
  const raw = String(value || '').trim();
  if (!raw || raw.includes('@')) return '';
  return raw.replace(/\D/g, '');
}

function toDateSafe(v) {
  if (!v) return null;
  if (v instanceof Date) return isNaN(+v) ? null : v;
  if (typeof v?.toDate === 'function') {
    const d = v.toDate();
    return isNaN(+d) ? null : d;
  }
  if (typeof v?.toMillis === 'function') return new Date(v.toMillis());
  const d = new Date(v);
  return isNaN(+d) ? null : d;
}

function sameMinute(a, b) {
  const da = toDateSafe(a);
  const db = toDateSafe(b);
  if (!da || !db) return false;
  return Math.abs(da.getTime() - db.getTime()) < 1000;
}

function getSampleSiteBaseUrl() {
  return String(
    process.env.SAMPLE_SITE_BASE_URL ||
      process.env.SITE_PUBLIC_BASE_URL ||
      'https://negociosweb.mx/site'
  ).replace(/\/+$/, '');
}

function getSampleFormBaseUrl() {
  return String(
    process.env.SAMPLE_FORM_BASE_URL
      || process.env.PUBLIC_SAMPLE_FORM_URL
      || process.env.NEXT_PUBLIC_SITE_URL
      || 'https://negociosweb.mx'
  ).replace(/\/+$/, '');
}

function resolveSampleSlug(lead = {}) {
  const candidate = [
    lead?.slug,
    lead?.webSlug,
    lead?.siteSlug,
    lead?.briefWeb?.slug,
    lead?.schema?.slug,
  ].find((v) => String(v || '').trim());
  return String(candidate || '').trim();
}

function buildLinkPagina(lead = {}) {
  const trackedUrl = String(
    lead?.linkPagina
      || lead?.link_pagina
      || lead?.sampleOpenUrl
      || lead?.sampleOpenTracking?.sampleUrl
      || ''
  ).trim();
  if (trackedUrl) return trackedUrl;
  const slug = resolveSampleSlug(lead);
  if (!slug) return '';
  return `${getSampleSiteBaseUrl()}/${encodeURIComponent(slug)}`;
}

function buildLinkMuestra(phone = '') {
  const safePhone = normalizePhoneForWA(phone);
  if (!safePhone) return '';
  return `${getSampleFormBaseUrl()}/muestra/${encodeURIComponent(safePhone)}`;
}

function buildSampleInviteMessage({ companyName = '', sampleUrl = '' } = {}) {
  const safeName = String(companyName || '').trim() || 'tu negocio';
  const safeUrl = String(sampleUrl || '').trim();
  return (
    `Hola ${safeName}.\n\n`
    + `Aquí tienes tu formulario de muestra express:\n${safeUrl}\n\n`
    + 'Cuando lo completes, te envío tu página por WhatsApp.'
  );
}

function replacePlaceholders(template, lead) {
  if (!template) return '';
  const telFromLead = cleanLeadPhone(lead?.telefono);
  const leadJid = extractJidFromLead(lead);
  const telFromJid = isSendableJid(leadJid) ? phoneFromJid(leadJid) : null;
  const tel = telFromLead || telFromJid || '';
  const nameFirst = firstName(lead.nombre || '');
  const linkPagina = buildLinkPagina(lead);
  const linkMuestra = buildLinkMuestra(tel);

  const resolveKey = (key) => {
    if (key === 'telefono') return tel;
    if (key === 'phone') return tel;
    if (key === 'nombre') return nameFirst;
    if (key === 'linkPagina' || key === 'link_pagina') return linkPagina;
    if (key === 'linkMuestra' || key === 'link_muestra') return linkMuestra;
    return lead[key] ?? '';
  };

  return String(template)
    .replace(/\{\{\s*(\w+)\s*\}\}/g, (_, key) => resolveKey(key))
    .replace(/\$\{\s*(\w+)\s*\}/g, (_, key) => resolveKey(key));
}

function phoneCandidates(value = '') {
  const digits = String(value || '').replace(/\D/g, '');
  if (!digits) return [];
  const set = new Set([digits]);
  if (digits.startsWith('521') && digits.length > 3) set.add(`52${digits.slice(3)}`);
  if (digits.startsWith('52') && digits.length > 2) {
    set.add(digits.slice(2));
    set.add(`521${digits.slice(2)}`);
  }
  if (digits.length === 10) {
    set.add(`52${digits}`);
    set.add(`521${digits}`);
  }
  return Array.from(set);
}

async function enrichLeadSequenceLinks(leadId, lead = {}) {
  const leadPhone = cleanLeadPhone(lead?.telefono || '') || phoneFromJid(extractJidFromLead(lead));
  let negocioSnap = null;

  const byLeadId = await db.collection('Negocios').where('leadId', '==', leadId).limit(1).get();
  if (!byLeadId.empty) {
    negocioSnap = byLeadId.docs[0];
  } else {
    for (const candidate of phoneCandidates(leadPhone)) {
      const byLeadPhone = await db.collection('Negocios').where('leadPhone', '==', candidate).limit(1).get();
      if (!byLeadPhone.empty) {
        negocioSnap = byLeadPhone.docs[0];
        break;
      }
    }
  }

  if (!negocioSnap) return lead;
  const negocio = negocioSnap.data() || {};
  const trackedUrl = String(
    negocio.sampleOpenUrl
      || negocio.sampleOpenTracking?.sampleUrl
      || ''
  ).trim();
  const slug = String(negocio.slug || negocio?.schema?.slug || negocio?.briefWeb?.slug || '').trim();

  return {
    ...lead,
    ...(slug ? { slug } : {}),
    ...(trackedUrl ? {
      linkPagina: trackedUrl,
      link_pagina: trackedUrl,
      sampleOpenUrl: trackedUrl,
    } : {}),
  };
}

// --- helpers de teléfono/JID (MX requiere 521 para móviles con Baileys) ---
function toE164(num) {
  const raw = String(num || '').replace(/\D/g, '');
  if (/^\d{10}$/.test(raw)) return `+52${raw}`;
  if (/^52\d{10}$/.test(raw)) return `+${raw}`;
  if (/^521\d{10}$/.test(raw)) return `+${raw}`;
  return `+${raw}`;
}
function normalizeJid(jid) {
  if (!jid) return null;
  const trimmed = String(jid).trim();
  if (trimmed.includes('@')) {
    const [user, domain] = trimmed.split('@');
    const cleanUser = user.split(':')[0].replace(/\s+/g, '');
    return `${cleanUser}@${domain}`;
  }
  const num = normalizePhoneForWA(trimmed);
  return num ? `${num}@s.whatsapp.net` : null;
}
function normalizePhoneForWA(phone) {
  let num = String(phone || '').replace(/\D/g, '');
  // 52 + 10 → forzar 521 + 10
  if (num.length === 12 && num.startsWith('52') && !num.startsWith('521')) {
    return '521' + num.slice(2);
  }
  // 10 → 521 + 10
  if (num.length === 10) return '521' + num;
  // si ya viene 521…, dejarlo
  return num;
}
function e164ToJid(e164) {
  const digits = String(e164 || '').replace(/\D/g, '');
  return `${normalizePhoneForWA(digits)}@s.whatsapp.net`;
}

function phoneFromJid(jid) {
  const normalized = normalizeJid(jid);
  if (!normalized || !isSendableJid(normalized)) return null;
  const [user] = normalized.split('@');
  const cleanUser = user.split(':')[0].replace(/\D/g, '');
  if (!cleanUser) return null;
  return normalizePhoneForWA(cleanUser);
}

function extractJidFromLead(lead) {
  const candidates = [
    lead?.resolvedJid,
    lead?.jid,
    lead?.lidJid,
    lead?.id,
    lead?.leadId
  ];

  let lidCandidate = null;
  for (const cand of candidates) {
    const normalized = normalizeJid(cand);
    if (!normalized) continue;
    if (isLidJid(normalized)) {
      lidCandidate ||= normalized;
      continue;
    }
    if (isSendableJid(normalized)) return normalized;
  }

  return lidCandidate;
}

function resolveLeadJidAndPhone(lead) {
  const phoneRaw = lead?.telefono || '';
  const normalizedPhoneFromLead = normalizePhoneForWA(cleanLeadPhone(phoneRaw));
  const jidCandidate = extractJidFromLead(lead);
  const normalizedPhone =
    normalizedPhoneFromLead ||
    phoneFromJid(jidCandidate) ||
    phoneFromJid(lead?.resolvedJid) ||
    null;

  if (jidCandidate) {
    return { jid: jidCandidate, phone: normalizedPhone };
  }

  if (normalizedPhone) {
    return { jid: `${normalizedPhone}@s.whatsapp.net`, phone: normalizedPhone };
  }

  console.error(`[resolveLeadJidAndPhone] ❌ No se pudo resolver JID ni teléfono para lead:`, {
    leadId: lead?.id,
    telefono: phoneRaw,
    jid: lead?.jid
  });

  return { jid: null, phone: null };
}

function expandPhoneCandidates(value = '') {
  const digits = cleanLeadPhone(value);
  if (!digits) return [];

  const set = new Set([digits]);
  if (/^\d{10}$/.test(digits)) {
    set.add(`52${digits}`);
    set.add(`521${digits}`);
  } else if (/^52\d{10}$/.test(digits) && !digits.startsWith('521')) {
    const tail = digits.slice(2);
    set.add(tail);
    set.add(`521${tail}`);
  } else if (/^521\d{10}$/.test(digits)) {
    const tail = digits.slice(3);
    set.add(tail);
    set.add(`52${tail}`);
  }

  return Array.from(set);
}

async function resolveNegocioForLead(lead = {}, phone = '') {
  const negociosCol = db.collection('Negocios');
  const leadId = String(lead?.id || '').trim();

  if (leadId) {
    const byLeadId = await negociosCol.where('leadId', '==', leadId).limit(1).get();
    if (!byLeadId.empty) {
      const snap = byLeadId.docs[0];
      return { negocioId: snap.id, negocioRef: snap.ref, negocioData: snap.data() || {} };
    }
  }

  for (const candidate of expandPhoneCandidates(phone || lead?.telefono || '')) {
    const byLeadPhone = await negociosCol.where('leadPhone', '==', candidate).limit(1).get();
    if (!byLeadPhone.empty) {
      const snap = byLeadPhone.docs[0];
      return { negocioId: snap.id, negocioRef: snap.ref, negocioData: snap.data() || {} };
    }
  }

  return { negocioId: '', negocioRef: null, negocioData: {} };
}

function hasSameTrigger(secuencias = [], trigger = '') {
  const next = String(trigger || '').toLowerCase();
  return Array.isArray(secuencias)
    && secuencias.some((s) => !s?.completed && String(s?.trigger || '').toLowerCase() === next);
}

function hasTriggerInHistory(history = [], trigger = '') {
  const next = String(trigger || '').toLowerCase();
  if (!next) return false;
  return Array.isArray(history)
    && history.some((t) => String(t || '').toLowerCase() === next);
}

const FORM_COMPLETED_BLOCKED_TRIGGERS = new Set([
  'leadweb',
  'nuevolead',
  'nuevoleadweb',
  'leadwhatsapp',
  'webpromo',
]);

function hasLeadCompletedForm(leadData = {}) {
  const etapa = String(leadData?.etapa || '').toLowerCase();
  if (etapa === 'form_submitted') return true;
  if (leadData?.sampleSubmittedAt || leadData?.sampleFlow?.submittedAt) return true;
  if (leadData?.metaConversions?.formSubmitted?.sentAt) return true;
  if (leadData?.webSales?.sample?.formCompletedAt) return true;
  const tags = Array.isArray(leadData?.etiquetas)
    ? leadData.etiquetas.map((t) => String(t || '').toLowerCase())
    : [];
  return tags.includes('formok')
    || tags.includes('formulariocompletado')
    || tags.includes('muestraformularioenviado');
}

function shouldStopTriggerAfterForm(trigger = '') {
  return FORM_COMPLETED_BLOCKED_TRIGGERS.has(String(trigger || '').toLowerCase());
}

/* ----------------------- normalización de tipos ------------------------ */
// Unifica variantes: 'videonota' | 'video_note' | 'video-note' | 'ptv' → 'videonota'
function normType(t = '') {
  return String(t).trim().toLowerCase().replace(/[_\s-]+/g, '');
}
const TYPE_MAP = {
  texto: 'texto',
  imagen: 'imagen',
  audio: 'audio',
  clip: 'audio',
  video: 'video',
  videonota: 'videonota',
  videonote: 'videonota',
  videoptv: 'videonota',
  ptv: 'videonota',
  question: 'texto'
};
function resolveType(raw) {
  const k = normType(raw);
  return TYPE_MAP[k] || k;
}

/* ---------------- persistencia uniforme de salientes ------------------- */
function messageDocIdFromWaId(waMessageId) {
  const clean = String(waMessageId || '')
    .trim()
    .replace(/[^\w.-]/g, '_');
  if (!clean) return null;
  return `wa_${clean}`;
}

async function persistOutgoing(leadId, {
  content = '',
  mediaType = 'text',
  mediaUrl = null,
  waMessageId = '',
  sequenceTrigger = '',
  sequenceStep = null,
}) {
  const now = new Date();
  const payload = {
    content,
    mediaType,
    mediaUrl,
    sender: 'business',
    timestamp: now,
    automationType: 'sequence',
    ...(waMessageId ? { waMessageId: String(waMessageId) } : {}),
    ...(sequenceTrigger ? { sequenceTrigger: String(sequenceTrigger) } : {}),
    ...(sequenceStep !== null && sequenceStep !== undefined ? { sequenceStep: Number(sequenceStep) } : {}),
  };

  const messagesRef = db.collection('leads').doc(leadId).collection('messages');
  const docId = messageDocIdFromWaId(waMessageId);
  if (docId) {
    await messagesRef.doc(docId).set(payload, { merge: true });
  } else if (sequenceTrigger && sequenceStep !== null && sequenceStep !== undefined) {
    const fallbackDocId = `seq_${String(sequenceTrigger).replace(/[^\w.-]/g, '_')}_${Number(sequenceStep)}`;
    await messagesRef.doc(fallbackDocId).set(payload, { merge: true });
  } else {
    await messagesRef.add(payload);
  }

  await db.collection('leads').doc(leadId).set(
    { lastMessageAt: now },
    { merge: true }
  );
}

async function deliverSampleInvitePayload(leadId, lead = {}, payload = {}) {
  const { jid, phone } = resolveLeadJidAndPhone(lead);
  const targetPhone = normalizePhoneForWA(phone || cleanLeadPhone(lead?.telefono || '') || phoneFromJid(jid) || '');
  if (!jid || !targetPhone) throw new Error(`Lead sin JID ni teléfono: ${leadId}`);

  const negocioCtx = await resolveNegocioForLead(lead, targetPhone);
  const negocio = negocioCtx.negocioData || {};
  const rawContent = replacePlaceholders(payload?.contenido || payload?.message || '', lead).trim();
  const explicitUrl = /^https?:\/\//i.test(rawContent) ? rawContent : '';
  const sampleUrl = String(payload?.sampleUrl || explicitUrl || buildLinkMuestra(targetPhone)).trim();
  if (!sampleUrl) throw new Error(`No se pudo construir la URL de muestra para ${leadId}`);

  const companyName = String(
    negocio.companyInfo
    || negocio.nombre
    || lead?.nombre
    || lead?.businessName
    || ''
  ).trim();
  const customMessage = rawContent && rawContent !== explicitUrl
    ? (rawContent.includes(sampleUrl) || /https?:\/\//i.test(rawContent) ? rawContent : `${rawContent}\n${sampleUrl}`)
    : '';
  const finalMessage = customMessage || buildSampleInviteMessage({ companyName, sampleUrl });
  const normalizedStageKey = String(payload?.onReadyStageKey || payload?.sampleReadyStageKey || '')
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
  const normalizedTrigger = String(payload?.onReadyTrigger || payload?.sampleReadyTrigger || '').trim();

  const sock = getWhatsAppSock();
  if (!sock) {
    throw createWhatsAppUnavailableError(`WhatsApp no está conectado (estado: ${getConnectionStatus() || 'desconocido'})`);
  }

  const sent = await sendWithRetry(sock, jid, { text: finalMessage, linkPreview: false }, { timeoutMs: 120_000 });
  await persistOutgoing(leadId, {
    content: finalMessage,
    mediaType: 'text',
    waMessageId: sent?.key?.id || '',
    sequenceTrigger: payload?.sequenceTrigger,
    sequenceStep: payload?.sequenceStep,
  });

  const now = new Date();
  const expiresAt = new Date(now.getTime() + 24 * 60 * 60 * 1000);
  await db.collection('leads').doc(leadId).set(
    {
      sampleFlow: {
        enabled: true,
        enabledAt: now,
        source: 'sequence_activate_sample',
        phone: targetPhone,
        sampleUrl,
        mode: 'funnel',
        onReadyTrigger: normalizedTrigger,
        onReadyStageKey: normalizedStageKey,
        expiresAt,
      },
      sampleLinkSentAt: now,
      sampleLinkSentUrl: sampleUrl,
      etiquetas: FieldValue.arrayUnion('SampleLinkSent', 'MuestraActiva'),
    },
    { merge: true }
  );

  await recordWebSalesEvent({
    leadId,
    type: WEB_SALES_EVENTS.SAMPLE_FORM_SENT,
    source: 'sequence',
    timestamp: now,
    metadata: {
      sampleUrl,
      negocioId: negocioCtx.negocioId || '',
      onReadyTrigger: normalizedTrigger,
      onReadyStageKey: normalizedStageKey,
      sequenceTrigger: String(payload?.sequenceTrigger || ''),
      sequenceStep: payload?.sequenceStep ?? null,
      idempotencyKey: `sequence_sample_link_${String(leadId || targetPhone).trim()}`,
    },
  }).catch((eventError) => {
    console.warn('[sequence/activate-sample] webSales event:', eventError?.message || eventError);
  });

  if (negocioCtx.negocioRef) {
    await negocioCtx.negocioRef.set(
      {
        sampleFlowType: 'funnel',
        suppressDefaultFollowups: true,
        sampleEnabledAt: now,
        sampleExpiresAt: expiresAt,
        sampleLinkSentAt: now,
        sampleLinkSentUrl: sampleUrl,
        sampleOnReadyTrigger: normalizedTrigger || FieldValue.delete(),
        sampleOnReadyStageKey: normalizedStageKey || FieldValue.delete(),
        updatedAt: now,
      },
      { merge: true }
    );
  }

  await persistSystemMessage(leadId, `[sequence-sample] muestra activada: ${sampleUrl}`);
}

async function sendWithRetry(sock, jid, message, opts = {}, attempts = 3) {
  let lastErr = null;
  for (let i = 0; i < attempts; i++) {
    try {
      return await sock.sendMessage(jid, message, opts);
    } catch (err) {
      lastErr = err;
      if (markWhatsAppSendFailure(err, sock)) {
        err.code = 'WA_NOT_CONNECTED';
        err.isWaUnavailable = true;
        throw err;
      }
      const msg = String(err?.message || err || '');
      const transient = /timed\s*out|timeout|socket|network|disconnected|aborted|closed/i.test(msg);
      if (!transient || i === attempts - 1) throw err;
      const backoff = (i + 1) * 3000;
      await sleep(backoff);
    }
  }
  throw lastErr;
}

/* ----------------------- definición de secuencias ----------------------- */
const _sequenceDefCache = new Map();
const _sequenceDefCacheTime = new Map();
const SEQUENCE_CACHE_TTL_MS = 5 * 60 * 1000; // 5 minutos
const TRIGGER_FALLBACK = {
  WebPromo: 'LeadWhatsapp',
  webpromo: 'LeadWhatsapp'
};

const isSeqCacheFresh = (key) => {
  const ts = _sequenceDefCacheTime.get(key);
  return typeof ts === 'number' && (Date.now() - ts) < SEQUENCE_CACHE_TTL_MS;
};
const setSeqCache = (key, value) => {
  _sequenceDefCache.set(key, value);
  _sequenceDefCacheTime.set(key, Date.now());
  return value;
};

async function getSequenceDefinition(trigger) {
  if (!trigger) return null;
  const key = String(trigger);
  if (_sequenceDefCache.has(key) && isSeqCacheFresh(key)) return _sequenceDefCache.get(key);

  let seqDoc = await db.collection('secuencias').doc(key).get();
  if (!seqDoc.exists) {
    const q = await db.collection('secuencias')
      .where('trigger', '==', key)
      .limit(1)
      .get();
    if (!q.empty) seqDoc = q.docs[0];
  }
  if (!seqDoc.exists) {
    const builtin = getBuiltinSequenceDefinition(key);
    if (builtin) {
      console.warn(`[getSequenceDefinition] No existe secuencias/${key}. Usando definicion integrada.`);
      return setSeqCache(key, builtin);
    }
    const fallback = TRIGGER_FALLBACK[key];
    if (fallback) {
      console.warn(`[getSequenceDefinition] No existe secuencias/${key}. Usando fallback → ${fallback}`);
      const fb = await getSequenceDefinition(fallback);
      if (fb) {
        const aliasDef = { ...fb, trigger: key, aliasOf: fallback };
        return setSeqCache(key, aliasDef);
      }
    }
    console.warn(`[getSequenceDefinition] No existe secuencias/${key}`);
    return setSeqCache(key, null);
  }
  const data = seqDoc.data() || {};
  const messages = Array.isArray(data.messages) ? data.messages : [];
  const def = { id: seqDoc.id, trigger: data.trigger || key, active: data.active !== false, messages };
  return setSeqCache(key, def);
}

function computeSequenceStepRun(trigger, startTime, index = 0) {
  const seq = _sequenceDefCache.get(trigger);
  if (!seq || !seq.messages || seq.messages.length === 0) return null;
  if (index == null || index >= seq.messages.length) return null;

  const start = toDateSafe(startTime);
  if (!start) return null;

  const msg = seq.messages[index];
  const delayMin = Number(msg?.delay || 0);
  return new Date(start.getTime() + delayMin * 60_000);
}

function computeNextRunForLead(secuencias = []) {
  let nextAt = null;
  for (const seq of secuencias) {
    if (!seq || seq.completed) continue;
    if (seq.status === 'waiting_for_reply' || seq.status === 'paused_for_agent') continue;
    const runAt = computeSequenceStepRun(seq.trigger, seq.startTime, Number(seq.index || 0));
    if (!runAt) continue;
    if (!nextAt || runAt < nextAt) nextAt = runAt;
  }
  return nextAt;
}

// helper: obtener lead
async function _getLead(leadId) {
  const snap = await db.collection('leads').doc(leadId).get();
  return snap.exists ? { id: snap.id, ...(snap.data() || {}) } : null;
}

/* -------------------- programar / cancelar secuencias ------------------- */
export async function scheduleSequenceForLead(leadId, trigger, startAt = new Date(), options = {}) {
  const leadRef = db.collection('leads').doc(leadId);
  const def = await getSequenceDefinition(trigger);
  const normalizedTrigger = String(trigger || '');
  const allowReschedule = options?.allowReschedule === true;
  const debug = options?.debug === true;
  const source = String(options?.source || 'unknown');

  if (!def || def.active === false || !def.messages || def.messages.length === 0) {
    if (debug) {
      console.warn(
        `[scheduleSequenceForLead] skip(no-definition) source=${source} lead=${leadId} trigger=${normalizedTrigger} hasDef=${Boolean(def)} active=${def?.active !== false} steps=${Array.isArray(def?.messages) ? def.messages.length : 0}`
      );
    }
    return 0;
  }

  const startIso = toDateSafe(startAt)?.toISOString?.() || new Date().toISOString();

  const scheduleResult = await db.runTransaction(async (tx) => {
    const leadSnap = await tx.get(leadRef);
    const leadData = leadSnap.exists ? leadSnap.data() || {} : {};

    // No duplicar trigger activo aunque lleguen múltiples eventos en paralelo.
    const secAct = Array.isArray(leadData.secuenciasActivas) ? [...leadData.secuenciasActivas] : [];
    const contextBlock = shouldBlockSequenceByLeadContext(leadData, normalizedTrigger);
    if (contextBlock.blocked) return `blocked:${contextBlock.reason}`;

    if (hasSameTrigger(secAct, normalizedTrigger)) return 'already-active';

    // Regla global: cada trigger se ejecuta una sola vez por lead (histórico).
    const history = Array.isArray(leadData.sequenceDeliveredTriggers)
      ? leadData.sequenceDeliveredTriggers
      : [];
    const sent = leadData.sequenceSentSteps && typeof leadData.sequenceSentSteps === 'object'
      ? leadData.sequenceSentSteps
      : {};
    const hadSentStepsForTrigger = Object.keys(sent).some((k) => k.startsWith(`${normalizedTrigger}:`));

    if (
      !allowReschedule
      && (
        hasTriggerInHistory(history, normalizedTrigger)
        || hadSentStepsForTrigger
      )
    ) {
      return 'already-scheduled';
    }

    const newSeq = {
      trigger: normalizedTrigger,
      startTime: startIso,
      index: 0,
      completed: false
    };
    secAct.push(newSeq);

    // Limpiar pasos enviados previos de este trigger.
    const sentPatch = { ...(leadData.sequenceSentSteps || {}) };
    Object.keys(sentPatch).forEach((k) => {
      if (k.startsWith(`${normalizedTrigger}:`)) delete sentPatch[k];
    });

    const nextAt = computeNextRunForLead(secAct);
    const payload = {
      secuenciasActivas: secAct,
      hasActiveSequences: true,
      sequenceSentSteps: sentPatch,
      // Historial simple para evitar reactivaciones automáticas repetidas.
      sequenceScheduledTriggers: FieldValue.arrayUnion(normalizedTrigger)
    };
    if (nextAt) payload.nextSequenceRunAt = nextAt;

    tx.set(leadRef, payload, { merge: true });
    tx.set(leadRef, { etiquetas: FieldValue.arrayUnion(normalizedTrigger) }, { merge: true });
    return 'scheduled';
  });

  if (scheduleResult !== 'scheduled') {
    if (String(scheduleResult || '').startsWith('blocked:')) {
      console.log(`[scheduleSequenceForLead] trigger '${normalizedTrigger}' bloqueado en ${leadId}: ${scheduleResult}`);
      return 0;
    }
    if (scheduleResult === 'already-scheduled') {
      console.log(`[scheduleSequenceForLead] trigger '${normalizedTrigger}' ya fue programado antes en ${leadId}, se omite.`);
      return 0;
    }
    console.log(`[scheduleSequenceForLead] trigger '${normalizedTrigger}' ya presente en ${leadId}, no se duplica.`);
    return 0;
  }

  if (debug) {
    console.log(
      `[scheduleSequenceForLead] scheduled source=${source} lead=${leadId} trigger=${normalizedTrigger} steps=${def.messages.length} allowReschedule=${allowReschedule}`
    );
  }

  return def.messages.length;
}

export async function cancelSequences(leadId, triggers = []) {
  if (!leadId || !Array.isArray(triggers) || triggers.length === 0) return 0;

  const leadRef = db.collection('leads').doc(leadId);
  const snap = await leadRef.get();
  if (!snap.exists) return 0;

  const data = snap.data() || {};
  const secAct = Array.isArray(data.secuenciasActivas) ? data.secuenciasActivas : [];
  const filtered = secAct.filter(s => !triggers.includes(s?.trigger));

  if (filtered.length === secAct.length) return 0;

  // limpiar pasos enviados de esos triggers
  const sent = { ...(data.sequenceSentSteps || {}) };
  Object.keys(sent).forEach(k => {
    if (triggers.some(t => k.startsWith(`${t}:`))) delete sent[k];
  });

  const nextAt = computeNextRunForLead(filtered);
  const patch = {
    secuenciasActivas: filtered,
    sequenceSentSteps: sent,
    hasActiveSequences: filtered.length > 0
  };
  if (nextAt) patch.nextSequenceRunAt = nextAt;
  else {
    patch.nextSequenceRunAt = FieldValue.delete();
    patch.sequenceSentSteps = FieldValue.delete();
  }
  await leadRef.set(patch, { merge: true });
  return secAct.length - filtered.length;
}

// 🔹 Cancelar TODO lo pendiente de un lead
export async function cancelAllSequences(leadId) {
  if (!leadId) return 0;

  const leadRef = db.collection('leads').doc(leadId);
  await leadRef.set({
    hasActiveSequences: false,
    secuenciasActivas: [],
    nextSequenceRunAt: FieldValue.delete(),
    sequenceSentSteps: FieldValue.delete(),
    sequenceLock: FieldValue.delete()
  }, { merge: true });
  return 1;
}

// 🔹 Pausar / reanudar por lead (manual o por UI)
export async function pauseSequences(leadId) {
  if (!leadId) return false;
  await db.collection('leads').doc(leadId).set({ seqPaused: true }, { merge: true });
  return true;
}
export async function resumeSequences(leadId) {
  if (!leadId) return false;
  await db.collection('leads').doc(leadId).set({ seqPaused: false }, { merge: true });
  return true;
}

/* -------------------------- entrega de mensajes ------------------------- */

async function deliverPayload(leadId, payload) {
  const leadSnap = await db.collection('leads').doc(leadId).get();
  if (!leadSnap.exists) throw new Error(`Lead no existe: ${leadId}`);

  const lead = await enrichLeadSequenceLinks(leadId, { id: leadSnap.id, ...leadSnap.data() });

  // Paso "disparar secuencia": no envía mensaje, encadena otra secuencia.
  // Permite, p.ej., que WebEnviada arranque CierrePost al terminar.
  const stepTypeRaw = normType(payload?.type || '');
  if (stepTypeRaw === 'secuencia' || stepTypeRaw === 'trigger' || stepTypeRaw === 'disparar_secuencia') {
    const targetTrigger = String(payload?.contenido || payload?.trigger || '').trim();
    if (targetTrigger) {
      await scheduleSequenceForLead(leadId, targetTrigger, new Date(), { allowReschedule: true });
      await persistSystemMessage(leadId, `[sequence-chain] disparada secuencia '${targetTrigger}'`);
      console.log(`[SEQ] chain → lead=${leadId} dispara '${targetTrigger}'`);
    } else {
      console.warn(`[SEQ] chain sin trigger destino en lead=${leadId}`);
    }
    return;
  }

  if (
    stepTypeRaw === 'activarmuestra'
    || stepTypeRaw === 'enviarmuestra'
    || stepTypeRaw === 'muestra'
    || stepTypeRaw === 'samplelink'
    || stepTypeRaw === 'sendsample'
  ) {
    await deliverSampleInvitePayload(leadId, lead, payload);
    return;
  }

  const { jid, phone } = resolveLeadJidAndPhone(lead);
  if (!jid) throw new Error(`Lead sin JID ni teléfono: ${leadId}`);

  const rawType = (payload?.type || 'texto');
  const type = resolveType(rawType); // ⬅️ normalizado
  const contenido = payload?.contenido || payload?.message || '';
  const seconds = Number.isFinite(+payload?.seconds) ? +payload.seconds : null;
  const sequenceMeta = {
    sequenceTrigger: String(payload?.sequenceTrigger || '').trim(),
    sequenceStep: payload?.sequenceStep ?? null,
  };

  const sock = getWhatsAppSock();
  if (!sock) {
    throw createWhatsAppUnavailableError(`WhatsApp no está conectado (estado: ${getConnectionStatus() || 'desconocido'})`);
  }

  console.log(`[SEQ] dispatch → ${jid} type=${type} delay? (payload no incluye delay)`);
  switch (type) {
    case 'texto': {
      const text = replacePlaceholders(contenido, lead).trim();
      if (text) {
        const sent = await sendWithRetry(sock, jid, { text, linkPreview: false }, { timeoutMs: 120_000 });
        await persistOutgoing(leadId, { content: text, mediaType: 'text', waMessageId: sent?.key?.id || '', ...sequenceMeta });
      }
      break;
    }

    case 'formulario': {
      const text = replacePlaceholders(contenido, lead).trim();
      if (text) {
        const sent = await sendWithRetry(sock, jid, { text, linkPreview: false }, { timeoutMs: 120_000 });
        await persistOutgoing(leadId, { content: text, mediaType: 'text', waMessageId: sent?.key?.id || '', ...sequenceMeta });
      }
      break;
    }

   case 'audio': {
      const src = replacePlaceholders(contenido, lead).trim();

      const ptt = payload?.ptt === true || String(payload?.ptt).toLowerCase() === 'true' || true;
      const forwarded = payload?.forwarded === true || String(payload?.forwarded).toLowerCase() === 'true';

      if (src) {
        const audioSource = /^https?:/i.test(src) ? { url: src } : src;
        // sendAudioMessage permite jid o teléfono normalizado
        let sent = false;
        let lastErr = null;
        for (let i = 0; i < 3 && !sent; i++) {
          try {
            sent = await sendAudioMessage(jid, audioSource, { ptt, forwarded });
          } catch (err) {
            lastErr = err;
            const msg = String(err?.message || err || '');
            const transient = /timed\s*out|timeout|socket|network|disconnected|aborted/i.test(msg);
            if (!transient || i === 2) throw err;
            await sleep((i + 1) * 3000);
          }
        }
        await persistOutgoing(leadId, { content: '', mediaType: 'audio', mediaUrl: src, waMessageId: sent?.key?.id || '', ...sequenceMeta });
      }
      break;
    }



    case 'imagen': {
      const url = replacePlaceholders(contenido, lead).trim();
      if (url) {
        const sent = await sendWithRetry(sock, jid, { image: { url } }, { timeoutMs: 120_000 });
        await persistOutgoing(leadId, { content: '', mediaType: 'image', mediaUrl: url, waMessageId: sent?.key?.id || '', ...sequenceMeta });
      }
      break;
    }

    case 'video': {
      const url = replacePlaceholders(contenido, lead).trim();
      if (url) {
        const sent = await sendWithRetry(sock, jid, { video: { url } }, { timeoutMs: 120_000 });
        await persistOutgoing(leadId, { content: '', mediaType: 'video', mediaUrl: url, waMessageId: sent?.key?.id || '', ...sequenceMeta });
      }
      break;
    }

    case 'videonota': { // ← incluye 'video_note', 'video-note', 'ptv', etc. por normalización
      const url = replacePlaceholders(contenido, lead).trim();
      console.log(`[SEQ] videonota → ${jid} url=${url || '(vacío)'} seconds=${seconds ?? 'n/a'}`);
      if (url) {
        let sent = false;
        let lastErr = null;
        for (let i = 0; i < 3 && !sent; i++) {
          try {
            sent = await sendVideoNote(phone || jid, url, seconds);
          } catch (err) {
            lastErr = err;
            const msg = String(err?.message || err || '');
            const transient = /timed\s*out|timeout|socket|network|disconnected|aborted/i.test(msg);
            if (!transient || i === 2) throw err;
            await sleep((i + 1) * 3000);
          }
        }
        await persistOutgoing(leadId, { content: '', mediaType: 'video_note', mediaUrl: url, waMessageId: sent?.key?.id || '', ...sequenceMeta });
      }
      break;
    }

    default: {
      // fallback a texto
      const text = replacePlaceholders(contenido, lead).trim();
      if (text) {
        const sent = await sendWithRetry(sock, jid, { text, linkPreview: false }, { timeoutMs: 120_000 });
        await persistOutgoing(leadId, { content: text, mediaType: 'text', waMessageId: sent?.key?.id || '', ...sequenceMeta });
      } else {
        console.warn(`[SEQ] tipo no soportado: ${rawType} (normalizado=${type})`);
      }
    }
  }
}

/* ----------------------------- procesar cola ---------------------------- */
/**
 * Procesa jobs pendientes cuya dueAt <= ahora.
 * Orden total: dueAt ASC, idx ASC, createdAt ASC.
 * Respeta:
 *  - Pausa por lead (seqPaused)
 *  - Paro duro por etiqueta (Compro / DetenerSecuencia / StopSequences)
 */
export async function processQueue({ batchSize = 100, shard = null } = {}) {
  const now = new Date();

  let q = db.collection('sequenceQueue')
    .where('status', '==', 'pending')
    .where('dueAt', '<=', now)
    .orderBy('dueAt', 'asc')
    .limit(batchSize);

  if (shard !== null) q = q.where('shard', '==', shard);

  const snap = await q.get();
  if (snap.empty) return 0;

  // caches para no golpear Firestore por job
  const leadCache = new Map();   // leadId -> leadData
  const stopCache = new Map();   // leadId -> 'paused' | 'stopped' | null

  // Orden determinista adicional por idx y createdAt
  const jobs = snap.docs
    .map(d => ({ id: d.id, ref: d.ref, ...d.data() }))
    .sort((a, b) => {
      const da = a.dueAt?.toMillis?.() ?? +new Date(a.dueAt);
      const dbt = b.dueAt?.toMillis?.() ?? +new Date(b.dueAt);
      if (da !== dbt) return da - dbt;
      if ((a.idx ?? 0) !== (b.idx ?? 0)) return (a.idx ?? 0) - (b.idx ?? 0);
      const ca = a.createdAt?.toMillis?.() ?? Number.MAX_SAFE_INTEGER;
      const cb = b.createdAt?.toMillis?.() ?? Number.MAX_SAFE_INTEGER;
      return ca - cb;
    });

  for (const job of jobs) {
    try {
      if (job.source === 'business-unit') continue; // Delivered exclusively by the unit agent, using its captured channel.
      const isReminderJob = String(job?.jobType || '').toLowerCase() === 'reminder';

      // obtener estado del lead (cacheado)
      let lead = leadCache.get(job.leadId);
      if (!lead || job.source === 'agent-reminder' || job.jobType === 'ai_followup') {
        lead = await _getLead(job.leadId);
        leadCache.set(job.leadId, lead);
      }
      if (!lead) {
        // si el lead no existe, marca error y sigue
        await job.ref.update({
          status: 'error',
          processedAt: FieldValue.serverTimestamp(),
          error: 'Lead no existe'
        });
        continue;
      }

      // Archived contacts never execute queued jobs, including old reminders.
      if (lead.archived || lead.isArchived || lead.archivedAt) {
        await job.ref.update({ status: 'canceled', processedAt: FieldValue.serverTimestamp(), error: 'Lead archivado' });
        continue;
      }

      if (sharedUnitId(lead) !== 'web' || lead.communicationOptOut) {
        await job.ref.update({ dueAt: new Date(Date.now() + 86400000) });
        continue;
      }

      // ¿pausado o parado?
      let stopState = stopCache.get(job.leadId);
      if (!stopState) {
        const etiquetas = Array.isArray(lead.etiquetas) ? lead.etiquetas : [];
        const hasHardStop =
          etiquetas.includes('Compro') ||
          etiquetas.includes('DetenerSecuencia') ||
          etiquetas.includes('StopSequences') ||
          lead.stopSequences === true;

        if (hasHardStop) stopState = 'stopped';
        else if (lead.seqPaused || lead.sampleAgent?.enabled === true) stopState = 'paused';
        else stopState = null;

        stopCache.set(job.leadId, stopState);
      }

      if (!isReminderJob) {
        if (stopState === 'paused') {
          await job.ref.update({
            status: 'paused',
            processedAt: FieldValue.serverTimestamp()
          });
          continue;
        }

        if (stopState === 'stopped') {
          // marca este job como cancelado y borra el resto pendientes del lead
          await job.ref.update({
            status: 'canceled',
            processedAt: FieldValue.serverTimestamp(),
            error: 'Lead con stop flag/etiqueta'
          });
          // cancelar todo lo demás una sola vez por lead
          if (!lead._allCanceledOnce) {
            await cancelAllSequences(job.leadId).catch(() => {});
            lead._allCanceledOnce = true;
            leadCache.set(job.leadId, lead);
          }
          continue;
        }
      }

      if (job.jobType === 'ai_followup' && job.createdAt && timeMs(lead.lastInboundAt) > timeMs(job.createdAt)) {
        await job.ref.update({ status: 'canceled', processedAt: FieldValue.serverTimestamp(), error: 'La conversación cambió desde la programación' });
        continue;
      }
      const reminderAction = reminderQueueAction(lead, job);
      if (reminderAction.cancel) {
        await job.ref.update({ status: 'canceled', processedAt: FieldValue.serverTimestamp() });
        await finishConversationReminder({ db, leadId: job.leadId, reminderId: job.id, status: 'canceled' });
        continue;
      }
      if (reminderAction.holdUntil) {
        await job.ref.update({ dueAt: reminderAction.holdUntil });
        continue;
      }

      // entrega normal
      await deliverPayload(job.leadId, job.payload);

      await job.ref.update({
        status: 'sent',
        processedAt: FieldValue.serverTimestamp()
      });
      if (job.source === 'agent-reminder') await finishConversationReminder({ db, leadId: job.leadId, reminderId: job.id, status: 'sent' });

      const leadPatch = {
        lastMessageAt: FieldValue.serverTimestamp(),
        lastOutboundAt: FieldValue.serverTimestamp(),
      };
      const jobType = String(job?.jobType || '').toLowerCase();
      if (jobType === 'ai_followup') {
        leadPatch['aiFollowup.lastSentAt'] = FieldValue.serverTimestamp();
        leadPatch['aiFollowup.lastCampaignStatus'] = 'sent';
        leadPatch['aiFollowup.lastCampaignSource'] = String(job?.source || 'always-on-reactivation');
        leadPatch['aiFollowup.lastCampaignId'] = String(job?.campaign?.id || '');
        leadPatch['aiFollowup.lastVariationKey'] = String(job?.campaign?.variationKey || '');
        leadPatch['aiFollowup.lastContextKey'] = String(job?.campaign?.contextKey || '');
        leadPatch['aiFollowup.lastMessagePreview'] = String(job?.payload?.contenido || '').trim().slice(0, 220);
        leadPatch['aiFollowup.nextAiTouchAt'] = FieldValue.delete();
        leadPatch['aiFollowup.touchCount'] = FieldValue.increment(1);
      }

      const leadRef = db.collection('leads').doc(job.leadId);
      try {
        await leadRef.update(leadPatch);
      } catch {
        await leadRef.set(leadPatch, { merge: true });
      }

      await sleep(350);
    } catch (err) {
      const msg = String(err?.message || err);
      console.error(`[QUEUE] error job=${job.id}: ${msg}`);

      if (isWhatsAppUnavailableError(err)) {
        const retryCount = Number(job.retry || 0);
        await job.ref.update({
          status: 'pending',
          dueAt: new Date(Date.now() + WA_UNAVAILABLE_RETRY_MS),
          retry: retryCount + 1,
          error: msg,
          processedAt: FieldValue.serverTimestamp()
        });
        console.log(`[QUEUE] ↻ WhatsApp desconectado; job=${job.id} reprogramado en ${WA_UNAVAILABLE_RETRY_MS}ms`);
        continue;
      }

      // Reintento simple para errores transitorios de conexión/socket
      const transient = /socket|terminated|timed out|econn|network|disconnected|closed/i.test(msg);
      const retryCount = Number(job.retry || 0);

      if (transient && retryCount < 3) {
        const delayMs = (retryCount + 1) * 15000; // 15s, 30s, 45s
        await job.ref.update({
          status: 'pending',
          dueAt: new Date(Date.now() + delayMs),
          retry: retryCount + 1,
          error: msg,
          processedAt: FieldValue.serverTimestamp()
        });
        console.log(`[QUEUE] ↻ reprogramado job=${job.id} en ${delayMs}ms (retry=${retryCount + 1})`);
      } else {
        await job.ref.update({
          status: 'error',
          processedAt: FieldValue.serverTimestamp(),
          error: msg
        });
      }
    }
  }

  return jobs.length;
}

/* ------------------ nuevo motor de secuencias por lead ------------------ */

function normalizeSecuencias(raw) {
  if (!Array.isArray(raw)) return [];
  return raw
    .map(s => ({
      trigger: s?.trigger,
      startTime: s?.startTime || s?.start_time || s?.startedAt || s?.start || s?.createdAt,
      index: Number.isFinite(+s?.index) ? +s.index : 0,
      completed: !!s?.completed,
      status: String(s?.status || (s?.waitingForReply ? 'waiting_for_reply' : 'running')).trim() || 'running'
    }))
    .filter(s => !!s.trigger);
}

function shouldHardStopAutomation(lead = {}) {
  const queueStatus = String(lead?.queue?.status || '').trim();
  const status = String(lead?.estado || '').trim().toLowerCase();
  const tags = Array.isArray(lead?.etiquetas) ? lead.etiquetas.map((tag) => String(tag || '').trim().toLowerCase()) : [];
  return lead.archived === true || lead.isArchived === true || Boolean(lead.archivedAt)
    || queueStatus === 'claimed'
    || lead?.sampleAgent?.enabled === true
    || status === 'compro'
    || status === 'cliente'
    || status === 'no interesado'
    || lead?.stopSequences === true
    || lead?.salesBrainHumanControl === true
    || lead?.humanControl === true
    || tags.includes('detenersecuencia')
    || tags.includes('stopsequences');
}

function shouldPauseAutomationForSales(lead = {}) {
  return shouldHardStopAutomation(lead);
}

async function recordSequencePausedForAgent(leadRef, leadId, reason = 'sales_queue') {
  await leadRef.collection('salesActivity').add({
    type: 'sequence_paused',
    agentId: String((await leadRef.get()).data()?.salesOwner || ''),
    createdAt: FieldValue.serverTimestamp(),
    metadata: { reason },
  }).catch(() => {});
  await persistSystemMessage(leadId, `[sequence] pausada por atencion comercial: ${reason}`).catch(() => {});
}

async function takeSequenceLock(leadRef) {
  const nowMs = Date.now();
  return db.runTransaction(async (tx) => {
    const snap = await tx.get(leadRef);
    if (!snap.exists) return { ok: false, data: null };
    const data = snap.data() || {};
    const lockTs = toDateSafe(data.sequenceLock);
    if (lockTs && (nowMs - lockTs.getTime()) < SEQUENCE_LOCK_TTL_MS) {
      return { ok: false, data };
    }
    tx.update(leadRef, { sequenceLock: Timestamp.now() });
    return { ok: true, data };
  });
}

async function releaseSequenceLock(leadRef) {
  await leadRef.set({ sequenceLock: FieldValue.delete() }, { merge: true }).catch(() => {});
}

async function persistSystemMessage(leadId, content) {
  try {
    await db.collection('leads').doc(leadId).collection('messages').add({
      sender: 'system',
      content,
      timestamp: new Date()
    });
  } catch (err) {
    console.warn('[persistSystemMessage] no se pudo guardar:', err?.message || err);
  }
}

async function disableLeadSequencesMissingTarget(leadRef, leadData = {}, reason = '', activeSequences = null, sentSteps = null) {
  const safeReason = String(reason || 'Lead sin JID ni teléfono').trim();
  const blockedSequences = normalizeSecuencias(activeSequences || leadData?.secuenciasActivas);
  await leadRef.set({
    hasActiveSequences: false,
    secuenciasActivas: [],
    nextSequenceRunAt: FieldValue.delete(),
    sequenceSentSteps: FieldValue.delete(),
    sequenceBlockedReason: 'missing_destination',
    sequenceBlockedDetail: safeReason,
    sequenceBlockedAt: Timestamp.now(),
    sequenceBlockedMeta: {
      jid: String(leadData?.jid || ''),
      resolvedJid: String(leadData?.resolvedJid || ''),
      telefono: cleanLeadPhone(leadData?.telefono || ''),
      lidJid: String(leadData?.lidJid || ''),
    },
    ...(blockedSequences.length ? { sequenceBlockedSequences: blockedSequences } : {}),
    ...(sentSteps && typeof sentSteps === 'object' && Object.keys(sentSteps).length
      ? { sequenceBlockedSentSteps: sentSteps }
      : {}),
  }, { merge: true });
}

export async function processLeadSequences(leadId) {
  const leadRef = db.collection('leads').doc(leadId);
  const lock = await takeSequenceLock(leadRef);
  if (!lock.ok) return { processed: 0, reason: 'locked' };

  let processed = 0;
  try {
    const snap = await leadRef.get();
    if (!snap.exists) return { processed: 0, reason: 'missing' };

    const data = { id: snap.id, ...(snap.data() || {}) };
    if (data.archived || data.isArchived || data.archivedAt) return { processed: 0, reason: 'archived' };
    const commitment = pendingPromiseAt(data);
    if (commitment > Date.now()) {
      await leadRef.update({ nextSequenceRunAt: Timestamp.fromMillis(commitment) });
      return { processed: 0, reason: 'agent_commitment' };
    }
    let secuencias = normalizeSecuencias(data.secuenciasActivas);
    let sentSteps = { ...(data.sequenceSentSteps || {}) };
    let deliveredHistory = Array.isArray(data.sequenceDeliveredTriggers)
      ? [...data.sequenceDeliveredTriggers]
      : [];
    const formCompleted = hasLeadCompletedForm(data);
    const blockedByContext = [];
    secuencias = secuencias.filter((seq) => {
      if (!seq || seq.completed) return false;
      const contextBlock = shouldBlockSequenceByLeadContext(data, seq.trigger);
      if (!contextBlock.blocked) return true;
      blockedByContext.push({ trigger: seq.trigger, reason: contextBlock.reason });
      return false;
    });

    if (blockedByContext.length > 0) {
      const nextAtAfterBlock = computeNextRunForLead(secuencias);
      const blockPatch = {
        secuenciasActivas: secuencias,
        hasActiveSequences: secuencias.length > 0,
        sequenceBlockedReason: blockedByContext[0]?.reason || 'sequence_context_block',
        sequenceBlockedAt: Timestamp.now(),
      };
      if (nextAtAfterBlock) blockPatch.nextSequenceRunAt = nextAtAfterBlock;
      else blockPatch.nextSequenceRunAt = FieldValue.delete();
      await leadRef.set(blockPatch, { merge: true });
      for (const blocked of blockedByContext) {
        await persistSystemMessage(
          leadId,
          `[sequence] bloqueada por contexto: ${blocked.trigger} (${blocked.reason})`
        ).catch(() => {});
      }
    }

    if (shouldPauseAutomationForSales(data)) {
      const paused = secuencias.map((seq) => (
        seq.completed || seq.status === 'waiting_for_reply'
          ? seq
          : { ...seq, status: 'paused_for_agent', pausedAt: new Date().toISOString() }
      ));
      await leadRef.set({
        secuenciasActivas: paused,
        hasActiveSequences: paused.some((seq) => seq?.completed !== true && seq?.status !== 'paused_for_agent'),
        nextSequenceRunAt: FieldValue.delete(),
        sequencePausedReason: 'sales_queue',
        sequencePausedAt: Timestamp.now(),
      }, { merge: true });
      await recordSequencePausedForAgent(leadRef, leadId, 'sales_queue');
      return { processed: 0, reason: 'paused_for_agent' };
    }

    if (!secuencias.length) {
      await leadRef.set({
        secuenciasActivas: [],
        nextSequenceRunAt: FieldValue.delete(),
        sequenceSentSteps: FieldValue.delete(),
        hasActiveSequences: false
      }, { merge: true });
      return { processed: 0, reason: 'empty' };
    }

    const destination = resolveLeadJidAndPhone(data);
    if (!destination?.jid) {
      console.warn(
        `[processLeadSequences] skip(missing-destination) lead=${leadId} telefono=${String(data?.telefono || '')} jid=${String(data?.jid || '')} resolvedJid=${String(data?.resolvedJid || '')}`
      );
      await disableLeadSequencesMissingTarget(
        leadRef,
        data,
        `Lead sin JID ni teléfono: ${leadId}`,
        secuencias,
        sentSteps
      );
      await persistSystemMessage(leadId, '[sequence] pausada: destino WhatsApp no resoluble');
      return { processed: 0, reason: 'missing_destination' };
    }

    const now = new Date();

    let stopProcessingSequences = false;
    let dueStepsProcessedThisRun = 0;

    for (const seq of secuencias) {
      if (stopProcessingSequences) break;
      if (seq.completed) continue;
      if (seq.status === 'waiting_for_reply' || seq.status === 'paused_for_agent') continue;
      if (formCompleted && shouldStopTriggerAfterForm(seq.trigger)) {
        seq.completed = true;
        continue;
      }
      const def = await getSequenceDefinition(seq.trigger);
      if (!def || def.active === false || !def.messages || def.messages.length === 0) {
        console.warn(
          `[processLeadSequences] skip(invalid-definition) lead=${leadId} trigger=${String(seq.trigger || '')} hasDef=${Boolean(def)} active=${def?.active !== false} steps=${Array.isArray(def?.messages) ? def.messages.length : 0}`
        );
        seq.completed = true;
        continue;
      }

      while (
        !seq.completed
        && seq.status !== 'waiting_for_reply'
        && seq.status !== 'paused_for_agent'
        && dueStepsProcessedThisRun < MAX_DUE_SEQUENCE_STEPS_PER_RUN
      ) {
        const runAt = computeSequenceStepRun(seq.trigger, seq.startTime, seq.index);
        if (!runAt) {
          seq.completed = true;
          break;
        }
        if (runAt > now) break; // aún no vence

        const stepKey = `${seq.trigger}:${seq.index}`;
        if (sentSteps[stepKey]) {
          seq.index += 1;
          if (seq.index >= def.messages.length) seq.completed = true;
          continue;
        }

        const msg = def.messages[seq.index] || {};
        const payloadMeta = {
          sequenceTrigger: seq.trigger,
          sequenceStep: seq.index,
        };
        const stepType = normType(msg?.type || '');
        const isQuestionStep = stepType === 'question';
        const payload = isQuestionStep
          ? { ...msg, ...payloadMeta, type: 'texto', contenido: msg.contenido || msg.message || '' }
          : { ...msg, ...payloadMeta };
        await deliverPayload(leadId, payload);
        processed += 1;
        dueStepsProcessedThisRun += 1;
        sentSteps[stepKey] = Timestamp.now();
        if (!hasTriggerInHistory(deliveredHistory, seq.trigger)) {
          deliveredHistory.push(seq.trigger);
        }
        await persistSystemMessage(leadId, `[sequence:${seq.trigger}] step ${seq.index} enviado`);

        if (isQuestionStep && msg.waitForReply === true) {
          seq.status = 'waiting_for_reply';
          await leadRef.set({
            sequenceQuestionPending: {
              status: 'waiting_for_reply',
              trigger: seq.trigger,
              index: seq.index,
              saveTo: String(msg.saveTo || '').trim() || null,
              objective: String(msg.objective || '').trim() || null,
              askedAt: Timestamp.now(),
            },
          }, { merge: true });
          stopProcessingSequences = true;
          break;
        }

        seq.index += 1;
        if (seq.index >= def.messages.length) seq.completed = true;
      }

      if (dueStepsProcessedThisRun >= MAX_DUE_SEQUENCE_STEPS_PER_RUN) {
        console.warn(
          `[processLeadSequences] limite de pasos vencidos alcanzado lead=${leadId} max=${MAX_DUE_SEQUENCE_STEPS_PER_RUN}`
        );
        break;
      }
    }

    // limpiar completados
    secuencias = secuencias.filter(s => !s.completed);
    const nextAt = computeNextRunForLead(secuencias);

    const patch = {
      secuenciasActivas: secuencias,
      hasActiveSequences: secuencias.length > 0,
      sequenceSentSteps: sentSteps
    };
    if (deliveredHistory.length > 0 || Array.isArray(data.sequenceDeliveredTriggers)) {
      patch.sequenceDeliveredTriggers = deliveredHistory;
    }
    if (nextAt) patch.nextSequenceRunAt = nextAt;
    else {
      patch.nextSequenceRunAt = FieldValue.delete();
      patch.sequenceSentSteps = FieldValue.delete();
    }
    await leadRef.set(patch, { merge: true });
    return { processed, nextAt };
  } finally {
    await releaseSequenceLock(leadRef);
  }
}

export async function processSequenceLeadsBatch({ limit = MAX_SEQUENCE_BATCH } = {}) {
  const now = new Date();
  const snap = await db.collection('leads')
    .where('nextSequenceRunAt', '<=', now)
    .orderBy('nextSequenceRunAt', 'asc')
    .limit(limit)
    .get();

  if (snap.empty) return 0;

  let total = 0;
  for (const doc of snap.docs) {
    try {
      const res = await processLeadSequences(doc.id);
      total += res?.processed || 0;
    } catch (err) {
      const msg = String(err?.message || err || '');
      console.error('[processSequenceLeadsBatch] error:', msg);

      if (/Lead sin JID ni teléfono/i.test(msg)) {
        const leadData = doc.data() || {};
        await disableLeadSequencesMissingTarget(doc.ref, leadData, msg, leadData.secuenciasActivas, leadData.sequenceSentSteps).catch(() => {});
        await persistSystemMessage(doc.id, '[sequence] desactivada automáticamente por destino inválido').catch(() => {});
      }
    }
  }
  return total;
}

const scanLegacySequenceLeads = createLegacySequenceScanner(db);

export async function hydrateNextSequenceRun({ limit = 50 } = {}) {
  const snap = await scanLegacySequenceLeads(limit);

  if (snap.empty) return 0;
  let updated = 0;
  for (const doc of snap.docs) {
    const data = doc.data() || {};
    if (data.archived || data.isArchived || data.archivedAt) continue;
    const secuencias = normalizeSecuencias(data.secuenciasActivas);
    if (!secuencias.length) continue;
    for (const seq of secuencias) {
      if (!_sequenceDefCache.has(seq.trigger) || !isSeqCacheFresh(seq.trigger)) {
        await getSequenceDefinition(seq.trigger);
      }
    }
    const nextAt = computeNextRunForLead(secuencias);
    if (!nextAt) continue;
    if (sameMinute(data.nextSequenceRunAt, nextAt)) continue;
    await doc.ref.set({ nextSequenceRunAt: nextAt }, { merge: true });
    updated += 1;
  }
  return updated;
}

function recoverBlockedSequencesFromLead(leadData = {}) {
  const blocked = normalizeSecuencias(leadData.sequenceBlockedSequences);
  if (blocked.length > 0) return blocked;
  return [];
}

function resumePausedSequencesForAutomation(leadData = {}) {
  const sequences = normalizeSecuencias(leadData.secuenciasActivas);
  if (!sequences.length) return [];
  return sequences.map((seq) => (
    seq?.status === 'paused_for_agent'
      ? { ...seq, status: 'running', resumedAt: new Date().toISOString() }
      : seq
  ));
}

function getSequenceRepairDiagnostic(leadData = {}) {
  const sequences = normalizeSecuencias(leadData.secuenciasActivas);
  const blockedSequences = normalizeSecuencias(leadData.sequenceBlockedSequences);
  const destination = resolveLeadJidAndPhone(leadData);
  return {
    hasDestination: Boolean(destination?.jid),
    destination: destination?.jid || '',
    sequenceBlockedReason: String(leadData.sequenceBlockedReason || ''),
    sequencePausedReason: String(leadData.sequencePausedReason || ''),
    activeSequences: sequences.map((seq) => ({
      trigger: seq.trigger,
      index: seq.index,
      status: seq.status,
      completed: seq.completed,
    })),
    blockedSequences: blockedSequences.map((seq) => ({
      trigger: seq.trigger,
      index: seq.index,
      status: seq.status,
      completed: seq.completed,
    })),
    hasNextRun: Boolean(leadData.nextSequenceRunAt),
    hardStop: shouldHardStopAutomation(leadData),
  };
}

async function prepareSequencesForRun(sequences = []) {
  for (const seq of sequences) {
    if (!_sequenceDefCache.has(seq.trigger) || !isSeqCacheFresh(seq.trigger)) {
      await getSequenceDefinition(seq.trigger);
    }
  }
  return computeNextRunForLead(sequences) || new Date();
}

export async function repairLeadSequence(leadId, { source = 'manual' } = {}) {
  const safeLeadId = String(leadId || '').trim();
  if (!safeLeadId) {
    throw new Error('Falta leadId para reparar la secuencia.');
  }

  const leadRef = db.collection('leads').doc(safeLeadId);
  const snap = await leadRef.get();
  if (!snap.exists) {
    throw new Error('Lead no encontrado.');
  }

  const data = { id: snap.id, ...(snap.data() || {}) };
  const before = getSequenceRepairDiagnostic(data);
  if (before.hardStop) {
    return {
      success: true,
      repaired: false,
      issue: 'hard_stop',
      message: 'No se reactivó porque el lead tiene control humano, cliente/compró/no interesado o stop.',
      before,
    };
  }

  const destination = resolveLeadJidAndPhone(data);
  if (!destination?.jid) {
    return {
      success: true,
      repaired: false,
      issue: 'missing_destination_unresolved',
      message: 'El lead sigue sin destino de WhatsApp resoluble.',
      before,
    };
  }

  let issue = '';
  let sequences = normalizeSecuencias(data.secuenciasActivas);
  let patch = null;

  if (String(data.sequenceBlockedReason || '') === 'missing_destination') {
    const restored = recoverBlockedSequencesFromLead(data);
    if (restored.length > 0) {
      sequences = restored;
      const nextAt = await prepareSequencesForRun(sequences);
      patch = {
        secuenciasActivas: sequences,
        hasActiveSequences: true,
        nextSequenceRunAt: nextAt,
        sequenceSentSteps: data.sequenceBlockedSentSteps || data.sequenceSentSteps || {},
        sequenceRecoveredAt: Timestamp.now(),
        sequenceRecoveredReason: `${source}_missing_destination`,
        sequenceBlockedReason: FieldValue.delete(),
        sequenceBlockedDetail: FieldValue.delete(),
        sequenceLock: FieldValue.delete(),
      };
      issue = 'missing_destination';
    }
  }

  if (!patch && (String(data.sequencePausedReason || '') === 'sales_queue' || sequences.some((seq) => seq.status === 'paused_for_agent'))) {
    sequences = resumePausedSequencesForAutomation(data);
    if (sequences.length > 0) {
      const nextAt = await prepareSequencesForRun(sequences);
      patch = {
        secuenciasActivas: sequences,
        hasActiveSequences: true,
        nextSequenceRunAt: nextAt,
        sequenceResumedAt: Timestamp.now(),
        sequenceResumedReason: `${source}_sales_queue`,
        sequencePausedReason: FieldValue.delete(),
        sequenceLock: FieldValue.delete(),
      };
      issue = String(data.sequencePausedReason || '') === 'sales_queue'
        ? 'sales_queue'
        : 'paused_for_agent';
    }
  }

  if (!patch && sequences.length > 0) {
    const nextAt = await prepareSequencesForRun(sequences);
    if (nextAt) {
      patch = {
        secuenciasActivas: sequences,
        hasActiveSequences: true,
        nextSequenceRunAt: nextAt,
        sequenceHydratedAt: Timestamp.now(),
        sequenceHydratedReason: `${source}_missing_next_run`,
        sequenceLock: FieldValue.delete(),
      };
      issue = data.nextSequenceRunAt ? 'active_sequence_requeued' : 'missing_next_run';
    }
  }

  if (!patch) {
    return {
      success: true,
      repaired: false,
      issue: 'no_repair_strategy',
      message: 'No hay secuencia activa, snapshot bloqueado o pausa recuperable para este lead.',
      before,
    };
  }

  await leadRef.set(patch, { merge: true });
  await persistSystemMessage(safeLeadId, `[sequence] reparación manual aplicada: ${issue}`).catch(() => {});

  const processResult = await processLeadSequences(safeLeadId).catch((error) => ({
    processed: 0,
    error: error?.message || String(error),
  }));
  const afterSnap = await leadRef.get();
  const after = getSequenceRepairDiagnostic({ id: afterSnap.id, ...(afterSnap.data() || {}) });

  return {
    success: true,
    repaired: true,
    issue,
    processed: Number(processResult?.processed || 0),
    processResult,
    before,
    after,
  };
}

export async function pauseLegacyRecoveredMissingDestinationSequences({ limit = 50 } = {}) {
  const snap = await db.collection('leads')
    .where('sequenceRecoveredReason', '==', 'missing_destination_resolved')
    .limit(limit)
    .get();

  if (snap.empty) return 0;

  let paused = 0;
  for (const doc of snap.docs) {
    const data = doc.data() || {};
    const hadReliableSnapshot = normalizeSecuencias(data.sequenceBlockedSequences).length > 0;
    const blockedToday = isTodayOrNewerTimestamp(data.sequenceBlockedAt);
    const activeSequences = normalizeSecuencias(data.secuenciasActivas);
    if ((hadReliableSnapshot && blockedToday) || activeSequences.length === 0) continue;

    await doc.ref.set({
      secuenciasActivas: [],
      hasActiveSequences: false,
      nextSequenceRunAt: FieldValue.delete(),
      sequenceRecoveryPausedAt: Timestamp.now(),
      sequenceRecoveryPausedReason: hadReliableSnapshot
        ? 'missing_destination_recovery_not_from_today'
        : 'legacy_missing_destination_without_snapshot',
    }, { merge: true });
    await persistSystemMessage(doc.id, '[sequence] recuperación legacy pausada: no había snapshot confiable');
    paused += 1;
  }

  return paused;
}

export async function recoverMissingDestinationSequences({ limit = 50, scanLimit = Math.max(limit * 20, 100) } = {}) {
  const snap = await db.collection('leads')
    .where('sequenceBlockedReason', '==', 'missing_destination')
    .limit(scanLimit)
    .get();

  if (snap.empty) return 0;

  let recovered = 0;
  for (const doc of snap.docs) {
    if (recovered >= limit) break;
    const data = { id: doc.id, ...(doc.data() || {}) };
    if (!isTodayOrNewerTimestamp(data.sequenceBlockedAt)) continue;
    const destination = resolveLeadJidAndPhone(data);
    if (!destination?.jid) continue;

    const sequences = recoverBlockedSequencesFromLead(data);
    const activeSequences = normalizeSecuencias(data.secuenciasActivas);
    if (activeSequences.length > 0 || sequences.length === 0) continue;

    for (const seq of sequences) {
      if (!_sequenceDefCache.has(seq.trigger) || !isSeqCacheFresh(seq.trigger)) {
        await getSequenceDefinition(seq.trigger);
      }
    }
    const nextAt = computeNextRunForLead(sequences) || new Date();
    await doc.ref.set({
      secuenciasActivas: sequences,
      hasActiveSequences: true,
      nextSequenceRunAt: nextAt,
      sequenceRecoveredAt: Timestamp.now(),
      sequenceRecoveredReason: 'missing_destination_resolved',
      sequenceBlockedReason: FieldValue.delete(),
      sequenceBlockedDetail: FieldValue.delete(),
    }, { merge: true });
    await persistSystemMessage(doc.id, '[sequence] recuperada: destino WhatsApp resuelto');
    recovered += 1;
  }

  return recovered;
}

export async function resumeSalesQueuePausedSequences({ limit = 5, scanLimit = Math.max(limit * 20, 100) } = {}) {
  const snap = await db.collection('leads')
    .where('sequencePausedReason', '==', 'sales_queue')
    .limit(scanLimit)
    .get();

  if (snap.empty) return 0;

  let resumed = 0;
  for (const doc of snap.docs) {
    if (resumed >= limit) break;
    const data = { id: doc.id, ...(doc.data() || {}) };
    if (!isTodayOrNewerTimestamp(data.sequencePausedAt)) continue;
    if (shouldHardStopAutomation(data)) continue;

    const sequences = resumePausedSequencesForAutomation(data);
    if (!sequences.length) continue;

    for (const seq of sequences) {
      if (!_sequenceDefCache.has(seq.trigger) || !isSeqCacheFresh(seq.trigger)) {
        await getSequenceDefinition(seq.trigger);
      }
    }

    const nextAt = computeNextRunForLead(sequences) || new Date();
    await doc.ref.set({
      secuenciasActivas: sequences,
      hasActiveSequences: true,
      nextSequenceRunAt: nextAt,
      sequenceResumedAt: Timestamp.now(),
      sequenceResumedReason: 'sales_queue_without_human_claim',
      sequencePausedReason: FieldValue.delete(),
    }, { merge: true });
    await persistSystemMessage(doc.id, '[sequence] reactivada: pausa sales_queue sin reclamo humano');
    resumed += 1;
  }

  return resumed;
}

export async function backfillMissingSequences({ limit = 50, trigger = null } = {}) {
  const snap = await db.collection('leads')
    .where('secuenciasActivas', '==', null)
    .limit(limit)
    .get();

  if (snap.empty) return 0;

  let updated = 0;
  for (const doc of snap.docs) {
    const trg = trigger || doc.data()?.trigger || 'NuevoLeadWeb';
    const seq = { trigger: trg, startTime: new Date().toISOString(), index: 0, completed: false };
    const nextAt = await (async () => {
      const def = await getSequenceDefinition(trg);
      if (!def) return null;
      _sequenceDefCache.set(trg, def);
      return computeSequenceStepRun(trg, seq.startTime, seq.index);
    })();

    await doc.ref.set({
      secuenciasActivas: [seq],
      nextSequenceRunAt: nextAt || new Date(),
      sequenceSentSteps: {}
    }, { merge: true });
    updated += 1;
  }
  return updated;
}

// alias opcional usado por scheduler
export const processDueSequenceJobs = processSequenceLeadsBatch;

export {
  normalizeJid,
  phoneFromJid,
  extractJidFromLead,
  resolveLeadJidAndPhone,
  computeSequenceStepRun,
  computeNextRunForLead,
  hasSameTrigger
};
