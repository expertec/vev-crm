import { sharedUnitId } from './services/businessUnits.js';
// whatsappService.js - VERSIÓN CORREGIDA
// 🔧 FIX APLICADO: Listener procesa 'notify' y 'append' recientes con deduplicación por messageId
// Según documentación oficial de Baileys: https://baileys.wiki/docs/socket/receiving-updates/

import {
  makeWASocket,
  useMultiFileAuthState,
  DisconnectReason,
  Browsers,
  downloadMediaMessage,
  normalizeMessageContent,
} from 'baileys';
import QRCode from 'qrcode-terminal';
import Pino from 'pino';
import fs from 'fs';
import path from 'path';
import axios from 'axios';
import admin from 'firebase-admin';
import { randomUUID } from 'node:crypto';
import { createConversationMessagePersister, currentBusinessUnitContext } from './services/hybridConversation.js';
import { isWebsiteCampaignTrigger } from './utils/websiteCampaignContext.js';
import { WEBSITE_SALES_MODE } from './services/websiteSalesConversation.js';
import { createWhatsAppPresence, attachWhatsAppPresence } from './services/whatsappPresence.js';
import { createPresenceAudioPreparer } from './services/whatsappAudioPresence.js';
import { canAutoStartSampleAgent, isWebsiteInquiry } from './services/sampleCampaignAgent.js';
import { isLeadArchived, restoreArchivedLeadOnInbound } from './services/leadArchive.js';
import { db } from './firebaseAdmin.js';
import ffmpeg from 'fluent-ffmpeg';
import ffmpegInstaller from '@ffmpeg-installer/ffmpeg';
ffmpeg.setFfmpegPath(ffmpegInstaller.path);

// Cola de secuencias
import {
  scheduleSequenceForLead,
  processLeadSequences,
  cancelSequences,
  cancelAllSequences,
  normalizeJid,
  hasSameTrigger,
  phoneFromJid
} from './queue.js';
import { extractMetaAdAttribution } from './utils/metaAdDetector.js';
import {
  resolveMetaAdSequenceRoute,
  shouldScheduleMetaAdNoContentTrigger,
} from './utils/metaAdSequenceRouter.js';
import {
  extractHashtags,
  resolveStaticTriggerFromMessage,
  shouldPreferMessageTriggerOverMetaRoute,
} from './utils/messageTriggerRouter.js';
import { shouldBlockSequenceByLeadContext } from './utils/sequenceTriggerGuards.js';
import { handleInboundLeadReply } from './services/hotLeadDetector.js';
import { buildNewInboundLeadSalesBrainDefaults } from './services/salesBrain/index.js';
import { getWhatsAppWebVersion } from './baileysVersion.js';


let latestQR = null;
let connectionStatus = 'Desconectado';
let whatsappSock = null;
let sessionPhone = null;
let lastConnectionError = null;
let whatsappConnecting = false;
let reconnectTimer = null;
let socketGeneration = 0;
let manualLogoutRequested = false;
let manualLogoutSuppressReconnectUntil = 0;
let whatsappLeadConversionTracker = null;
let businessUnitHandler = null;
export function setBusinessUnitHandler(handler) { businessUnitHandler = handler; }
let sampleConversationHandler = null;
let closingConversationHandler = null;
export function setClosingConversationHandler(handler) { closingConversationHandler = handler; }
export function setSampleConversationHandler(handler) {
  sampleConversationHandler = typeof handler === 'function' ? handler : null;
}

function assertBusinessUnitSender(lead = {}) {
  const selected = sharedUnitId(lead);
  const context = currentBusinessUnitContext();
  if (!context?.routing && selected !== 'web' && context?.businessUnitId !== selected) throw new Error('Envía este mensaje desde la unidad de negocio seleccionada.');
  if (context?.businessUnitId && context.channelId === 'dedicated') throw new Error('Este mensaje debe salir por el WhatsApp de la unidad.');
}

const localAuthFolder = '/var/data';
const { FieldValue } = admin.firestore;
const bucket = admin.storage().bucket();
const WA_SESSION_REJECTED = 405;

export function setWhatsappLeadConversionTracker(handler) {
  whatsappLeadConversionTracker = typeof handler === 'function' ? handler : null;
}

function getDisconnectReasonName(reason) {
  if (reason === WA_SESSION_REJECTED) return 'sessionRejected';
  return DisconnectReason?.[reason] || 'unknown';
}

function getWaErrorStatusCode(error) {
  const candidates = [
    error?.output?.statusCode,
    error?.output?.payload?.statusCode,
    error?.statusCode,
    error?.data?.statusCode,
  ];
  const code = candidates.map((value) => Number(value)).find((value) => Number.isFinite(value));
  return code || null;
}

function getWaErrorMessage(error) {
  return String(
    error?.output?.payload?.message ||
      error?.message ||
      error ||
      'Connection closed'
  );
}

function isWhatsAppSocketClosedError(error) {
  const code = getWaErrorStatusCode(error);
  const message = getWaErrorMessage(error);
  return code === 428 || /connection\s+closed|stream\s+errored|unavailableService|socket\s+closed|timed\s+out\s+waiting/i.test(message);
}

function buildWaUnavailableError(message = 'No hay conexión activa con WhatsApp') {
  const err = new Error(message);
  err.code = 'WA_NOT_CONNECTED';
  err.isWaUnavailable = true;
  return err;
}

function setLastConnectionErrorFrom(error, fallbackReason = null) {
  const reason = getWaErrorStatusCode(error) || fallbackReason;
  lastConnectionError = {
    reason,
    reasonName: getDisconnectReasonName(reason),
    message: getWaErrorMessage(error),
    at: new Date().toISOString(),
  };
  return lastConnectionError;
}

function scheduleWhatsAppReconnect(reason = null) {
  if (reconnectTimer) return;
  if (reason === WA_SESSION_REJECTED) return;

  const delay = reason === DisconnectReason.restartRequired
    ? 0
    : Math.floor(Math.random() * 8000) + 5000;
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connectToWhatsApp().catch((error) => {
      console.warn('[WA] reconexión falló:', error?.message || error);
    });
  }, delay);
  console.log(`[WA] reconecta en ${delay}ms${reason ? ` (reason=${reason})` : ''}`);
}

function assertConnectedWhatsAppSock() {
  const sock = getWhatsAppSock();
  if (!sock) {
    throw buildWaUnavailableError(`WhatsApp no está conectado (estado: ${connectionStatus || 'desconocido'})`);
  }
  return sock;
}

const withWhatsAppPresence = createWhatsAppPresence({ getSocket: getWhatsAppSock });

async function sendWhatsAppMessage(jid, content, options = {}) {
  const sock = assertConnectedWhatsAppSock();
  try {
    return await sock.sendMessage(jid, content, options);
  } catch (error) {
    if (markWhatsAppSendFailure(error, sock)) {
      error.code = 'WA_NOT_CONNECTED';
      error.isWaUnavailable = true;
    }
    throw error;
  }
}

export function markWhatsAppSendFailure(error, failedSock = null) {
  if (!isWhatsAppSocketClosedError(error)) return false;

  if (failedSock && whatsappSock && failedSock !== whatsappSock) {
    return true;
  }

  setLastConnectionErrorFrom(error, getWaErrorStatusCode(error));
  connectionStatus = 'Desconectado';
  latestQR = null;
  socketGeneration += 1;
  whatsappSock = null;
  scheduleWhatsAppReconnect(lastConnectionError?.reason || null);
  return true;
}

export async function logoutWhatsAppSession() {
  manualLogoutRequested = true;
  manualLogoutSuppressReconnectUntil = Date.now() + 60_000;
  socketGeneration += 1;

  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  const sock = whatsappSock;
  whatsappSock = null;
  latestQR = null;
  connectionStatus = 'Desconectado';
  lastConnectionError = {
    reason: 'manual_logout',
    reasonName: 'manualLogout',
    message: 'Sesión cerrada manualmente desde el panel.',
    at: new Date().toISOString(),
  };

  try {
    if (sock) await sock.logout();
  } catch (error) {
    console.warn('[WA] logout manual: el socket ya estaba cerrado:', error?.message || error);
  } finally {
    clearWhatsAppAuthState();
    manualLogoutRequested = false;
  }

  return {
    ok: true,
    status: connectionStatus,
    qr: latestQR,
    lastError: lastConnectionError,
  };
}

function clearWhatsAppAuthState() {
  if (!fs.existsSync(localAuthFolder)) return;

  for (const f of fs.readdirSync(localAuthFolder)) {
    fs.rmSync(path.join(localAuthFolder, f), { force: true, recursive: true });
  }
  sessionPhone = null;
}

/* ------------------------------ helpers ------------------------------ */
const WEBPROMO_TRIGGER = 'LeadWhatsapp';
const META_ADS_CAMPAIGN = 'whatsapp_click_to_chat';
const FORM_COMPLETED_BLOCKED_TRIGGERS = new Set([
  'leadweb',
  'nuevolead',
  'nuevoleadweb',
  'leadwhatsapp',
  'webpromo',
]);
const APPEND_MAX_AGE_MS_ENV = Number(process.env.WA_APPEND_MAX_AGE_MS);
const APPEND_MAX_AGE_MS = Number.isFinite(APPEND_MAX_AGE_MS_ENV) && APPEND_MAX_AGE_MS_ENV >= 0
  ? APPEND_MAX_AGE_MS_ENV
  : 24 * 60 * 60 * 1000;
const PROCESSED_MESSAGE_ID_TTL_MS = Number(process.env.WA_MSG_ID_TTL_MS) > 0
  ? Number(process.env.WA_MSG_ID_TTL_MS)
  : 6 * 60 * 60 * 1000;
const PROCESSING_MESSAGE_STALE_MS = Number(process.env.WA_MSG_PROCESSING_STALE_MS) > 0
  ? Number(process.env.WA_MSG_PROCESSING_STALE_MS)
  : 45 * 1000;
const META_AUTO_REARM_MS = Number(process.env.WA_META_AUTO_REARM_MS) > 0
  ? Number(process.env.WA_META_AUTO_REARM_MS)
  : 2 * 60 * 60 * 1000;
const processedInboundMessageIds = new Map();
const ENABLE_LID_APPEND_META_FALLBACK = process.env.WA_LID_APPEND_META_FALLBACK !== '0';
const ENABLE_META_NO_CONTENT_FALLBACK_SEQUENCE = process.env.WA_META_NO_CONTENT_FALLBACK_SEQUENCE !== '0';

function firstName(n = '') {
  return String(n).trim().split(/\s+/)[0] || '';
}

function tpl(str, lead) {
  return String(str || '').replace(/\{\{(\w+)\}\}/g, (_, f) => {
    if (f === 'nombre') return firstName(lead?.nombre || '');
    if (f === 'telefono') return String(lead?.telefono || '').replace(/\D/g, '');
    return lead?.[f] ?? '';
  });
}
function now() { return new Date(); }

function messageDocIdFromWaId(waMessageId) {
  const clean = String(waMessageId || '')
    .trim()
    .replace(/[^\w.-]/g, '_');
  if (!clean) return null;
  return `wa_${clean}`;
}

function safeStoragePathSegment(value = '') {
  return String(value || '')
    .trim()
    .replace(/[^\w.-]/g, '_')
    .slice(0, 160) || `lead_${Date.now()}`;
}

async function mirrorProfilePhotoToStorage({
  leadId = '',
  sourceUrl = '',
} = {}) {
  const safeUrl = String(sourceUrl || '').trim();
  if (!safeUrl) return '';

  const response = await axios.get(safeUrl, {
    responseType: 'arraybuffer',
    timeout: 15000,
    headers: {
      'User-Agent': 'Mozilla/5.0',
      Accept: 'image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8',
    },
  });

  const contentType = String(response.headers?.['content-type'] || 'image/jpeg').split(';')[0] || 'image/jpeg';
  const extension = contentType.includes('png')
    ? 'png'
    : contentType.includes('webp')
      ? 'webp'
      : 'jpg';
  const fileName = `profile-photos/${safeStoragePathSegment(leadId)}.${extension}`;
  const fileRef = bucket.file(fileName);
  await fileRef.save(Buffer.from(response.data), {
    contentType,
    metadata: {
      cacheControl: 'public, max-age=86400',
    },
  });
  const [url] = await fileRef.getSignedUrl({ action: 'read', expires: '03-01-2500' });
  return url;
}

const persistLeadMessage = createConversationMessagePersister({ db, messageDocIdFromWaId });

function buildMessagePreview(msgData = {}) {
  const content = String(msgData?.content || '').trim();
  if (content) return content.slice(0, 160);

  const mediaType = String(msgData?.mediaType || '').toLowerCase();
  if (mediaType === 'image') return 'Imagen';
  if (mediaType === 'audio' || mediaType === 'audio_ptt' || mediaType === 'ptt') return 'Audio';
  if (mediaType === 'video' || mediaType === 'video_note' || mediaType === 'ptv') return 'Video';
  if (mediaType === 'document' || mediaType === 'pdf') return 'Documento';
  return 'Mensaje';
}

function hasVisibleMessageContent(msgData = {}) {
  const content = String(msgData?.content || '').trim();
  if (content) return true;

  const mediaUrl = String(msgData?.mediaUrl || '').trim();
  if (mediaUrl) return true;

  const mediaType = String(msgData?.mediaType || '').toLowerCase();
  return [
    'audio',
    'audio_ptt',
    'ptt',
    'image',
    'video',
    'video_note',
    'ptv',
    'document',
    'pdf',
  ].includes(mediaType);
}

function buildLeadLastMessagePatch(msgData = {}, { incrementUnread = false } = {}) {
  const preview = buildMessagePreview(msgData);
  const rawType = String(msgData?.mediaType || '').toLowerCase();
  const mediaType = rawType || (String(msgData?.content || '').trim() ? 'text' : 'unknown');
  const patch = {
    lastMessageAt: msgData?.timestamp || now(),
    lastMessage: preview,
    lastMessageText: preview,
    lastMessagePreview: preview,
    ultimoMensaje: preview,
    lastMessageMediaType: mediaType,
  };
  if (incrementUnread) patch.unreadCount = FieldValue.increment(1);
  if (msgData.sender === 'lead') patch.lastInboundAt = msgData.timestamp || now();
  return patch;
}

function buildQuotedPreviewFromMessageObject(message = {}) {
  const inner = message || {};
  if (inner.conversation) return String(inner.conversation || '').trim().slice(0, 160);
  if (inner.extendedTextMessage?.text) return String(inner.extendedTextMessage.text || '').trim().slice(0, 160);
  if (inner.imageMessage) return String(inner.imageMessage?.caption || '').trim() || 'Imagen';
  if (inner.videoMessage) return String(inner.videoMessage?.caption || '').trim() || 'Video';
  if (inner.audioMessage) return 'Audio';
  if (inner.documentMessage) return String(inner.documentMessage?.fileName || '').trim() || 'Documento';
  return 'Mensaje';
}

function extractReplyContextFromIncomingMessage(inner = {}) {
  const contextInfo =
    inner?.extendedTextMessage?.contextInfo ||
    inner?.imageMessage?.contextInfo ||
    inner?.videoMessage?.contextInfo ||
    inner?.audioMessage?.contextInfo ||
    inner?.documentMessage?.contextInfo ||
    null;

  const replyToWaMessageId = String(contextInfo?.stanzaId || '').trim();
  if (!replyToWaMessageId) return {};

  const replyToPreview = buildQuotedPreviewFromMessageObject(contextInfo?.quotedMessage || {});
  const participant = normalizeJid(contextInfo?.participant || '');

  return {
    replyToWaMessageId,
    replyToPreview: String(replyToPreview || 'Mensaje').slice(0, 160),
    ...(participant ? { replyToParticipant: participant } : {}),
  };
}

async function resolveQuotedMessageForSend({
  leadRef,
  targetJid,
  waMessageId,
  fallbackPreview = '',
  fallbackFromMe = false,
}) {
  const quotedWaId = String(waMessageId || '').trim();
  if (!quotedWaId) return null;

  let data = null;
  if (leadRef) {
    try {
      const byDocId = messageDocIdFromWaId(quotedWaId);
      if (byDocId) {
        const byDoc = await leadRef.collection('messages').doc(byDocId).get();
        if (byDoc.exists) data = byDoc.data() || {};
      }

      if (!data) {
        const q = await leadRef
          .collection('messages')
          .where('waMessageId', '==', quotedWaId)
          .limit(1)
          .get();
        if (!q.empty) data = q.docs[0].data() || {};
      }
    } catch (error) {
      console.warn('[WA] No se pudo resolver quoted message en Firestore:', error?.message || error);
    }
  }

  const preview = buildMessagePreview({
    content: String(data?.content || fallbackPreview || '').trim(),
    mediaType: String(data?.mediaType || '').trim(),
    mediaUrl: String(data?.mediaUrl || '').trim(),
  }) || 'Mensaje';

  const fromMe = data
    ? String(data?.sender || '').toLowerCase() === 'business'
    : Boolean(fallbackFromMe);

  return {
    key: {
      id: quotedWaId,
      remoteJid: normalizeJid(targetJid) || String(targetJid || ''),
      fromMe,
    },
    message: {
      conversation: String(preview || 'Mensaje').slice(0, 160),
    },
  };
}

function isUserJid(jid) {
  return String(normalizeJid(jid) || '').endsWith('@s.whatsapp.net');
}

function isLidJid(jid) {
  return /@lid$/i.test(String(normalizeJid(jid) || '').trim());
}

function jidUserDigits(jid) {
  const normalized = String(normalizeJid(jid) || '');
  const [user] = normalized.split('@');
  return String(user || '').split(':')[0].replace(/\D/g, '');
}

function isSuspiciousPseudoPhoneJid(jid) {
  const normalized = String(normalizeJid(jid) || '');
  if (!normalized.endsWith('@s.whatsapp.net')) return false;
  const digits = jidUserDigits(normalized);
  return digits.length > 13;
}

function isSafePhoneForJidFallback(phone = '') {
  const digits = String(phone || '').replace(/\D/g, '');
  return /^\d{10}$/.test(digits) || /^52\d{10}$/.test(digits) || /^521\d{10}$/.test(digits);
}

function getMessageTimestampMs(msg) {
  const raw = msg?.messageTimestamp;
  if (!raw) return null;

  let seconds = null;
  if (typeof raw === 'number') seconds = raw;
  else if (typeof raw === 'string') seconds = Number(raw);
  else if (typeof raw?.toNumber === 'function') seconds = raw.toNumber();
  else if (typeof raw === 'object' && typeof raw.low === 'number') seconds = raw.low;

  if (!Number.isFinite(seconds) || seconds <= 0) return null;
  return seconds > 1e12 ? seconds : seconds * 1000;
}

function getMessageDedupKey(msg) {
  const id = String(msg?.key?.id || '').trim();
  if (!id) return null;
  const remote = String(msg?.key?.remoteJid || msg?.key?.remoteJidAlt || msg?.key?.participant || '').trim();
  return `${remote}:${id}`;
}

function cleanupProcessedMessageIds(refNow = Date.now()) {
  for (const [key, state] of processedInboundMessageIds.entries()) {
    const seenAt = typeof state === 'number' ? state : Number(state?.at || 0);
    if (!Number.isFinite(seenAt) || (refNow - seenAt) > PROCESSED_MESSAGE_ID_TTL_MS) {
      processedInboundMessageIds.delete(key);
    }
  }
}

function acquireMessageProcessingSlot(msg, refNow = Date.now()) {
  const key = getMessageDedupKey(msg);
  if (!key) return { allowed: true, key: null };
  cleanupProcessedMessageIds(refNow);
  const state = processedInboundMessageIds.get(key);

  if (!state) {
    processedInboundMessageIds.set(key, { status: 'processing', at: refNow });
    return { allowed: true, key };
  }

  if (typeof state === 'number') {
    return { allowed: false, key };
  }

  if (state.status === 'done') {
    return { allowed: false, key };
  }

  if (state.status === 'processing') {
    const age = refNow - Number(state.at || 0);
    if (age > PROCESSING_MESSAGE_STALE_MS) {
      processedInboundMessageIds.set(key, { status: 'processing', at: refNow });
      return { allowed: true, key };
    }
  }

  return { allowed: false, key };
}

function finalizeMessageProcessing(key, success = true, refNow = Date.now()) {
  if (!key) return;
  if (success) {
    processedInboundMessageIds.set(key, { status: 'done', at: refNow });
    return;
  }
  processedInboundMessageIds.delete(key);
}

function shouldProcessAppendMessage(msg, refNow = Date.now()) {
  if (APPEND_MAX_AGE_MS === 0) return true; // 0 desactiva filtro por antigüedad
  const tsMs = getMessageTimestampMs(msg);
  if (!tsMs) return true; // si no viene timestamp, se procesa para no perder mensajes reales
  return (refNow - tsMs) <= APPEND_MAX_AGE_MS;
}

// Normaliza a formato que WhatsApp acepta para MX:
function normalizePhoneForWA(phone) {
  let num = String(phone || '').replace(/\D/g, '');
  if (num.length === 10) return '521' + num;
  if (num.length === 12 && num.startsWith('52') && !num.startsWith('521')) {
    return '521' + num.slice(2);
  }
  return num;
}

function buildProfilePictureJidCandidates({
  targetJid = '',
  resolvedJid = '',
  jid = '',
  lidJid = '',
  phone = '',
} = {}) {
  const candidates = new Set();
  const pushJid = (value) => {
    const normalized = normalizeJid(value);
    if (normalized && (isUserJid(normalized) || isLidJid(normalized))) candidates.add(normalized);
  };
  const pushPhone = (value) => {
    const digits = String(value || '').replace(/\D/g, '');
    if (!digits) return;
    const variants = new Set([digits, normalizePhoneForWA(digits)].filter(Boolean));
    if (/^\d{10}$/.test(digits)) {
      variants.add(`52${digits}`);
      variants.add(`521${digits}`);
    } else if (/^52\d{10}$/.test(digits) && !digits.startsWith('521')) {
      variants.add(`521${digits.slice(2)}`);
    } else if (/^521\d{10}$/.test(digits)) {
      variants.add(`52${digits.slice(3)}`);
    }
    variants.forEach((item) => pushJid(`${item}@s.whatsapp.net`));
  };

  [targetJid, resolvedJid, jid, lidJid].forEach(pushJid);
  [phone, phoneFromJid(targetJid), phoneFromJid(resolvedJid), phoneFromJid(jid)].forEach(pushPhone);
  return Array.from(candidates);
}

// Reglas dinámicas opcionales en Firestore
async function resolveHashtagInDB(code) {
  const snap = await db
    .collection('hashtagTriggers')
    .where('code', '==', code.replace(/^#/, '').toLowerCase())
    .limit(1)
    .get();
  if (snap.empty) return null;
  const row = snap.docs[0].data() || {};
  return { trigger: row.trigger, cancel: row.cancel || [] };
}

async function resolveTriggerFromMessage(text, defaultTrigger = 'NuevoLeadWeb') {
  const tags = extractHashtags(text);

  // 1) Firestore (dinámico) para hashtags configurables.
  for (const tag of tags) {
    const dbRule = await resolveHashtagInDB(tag);
    if (dbRule?.trigger) return { ...dbRule, source: 'db' };
  }

  // 2) Reglas locales: hashtags conocidos y textos predefinidos de anuncios.
  return resolveStaticTriggerFromMessage(text, defaultTrigger);
}

function getSequenceBlockReason(leadData, nextTrigger) {
  const etiquetas = Array.isArray(leadData?.etiquetas)
    ? leadData.etiquetas.map((t) => String(t || '').toLowerCase())
    : [];
  const etapa = String(leadData?.etapa || '').toLowerCase();
  const estado = (leadData?.estado || '').toLowerCase();
  const trigger = String(nextTrigger || '').toLowerCase();

  if (leadData?.seqPaused) return 'seq_paused';
  if (leadData?.stopSequences) return 'stop_sequences';
  if (estado === 'compro' || etiquetas.includes('compro')) return 'estado_compro';

  const hasCompletedForm = etapa === 'form_submitted'
    || etiquetas.includes('formok')
    || etiquetas.includes('formulariocompletado');
  if (hasCompletedForm) {
    if (FORM_COMPLETED_BLOCKED_TRIGGERS.has(trigger)) return 'form_completed';
  }
  const contextBlock = shouldBlockSequenceByLeadContext(leadData, nextTrigger);
  if (contextBlock.blocked) return contextBlock.reason;
  return '';
}

function shouldBlockSequences(leadData, nextTrigger) {
  return Boolean(getSequenceBlockReason(leadData, nextTrigger));
}

function shouldBypassMetaBlock(blockReason = '') {
  const reason = String(blockReason || '').trim().toLowerCase();
  if (!reason) return false;
  return reason === 'estado_compro' || reason === 'form_completed';
}

function isConfidentMetaTriggerForNoContent({
  metaRoute = null,
  preferMessageTrigger = false,
  messageRule = {},
} = {}) {
  return shouldScheduleMetaAdNoContentTrigger({
    metaRoute,
    preferMessageTrigger,
    messageRule,
    allowDefaultFallback: false,
  });
}

function resolveSequenceBlockState(leadData, nextTrigger, { isMetaAd = false } = {}) {
  const reason = getSequenceBlockReason(leadData, nextTrigger);
  if (!reason) return { blocked: false, reason: 'none', overridden: false };

  if (isMetaAd && shouldBypassMetaBlock(reason)) {
    return { blocked: false, reason, overridden: true };
  }

  return { blocked: true, reason, overridden: false };
}

function toMillisSafe(value) {
  if (!value) return 0;
  if (typeof value?.toMillis === 'function') {
    const ms = value.toMillis();
    return Number.isFinite(ms) ? ms : 0;
  }
  if (value instanceof Date) {
    const ms = value.getTime();
    return Number.isFinite(ms) ? ms : 0;
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? value : 0;
  }
  const parsed = new Date(value).getTime();
  return Number.isFinite(parsed) ? parsed : 0;
}

function hasRecentMetaAutoSchedule(leadData, refDate = now()) {
  const refMs = toMillisSafe(refDate);
  if (!refMs) return false;
  const lastMs = Math.max(
    toMillisSafe(leadData?.lastMetaAutoScheduledAt),
    toMillisSafe(leadData?.lastMetaSequenceAt)
  );
  if (!lastMs) return false;
  return (refMs - lastMs) < META_AUTO_REARM_MS;
}

function isLeadFromMetaAds(leadData) {
  if (!leadData || typeof leadData !== 'object') return false;
  const source = String(leadData.source || '').toLowerCase();
  const campaign = String(leadData.campaign || '').toLowerCase();
  const etiquetas = Array.isArray(leadData.etiquetas) ? leadData.etiquetas.map((e) => String(e).toLowerCase()) : [];
  return source === 'meta_ads' || campaign === META_ADS_CAMPAIGN.toLowerCase() || etiquetas.includes('metaads');
}

function resolveMetaAdInbound({ baseDetected, leadData, isLidRemote, upsertType }) {
  if (baseDetected) return { isMetaAd: true, reason: 'signal' };
  if (isLeadFromMetaAds(leadData)) return { isMetaAd: true, reason: 'lead_context' };
  if (ENABLE_LID_APPEND_META_FALLBACK && isLidRemote && (upsertType === 'append' || upsertType === 'notify')) {
    return { isMetaAd: true, reason: `lid_${upsertType}_fallback` };
  }
  return { isMetaAd: false, reason: 'none' };
}

function cleanTextValue(value, max = 500) {
  const text = String(value || '').trim();
  if (!text) return '';
  return text.slice(0, max);
}

function buildMetaAttributionPatch(attribution = {}, {
  trigger = '',
  route = null,
  inboundAt = now(),
} = {}) {
  const attr = {
    source: cleanTextValue(attribution.source || 'click_to_whatsapp', 80),
    indicator: cleanTextValue(attribution.indicator, 120),
    path: cleanTextValue(attribution.path, 260),
    sourceId: cleanTextValue(attribution.sourceId, 160),
    adId: cleanTextValue(attribution.adId || attribution.sourceId, 160),
    adSetId: cleanTextValue(attribution.adSetId || attribution.adsetId, 160),
    campaignId: cleanTextValue(attribution.campaignId, 160),
    campaignName: cleanTextValue(attribution.campaignName, 220),
    adName: cleanTextValue(attribution.adName, 220),
    sourceUrl: cleanTextValue(attribution.sourceUrl, 900),
    headline: cleanTextValue(attribution.headline, 300),
    body: cleanTextValue(attribution.body, 500),
    mediaType: cleanTextValue(attribution.mediaType, 80),
    thumbnailUrl: cleanTextValue(attribution.thumbnailUrl, 900),
    ctwaClid: cleanTextValue(attribution.ctwaClid, 240),
    smbClientCampaignId: cleanTextValue(attribution.smbClientCampaignId, 160),
    smbServerCampaignId: cleanTextValue(attribution.smbServerCampaignId, 160),
    entryPointConversionSource: cleanTextValue(attribution.entryPointConversionSource, 160),
    entryPointConversionApp: cleanTextValue(attribution.entryPointConversionApp, 160),
    trigger: cleanTextValue(trigger, 160),
    routeId: cleanTextValue(route?.routeId, 160),
    routeName: cleanTextValue(route?.routeName, 220),
    routeSource: cleanTextValue(route?.source, 80),
    matchScore: Number(route?.matchScore || 0) || 0,
    capturedAt: inboundAt,
  };

  Object.keys(attr).forEach((key) => {
    if (attr[key] === '' || attr[key] === null || attr[key] === undefined) delete attr[key];
  });

  const patch = {
    metaAttribution: attr,
    lastMetaAttribution: attr,
    lastMetaSequenceTrigger: cleanTextValue(trigger, 160),
    lastMetaRouteId: cleanTextValue(route?.routeId, 160),
    lastMetaRouteSource: cleanTextValue(route?.source, 80),
  };

  if (attr.adId) patch.metaAdId = attr.adId;
  if (attr.sourceId) patch.metaSourceId = attr.sourceId;
  if (attr.adSetId) patch.metaAdSetId = attr.adSetId;
  if (attr.campaignId) patch.metaCampaignId = attr.campaignId;
  if (attr.campaignName) patch.metaCampaignName = attr.campaignName;
  if (attr.ctwaClid) patch.metaCtwaClid = attr.ctwaClid;

  Object.keys(patch).forEach((key) => {
    if (patch[key] === '' || patch[key] === null || patch[key] === undefined) delete patch[key];
  });

  return patch;
}

async function trackWhatsappLeadConversionOnce({ leadId = '', leadPhone = '' } = {}) {
  try {
    if (typeof whatsappLeadConversionTracker !== 'function') return;
    await whatsappLeadConversionTracker({
      leadId,
      leadPhone,
      source: 'whatsapp_inbound_meta_ads',
    });
  } catch (error) {
    console.warn('[WA] Meta CAPI WhatsAppLead no bloqueante:', error?.message || error);
  }
}

async function resolveMetaTriggerForInbound({
  attribution,
  config,
  fallbackTrigger,
} = {}) {
  const route = await resolveMetaAdSequenceRoute({
    db,
    attribution,
    config,
    fallbackTrigger,
  });
  return {
    route,
    trigger: route?.trigger || fallbackTrigger,
  };
}

function resolveSenderFromLid(msg) {
  const remoteJidAlt = normalizeJid(msg?.key?.remoteJidAlt);
  if (remoteJidAlt && remoteJidAlt.includes('@s.whatsapp.net')) {
    console.log(`[resolveSenderFromLid] ✅ remoteJidAlt detectado: ${remoteJidAlt}`);
    return remoteJidAlt;
  }

  // Prioridad 1: key.participant (más confiable para mensajes de Business API)
  if (msg?.key?.participant && msg.key.participant.includes('@s.whatsapp.net')) {
    console.log(`[resolveSenderFromLid] ✅ Usando key.participant: ${msg.key.participant}`);
    return msg.key.participant;
  }

  // Prioridad 2: key.remoteJid si ya es @s.whatsapp.net (raro pero posible)
  if (msg?.key?.remoteJid && msg.key.remoteJid.includes('@s.whatsapp.net')) {
    console.log(`[resolveSenderFromLid] ✅ remoteJid ya es válido: ${msg.key.remoteJid}`);
    return msg.key.remoteJid;
  }

  // Prioridad 3: Extraer de remoteJid antes del @lid
  const remoteJid = String(msg?.key?.remoteJid || '');
  if (remoteJid.endsWith('@lid')) {
    const normalizedLid = normalizeJid(remoteJid);
    if (normalizedLid) {
      console.warn(
        `[resolveSenderFromLid] ⚠️ remoteJid @lid sin remoteJidAlt; se conserva provisional: ${normalizedLid}`
      );
      return normalizedLid;
    }
  }

  // Prioridad 4: Buscar en otros campos
  const candidates = [
    msg?.key?.senderPn,
    msg?.participant,
    msg?.message?.extendedTextMessage?.contextInfo?.participant,
  ].filter(Boolean);

  for (const cand of candidates) {
    if (String(cand).includes('@s.whatsapp.net')) {
      console.log(`[resolveSenderFromLid] ✅ Encontrado en candidates: ${cand}`);
      return cand;
    }

    const digits = String(cand).replace(/\D/g, '');
    if (digits.length >= 10) {
      const normalized = normalizePhoneForWA(digits);
      const jid = `${normalized}@s.whatsapp.net`;
      console.log(`[resolveSenderFromLid] ✅ Normalizado de candidate: ${cand} → ${jid}`);
      return jid;
    }
  }

  console.warn(`[resolveSenderFromLid] ❌ No se pudo resolver sender desde:`, {
    remoteJid: msg?.key?.remoteJid,
    participant: msg?.key?.participant,
    senderPn: msg?.key?.senderPn
  });

  return null;
}

function buildStableLeadId({ normalizedPhone, resolvedJid, fallbackJid }) {
  const resolved = normalizeJid(resolvedJid);
  if (resolved && (isUserJid(resolved) || isLidJid(resolved))) return resolved;
  const fallback = normalizeJid(fallbackJid);
  if (fallback && (isUserJid(fallback) || isLidJid(fallback))) return fallback;
  const phone = String(normalizedPhone || '').replace(/\D/g, '');
  if (phone.length >= 10 && phone.length <= 13) return `${phone}@s.whatsapp.net`;
  if (resolved) return resolved;
  if (fallback) return fallback;
  return '';
}

async function resolveExistingLeadReference({
  provisionalLeadId,
  normalizedPhone,
  resolvedJid,
  jid,
  lidJid,
}) {
  const leadsCol = db.collection('leads');

  const candidateMap = new Map();
  const pushCandidate = (snap, source) => {
    if (!snap?.exists) return;
    const id = snap.id;
    if (!candidateMap.has(id)) {
      candidateMap.set(id, { snap, sources: [source] });
      return;
    }
    const current = candidateMap.get(id);
    current.sources.push(source);
    candidateMap.set(id, current);
  };

  const unique = (items) => Array.from(new Set(items.filter(Boolean)));
  const provisional = String(provisionalLeadId || '').trim();

  const jidCandidates = unique([
    normalizeJid(resolvedJid),
    normalizeJid(jid),
    normalizeJid(lidJid),
    provisional.includes('@') ? normalizeJid(provisional) : null,
  ]);

  const rawPhone = String(normalizedPhone || '').replace(/\D/g, '');
  const fromJids = jidCandidates
    .map((value) => phoneFromJid(value))
    .filter(Boolean);

  const phoneCandidates = unique([
    rawPhone,
    ...fromJids,
  ]);

  const expandedPhones = new Set();
  phoneCandidates.forEach((value) => {
    const digits = String(value || '').replace(/\D/g, '');
    if (!digits) return;
    expandedPhones.add(digits);
    expandedPhones.add(`+${digits}`);

    if (/^\d{10}$/.test(digits)) {
      expandedPhones.add(`52${digits}`);
      expandedPhones.add(`+52${digits}`);
      expandedPhones.add(`521${digits}`);
      expandedPhones.add(`+521${digits}`);
    } else if (/^52\d{10}$/.test(digits) && !digits.startsWith('521')) {
      const tail = digits.slice(2);
      expandedPhones.add(tail);
      expandedPhones.add(`521${tail}`);
      expandedPhones.add(`+521${tail}`);
    } else if (/^521\d{10}$/.test(digits)) {
      const tail = digits.slice(3);
      expandedPhones.add(tail);
      expandedPhones.add(`52${tail}`);
      expandedPhones.add(`+52${tail}`);
    }
  });

  const idCandidates = unique([
    provisional,
    ...jidCandidates,
  ]);

  for (const candidate of idCandidates) {
    const snap = await leadsCol.doc(candidate).get();
    pushCandidate(snap, `doc:${candidate}`);
  }

  for (const jidCandidate of jidCandidates) {
    for (const field of ['resolvedJid', 'jid', 'lidJid']) {
      const byField = await leadsCol.where(field, '==', jidCandidate).limit(10).get();
      byField.docs.forEach((docSnap) => pushCandidate(docSnap, `${field}:${jidCandidate}`));
    }
  }

  for (const phone of expandedPhones) {
    const byPhone = await leadsCol.where('telefono', '==', phone).limit(20).get();
    byPhone.docs.forEach((docSnap) => pushCandidate(docSnap, `telefono:${phone}`));
  }

  if (!candidateMap.size) return null;

  const resolveCanonicalLead = async (snap) => {
    let current = snap;
    const visited = new Set([snap.id]);
    for (let depth = 0; depth < 4; depth += 1) {
      const data = current.data() || {};
      const mergedInto = String(data.mergedInto || '').trim();
      if (!mergedInto || mergedInto === current.id || visited.has(mergedInto)) break;
      const nextSnap = await leadsCol.doc(mergedInto).get();
      if (!nextSnap.exists) break;
      visited.add(mergedInto);
      current = nextSnap;
    }
    return current;
  };

  const canonicalMap = new Map();
  for (const entry of candidateMap.values()) {
    const originalSnap = entry.snap;
    const originalData = originalSnap.data() || {};
    let canonicalSnap = originalSnap;

    if (String(originalData.mergedInto || '').trim()) {
      canonicalSnap = await resolveCanonicalLead(originalSnap);
    }

    const canonicalId = canonicalSnap.id;
    const prev = canonicalMap.get(canonicalId);
    if (!prev) {
      canonicalMap.set(canonicalId, {
        snap: canonicalSnap,
        sources: [
          ...entry.sources,
          ...(canonicalId !== originalSnap.id ? [`mergedFrom:${originalSnap.id}`] : []),
        ],
      });
      continue;
    }

    canonicalMap.set(canonicalId, {
      snap: canonicalSnap,
      sources: [
        ...prev.sources,
        ...entry.sources,
        ...(canonicalId !== originalSnap.id ? [`mergedFrom:${originalSnap.id}`] : []),
      ],
    });
  }

  if (!canonicalMap.size) return null;

  const scoreCandidate = ({ snap, sources }) => {
    const data = snap.data() || {};
    const sourceSet = new Set(sources);
    let score = 0;

    // Prioridad: no perder ownership del chat
    if (data.assignedTo) score += 1000;
    if (snap.id === provisional) score += 350;
    if (sourceSet.has(`doc:${provisional}`)) score += 250;

    // Coincidencias de identidad
    score += Array.from(sourceSet).filter((s) => s.startsWith('resolvedJid:')).length * 120;
    score += Array.from(sourceSet).filter((s) => s.startsWith('jid:')).length * 100;
    score += Array.from(sourceSet).filter((s) => s.startsWith('lidJid:')).length * 90;
    score += Array.from(sourceSet).filter((s) => s.startsWith('telefono:')).length * 70;

    // Conversaciones vivas tienen preferencia
    if (data.lastMessageAt) score += 30;
    if (Number(data.unreadCount || 0) > 0) score += 20;
    if (Array.isArray(data.secuenciasActivas) && data.secuenciasActivas.length > 0) score += 10;

    const lastMsgMs = (() => {
      const value = data.lastMessageAt;
      if (!value) return 0;
      if (typeof value?.toMillis === 'function') return value.toMillis();
      const parsed = new Date(value).getTime();
      return Number.isFinite(parsed) ? parsed : 0;
    })();

    return { score, lastMsgMs };
  };

  let best = null;
  for (const entry of canonicalMap.values()) {
    const metrics = scoreCandidate(entry);
    if (!best) {
      best = { ...entry, ...metrics };
      continue;
    }

    const betterScore = metrics.score > best.score;
    const sameScoreButNewer = metrics.score === best.score && metrics.lastMsgMs > best.lastMsgMs;
    if (betterScore || sameScoreButNewer) {
      best = { ...entry, ...metrics };
    }
  }

  if (!best) return null;

  const aliasMap = new Map();
  for (const entry of candidateMap.values()) {
    const snap = entry?.snap;
    if (!snap?.exists) continue;
    if (snap.id === best.snap.id) continue;
    aliasMap.set(snap.id, {
      id: snap.id,
      data: snap.data() || {},
    });
  }
  for (const entry of canonicalMap.values()) {
    const snap = entry?.snap;
    if (!snap?.exists) continue;
    if (snap.id === best.snap.id) continue;
    if (!aliasMap.has(snap.id)) {
      aliasMap.set(snap.id, {
        id: snap.id,
        data: snap.data() || {},
      });
    }
  }
  const aliasLeads = Array.from(aliasMap.values());

  return {
    leadId: best.snap.id,
    leadRef: best.snap.ref,
    leadSnap: best.snap,
    source: Array.from(new Set(best.sources)).join('|'),
    aliasLeads,
  };
}

async function consolidateLeadAliasesToCanonical({
  canonicalLeadId,
  canonicalLeadRef = null,
  aliasLeads = [],
  normalizedPhone = '',
  targetJid = '',
  resolvedJid = '',
  lidJid = '',
  addressingMode = '',
  allowUnsafeTarget = false,
}) {
  const canonicalId = String(canonicalLeadId || '').trim();
  if (!canonicalId) return;

  const leadsCol = db.collection('leads');
  const canonicalRef = canonicalLeadRef || leadsCol.doc(canonicalId);

  const jidToPersist = normalizeJid(resolvedJid || targetJid || '');
  const lidToPersist = normalizeJid(lidJid || '');
  const phoneDigits = String(normalizedPhone || '').replace(/\D/g, '');
  const hasReachable = Boolean(
    isUserJid(jidToPersist)
    || isLidJid(jidToPersist)
    || isLidJid(lidToPersist)
    || (phoneDigits.length >= 10)
  );

  const canonicalPatch = {};
  if (phoneDigits) canonicalPatch.telefono = phoneDigits;
  if (jidToPersist) canonicalPatch.jid = jidToPersist;
  if (isUserJid(jidToPersist)) {
    canonicalPatch.resolvedJid = jidToPersist;
  }
  if (isLidJid(jidToPersist) || isLidJid(lidToPersist)) {
    canonicalPatch.lidJid = normalizeJid(lidToPersist || jidToPersist);
  } else if (lidToPersist) {
    canonicalPatch.lidJid = lidToPersist;
  }
  canonicalPatch.needsJidResolution = !hasReachable;
  if (addressingMode) canonicalPatch.addressingMode = addressingMode;
  if (allowUnsafeTarget) canonicalPatch.allowUnsafeTarget = true;

  const aliasById = new Map();
  (Array.isArray(aliasLeads) ? aliasLeads : []).forEach((item) => {
    const id = String(item?.id || '').trim();
    if (!id || id === canonicalId) return;
    aliasById.set(id, item);
  });

  const writeOps = [];
  if (Object.keys(canonicalPatch).length > 0) {
    writeOps.push({ ref: canonicalRef, patch: canonicalPatch });
  }

  const mergedAt = now();
  for (const item of aliasById.values()) {
    const aliasData = item?.data || {};
    if (String(aliasData.mergedInto || '').trim() === canonicalId) continue;

    const aliasPatch = {
      mergedInto: canonicalId,
      mergedAt,
      ...(phoneDigits ? { telefono: phoneDigits } : {}),
      ...(jidToPersist ? { jid: jidToPersist } : {}),
      ...(isUserJid(jidToPersist) ? { resolvedJid: jidToPersist } : {}),
      ...(isLidJid(jidToPersist) || isLidJid(lidToPersist)
        ? { lidJid: normalizeJid(lidToPersist || jidToPersist) }
        : (lidToPersist ? { lidJid: lidToPersist } : {})),
      needsJidResolution: !hasReachable,
      ...(addressingMode ? { addressingMode } : {}),
      ...((allowUnsafeTarget || aliasData.allowUnsafeTarget === true)
        ? { allowUnsafeTarget: true }
        : {}),
    };

    writeOps.push({ ref: leadsCol.doc(item.id), patch: aliasPatch });
  }

  if (!writeOps.length) return;

  for (let i = 0; i < writeOps.length; i += 350) {
    const chunk = writeOps.slice(i, i + 350);
    const batch = db.batch();
    chunk.forEach(({ ref, patch }) => {
      batch.set(ref, patch, { merge: true });
    });
    await batch.commit();
  }
}

/* ---------------------------- conexión WA ---------------------------- */
export async function connectToWhatsApp() {
  if (whatsappConnecting) return whatsappSock;
  if (whatsappSock && connectionStatus === 'Conectado') return whatsappSock;

  if (reconnectTimer) {
    clearTimeout(reconnectTimer);
    reconnectTimer = null;
  }

  whatsappConnecting = true;
  connectionStatus = 'Conectando';

  try {
    if (!fs.existsSync(localAuthFolder)) {
      fs.mkdirSync(localAuthFolder, { recursive: true });
    }

    const { state, saveCreds } = await useMultiFileAuthState(localAuthFolder);
    if (state.creds.me?.id) sessionPhone = state.creds.me.id.split('@')[0];

    const version = await getWhatsAppWebVersion();
    console.log(`[WA] usando WhatsApp Web version=${version.join('.')}`);
    const sock = makeWASocket({
      auth: state,
      browser: Browsers.macOS('Chrome'),
      generateHighQualityLinkPreview: false,
      logger: Pino({ level: 'info' }),
      version,
    });
    const generation = ++socketGeneration;
    whatsappSock = sock;
    attachWhatsAppPresence(sock, withWhatsAppPresence, { prepareAudio: createPresenceAudioPreparer() });
    let pairingRestartPending = false;

    // ── eventos de conexión
    const onConnectionUpdate = ({ connection, lastDisconnect, qr, isNewLogin }) => {
      if (generation !== socketGeneration) return;

      if (isNewLogin) {
        pairingRestartPending = true;
        latestQR = null;
        connectionStatus = 'Conectando';
      }
      if (qr) {
        latestQR = qr;
        connectionStatus = 'QR disponible. Escanéalo.';
        lastConnectionError = null;
        QRCode.generate(qr, { small: true });
      }
      if (connection === 'open') {
        manualLogoutRequested = false;
        manualLogoutSuppressReconnectUntil = 0;
        connectionStatus = 'Conectado';
        latestQR = null;
        lastConnectionError = null;
        if (sock.user?.id) sessionPhone = sock.user.id.split('@')[0];
      }
      if (connection === 'close') {
        socketGeneration += 1;
        latestQR = null;
        if (whatsappSock === sock) whatsappSock = null;
        const reason = lastDisconnect?.error?.output?.statusCode;
        const reasonName = getDisconnectReasonName(reason);
        setLastConnectionErrorFrom(lastDisconnect?.error, reason);
        console.warn('[WA] conexion cerrada', {
          reason,
          reasonName,
          message: lastDisconnect?.error?.message,
        });
        connectionStatus = reason === WA_SESSION_REJECTED
          ? 'Registro rechazado por WhatsApp (405)'
          : 'Desconectado';
        if (reason === DisconnectReason.loggedOut || reason === WA_SESSION_REJECTED) {
          console.warn('[WA] limpiando credenciales locales para forzar nuevo QR', {
            reason,
            reasonName,
          });
          clearWhatsAppAuthState();
        }
        if (manualLogoutRequested || Date.now() < manualLogoutSuppressReconnectUntil) {
          connectionStatus = 'Desconectado';
          lastConnectionError = {
            reason: 'manual_logout',
            reasonName: 'manualLogout',
            message: 'Sesión cerrada manualmente desde el panel.',
            at: new Date().toISOString(),
          };
          return;
        }
        if (reason === WA_SESSION_REJECTED) {
          console.warn('[WA] registro rechazado por WhatsApp; reconexión automática pausada');
          return;
        }
        scheduleWhatsAppReconnect(reason);
      }
    };
    sock.ev.on('connection.update', onConnectionUpdate);

    // El cierre del transporte puede llegar antes de que Baileys termine su limpieza.
    sock.ws.once('close', () => {
      setTimeout(() => {
        if (generation !== socketGeneration) return;
        const reason = pairingRestartPending
          ? DisconnectReason.restartRequired
          : DisconnectReason.connectionClosed;
        onConnectionUpdate({
          connection: 'close',
          lastDisconnect: {
            error: Object.assign(new Error('WhatsApp WebSocket cerrado'), {
              output: { statusCode: reason },
            }),
          },
        });
      }, 0);
    });

    sock.ev.on('creds.update', saveCreds);

    /* -------------------- 🔧 FIX: recepción de mensajes -------------------- */
    sock.ev.on('messages.upsert', async ({ messages, type }) => {
      // ✅ CORRECCIÓN: Procesar notify + append + prepend recientes (con dedupe) según documentación oficial de Baileys
      // https://baileys.wiki/docs/socket/receiving-updates/
      // type === 'notify': mensajes NUEVOS entrantes (lo que necesitamos)
      // type === 'append': puede incluir mensajes recientes tras reconexión
      // type === 'prepend': historial sincronizado; filtrar por antigüedad para recuperar perdidos
      if (!['notify', 'append', 'prepend'].includes(type || '')) {
        console.log(`[WA] ⏭️ Ignorando mensajes tipo '${type || 'undefined'}' (solo notify/append/prepend)`);
        return;
      }

      const incomingMessages = Array.isArray(messages) ? messages : [];
      // Authentication codes never enter lead histories or business automations.
      let messagesToProcess = incomingMessages.filter(message => !(message?.key?.fromMe
        && /^MASMENUAUTH_[A-F0-9]{32}$/.test(message?.key?.id || '')));
      if (messagesToProcess.length === 0) return;

      if (type === 'append' || type === 'prepend') {
        const refNow = Date.now();
        messagesToProcess = messagesToProcess.filter((m) => shouldProcessAppendMessage(m, refNow));
        const skippedByAge = incomingMessages.length - messagesToProcess.length;
        if (skippedByAge > 0) {
          console.log(`[WA] ⏭️ ${type}: ${skippedByAge} mensaje(s) descartados por antigüedad (> ${Math.round(APPEND_MAX_AGE_MS / 60000)} min)`);
        }
        if (messagesToProcess.length === 0) {
          console.log(`[WA] ⏭️ ${type} sin mensajes recientes para procesar`);
          return;
        }
      }

      // ✅ Log de debugging mejorado
      console.log(`[WA] 📩 Procesando ${messagesToProcess.length} mensaje(s) | tipo: ${type} | ${new Date().toISOString()}`);

      for (const msg of messagesToProcess) {
        const processingSlot = acquireMessageProcessingSlot(msg);
        if (!processingSlot.allowed) {
          console.log(`[WA] ⏭️ Mensaje duplicado omitido: id=${msg?.key?.id || 'N/A'} tipo=${type}`);
          continue;
        }
        let messageHandledOk = true;
        try {
          if (type === 'append' || type === 'prepend') {
            const tsMs = getMessageTimestampMs(msg);
            console.log(`[WA] ℹ️ ${type} aceptado: id=${msg?.key?.id || 'N/A'} ts=${tsMs ? new Date(tsMs).toISOString() : 'sin-timestamp'}`);
          }

          // Validación de JID
          let rawJid = (msg?.key?.remoteJid || '').trim();
          const remoteJidAltRaw = msg?.key?.remoteJidAlt;
          const remoteJidAlt = normalizeJid(remoteJidAltRaw);
          const addressingMode = msg?.key?.addressingMode || 'pn';

          if (!rawJid && !remoteJidAlt) {
            const recoveredJid = normalizeJid(resolveSenderFromLid(msg));
            if (recoveredJid) {
              rawJid = recoveredJid;
              console.log(`[WA] ♻️ JID recuperado sin remoteJid/remoteJidAlt: ${recoveredJid}`);
            } else {
              console.warn('[WA] mensaje sin remoteJid/remoteJidAlt ni fallback resoluble, se ignora');
              continue;
            }
          }

          // Ignorar grupos/estados/newsletters
          if ((rawJid || '').endsWith('@g.us') || rawJid === 'status@broadcast' || (rawJid || '').endsWith('@newsletter')) {
            console.log(`[WA] ⏭️ Ignorando mensaje de: ${rawJid} (grupo/canal/newsletter)`);
            continue;
          }

          const isLidRemote = (rawJid || '').endsWith('@lid') || addressingMode === 'lid';
          let jidToUse = normalizeJid(remoteJidAlt || rawJid);

          if (remoteJidAlt && remoteJidAlt.includes('@s.whatsapp.net')) {
            console.log(`[WA] ✅ Usando remoteJidAlt (número real): ${remoteJidAlt}`);
            jidToUse = remoteJidAlt;
          }

          // Manejar mensajes de Business API (@lid) que vienen de FB Ads
          // Estos mensajes tienen el remitente real en senderPn o participant
          if (isLidRemote) {
            console.log(`\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━`);
            console.log(`[WA] 📱 MENSAJE DE FACEBOOK ADS DETECTADO (@lid)`);
            console.log(`━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━`);
            console.log(`   🆔 Message ID: ${msg.key.id}`);
            console.log(`   📍 Remote JID original: ${rawJid || 'N/A'}`);
            console.log(`   👤 Push Name: ${msg.pushName || 'N/A'}`);
            console.log(`   🔍 Key.participant: ${msg.key.participant || 'N/A'}`);
            console.log(`   🔍 Key.senderPn: ${msg.key.senderPn || 'N/A'}`);
            console.log(`   🔍 addressingMode: ${addressingMode}`);
            console.log(`   🔍 remoteJidAlt: ${remoteJidAlt || 'N/A'}`);

            // 🔧 CORRECCIÓN CRÍTICA: Resolver el JID real del usuario
            if (!remoteJidAlt) {
              const realSender = resolveSenderFromLid(msg);

              if (realSender) {
                const normalizedRealSender = normalizeJid(realSender);
                jidToUse = normalizedRealSender;
                if (isUserJid(normalizedRealSender)) {
                  console.log(`   ✅ JID real extraído correctamente: ${normalizedRealSender}`);
                } else if (isLidJid(normalizedRealSender)) {
                  console.warn(
                    `   ⚠️ Sin número real; usando JID @lid provisional: ${normalizedRealSender}`
                  );
                } else {
                  console.warn(
                    `   ⚠️ JID no estándar recuperado; usando provisional: ${normalizedRealSender}`
                  );
                }
              } else {
                const fallbackJid = normalizeJid(rawJid) || normalizeJid(msg?.key?.participant);
                if (fallbackJid) {
                  jidToUse = fallbackJid;
                  console.warn(`   ⚠️ JID real no resuelto; guardando lead provisional con ${fallbackJid}`);
                } else {
                  console.error(`   ❌ NO SE PUDO RESOLVER JID REAL - Mensaje será ignorado`);
                  console.log(`   🔍 Estructura completa del mensaje:`);
                  console.log(JSON.stringify({
                    key: msg.key,
                    pushName: msg.pushName,
                    hasMessage: !!msg.message
                  }, null, 2));
                  console.log(`━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n`);
                  continue; // ❌ Saltar este mensaje si no se puede resolver ningún JID
                }
              }
            } else {
              jidToUse = remoteJidAlt;
            }
            console.log(`   ✅ JID final a usar: ${jidToUse}`);
            console.log(`━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n`);
          }

          const finalJid = normalizeJid(jidToUse);
          const lidJid = isLidRemote ? normalizeJid(rawJid) : null;
          const jidResolved = normalizeJid(remoteJidAlt || finalJid);

          if (!finalJid) {
            console.warn('[WA] mensaje sin JID final válido, se ignora');
            continue;
          }

          const [jidUser, jidDomain] = finalJid.split('@');
          const cleanUser = (jidUser || '').split(':')[0].replace(/\s+/g, '');
          if (!['s.whatsapp.net', 'lid'].includes(jidDomain)) continue;

          const phoneFromResolved = phoneFromJid(jidResolved);
          const phoneFromFinalJid = phoneFromJid(finalJid);
          const derivedPhoneFromUser = jidDomain === 's.whatsapp.net'
            ? normalizePhoneForWA(cleanUser)
            : '';
          const normNum  = phoneFromResolved || phoneFromFinalJid || derivedPhoneFromUser;
          const hasReachableTarget = Boolean(
            isUserJid(jidResolved)
            || isUserJid(finalJid)
            || isLidJid(jidResolved)
            || isLidJid(finalJid)
            || phoneFromResolved
            || phoneFromFinalJid
            || (typeof derivedPhoneFromUser === 'string' && derivedPhoneFromUser.length >= 10)
          );
          const sender = msg.key.fromMe ? 'business' : 'lead';
          console.log(
            `[WA] ↪ msg id=${msg?.key?.id || 'N/A'} sender=${sender} fromMe=${Boolean(msg?.key?.fromMe)} isLidRemote=${isLidRemote} jid=${finalJid}`
          );
          const shouldTrustUnsafeTarget = sender === 'lead' && (
            isSuspiciousPseudoPhoneJid(jidResolved)
            || isSuspiciousPseudoPhoneJid(finalJid)
          );
          const stableLeadId = buildStableLeadId({
            normalizedPhone: normNum,
            resolvedJid: jidResolved,
            fallbackJid: finalJid
          });
          if (!stableLeadId) {
            console.warn('[WA] no se pudo construir leadId estable, se ignora mensaje');
            continue;
          }

          let leadId = stableLeadId;
          const jid      = finalJid;
          const leadResolution = await resolveExistingLeadReference({
            provisionalLeadId: stableLeadId,
            normalizedPhone: normNum,
            resolvedJid: jidResolved,
            jid,
            lidJid,
          });

          if (leadResolution?.leadId && leadResolution.leadId !== stableLeadId) {
            console.log(
              `[WA] ♻️ Lead existente reutilizado: ${stableLeadId} -> ${leadResolution.leadId} (${leadResolution.source})`
            );
            leadId = leadResolution.leadId;
          }

          const leadRef = leadResolution?.leadRef || db.collection('leads').doc(leadId);
          let leadSnap = leadResolution?.leadSnap || await leadRef.get();
          let existingLeadData = leadSnap.exists ? (leadSnap.data() || {}) : null;
          const aliasLeads = Array.isArray(leadResolution?.aliasLeads) ? leadResolution.aliasLeads : [];
          const allowUnsafeFromAliases = aliasLeads.some(
            (item) => item?.data?.allowUnsafeTarget === true
          );

          if (aliasLeads.length > 0) {
            try {
              await consolidateLeadAliasesToCanonical({
                canonicalLeadId: leadId,
                canonicalLeadRef: leadRef,
                aliasLeads,
                normalizedPhone: normNum,
                targetJid: jidResolved || finalJid,
                resolvedJid: jidResolved || '',
                lidJid,
                addressingMode,
                allowUnsafeTarget: Boolean(
                  shouldTrustUnsafeTarget
                  || allowUnsafeFromAliases
                  || existingLeadData?.allowUnsafeTarget === true
                ),
              });
            } catch (error) {
              console.warn(
                `[WA] No se pudo consolidar duplicados para ${leadId}:`,
                error?.message || error
              );
            }
          }

          // Only a new customer message can return an archived contact to manual attention.
          if (sender === 'lead' && isLeadArchived(existingLeadData)) {
            const seconds = Number(msg.messageTimestamp?.toNumber?.() ?? msg.messageTimestamp);
            const restored = await restoreArchivedLeadOnInbound({ db, leadRef,
              messageId: messageDocIdFromWaId(msg?.key?.id),
              receivedAt: Number.isFinite(seconds) && seconds > 0 ? new Date(seconds * 1000) : null });
            if (restored) { leadSnap = await leadRef.get(); existingLeadData = leadSnap.data() || {}; }
          }

          if (!leadSnap.exists) {
            console.log(
              `[WA] 🆕 Creando lead nuevo para mensaje entrante: ${leadId} (stable=${stableLeadId})`
            );
          }

          const metaAdAttribution = sender === 'lead'
            ? extractMetaAdAttribution(msg)
            : { isFromMetaAd: false, indicator: null, path: null, signals: [] };
          const adSignal = sender === 'lead'
            ? {
                isFromMetaAd: metaAdAttribution.isFromMetaAd,
                indicator: metaAdAttribution.indicator,
                path: metaAdAttribution.path,
              }
            : { isFromMetaAd: false, indicator: null, path: null };
          const inboundFromMetaAd = sender === 'lead' && adSignal.isFromMetaAd;
          if (inboundFromMetaAd) {
            console.log(
              `[WA] 🎯 Indicador Meta Ads detectado para ${leadId}: ${adSignal.indicator} (${adSignal.path}) `
              + `ad=${metaAdAttribution.adId || metaAdAttribution.sourceId || 'n/a'} campaign=${metaAdAttribution.campaignId || metaAdAttribution.campaignName || 'n/a'}`
            );
          } else if (sender === 'lead' && isLidRemote) {
            const msgKeys = Object.keys(msg?.message || {});
            console.log(`[WA] ℹ️ @lid sin indicador Meta Ads para ${leadId}. keys=${msgKeys.join(',') || 'sin-keys'}`);
          }

          // Verificar que el mensaje tenga contenido desencriptado
          if (!msg.message || Object.keys(msg.message).length === 0) {
            console.warn(`[WA] ⚠️ Mensaje sin contenido desencriptado desde ${finalJid} - ID: ${msg.key.id}`);

            // Para mensajes con remitente válido, intentar crear el lead de todas formas
            if (finalJid) {
              console.log(`[WA] 🔄 Intentando crear/actualizar lead sin contenido de mensaje para ${finalJid}`);

              const metaAdDecision = resolveMetaAdInbound({
                baseDetected: inboundFromMetaAd,
                leadData: existingLeadData,
                isLidRemote,
                upsertType: type,
              });
              const shouldTreatAsMetaAdInbound = metaAdDecision.isMetaAd;
              if (shouldTreatAsMetaAdInbound && !inboundFromMetaAd) {
                console.log(`[WA] ⚠️ Meta Ads fallback aplicado para ${leadId} (motivo: ${metaAdDecision.reason})`);
              }

              // Trigger interno para inbound de anuncio de Meta
              const cfgSnap = await db.collection('config').doc('appConfig').get();
              const cfg = cfgSnap.exists ? cfgSnap.data() : {};
              const inboundAt = now();
              const fallbackMetaTrigger = cfg.defaultTriggerMetaAds || WEBPROMO_TRIGGER;
              const pushNameRule = shouldTreatAsMetaAdInbound
                ? await resolveTriggerFromMessage(msg.pushName || '', fallbackMetaTrigger)
                : { trigger: fallbackMetaTrigger, source: 'default' };
              const metaTriggerResult = shouldTreatAsMetaAdInbound
                ? await resolveMetaTriggerForInbound({
                    attribution: metaAdAttribution,
                    config: cfg,
                    fallbackTrigger: fallbackMetaTrigger,
                  })
                : { trigger: fallbackMetaTrigger, route: null };
              const metaAdRoute = metaTriggerResult.route;
              const preferPushNameTrigger = shouldTreatAsMetaAdInbound
                && shouldPreferMessageTriggerOverMetaRoute(pushNameRule, metaAdRoute);
              const detectedTrigger = preferPushNameTrigger
                ? (pushNameRule.trigger || fallbackMetaTrigger)
                : (metaTriggerResult.trigger || fallbackMetaTrigger);
              const confidentNoContentTrigger = isConfidentMetaTriggerForNoContent({
                metaRoute: metaAdRoute,
                preferMessageTrigger: preferPushNameTrigger,
                messageRule: pushNameRule,
              });
              const schedulableNoContentTrigger = shouldScheduleMetaAdNoContentTrigger({
                metaRoute: metaAdRoute,
                preferMessageTrigger: preferPushNameTrigger,
                messageRule: pushNameRule,
                allowDefaultFallback: ENABLE_META_NO_CONTENT_FALLBACK_SEQUENCE,
              });
              if (preferPushNameTrigger) {
                console.log(
                  `[WA] 🎯 Meta Ads sin contenido usa trigger '${detectedTrigger}' desde pushName (${pushNameRule.source}) para ${leadId}`
                );
              }
              if (shouldTreatAsMetaAdInbound && schedulableNoContentTrigger && !confidentNoContentTrigger) {
                console.log(
                  `[WA] 🛟 Meta Ads sin contenido programara fallback '${detectedTrigger}' para ${leadId}.`
                );
              } else if (shouldTreatAsMetaAdInbound && !schedulableNoContentTrigger) {
                console.log(
                  `[WA] ⏸️ Meta Ads sin contenido no programa fallback '${detectedTrigger}' para ${leadId}; esperando mensaje legible o ruta especifica.`
                );
              }

              const baseEtiquetas = [];
              if (shouldTreatAsMetaAdInbound) baseEtiquetas.push('MetaAds', detectedTrigger);
              if (!msg.message) baseEtiquetas.push('MensajeNoDesencriptado');

              // 🔧 CRÍTICO: Guardar ambos JID para futuras resoluciones
              const finalJidToPersist = jidResolved || finalJid;
              console.log(`[WA] 📝 Guardando lead con JID: ${finalJidToPersist}`);

              const leadPayload = {
                telefono: normNum,
                nombre: msg.pushName || '',
                jid: finalJidToPersist,
                resolvedJid: jidResolved,
                lidJid,
                addressingMode,
                needsJidResolution: !hasReachableTarget,
                ...(shouldTrustUnsafeTarget ? { allowUnsafeTarget: true } : {}),
                source: shouldTreatAsMetaAdInbound ? 'meta_ads' : 'WhatsApp Business API',
                ...(shouldTreatAsMetaAdInbound
                  ? {
                      campaign: metaAdAttribution.campaignId || metaAdAttribution.campaignName || META_ADS_CAMPAIGN,
                      lastInboundFromAd: true,
                      lastInboundAt: inboundAt,
                      ...buildMetaAttributionPatch(metaAdAttribution, {
                        trigger: detectedTrigger,
                        route: metaAdRoute,
                        inboundAt,
                      }),
                    }
                  : {}),
                lastMessageAt: inboundAt,
              };

              // A web campaign can arrive before WhatsApp decrypts its first message.
              // Start with a system context event, never a fabricated customer message.
              if (sender === 'lead' && sampleConversationHandler && cfg.sampleAgentCampaignEnabled !== false
                && shouldTreatAsMetaAdInbound && isWebsiteCampaignTrigger(detectedTrigger)
                && hasReachableTarget && canAutoStartSampleAgent(existingLeadData || {})) {
                const started = await db.runTransaction(async (tx) => {
                  const currentSnap = await tx.get(leadRef);
                  const current = currentSnap.data() || {};
                  if (!canAutoStartSampleAgent(current)) return false;
                  tx.set(leadRef, {
                    ...(!currentSnap.exists ? { ...buildNewInboundLeadSalesBrainDefaults(), fecha_creacion: inboundAt, estado: 'nuevo', unreadCount: 1 } : {}),
                    ...leadPayload, nombre: current.nombre || leadPayload.nombre,
                    etiquetas: FieldValue.arrayUnion(...baseEtiquetas, 'MuestraChatIA'),
                    sampleAgent: { enabled: true, mode: WEBSITE_SALES_MODE, sales: {}, version: randomUUID(), status: 'collecting', history: [], images: [], brief: {}, confirmationHash: '', source: 'campaign_context', updatedAt: inboundAt },
                  }, { merge: true });
                  return true;
                });
                if (started) {
                  const contextId = `campaign-context:${msg.key.id}`;
                  await persistLeadMessage(leadRef, { sender: 'system', content: '[sample-agent] Conversación de campaña web recibida; primer mensaje sin descifrar.', timestamp: inboundAt }, contextId);
                  await cancelAllSequences(leadId);
                  void trackWhatsappLeadConversionOnce({ leadId, leadPhone: normNum });
                  await sampleConversationHandler({ leadRef, message: { content: '', mediaType: 'campaign_context' }, messageId: contextId });
                  console.log('[sample-campaign] bienvenida iniciada desde contexto de campaña:', leadId);
                  messageHandledOk = false;
                  continue;
                }
              }

              if (!leadSnap.exists) {
                // Crear lead nuevo sin mensaje
                await leadRef.set({
                  ...buildNewInboundLeadSalesBrainDefaults(),
                  ...leadPayload,
                  fecha_creacion: inboundAt,
                  estado: 'nuevo',
                  etiquetas: baseEtiquetas,
                  unreadCount: 1,
                });

                if (shouldTreatAsMetaAdInbound) {
                  const blocked = shouldBlockSequences({}, detectedTrigger);
                  if (schedulableNoContentTrigger && !blocked && hasReachableTarget) {
                    try {
                      await scheduleSequenceForLead(leadId, detectedTrigger, inboundAt);
                      await leadRef.set(
                        {
                          hasActiveSequences: true,
                          estado: 'nuevo',
                          lastMetaAutoScheduledAt: inboundAt,
                          lastMetaSequenceAt: inboundAt,
                        },
                        { merge: true }
                      );
                      console.log(`[WA] 🎯 Meta Ads inbound → secuencia '${detectedTrigger}' programada para ${leadId}`);
                    } catch (seqErr) {
                      console.error(`[WA] ❌ Error programando secuencia desde Meta Ads: ${seqErr?.message || seqErr}`);
                    }
                  } else if (!schedulableNoContentTrigger) {
                    console.log(`[WA] ⏭️ Meta Ads inbound sin contenido: no se programa fallback para ${leadId}.`);
                  } else if (!hasReachableTarget) {
                    console.log(`[WA] ⏭️ Meta Ads inbound sin ruta de envío (${leadId}); secuencia pendiente de resolución de JID.`);
                  } else {
                    console.log(`[WA] ⏭️ Meta Ads inbound detectado pero bloqueado para ${leadId}`);
                  }
                }
              } else {
                // Lead existente: actualizar y verificar si necesita secuencia
                const current = { id: leadSnap.id, ...(existingLeadData || {}) };
                const updatePayload = {
                  ...leadPayload,
                  unreadCount: FieldValue.increment(1),
                };
                if (baseEtiquetas.length > 0) {
                  updatePayload.etiquetas = FieldValue.arrayUnion(...baseEtiquetas);
                }
                await leadRef.set(updatePayload, { merge: true });

                if (shouldTreatAsMetaAdInbound) {
                  const alreadyHas = hasSameTrigger(current.secuenciasActivas, detectedTrigger);
                  const blockState = resolveSequenceBlockState(current, detectedTrigger, { isMetaAd: true });
                  const blocked = blockState.blocked;
                  const metaCooldownActive = hasRecentMetaAutoSchedule(current, inboundAt);
                  if (blockState.overridden) {
                    console.log(
                      `[WA] ♻️ Meta Ads override bloque suave (${blockState.reason}) para ${leadId}`
                    );
                  }

                  if (schedulableNoContentTrigger && !blocked && !alreadyHas && !metaCooldownActive && hasReachableTarget) {
                    try {
                      const programmed = await scheduleSequenceForLead(leadId, detectedTrigger, inboundAt);
                      if (programmed > 0) {
                        await leadRef.set(
                          {
                            hasActiveSequences: true,
                            estado: 'nuevo',
                            lastMetaAutoScheduledAt: inboundAt,
                            lastMetaSequenceAt: inboundAt,
                          },
                          { merge: true }
                        );
                        console.log(`[WA] 🎯 Meta Ads inbound → secuencia '${detectedTrigger}' programada para ${leadId}`);
                      } else {
                        console.log(`[WA] ⏭️ Meta Ads inbound sin reprogramar para ${leadId}: schedule-omit`);
                      }
                    } catch (seqErr) {
                      console.error(`[WA] ❌ Error programando secuencia desde Meta Ads: ${seqErr?.message || seqErr}`);
                    }
                  } else if (!schedulableNoContentTrigger) {
                    console.log(`[WA] ⏭️ Meta Ads inbound sin contenido: no se reprograma fallback para ${leadId}.`);
                  } else if (!hasReachableTarget) {
                    console.log(`[WA] ⏭️ Meta Ads inbound sin ruta de envío (${leadId}); secuencia pendiente de resolución de JID.`);
                  } else {
                    console.log(
                      `[WA] ⏭️ Meta Ads inbound sin reprogramar para ${leadId}: blocked=${blocked}, reason=${blockState.reason}, alreadyHas=${alreadyHas}, cooldown=${metaCooldownActive}`
                    );
                  }
                } else {
                  console.log(`[WA] ⏭️ Mensaje no desencriptado sin indicador Meta Ads para ${leadId}; no se activa WebPromo.`);
                }

                console.log(`[WA] ✅ Lead actualizado desde mensaje no desencriptado: ${leadId}`);
              }

              if (shouldTreatAsMetaAdInbound) {
                void trackWhatsappLeadConversionOnce({ leadId, leadPhone: normNum });
              }
            }
            messageHandledOk = false;
            continue;
          }

          // Parseo de contenido
          let content = '';
          let mediaType = null;
          let mediaUrl = null;
          let documentDetails = null;

          const baseMessage = msg.message || {};
          const inner = normalizeMessageContent(baseMessage) ||
            baseMessage?.ephemeralMessage?.message ||
            baseMessage?.viewOnceMessage?.message ||
            baseMessage?.deviceSentMessage?.message ||
            baseMessage;

          if (inner.videoMessage) {
            mediaType = 'video';
            content = String(inner.videoMessage.caption || '').trim();
            const buffer = await downloadMediaMessage(msg, 'buffer', {}, { logger: Pino() });
            const fileRef = bucket.file(`videos/${normNum}-${Date.now()}.mp4`);
            await fileRef.save(buffer, { contentType: 'video/mp4' });
            const [url] = await fileRef.getSignedUrl({ action: 'read', expires: '03-01-2500' });
            mediaUrl = url;
          } else if (inner.imageMessage) {
            mediaType = 'image';
            content = String(inner.imageMessage.caption || '').trim();
            const buffer = await downloadMediaMessage(msg, 'buffer', {}, { logger: Pino() });
            const fileRef = bucket.file(`images/${normNum}-${Date.now()}.jpg`);
            await fileRef.save(buffer, { contentType: 'image/jpeg' });
            const [url] = await fileRef.getSignedUrl({ action: 'read', expires: '03-01-2500' });
            mediaUrl = url;
          } else if (inner.audioMessage) {
            mediaType = 'audio';
            const buffer = await downloadMediaMessage(msg, 'buffer', {}, { logger: Pino() });
            const fileRef = bucket.file(`audios/${normNum}-${Date.now()}.ogg`);
            await fileRef.save(buffer, { contentType: 'audio/ogg' });
            const [url] = await fileRef.getSignedUrl({ action: 'read', expires: '03-01-2500' });
            mediaUrl = url;
          } else if (inner.documentMessage) {
            mediaType = 'document';
            const { mimetype, fileName: origName } = inner.documentMessage;
            documentDetails = { fileName: String(origName || 'Documento'), mimeType: String(mimetype || 'application/octet-stream') };
            content = String(inner.documentMessage.caption || '').trim();
            const buffer = await downloadMediaMessage(msg, 'buffer', {}, { logger: Pino() });
            const ext = path.extname(origName || '') || '';
            const fileRef = bucket.file(`docs/${normNum}-${Date.now()}${ext}`);
            await fileRef.save(buffer, { contentType: mimetype || 'application/octet-stream' });
            const [url] = await fileRef.getSignedUrl({ action: 'read', expires: '03-01-2500' });
            mediaUrl = url;
          } else if (inner.conversation) {
            mediaType = 'text';
            content = inner.conversation.trim();
          } else if (inner.extendedTextMessage?.text) {
            mediaType = 'text';
            content = inner.extendedTextMessage.text.trim();
          } else {
            mediaType = 'unknown';
            content = '';
          }

          const replyContext = extractReplyContextFromIncomingMessage(inner);
          const parsedMsgData = {
            content,
            mediaType,
            mediaUrl,
            ...(documentDetails || {}),
            ...replyContext,
          };
          if (!hasVisibleMessageContent(parsedMsgData)) {
            console.log('[WA] ⏭️ Mensaje sin contenido visible omitido →', leadId, {
              sender,
              mediaType,
              id: msg?.key?.id || 'N/A',
              keys: Object.keys(inner || {}).join(',') || 'sin-keys',
            });
            messageHandledOk = false;
            continue;
          }

          // Mensajes propios (fromMe)
          if (sender === 'business') {
            if (closingConversationHandler && (existingLeadData?.closing?.state === 'active' || existingLeadData?.welcomeRecovery?.state === 'active')) {
              const id = messageDocIdFromWaId(msg?.key?.id);
              const known = id ? (await leadRef.collection('messages').doc(id).get()).exists : false;
              if (!known && !closingConversationHandler.isSending?.(leadRef.id)) await closingConversationHandler.pause(leadRef);
            }
            const tsNow = now();
            const msgData = {
              ...parsedMsgData,
              sender,
              origin: businessUnitHandler?.isSending?.(leadRef.id) ? 'automation' : 'advisor',
              ...(existingLeadData?.activeBusinessUnitId && existingLeadData.activeBusinessUnitId !== 'web' ? { businessUnitId: existingLeadData.activeBusinessUnitId, channelId: 'shared' } : {}),
              timestamp: tsNow,
            };

            await leadRef.set({
              telefono: normNum,
              jid,
              resolvedJid: jidResolved,
              lidJid,
              addressingMode,
              source: 'WhatsApp',
              ...(leadSnap.exists
                ? {}
                : {
                    fecha_creacion: tsNow,
                    estado: 'nuevo',
                    unreadCount: 0,
                  }),
              ...buildLeadLastMessagePatch(msgData),
            }, { merge: true });

            await persistLeadMessage(leadRef, msgData, msg?.key?.id || null);

            // Comandos administrativos
            const textLower = String(content || '').toLowerCase();

            // #ok = detener secuencias
            if (/\B#ok\b/.test(textLower)) {
              try {
                await cancelAllSequences(leadId);
                await leadRef.set({
                  stopSequences: true,
                  hasActiveSequences: false,
                  etiquetas: FieldValue.arrayUnion('DetenerSecuencia'),
                }, { merge: true });

                console.log(`[WA] #ok → secuencias canceladas para ${leadId}`);
              } catch (e) {
                console.warn('[WA] error aplicando #ok:', e?.message || e);
              }
            }

            // #info = forzar secuencia
            if (/\B#info\b/.test(textLower)) {
              try {
                const cfgSnap = await db.collection('config').doc('appConfig').get();
                const cfg = cfgSnap.exists ? cfgSnap.data() : {};
                const defaultTrigger = cfg.defaultTrigger || 'NuevoLeadWeb';

                const rule = await resolveTriggerFromMessage(content, defaultTrigger);
                const trigger = rule.trigger || defaultTrigger;
                const toCancel = rule.cancel || [];

                const leadSnap = await leadRef.get();
                const leadData = leadSnap.exists ? leadSnap.data() : {};

                if (toCancel.length) {
                  await cancelSequences(leadId, toCancel);
                }

                if (!shouldBlockSequences(leadData, trigger)) {
                  await leadRef.set({
                    etiquetas: FieldValue.arrayUnion(trigger),
                    hasActiveSequences: true,
                  }, { merge: true });

                  await scheduleSequenceForLead(leadId, trigger, now());
                  console.log(`[WA] #info → secuencia ${trigger} programada para ${leadId}`);
                } else {
                  console.log(`[WA] #info → bloqueado para ${leadId}`);
                }
              } catch (e) {
                console.warn('[WA] error aplicando #info:', e?.message || e);
              }
            }

            // #WebPromo = reactivar secuencia manualmente (funciona con @lid)
            try {
              const tags = extractHashtags(content || '');
              const hasWebPromo = tags.some(t => t === '#webpromo' || t === 'webpromo');
              if (hasWebPromo && leadId) {
                const trigger = WEBPROMO_TRIGGER;
                console.log(`[WA] #WebPromo detectado. Activando secuencia '${trigger}' para ${leadId}`);

                await leadRef.set({
                  estado: 'nuevo',
                  etiquetas: FieldValue.arrayUnion(trigger, WEBPROMO_TRIGGER),
                  hasActiveSequences: true
                }, { merge: true });

                const scheduled = await scheduleSequenceForLead(leadId, trigger, now());
                if (scheduled > 0) {
                  console.log(`[WA] ✅ #WebPromo → Secuencia programada (${scheduled} pasos) para ${leadId}`);
                } else {
                  console.error(`[WA] ❌ #WebPromo → No se pudo programar secuencia para ${leadId}`);
                }
              }
            } catch (webPromoErr) {
              console.error('[WA] Error procesando #WebPromo:', webPromoErr?.message || webPromoErr);
            }

            // Fallback: algunos inbounds de Meta Ads pueden llegar como fromMe con @lid.
            // En ese caso aseguramos alta del lead y programación automática del trigger de Meta.
            if (isLidRemote) {
              try {
                const metaAdAttributionAny = extractMetaAdAttribution(msg);
                const adSignalAny = {
                  isFromMetaAd: metaAdAttributionAny.isFromMetaAd,
                  indicator: metaAdAttributionAny.indicator,
                  path: metaAdAttributionAny.path,
                };
                const metaDecision = resolveMetaAdInbound({
                  baseDetected: adSignalAny.isFromMetaAd,
                  leadData: existingLeadData,
                  isLidRemote,
                  upsertType: type,
                });

                if (metaDecision.isMetaAd) {
                  const cfgSnap = await db.collection('config').doc('appConfig').get();
                  const cfg = cfgSnap.exists ? cfgSnap.data() : {};
                  const fallbackMetaTrigger = cfg.defaultTriggerMetaAds || WEBPROMO_TRIGGER;
                  const metaTriggerResult = await resolveMetaTriggerForInbound({
                    attribution: metaAdAttributionAny,
                    config: cfg,
                    fallbackTrigger: fallbackMetaTrigger,
                  });
                  const trigger = metaTriggerResult.trigger || fallbackMetaTrigger;
                  const metaAdRoute = metaTriggerResult.route;
                  const inboundAt = now();

                  const currentSnap = await leadRef.get();
                  const current = currentSnap.exists ? (currentSnap.data() || {}) : {};
                  const blockState = resolveSequenceBlockState(current, trigger, { isMetaAd: true });
                  const blocked = blockState.blocked;
                  const alreadyHas = hasSameTrigger(current.secuenciasActivas, trigger);
                  const cooldown = hasRecentMetaAutoSchedule(current, inboundAt);
                  if (blockState.overridden) {
                    console.log(
                      `[WA] ♻️ fromMe@lid override bloque suave (${blockState.reason}) para ${leadId}`
                    );
                  }

                  if (!blocked && !alreadyHas && !cooldown && hasReachableTarget) {
                    const programmed = await scheduleSequenceForLead(leadId, trigger, inboundAt);
                    if (programmed > 0) {
                      await leadRef.set(
                        {
                          source: 'meta_ads',
                          campaign: metaAdAttributionAny.campaignId || metaAdAttributionAny.campaignName || META_ADS_CAMPAIGN,
                          lastInboundFromAd: true,
                          lastInboundAt: inboundAt,
                          hasActiveSequences: true,
                          estado: 'nuevo',
                          etiquetas: FieldValue.arrayUnion(trigger, 'MetaAds'),
                          lastMetaAutoScheduledAt: inboundAt,
                          lastMetaSequenceAt: inboundAt,
                          ...buildMetaAttributionPatch(metaAdAttributionAny, {
                            trigger,
                            route: metaAdRoute,
                            inboundAt,
                          }),
                        },
                        { merge: true }
                      );
                      console.log(
                        `[WA] 🛟 fromMe@lid fallback → secuencia '${trigger}' programada para ${leadId}`
                        + (metaAdRoute?.routeId ? ` route=${metaAdRoute.routeId}` : ' route=fallback')
                      );
                    } else {
                      console.log(`[WA] ⏭️ fromMe@lid fallback sin programación para ${leadId}: schedule-omit`);
                    }
                  } else {
                    console.log(
                      `[WA] ⏭️ fromMe@lid fallback sin reprogramar para ${leadId}: blocked=${blocked}, reason=${blockState.reason}, alreadyHas=${alreadyHas}, cooldown=${cooldown}, reachable=${hasReachableTarget}`
                    );
                  }
                }
              } catch (fallbackErr) {
                console.warn('[WA] fromMe@lid fallback error:', fallbackErr?.message || fallbackErr);
              }
            }

            console.log('[WA] (fromMe) Mensaje propio guardado →', leadId);
            continue;
          }

          if (businessUnitHandler) {
            const handled = await businessUnitHandler.shared({ leadRef, existing: existingLeadData,
              message: parsedMsgData, waMessageId: msg?.key?.id,
              baseLead: { telefono: normNum, nombre: msg.pushName || '', jid, resolvedJid: jidResolved, lidJid, addressingMode, needsJidResolution: !hasReachableTarget },
              campaignIds: [metaAdAttribution.campaignId, metaAdAttribution.adId, metaAdAttribution.sourceId].filter(Boolean),
            });
            if (handled) continue;
            leadSnap = await leadRef.get(); existingLeadData = leadSnap.exists ? leadSnap.data() : null;
          }

          // Closing owns post-sample conversations, including paused/paid contacts.
          if (closingConversationHandler && existingLeadData?.closing) {
            const msgData = { ...parsedMsgData, sender, timestamp: now() };
            const messageId = await persistLeadMessage(leadRef, msgData, msg?.key?.id || null);
            await leadRef.update(buildLeadLastMessagePatch(msgData, { incrementUnread: true }));
            await closingConversationHandler.receive({ leadRef, message: msgData, messageId });
            continue;
          }
          // Mensajes de leads
          if (sampleConversationHandler && existingLeadData?.sampleAgent?.enabled === true) {
            const msgData = { ...parsedMsgData, sender, timestamp: now() };
            const messageId = await persistLeadMessage(leadRef, msgData, msg?.key?.id || null);
            await leadRef.update(buildLeadLastMessagePatch(msgData, { incrementUnread: true }));
            await sampleConversationHandler({ leadRef, message: msgData, messageId });
            continue;
          }
          const cfgSnap = await db.collection('config').doc('appConfig').get();
          const cfg = cfgSnap.exists ? cfgSnap.data() : {};
          const defaultTrigger = cfg.defaultTrigger || 'NuevoLeadWeb';
          const metaAdTrigger = cfg.defaultTriggerMetaAds || WEBPROMO_TRIGGER;
          const rule = await resolveTriggerFromMessage(content, defaultTrigger);
          let trigger = rule.trigger;
          let triggerSource = rule.source;
          let toCancel = rule.cancel || [];
          let metaAdRoute = null;
          const inboundAt = now();
          const metaAdDecision = resolveMetaAdInbound({
            baseDetected: inboundFromMetaAd,
            leadData: existingLeadData,
            isLidRemote,
            upsertType: type,
          });
          const shouldTreatAsMetaAdInbound = metaAdDecision.isMetaAd;
          if (shouldTreatAsMetaAdInbound) {
            const metaTriggerResult = await resolveMetaTriggerForInbound({
              attribution: metaAdAttribution,
              config: cfg,
              fallbackTrigger: metaAdTrigger,
            });
            metaAdRoute = metaTriggerResult.route;
            const preferMessageTrigger = shouldPreferMessageTriggerOverMetaRoute(rule, metaAdRoute);
            if (preferMessageTrigger) {
              trigger = rule.trigger || metaAdTrigger;
              triggerSource = rule.source;
            } else {
              trigger = metaTriggerResult.trigger || metaAdTrigger;
              triggerSource = 'meta_ad';
              toCancel = [];
            }
            const metaReason = inboundFromMetaAd ? 'signal' : metaAdDecision.reason;
            console.log(
              `[WA] 🎯 Inbound tratado como Meta Ads (${metaReason}): trigger interno '${trigger}' para ${leadId}`
              + (metaAdRoute?.routeId ? ` route=${metaAdRoute.routeId}` : ' route=fallback')
              + (preferMessageTrigger ? ` messageSource=${rule.source}` : '')
            );
          }

          const etiquetaUnion = shouldTreatAsMetaAdInbound ? [trigger, 'MetaAds'] : [trigger];
          let processSequencesAfterPersist = false;

          const baseLead = {
            activeBusinessUnitId: 'web', sharedBusinessUnitId: 'web', activeBusinessUnitChannelId: 'shared', businessUnitIds: [...new Set([...(existingLeadData?.businessUnitIds || []), 'web'])],
            telefono: normNum,
            nombre: msg.pushName || '',
            jid,
            resolvedJid: jidResolved,
            lidJid,
            addressingMode,
            needsJidResolution: !hasReachableTarget,
            ...(shouldTrustUnsafeTarget ? { allowUnsafeTarget: true } : {}),
            source: shouldTreatAsMetaAdInbound ? 'meta_ads' : 'WhatsApp',
            ...(shouldTreatAsMetaAdInbound
              ? {
                  campaign: metaAdAttribution.campaignId || metaAdAttribution.campaignName || META_ADS_CAMPAIGN,
                  lastInboundFromAd: true,
                  lastInboundAt: inboundAt,
                  ...buildMetaAttributionPatch(metaAdAttribution, {
                    trigger,
                    route: metaAdRoute,
                    inboundAt,
                  }),
                }
              : {}),
          };

          // New website inquiries use the sales conversation before any welcome sequence.
          let startSampleAgent = false;
          if (sampleConversationHandler && cfg.sampleAgentCampaignEnabled !== false && hasReachableTarget && canAutoStartSampleAgent(existingLeadData || {})) {
            try {
              startSampleAgent = await isWebsiteInquiry({ text: content, campaign: shouldTreatAsMetaAdInbound ? {
                trigger, campaignName: metaAdAttribution.campaignName || '', headline: metaAdAttribution.headline || '', body: metaAdAttribution.body || '', route: metaAdRoute,
              } : null });
            } catch (error) { console.warn('[sample-campaign] clasificación no disponible; continúa el flujo existente:', error.message); }
          }
          if (startSampleAgent) {
            const takeover = await db.runTransaction(async (tx) => {
              const currentSnap = await tx.get(leadRef);
              const current = currentSnap.data() || {};
              if (!canAutoStartSampleAgent(current)) return false;
              tx.set(leadRef, {
                ...(!currentSnap.exists ? { ...buildNewInboundLeadSalesBrainDefaults(), fecha_creacion: inboundAt, estado: 'nuevo', unreadCount: 0 } : {}),
                ...baseLead,
                nombre: current.nombre || baseLead.nombre,
                source: shouldTreatAsMetaAdInbound ? baseLead.source : current.source || baseLead.source,
                etiquetas: FieldValue.arrayUnion(...etiquetaUnion, 'MuestraChatIA'),
                sampleAgent: { enabled: true, mode: WEBSITE_SALES_MODE, sales: {}, version: randomUUID(), status: 'collecting', history: [], images: [], brief: {}, confirmationHash: '', source: 'website_inquiry', updatedAt: inboundAt },
              }, { merge: true });
              return true;
            });
            if (takeover) {
              const msgData = { ...parsedMsgData, sender, timestamp: inboundAt, ...(shouldTreatAsMetaAdInbound ? { metaAttribution: buildMetaAttributionPatch(metaAdAttribution, { trigger, route: metaAdRoute, inboundAt }).metaAttribution } : {}) };
              const messageId = await persistLeadMessage(leadRef, msgData, msg?.key?.id || null);
              await leadRef.update(buildLeadLastMessagePatch(msgData, { incrementUnread: true }));
              if (shouldTreatAsMetaAdInbound) void trackWhatsappLeadConversionOnce({ leadId, leadPhone: normNum });
              await cancelAllSequences(leadId);
              await sampleConversationHandler({ leadRef, message: msgData, messageId });
              console.log('[sample-campaign] consulta web atendida por agente:', leadId);
              continue;
            }
          }

          // Lead nuevo
          if (!leadSnap.exists) {
            await leadRef.set({
              ...buildNewInboundLeadSalesBrainDefaults(),
              ...baseLead,
              fecha_creacion: inboundAt,
              estado: 'nuevo',
              etiquetas: etiquetaUnion,
              unreadCount: 0,
              lastMessageAt: inboundAt,
            });

            if (toCancel.length) await cancelSequences(leadId, toCancel).catch(() => {});

            const canSchedule = hasReachableTarget && !shouldBlockSequences({}, trigger);
            if (canSchedule) {
              const programmed = await scheduleSequenceForLead(leadId, trigger, inboundAt, {
                debug: true,
                source: triggerSource,
              });
              if (programmed > 0) {
                processSequencesAfterPersist = true;
              }
              if (triggerSource === 'meta_ad') {
                await leadRef.set(
                  {
                    hasActiveSequences: true,
                    estado: 'nuevo',
                    lastMetaAutoScheduledAt: inboundAt,
                    lastMetaSequenceAt: inboundAt,
                  },
                  { merge: true }
                );
              }
              console.log('[WA] ✅ Lead CREADO + secuencia programada:', {
                leadId,
                phone: normNum,
                trigger,
                source: triggerSource,
                scheduledSteps: programmed,
              });
            } else if (!hasReachableTarget) {
              console.log('[WA] ⏭️ Lead CREADO sin ruta de envío; secuencia pendiente de resolución:', { leadId, trigger, source: triggerSource });
            } else {
              console.log('[WA] Lead CREADO (bloqueado); no se programa:', { leadId, trigger });
            }
          } else {
            // Lead existente
            const current = { id: leadSnap.id, ...(existingLeadData || {}) };
            const updatePayload = {
              lastMessageAt: inboundAt,
              lastInboundAt: inboundAt,
              jid,
              resolvedJid: jidResolved,
              lidJid,
              telefono: normNum,
              addressingMode,
              needsJidResolution: !hasReachableTarget,
              ...(shouldTrustUnsafeTarget ? { allowUnsafeTarget: true } : {})
            };
            if (shouldTreatAsMetaAdInbound) {
              updatePayload.source = 'meta_ads';
              updatePayload.campaign = metaAdAttribution.campaignId || metaAdAttribution.campaignName || META_ADS_CAMPAIGN;
              updatePayload.lastInboundFromAd = true;
              updatePayload.lastInboundAt = inboundAt;
              Object.assign(updatePayload, buildMetaAttributionPatch(metaAdAttribution, {
                trigger,
                route: metaAdRoute,
                inboundAt,
              }));
            }
            await leadRef.update(updatePayload);

            if (!current.nombre && msg.pushName) {
              await leadRef.set({ nombre: msg.pushName }, { merge: true });
            }

            await leadRef.set({ etiquetas: FieldValue.arrayUnion(...etiquetaUnion) }, { merge: true });

            if (hasSameTrigger(current.secuenciasActivas, 'LinkAbierto')) {
              toCancel = Array.from(new Set([...(toCancel || []), 'LinkAbierto']));
            }
            if (toCancel.length) await cancelSequences(leadId, toCancel).catch(() => {});

            const isMetaAutoTrigger = triggerSource === 'meta_ad';
            const blockState = resolveSequenceBlockState(current, trigger, { isMetaAd: isMetaAutoTrigger });
            const blocked = blockState.blocked;
            const alreadyHas = hasSameTrigger(current.secuenciasActivas, trigger);
            const isSchedulableSource = triggerSource === 'hashtag'
              || triggerSource === 'db'
              || triggerSource === 'text'
              || isMetaAutoTrigger;
            const metaCooldownActive = isMetaAutoTrigger && hasRecentMetaAutoSchedule(current, inboundAt);
            if (blockState.overridden) {
              console.log(
                `[WA] ♻️ Inbound override bloque suave (${blockState.reason}) para ${leadId} trigger=${trigger}`
              );
            }

            if (!blocked && !alreadyHas && !metaCooldownActive && hasReachableTarget && isSchedulableSource) {
              const programmed = await scheduleSequenceForLead(leadId, trigger, inboundAt, {
                debug: true,
                source: triggerSource,
              });
              if (programmed > 0) {
                processSequencesAfterPersist = true;
                if (triggerSource === 'meta_ad') {
                  await leadRef.set(
                    {
                      estado: 'nuevo',
                      hasActiveSequences: true,
                      lastMetaAutoScheduledAt: inboundAt,
                      lastMetaSequenceAt: inboundAt,
                    },
                    { merge: true }
                  );
                }
                console.log('[WA] ✅ Lead ACTUALIZADO (reprogramado):', {
                  leadId,
                  trigger,
                  source: triggerSource,
                  scheduledSteps: programmed,
                });
              } else {
                console.log('[WA] Lead ACTUALIZADO (sin reprogramar):', {
                  leadId,
                  trigger,
                  source: triggerSource,
                  blocked,
                  reason: 'schedule-omit'
                });
              }
            } else {
              console.log('[WA] Lead ACTUALIZADO (sin reprogramar):', {
                leadId,
                trigger,
                source: triggerSource,
                blocked,
                reason: !hasReachableTarget
                  ? 'sin-ruta-envio'
                  : (blocked
                    ? `bloqueado:${blockState.reason}`
                    : (alreadyHas
                      ? 'ya-activo'
                      : (metaCooldownActive ? 'meta-cooldown' : 'trigger=default')))
              });
            }
          }

          // Guardar mensaje
          const msgData = {
            ...parsedMsgData,
            sender,
            timestamp: now(),
            ...(shouldTreatAsMetaAdInbound
              ? {
                  metaAttribution: buildMetaAttributionPatch(metaAdAttribution, {
                    trigger,
                    route: metaAdRoute,
                    inboundAt,
                  }).metaAttribution,
                }
              : {}),
          };
          const persistedMessageId = await persistLeadMessage(leadRef, msgData, msg?.key?.id || null);

          const upd = buildLeadLastMessagePatch(msgData, { incrementUnread: sender === 'lead' });
          await leadRef.update(upd);

          console.log('[WA] Guardado mensaje →', leadId, { mediaType, hasText: !!content, hasMedia: !!mediaUrl });

          if (shouldTreatAsMetaAdInbound) {
            void trackWhatsappLeadConversionOnce({ leadId, leadPhone: normNum });
          }

          if (processSequencesAfterPersist) {
            processLeadSequences(leadId)
              .then((result) => {
                console.log('[WA] 🚀 Secuencia procesada post-inbound:', {
                  leadId,
                  trigger,
                  processed: result?.processed || 0,
                  reason: result?.reason || null,
                });
              })
              .catch((err) => {
                console.warn('[WA] ⚠️ No se pudo procesar secuencia post-inbound:', err?.message || err);
              });
          }

          // Detector de respuestas: clasifica, y según el resultado actúa
          // (no bloquea el pipeline; nunca lanza)
          if (mediaType === 'text' && content) {
            const leadDataForAi = {
              ...(existingLeadData || {}),
              nombre: existingLeadData?.nombre || msg.pushName || '',
              telefono: normNum,
            };
            handleInboundLeadReply({
              leadRef,
              leadId,
              leadData: leadDataForAi,
              latestText: content,
              inputMessageId: persistedMessageId,
            })
              .then(async (result) => {
                if (!result?.ok) return;

                // C: respuesta de compra → detener secuencias de marketing para que el humano cierre.
                if (result.classification?.hot && !result.automated) {
                  await cancelAllSequences(leadId).catch(() => {});
                }

                // D: lead listo para comprar → avisar al dueño al instante (dedupe ~4h).
                if (result.classification?.intent === 'ready_to_buy' && !result.automated) {
                  const lastAlertMs = leadDataForAi?.ownerAlertAt?.toMillis?.() || 0;
                  if (Date.now() - lastAlertMs > 4 * 60 * 60 * 1000) {
                    const nombreAlerta = String(leadDataForAi?.nombre || '').trim() || 'Lead';
                    const telAlerta = String(normNum || leadDataForAi?.telefono || '').trim();
                    const avisado = await notifyOwner(
                      `🔥 LEAD CALIENTE listo para comprar\n${nombreAlerta} (${telAlerta})\nDijo: "${String(content).slice(0, 160)}"\nEntra al chat y mándale los datos de pago para cerrar.`
                    );
                    if (avisado) {
                      await leadRef.set({ ownerAlertAt: now() }, { merge: true }).catch(() => {});
                    }
                  }
                }

                // A: intención positiva → enviar el formulario de muestra automáticamente.
                if (result.autoFormLink?.message) {
                  try {
                    await sendMessageToLead(leadId, result.autoFormLink.message, {});
                    const sentAt = now();
                    await leadRef.set(
                      {
                        formLinkSentAt: sentAt,
                        formLinkSentUrl: String(result.autoFormLink.url || ''),
                        autoFormLinkSent: true,
                        autoFormLinkStatus: 'sent',
                        autoFormLinkSentAt: sentAt,
                        lastOutboundAt: sentAt,
                        etiquetas: FieldValue.arrayUnion('FormLinkSent'),
                      },
                      { merge: true }
                    ).catch(() => {});
                    console.log(`[auto-form-link] enviado a ${leadId}`);
                  } catch (err) {
                    await leadRef.set(
                      {
                        autoFormLinkStatus: 'failed',
                        autoFormLinkLastError: String(err?.message || err).slice(0, 240),
                      },
                      { merge: true }
                    ).catch(() => {});
                    console.warn('[auto-form-link] no se pudo enviar:', err?.message || err);
                  }
                }
              })
              .catch(() => {});
          }
        } catch (err) {
          messageHandledOk = false;
          console.error('[WA] ❌ Error procesando mensaje:', err);
        } finally {
          finalizeMessageProcessing(processingSlot.key, messageHandledOk);
        }
      }
    });

    return sock;
  } catch (error) {
    whatsappSock = null;
    connectionStatus = 'Desconectado';
    setLastConnectionErrorFrom(error);
    console.error('Error al conectar con WhatsApp:', error);
    throw error;
  } finally {
    whatsappConnecting = false;
  }
}


/* ----------------------------- helpers envío ---------------------------- */
export function getLatestQR() { return latestQR; }
export function getConnectionStatus() { return connectionStatus; }
export function getLastConnectionError() { return lastConnectionError; }
export function getWhatsAppSock() { return connectionStatus === 'Conectado' ? whatsappSock : null; }
export function getSessionPhone() { return sessionPhone; }

export async function refreshLeadProfilePicture(input = {}) {
  const sock = assertConnectedWhatsAppSock();
  const request = input && typeof input === 'object' && !Array.isArray(input)
    ? input
    : { leadId: String(input || ''), phone: String(input || '') };

  const requestedLeadId = String(request.leadId || '').trim();
  let leadRef = null;
  let leadData = null;

  if (requestedLeadId) {
    const snap = await db.collection('leads').doc(requestedLeadId).get();
    if (snap.exists) {
      leadRef = snap.ref;
      leadData = snap.data() || {};
    }
  }

  const resolveInputs = Array.from(new Set([
    request.resolvedJid,
    request.jid,
    request.lidJid,
    leadData?.resolvedJid,
    leadData?.jid,
    leadData?.lidJid,
    request.phone,
    leadData?.telefono,
    requestedLeadId,
  ].map((value) => String(value || '').trim()).filter(Boolean)));

  let resolved = null;
  for (const candidate of resolveInputs) {
    try {
      const item = await resolveLeadAndTarget(candidate);
      if (item?.leadId || item?.targetJid) {
        resolved = item;
        break;
      }
    } catch (error) {
      console.warn('[WA] No se pudo resolver candidato para foto de perfil:', candidate, error?.message || error);
    }
  }

  const leadId = resolved?.leadId || requestedLeadId;
  const num = resolved?.num || normalizePhoneForWA(request.phone || leadData?.telefono || '');
  const targetJid = resolved?.targetJid || '';
  leadRef = resolved?.leadRef || leadRef || (leadId ? db.collection('leads').doc(String(leadId)) : null);

  if (!leadId || !leadRef) {
    throw new Error('No se pudo resolver el lead o su destino WhatsApp.');
  }

  let profilePhotoUrl = '';
  let remoteProfilePhotoUrl = '';
  let unavailable = false;
  let selectedTargetJid = '';
  const jidCandidates = buildProfilePictureJidCandidates({
    targetJid,
    resolvedJid: request.resolvedJid || leadData?.resolvedJid || '',
    jid: request.jid || leadData?.jid || '',
    lidJid: request.lidJid || leadData?.lidJid || '',
    phone: num || request.phone || leadData?.telefono || '',
  });

  if (jidCandidates.length === 0) {
    throw new Error('No se pudo resolver el JID para consultar la foto.');
  }

  const expandedJidCandidates = [...jidCandidates];
  if (typeof sock.onWhatsApp === 'function') {
    for (const candidateJid of jidCandidates) {
      if (!isUserJid(candidateJid)) continue;
      const candidatePhone = phoneFromJid(candidateJid);
      if (!candidatePhone) continue;
      try {
        const matches = await sock.onWhatsApp(candidatePhone);
        (Array.isArray(matches) ? matches : []).forEach((match) => {
          const verifiedJid = normalizeJid(match?.jid || '');
          if (verifiedJid && !expandedJidCandidates.includes(verifiedJid)) {
            expandedJidCandidates.unshift(verifiedJid);
          }
        });
      } catch (verifyError) {
        console.warn(
          `[WA] No se pudo verificar JID para foto (${candidatePhone}):`,
          verifyError?.message || verifyError
        );
      }
    }
  }

  try {
    if (typeof sock.profilePictureUrl !== 'function') {
      throw new Error('La sesión de WhatsApp no permite consultar fotos de perfil.');
    }
    for (const candidateJid of expandedJidCandidates) {
      try {
        remoteProfilePhotoUrl = String(await sock.profilePictureUrl(candidateJid, 'image') || '').trim();
        if (remoteProfilePhotoUrl) {
          selectedTargetJid = candidateJid;
          try {
            profilePhotoUrl = await mirrorProfilePhotoToStorage({
              leadId,
              sourceUrl: remoteProfilePhotoUrl,
            });
          } catch (mirrorError) {
            console.warn(
              `[WA] No se pudo guardar foto de perfil en Storage para ${leadId}:`,
              mirrorError?.message || mirrorError
            );
            profilePhotoUrl = remoteProfilePhotoUrl;
          }
          break;
        }
      } catch (candidateError) {
        console.warn(
          `[WA] Foto no disponible con candidato ${candidateJid}:`,
          candidateError?.message || candidateError
        );
      }
    }
  } catch (error) {
    unavailable = true;
    console.warn(
      `[WA] No se pudo obtener foto de perfil para ${leadId}:`,
      error?.message || error
    );
  }

  const targetRef = leadRef || db.collection('leads').doc(String(leadId));
  await targetRef.set({
    ...(num ? { telefono: num } : {}),
    whatsappProfilePhotoUrl: profilePhotoUrl,
    whatsappProfilePhotoRemoteUrl: remoteProfilePhotoUrl,
    whatsappProfilePhotoFetchedAt: now(),
    whatsappProfilePhotoUnavailable: unavailable || !profilePhotoUrl,
    ...(selectedTargetJid ? { whatsappProfilePhotoJid: selectedTargetJid } : {}),
  }, { merge: true });

  return {
    success: true,
    leadId,
    targetJid: selectedTargetJid || targetJid || expandedJidCandidates[0],
    profilePhotoUrl,
    remoteProfilePhotoUrl,
    attemptedJids: expandedJidCandidates,
    unavailable: unavailable || !profilePhotoUrl,
  };
}

export async function refreshLeadProfilePicturesBatch(items = []) {
  const rows = Array.isArray(items) ? items.slice(0, 8) : [];
  const results = [];

  for (const item of rows) {
    try {
      const result = await refreshLeadProfilePicture(item);
      results.push({
        success: true,
        leadId: result.leadId,
        profilePhotoUrl: result.profilePhotoUrl || '',
        unavailable: Boolean(result.unavailable),
      });
    } catch (error) {
      results.push({
        success: false,
        leadId: String(item?.leadId || '').trim(),
        error: error?.message || 'No se pudo consultar la foto.',
      });
    }
  }

  return {
    success: true,
    results,
  };
}

async function resolveLeadAndTarget(phoneOrJid) {
  const raw = String(phoneOrJid || '');
  const isJidInput = raw.includes('@');
  const normalizedInputJid = isJidInput ? normalizeJid(raw) : null;
  let num = isJidInput ? phoneFromJid(normalizedInputJid) : normalizePhoneForWA(raw);

  const provisionalLeadId = normalizedInputJid || null;
  const initialNumericTarget = isSafePhoneForJidFallback(num) ? `${num}@s.whatsapp.net` : null;
  let leadId = normalizedInputJid || null;
  let targetJid = normalizedInputJid || initialNumericTarget;
  let leadData = null;
  let leadRef = null;

  if (normalizedInputJid) {
    const snap = await db.collection('leads').doc(normalizedInputJid).get();
    if (snap.exists) {
      leadId = snap.id;
      leadData = snap.data() || {};
      leadRef = snap.ref;
    }
  }

  if (!num && leadData) {
    num = normalizePhoneForWA(leadData.telefono || '') || phoneFromJid(leadData.resolvedJid || leadData.jid || leadId);
  }

  if (!leadData && num) {
    const q = await db.collection('leads').where('telefono', '==', num).limit(1).get();
    if (!q.empty) {
      leadId = q.docs[0].id;
      leadData = q.docs[0].data() || {};
      leadRef = q.docs[0].ref;
    }
  }

  const bestRef = await resolveExistingLeadReference({
    provisionalLeadId: leadId || provisionalLeadId || '',
    normalizedPhone: num,
    resolvedJid: leadData?.resolvedJid || normalizedInputJid,
    jid: leadData?.jid || normalizedInputJid,
    lidJid: leadData?.lidJid || (normalizedInputJid?.endsWith('@lid') ? normalizedInputJid : null),
  });
  if (bestRef?.leadId) {
    leadId = bestRef.leadId;
    leadRef = bestRef.leadRef;
    leadData = bestRef.leadSnap?.data?.() || bestRef.leadSnap?.data() || leadData;
  }
  const aliasLeads = Array.isArray(bestRef?.aliasLeads) ? bestRef.aliasLeads : [];
  const allowUnsafeFromAliases = aliasLeads.some((item) => item?.data?.allowUnsafeTarget === true);

  if (!num && leadData) {
    num = normalizePhoneForWA(leadData.telefono || '') || phoneFromJid(leadData.resolvedJid || leadData.jid || leadId);
  }

  if (leadData) {
    const candidateJid = normalizeJid(leadData.resolvedJid || leadData.jid || leadId);
    const lidCandidate = normalizeJid(leadData.lidJid || '');
    const allowUnsafeTarget = leadData?.allowUnsafeTarget === true || allowUnsafeFromAliases;
    const hasLidContext = isLidJid(lidCandidate) || isLidJid(normalizedInputJid);
    const candidateIsSuspicious = isSuspiciousPseudoPhoneJid(candidateJid);
    const canUseNumericFallback = Boolean(
      num
      && (
        /^521\d{10}$/.test(String(num))
        || (!hasLidContext && /^52\d{10}$/.test(String(num)))
        || (!hasLidContext && /^\d{10}$/.test(String(num)))
      )
    );
    const candidateLooksWrongForLid = Boolean(
      hasLidContext && isUserJid(candidateJid) && candidateIsSuspicious
    );

    if (candidateLooksWrongForLid && isLidJid(lidCandidate)) {
      targetJid = lidCandidate;
    } else if (isUserJid(candidateJid) && (!candidateIsSuspicious || allowUnsafeTarget)) {
      targetJid = candidateJid;
    } else if (isLidJid(candidateJid)) {
      targetJid = candidateJid;
    } else if (isLidJid(lidCandidate)) {
      targetJid = lidCandidate;
    } else if (canUseNumericFallback) {
      targetJid = `${num}@s.whatsapp.net`;
    } else if (candidateJid && (!candidateIsSuspicious || allowUnsafeTarget)) {
      targetJid = candidateJid;
    } else {
      targetJid = null;
      if (candidateIsSuspicious) {
        console.warn(
          `[WA] Destino bloqueado por JID sospechoso (${candidateJid}) para lead ${leadId}.`
        );
      }
    }
  } else if (num) {
    targetJid = isSafePhoneForJidFallback(num) ? `${num}@s.whatsapp.net` : null;
  }

  if (!leadId && num && isSafePhoneForJidFallback(num)) {
    leadId = `${num}@s.whatsapp.net`;
  }

  if (leadId && aliasLeads.length > 0) {
    const allowUnsafeTarget = leadData?.allowUnsafeTarget === true || allowUnsafeFromAliases;
    try {
      await consolidateLeadAliasesToCanonical({
        canonicalLeadId: leadId,
        canonicalLeadRef: leadRef,
        aliasLeads,
        normalizedPhone: num,
        targetJid: targetJid || (leadData?.jid || ''),
        resolvedJid: leadData?.resolvedJid || '',
        lidJid: leadData?.lidJid || '',
        addressingMode: leadData?.addressingMode || '',
        allowUnsafeTarget,
      });
    } catch (error) {
      console.warn(
        `[WA] No se pudo consolidar aliases para lead ${leadId}:`,
        error?.message || error
      );
    }
  }

  return { leadId, targetJid, num, leadData, leadRef, provisionalLeadId };
}

async function ensureLeadDocForOutbound({
  leadRef,
  leadId,
  targetJid,
  num,
}) {
  const targetRef = leadRef || (leadId ? db.collection('leads').doc(String(leadId)) : null);
  if (!targetRef) return null;

  const snap = await targetRef.get();
  if (snap.exists) return targetRef;

  const normalizedTarget = normalizeJid(targetJid || leadId || '');
  const phone = String(num || phoneFromJid(normalizedTarget) || '').replace(/\D/g, '');

  const patch = {
    fecha_creacion: now(),
    estado: 'nuevo',
    source: 'manual',
    unreadCount: 0,
    ...(phone ? { telefono: phone } : {}),
    ...(normalizedTarget ? { jid: normalizedTarget } : {}),
  };

  if (isUserJid(normalizedTarget) && !isSuspiciousPseudoPhoneJid(normalizedTarget)) {
    patch.resolvedJid = normalizedTarget;
    patch.needsJidResolution = false;
  } else if (isLidJid(normalizedTarget)) {
    patch.lidJid = normalizedTarget;
    patch.needsJidResolution = true;
  }

  await targetRef.set(patch, { merge: true });
  return targetRef;
}

async function syncAliasLeadToCanonical({
  provisionalLeadId,
  canonicalLeadId,
  targetJid,
  num,
}) {
  if (!provisionalLeadId || !canonicalLeadId || provisionalLeadId === canonicalLeadId) return;

  const aliasRef = db.collection('leads').doc(String(provisionalLeadId));
  const aliasSnap = await aliasRef.get();
  if (!aliasSnap.exists) return;

  const patch = {
    mergedInto: canonicalLeadId,
    mergedAt: now(),
    ...(targetJid ? { resolvedJid: targetJid, jid: targetJid } : {}),
    ...(num ? { telefono: num } : {}),
  };

  if (isUserJid(targetJid)) {
    patch.needsJidResolution = false;
  }

  await aliasRef.set(patch, { merge: true });
}

// Avisa al dueño por WhatsApp (a su propio número, definido en OWNER_WHATSAPP).
async function notifyOwner(text) {
  const raw = String(process.env.OWNER_WHATSAPP || process.env.OWNER_PHONE || '').replace(/\D/g, '');
  if (raw.length < 10 || !getWhatsAppSock()) return false;
  const jid = `${raw}@s.whatsapp.net`;
  try {
    await sendWhatsAppMessage(jid, { text: String(text || '').slice(0, 900), linkPreview: false });
    return true;
  } catch (err) {
    console.warn('[notifyOwner] no se pudo avisar al dueño:', err?.message || err);
    return false;
  }
}

export async function sendMessageToLead(phoneOrJid, messageContent, options = {}) {
  assertConnectedWhatsAppSock();

  const { leadId, targetJid, num, leadData, provisionalLeadId, leadRef } = await resolveLeadAndTarget(phoneOrJid);
  assertBusinessUnitSender(leadData);

  if (!targetJid) throw new Error('No se pudo resolver JID de destino');

  const replyToWaMessageId = String(options?.replyToWaMessageId || '').trim();
  const replyPreview = String(options?.replyPreview || '').trim();
  const replySender = String(options?.replySender || '').toLowerCase();
  const quoted = await resolveQuotedMessageForSend({
    leadRef,
    targetJid,
    waMessageId: replyToWaMessageId,
    fallbackPreview: replyPreview,
    fallbackFromMe: replySender === 'business',
  });

  const sendOptions = { timeoutMs: 60_000 };
  if (quoted) sendOptions.quoted = quoted;

  let sent;
  try {
    sent = await sendWhatsAppMessage(
      targetJid,
      { text: messageContent, linkPreview: false },
      sendOptions
    );
  } catch (error) {
    if (error?.code === 'WA_NOT_CONNECTED' || error?.isWaUnavailable === true) {
      throw error;
    }
    if (quoted) {
      console.warn(
        `[WA] quoted falló para ${targetJid} (msgId=${replyToWaMessageId}). Reintentando sin quoted:`,
        error?.message || error
      );
      sent = await sendWhatsAppMessage(
        targetJid,
        { text: messageContent, linkPreview: false },
        { timeoutMs: 60_000 }
      );
    } else {
      throw error;
    }
  }

  if (leadId) {
    const sentRemoteJid = normalizeJid(sent?.key?.remoteJid || sent?.key?.remoteJidAlt || '');
    const resolvedOutboundJid = (
      isUserJid(sentRemoteJid) && !isSuspiciousPseudoPhoneJid(sentRemoteJid)
    )
      ? sentRemoteJid
      : '';
    const jidToPersist = normalizeJid(resolvedOutboundJid || targetJid || '');
    const allowUnsafeTarget = leadData?.allowUnsafeTarget === true;

    const outMsg = {
      content: messageContent,
      sender: 'business',
      timestamp: now(),
      ...(replyToWaMessageId ? { replyToWaMessageId } : {}),
      ...(replyPreview ? { replyToPreview: replyPreview.slice(0, 160) } : {}),
    };
    const canonicalRef = await ensureLeadDocForOutbound({
      leadRef,
      leadId,
      targetJid,
      num,
    });
    await persistLeadMessage(canonicalRef, outMsg, sent?.key?.id || null);
    await canonicalRef.set(
      {
        ...buildLeadLastMessagePatch(outMsg),
        lastOutboundAt: now(),
        ...(num ? { telefono: num } : {}),
        ...(jidToPersist ? { jid: jidToPersist } : {}),
        ...(isUserJid(jidToPersist) && (!isSuspiciousPseudoPhoneJid(jidToPersist) || allowUnsafeTarget)
          ? { resolvedJid: jidToPersist, needsJidResolution: false }
          : {}),
        ...(isLidJid(jidToPersist)
          ? { lidJid: jidToPersist, needsJidResolution: true }
          : (isLidJid(leadData?.lidJid || '') ? { lidJid: normalizeJid(leadData.lidJid), needsJidResolution: true } : {})),
        ...(allowUnsafeTarget ? { allowUnsafeTarget: true } : {}),
      },
      { merge: true }
    );

    if (resolvedOutboundJid) {
      try {
        const reconcile = await resolveExistingLeadReference({
          provisionalLeadId: leadId,
          normalizedPhone: num,
          resolvedJid: resolvedOutboundJid,
          jid: resolvedOutboundJid,
          lidJid: leadData?.lidJid || (isLidJid(targetJid) ? targetJid : ''),
        });
        const aliasLeads = [
          ...(Array.isArray(reconcile?.aliasLeads) ? reconcile.aliasLeads : []),
          ...(
            reconcile?.leadId && reconcile.leadId !== leadId
              ? [{
                id: reconcile.leadId,
                data: reconcile.leadSnap?.data?.() || reconcile.leadSnap?.data() || {},
              }]
              : []
          ),
        ];

        if (aliasLeads.length > 0) {
          await consolidateLeadAliasesToCanonical({
            canonicalLeadId: leadId,
            canonicalLeadRef: canonicalRef,
            aliasLeads,
            normalizedPhone: num,
            targetJid: jidToPersist,
            resolvedJid: resolvedOutboundJid,
            lidJid: leadData?.lidJid || '',
            addressingMode: leadData?.addressingMode || '',
            allowUnsafeTarget,
          });
        }
      } catch (error) {
        console.warn(
          `[WA] No se pudo reconciliar lead por remoteJid enviado (${leadId} -> ${resolvedOutboundJid}):`,
          error?.message || error
        );
      }
    }

    await syncAliasLeadToCanonical({
      provisionalLeadId,
      canonicalLeadId: leadId,
      targetJid,
      num,
    });
  }
  return { success: true, waMessageId: sent?.key?.id || '', leadId };
}

export async function resolveLeadCallTarget(leadId) {
  const resolved = await resolveLeadAndTarget(leadId);
  assertBusinessUnitSender(resolved.leadData);
  if (!resolved.targetJid || !/@(s\.whatsapp\.net|lid)$/.test(resolved.targetJid)) {
    throw new Error('No se pudo resolver un destino seguro para la llamada.');
  }
  if (resolved.leadData?.activeBusinessUnitChannelId === 'dedicated') {
    throw new Error('Las llamadas requieren la sesión principal de WhatsApp.');
  }
  return resolved.targetJid;
}

export async function sendImageToLead(phoneOrJid, imageUrl, caption = '') {
  assertConnectedWhatsAppSock();

  const { leadId, targetJid, num, leadData, provisionalLeadId, leadRef } = await resolveLeadAndTarget(phoneOrJid);
  assertBusinessUnitSender(leadData);
  if (!targetJid) throw new Error('No se pudo resolver JID de destino');

  const sent = await sendWhatsAppMessage(
    targetJid,
    {
      image: { url: imageUrl },
      caption: caption || '',
    },
    { timeoutMs: 120_000 }
  );

  if (leadId) {
    const sentRemoteJid = normalizeJid(sent?.key?.remoteJid || sent?.key?.remoteJidAlt || '');
    const resolvedOutboundJid = (
      isUserJid(sentRemoteJid) && !isSuspiciousPseudoPhoneJid(sentRemoteJid)
    )
      ? sentRemoteJid
      : '';
    const jidToPersist = normalizeJid(resolvedOutboundJid || targetJid || '');
    const allowUnsafeTarget = leadData?.allowUnsafeTarget === true;

    const outMsg = {
      content: caption || '',
      mediaType: 'image',
      mediaUrl: imageUrl,
      sender: 'business',
      timestamp: now(),
    };
    const canonicalRef = await ensureLeadDocForOutbound({
      leadRef,
      leadId,
      targetJid,
      num,
    });
    await persistLeadMessage(canonicalRef, outMsg, sent?.key?.id || null);
    await canonicalRef.set(
      {
        ...buildLeadLastMessagePatch(outMsg),
        lastOutboundAt: now(),
        ...(num ? { telefono: num } : {}),
        ...(jidToPersist ? { jid: jidToPersist } : {}),
        ...(isUserJid(jidToPersist) && (!isSuspiciousPseudoPhoneJid(jidToPersist) || allowUnsafeTarget)
          ? { resolvedJid: jidToPersist, needsJidResolution: false }
          : {}),
        ...(isLidJid(jidToPersist)
          ? { lidJid: jidToPersist, needsJidResolution: true }
          : (isLidJid(leadData?.lidJid || '') ? { lidJid: normalizeJid(leadData.lidJid), needsJidResolution: true } : {})),
        ...(allowUnsafeTarget ? { allowUnsafeTarget: true } : {}),
      },
      { merge: true }
    );

    if (resolvedOutboundJid) {
      try {
        const reconcile = await resolveExistingLeadReference({
          provisionalLeadId: leadId,
          normalizedPhone: num,
          resolvedJid: resolvedOutboundJid,
          jid: resolvedOutboundJid,
          lidJid: leadData?.lidJid || (isLidJid(targetJid) ? targetJid : ''),
        });
        const aliasLeads = [
          ...(Array.isArray(reconcile?.aliasLeads) ? reconcile.aliasLeads : []),
          ...(
            reconcile?.leadId && reconcile.leadId !== leadId
              ? [{
                id: reconcile.leadId,
                data: reconcile.leadSnap?.data?.() || reconcile.leadSnap?.data() || {},
              }]
              : []
          ),
        ];

        if (aliasLeads.length > 0) {
          await consolidateLeadAliasesToCanonical({
            canonicalLeadId: leadId,
            canonicalLeadRef: canonicalRef,
            aliasLeads,
            normalizedPhone: num,
            targetJid: jidToPersist,
            resolvedJid: resolvedOutboundJid,
            lidJid: leadData?.lidJid || '',
            addressingMode: leadData?.addressingMode || '',
            allowUnsafeTarget,
          });
        }
      } catch (error) {
        console.warn(
          `[WA] No se pudo reconciliar lead por remoteJid de imagen (${leadId} -> ${resolvedOutboundJid}):`,
          error?.message || error
        );
      }
    }

    await syncAliasLeadToCanonical({
      provisionalLeadId,
      canonicalLeadId: leadId,
      targetJid,
      num,
    });
  }

  return { success: true, waMessageId: sent?.key?.id || '', leadId };
}

export async function sendMediaUrlToLead(phoneOrJid, {
  mediaType = '',
  mediaUrl = '',
  caption = '',
  fileName = '',
  mimeType = '',
} = {}) {
  const safeTypeRaw = String(mediaType || '').trim().toLowerCase();
  const safeUrl = String(mediaUrl || '').trim();
  const safeCaption = String(caption || '');
  const safeFileName = String(fileName || '').trim();
  const safeMimeType = String(mimeType || '').trim();

  if (!safeUrl) throw new Error('Falta mediaUrl');
  if (safeTypeRaw === 'image') {
    return sendImageToLead(phoneOrJid, safeUrl, safeCaption);
  }

  const safeType = (
    safeTypeRaw === 'video'
      ? 'video'
      : (safeTypeRaw === 'document' || safeTypeRaw === 'pdf')
        ? 'document'
        : ''
  );
  if (!safeType) {
    throw new Error('mediaType inválido. Usa: image, video, document o pdf');
  }

  assertConnectedWhatsAppSock();

  const { leadId, targetJid, num, leadData, provisionalLeadId, leadRef } = await resolveLeadAndTarget(phoneOrJid);
  assertBusinessUnitSender(leadData);
  if (!targetJid) throw new Error('No se pudo resolver JID de destino');

  const inferNameFromUrl = (rawUrl = '') => {
    const clean = String(rawUrl || '').split('?')[0];
    const piece = decodeURIComponent(clean.split('/').pop() || '').trim();
    return piece || '';
  };

  const documentMime = safeMimeType
    || (/\.pdf(\?|#|$)/i.test(safeUrl) ? 'application/pdf' : 'application/octet-stream');
  const documentName = safeFileName || inferNameFromUrl(safeUrl) || 'archivo';

  const payload = safeType === 'video'
    ? {
      video: { url: safeUrl },
      caption: safeCaption,
      ...(safeMimeType ? { mimetype: safeMimeType } : {}),
    }
    : {
      document: { url: safeUrl },
      mimetype: documentMime,
      fileName: documentName,
      ...(safeCaption ? { caption: safeCaption } : {}),
    };

  const sent = await sendWhatsAppMessage(
    targetJid,
    payload,
    { timeoutMs: 120_000 }
  );

  if (leadId) {
    const sentRemoteJid = normalizeJid(sent?.key?.remoteJid || sent?.key?.remoteJidAlt || '');
    const resolvedOutboundJid = (
      isUserJid(sentRemoteJid) && !isSuspiciousPseudoPhoneJid(sentRemoteJid)
    )
      ? sentRemoteJid
      : '';
    const jidToPersist = normalizeJid(resolvedOutboundJid || targetJid || '');
    const allowUnsafeTarget = leadData?.allowUnsafeTarget === true;

    const outMsg = {
      content: safeCaption,
      mediaType: safeType === 'video' ? 'video' : 'document',
      mediaUrl: safeUrl,
      ...(safeType === 'document' ? { fileName: documentName, mimeType: documentMime } : {}),
      ...(safeType === 'video' && safeMimeType ? { mimeType: safeMimeType } : {}),
      sender: 'business',
      timestamp: now(),
    };
    const canonicalRef = await ensureLeadDocForOutbound({
      leadRef,
      leadId,
      targetJid,
      num,
    });
    await persistLeadMessage(canonicalRef, outMsg, sent?.key?.id || null);
    await canonicalRef.set(
      {
        ...buildLeadLastMessagePatch(outMsg),
        lastOutboundAt: now(),
        ...(num ? { telefono: num } : {}),
        ...(jidToPersist ? { jid: jidToPersist } : {}),
        ...(isUserJid(jidToPersist) && (!isSuspiciousPseudoPhoneJid(jidToPersist) || allowUnsafeTarget)
          ? { resolvedJid: jidToPersist, needsJidResolution: false }
          : {}),
        ...(isLidJid(jidToPersist)
          ? { lidJid: jidToPersist, needsJidResolution: true }
          : (isLidJid(leadData?.lidJid || '') ? { lidJid: normalizeJid(leadData.lidJid), needsJidResolution: true } : {})),
        ...(allowUnsafeTarget ? { allowUnsafeTarget: true } : {}),
      },
      { merge: true }
    );

    if (resolvedOutboundJid) {
      try {
        const reconcile = await resolveExistingLeadReference({
          provisionalLeadId: leadId,
          normalizedPhone: num,
          resolvedJid: resolvedOutboundJid,
          jid: resolvedOutboundJid,
          lidJid: leadData?.lidJid || (isLidJid(targetJid) ? targetJid : ''),
        });
        const aliasLeads = [
          ...(Array.isArray(reconcile?.aliasLeads) ? reconcile.aliasLeads : []),
          ...(
            reconcile?.leadId && reconcile.leadId !== leadId
              ? [{
                id: reconcile.leadId,
                data: reconcile.leadSnap?.data?.() || reconcile.leadSnap?.data() || {},
              }]
              : []
          ),
        ];

        if (aliasLeads.length > 0) {
          await consolidateLeadAliasesToCanonical({
            canonicalLeadId: leadId,
            canonicalLeadRef: canonicalRef,
            aliasLeads,
            normalizedPhone: num,
            targetJid: jidToPersist,
            resolvedJid: resolvedOutboundJid,
            lidJid: leadData?.lidJid || '',
            addressingMode: leadData?.addressingMode || '',
            allowUnsafeTarget,
          });
        }
      } catch (error) {
        console.warn(
          `[WA] No se pudo reconciliar lead por remoteJid multimedia (${leadId} -> ${resolvedOutboundJid}):`,
          error?.message || error
        );
      }
    }

    await syncAliasLeadToCanonical({
      provisionalLeadId,
      canonicalLeadId: leadId,
      targetJid,
      num,
    });
  }

  return { success: true, waMessageId: sent?.key?.id || '', leadId };
}

export async function sendAudioUrlToLead(phoneOrJid, audioUrl, {
  ptt = true,
  forwarded = false,
  mimetype = null,
} = {}) {
  const safeUrl = String(audioUrl || '').trim();
  if (!safeUrl) throw new Error('Falta audioUrl');
  assertConnectedWhatsAppSock();

  const { leadId, targetJid, num, leadData, provisionalLeadId, leadRef } = await resolveLeadAndTarget(phoneOrJid);
  assertBusinessUnitSender(leadData);
  if (!targetJid) throw new Error('No se pudo resolver JID de destino');

  const sent = await sendAudioMessage(targetJid, { url: safeUrl }, {
    ptt,
    forwarded,
    mimetype,
  });

  if (leadId) {
    const sentRemoteJid = normalizeJid(sent?.key?.remoteJid || sent?.key?.remoteJidAlt || '');
    const resolvedOutboundJid = (
      isUserJid(sentRemoteJid) && !isSuspiciousPseudoPhoneJid(sentRemoteJid)
    )
      ? sentRemoteJid
      : '';
    const jidToPersist = normalizeJid(resolvedOutboundJid || targetJid || '');
    const allowUnsafeTarget = leadData?.allowUnsafeTarget === true;
    const outMsg = {
      content: '',
      mediaType: ptt ? 'audio_ptt' : 'audio',
      mediaUrl: safeUrl,
      sender: 'business',
      timestamp: now(),
    };
    const canonicalRef = await ensureLeadDocForOutbound({
      leadRef,
      leadId,
      targetJid,
      num,
    });
    await persistLeadMessage(canonicalRef, outMsg, sent?.key?.id || null);
    await canonicalRef.set(
      {
        ...buildLeadLastMessagePatch(outMsg),
        lastOutboundAt: now(),
        ...(num ? { telefono: num } : {}),
        ...(jidToPersist ? { jid: jidToPersist } : {}),
        ...(isUserJid(jidToPersist) && (!isSuspiciousPseudoPhoneJid(jidToPersist) || allowUnsafeTarget)
          ? { resolvedJid: jidToPersist, needsJidResolution: false }
          : {}),
        ...(isLidJid(jidToPersist)
          ? { lidJid: jidToPersist, needsJidResolution: true }
          : (isLidJid(leadData?.lidJid || '') ? { lidJid: normalizeJid(leadData.lidJid), needsJidResolution: true } : {})),
        ...(allowUnsafeTarget ? { allowUnsafeTarget: true } : {}),
      },
      { merge: true }
    );

    await syncAliasLeadToCanonical({
      provisionalLeadId,
      canonicalLeadId: leadId,
      targetJid,
      num,
    });
  }

  return { success: true, waMessageId: sent?.key?.id || '' };
}

export async function sendFullAudioAsDocument(phone, fileUrl) {
  assertConnectedWhatsAppSock();

  const num = normalizePhoneForWA(phone);
  const jid = `${num}@s.whatsapp.net`;

  const res = await axios.get(fileUrl, { responseType: 'arraybuffer' });
  const buffer = Buffer.from(res.data);

  await sendWhatsAppMessage(jid, {
    document: buffer,
    mimetype: 'audio/mpeg',
    fileName: 'cancion_completa.mp3',
    caption: '¡Te comparto tu canción completa!',
  });
  console.log(`✅ Canción completa enviada como adjunto a ${jid}`);
}

export async function sendAudioMessage(phoneOrJid, audioSrc, {
  ptt = true,
  seconds = null,
  forwarded = false,
  quoted = null,
  mimetype = null
} = {}) {
  assertConnectedWhatsAppSock();

  const raw = String(phoneOrJid || '').trim();
  let jid = null;

  if (raw && !raw.includes('@')) {
    try {
      const byId = await db.collection('leads').doc(raw).get();
      if (byId.exists) {
        const resolved = await resolveLeadAndTarget(raw);
        jid = normalizeJid(resolved?.targetJid);
      }
    } catch (error) {
      console.warn('[sendAudioMessage] No se pudo resolver leadId, se intentará como teléfono:', error?.message || error);
    }
  }

  if (!jid) {
    const normalizedInputJid = raw.includes('@') ? normalizeJid(raw) : null;
    const digits = raw.replace(/\D/g, '');
    const normalizedPhone = (() => {
      if (/^\d{10}$/.test(digits)) return `521${digits}`;
      if (/^52\d{10}$/.test(digits)) return `521${digits.slice(2)}`;
      return digits;
    })();
    jid = normalizedInputJid || (normalizedPhone ? `${normalizedPhone}@s.whatsapp.net` : null);
  }
  if (!jid) throw new Error('Número o JID de destino inválido');

  const isHttp = (v) => typeof v === 'string' && /^https?:/i.test(v);
  const unwrapAudioPlaybackUrl = (value) => {
    const safeValue = String(value || '').trim();
    if (!isHttp(safeValue)) return safeValue;
    try {
      const parsed = new URL(safeValue);
      const nestedUrl = parsed.searchParams.get('url');
      if (nestedUrl && /\/api\/media\/audio-playback$/i.test(parsed.pathname)) {
        return nestedUrl;
      }
    } catch {}
    return safeValue;
  };
  const inferAudioMime = (value) => {
    const clean = String(value || '').split('?')[0].toLowerCase();
    if (clean.endsWith('.ogg') || clean.endsWith('.opus')) return 'audio/ogg; codecs=opus';
    if (clean.endsWith('.mp3')) return 'audio/mpeg';
    if (clean.endsWith('.m4a') || clean.endsWith('.mp4') || clean.endsWith('.aac')) return 'audio/mp4';
    if (clean.endsWith('.wav')) return 'audio/wav';
    if (clean.endsWith('.webm')) return 'audio/webm';
    return null;
  };
  const transcodeToOggOpus = (inputPath, outputPath) => new Promise((resolve, reject) => {
    ffmpeg(inputPath)
      .noVideo()
      .audioCodec('libopus')
      .audioChannels(1)
      .audioFrequency(48000)
      .audioBitrate('32k')
      .outputOptions([
        '-vbr on',
        '-compression_level 10',
        '-frame_duration 20',
        '-application voip',
        '-avoid_negative_ts make_zero',
      ])
      .toFormat('ogg')
      .save(outputPath)
      .on('end', resolve)
      .on('error', reject);
  });
  const prepareAudioPayload = async (source, shouldPtt) => {
    if (Buffer.isBuffer(source)) {
      return {
        audioPayload: source,
        finalMime: mimetype || (shouldPtt ? 'audio/ogg; codecs=opus' : 'audio/mp4'),
        cleanup: [],
      };
    }

    const sourceUrl = source && typeof source === 'object' && source.url ? source.url : '';
    const sourceValue = typeof source === 'string' ? source : sourceUrl;
    if (!sourceValue) return null;

    const inferred = inferAudioMime(sourceValue);
    if (!shouldPtt && typeof sourceValue === 'string' && isHttp(sourceValue)) {
      const response = await axios.get(sourceValue, {
        responseType: 'arraybuffer',
        timeout: 30000,
        maxContentLength: 25 * 1024 * 1024,
      });
      const responseMime = String(response.headers?.['content-type'] || '').split(';')[0].trim();
      return {
        audioPayload: Buffer.from(response.data),
        finalMime: mimetype || (responseMime.startsWith('audio/') ? responseMime : inferred || 'audio/mp4'),
        cleanup: [],
      };
    }

    if (typeof sourceValue === 'string' && isHttp(sourceValue)) {
      const tempRoot = path.resolve('./uploads/audio-send');
      fs.mkdirSync(tempRoot, { recursive: true });
      const token = `${Date.now()}-${Math.random().toString(16).slice(2)}`;
      const inputPath = path.join(tempRoot, `${token}.source`);
      const outputPath = path.join(tempRoot, `${token}.ogg`);
      const response = await axios.get(sourceValue, {
        responseType: 'arraybuffer',
        timeout: 30000,
        maxContentLength: 25 * 1024 * 1024,
      });
      fs.writeFileSync(inputPath, Buffer.from(response.data));
      await transcodeToOggOpus(inputPath, outputPath);
      return {
        audioPayload: fs.readFileSync(outputPath),
        finalMime: 'audio/ogg; codecs=opus',
        cleanup: [inputPath, outputPath],
      };
    }

    if (typeof sourceValue === 'string') {
      const cleanPath = sourceValue.split('?')[0].toLowerCase();
      if (shouldPtt && !/\.(ogg|opus)$/i.test(cleanPath)) {
        const tempRoot = path.resolve('./uploads/audio-send');
        fs.mkdirSync(tempRoot, { recursive: true });
        const outputPath = path.join(tempRoot, `${Date.now()}-${Math.random().toString(16).slice(2)}.ogg`);
        await transcodeToOggOpus(sourceValue, outputPath);
        return {
          audioPayload: fs.readFileSync(outputPath),
          finalMime: 'audio/ogg; codecs=opus',
          cleanup: [outputPath],
        };
      }
      return {
        audioPayload: fs.readFileSync(sourceValue),
        finalMime: mimetype || inferred || (shouldPtt ? 'audio/ogg; codecs=opus' : 'audio/mp4'),
        cleanup: [],
      };
    }

    return null;
  };
  const normalizedAudioSrc = typeof audioSrc === 'string'
    ? unwrapAudioPlaybackUrl(audioSrc)
    : (audioSrc && typeof audioSrc === 'object' && audioSrc.url
      ? { ...audioSrc, url: unwrapAudioPlaybackUrl(audioSrc.url) }
      : audioSrc);

  return withWhatsAppPresence(jid, 'recording', async () => {
    const prepared = await prepareAudioPayload(normalizedAudioSrc, !!ptt);
    if (!prepared?.audioPayload) throw new Error('Fuente de audio inválida');

    const message = {
      audio: prepared.audioPayload,
      mimetype: prepared.finalMime,
      ptt: !!ptt,
      ...(forwarded ? { contextInfo: { isForwarded: true, forwardingScore: 5 } } : {})
    };
    if (Number.isFinite(seconds)) {
      message.seconds = Math.max(1, Math.round(seconds));
    }

    const options = { timeoutMs: 120_000 };
    if (quoted) options.quoted = quoted;

    try {
      return await sendWhatsAppMessage(jid, message, options);
    } finally {
      for (const filePath of prepared.cleanup || []) {
        try {
          if (fs.existsSync(filePath)) fs.unlinkSync(filePath);
        } catch {}
      }
    }
  });
}

export async function sendClipMessage(phone, clipUrl) {
  assertConnectedWhatsAppSock();

  const num = normalizePhoneForWA(phone);
  const jid = `${num}@s.whatsapp.net`;

  const isOgg = /\.(ogg|opus)(\?|#|$)/i.test(clipUrl);
  const urlPayload = isOgg
    ? { audio: { url: clipUrl }, mimetype: 'audio/ogg; codecs=opus', ptt: true }
    : { audio: { url: clipUrl }, mimetype: 'audio/mp4', ptt: false };

  const opts = { timeoutMs: 120_000, sendSeen: false };

  try {
    await sendWhatsAppMessage(jid, urlPayload, opts);
    console.log(`✅ clip enviado por URL a ${jid}`);
    return;
  } catch (err) {
    if (err?.code === 'WA_NOT_CONNECTED' || err?.isWaUnavailable === true) throw err;
    console.warn(`⚠️ fallo envío por URL: ${err?.message || err}`);
  }

  try {
    const res = await axios.get(clipUrl, { responseType: 'arraybuffer' });
    const buf = Buffer.from(res.data);

    const mime =
      isOgg ? 'audio/ogg; codecs=opus' :
      (res.headers['content-type']?.toLowerCase().startsWith('audio/')
        ? res.headers['content-type']
        : 'audio/mp4');

    const payload = { audio: buf, mimetype: mime, ptt: isOgg };
    await sendWhatsAppMessage(jid, payload, opts);

    console.log(`✅ clip enviado como buffer a ${jid} (mime=${mime})`);
    return;
  } catch (err2) {
    console.error(`❌ envío de clip falló también con buffer: ${err2?.message || err2}`);
    throw err2;
  }
}

export async function sendVoiceNoteFromUrl(phone, fileUrl, secondsHint = null) {
  assertConnectedWhatsAppSock();

  const num = normalizePhoneForWA(phone);
  const jid = `${num}@s.whatsapp.net`;

  const msg = {
    audio: { url: fileUrl },
    mimetype: 'audio/ogg; codecs=opus',
    ptt: true
  };
  if (Number.isFinite(secondsHint)) {
    msg.seconds = Math.max(1, Math.round(secondsHint));
  }

  const sent = await sendWhatsAppMessage(jid, msg, { timeoutMs: 120_000 });

  const q = await db.collection('leads').where('telefono', '==', num).limit(1).get();
  if (!q.empty) {
    const leadId = q.docs[0].id;
    const leadRef = db.collection('leads').doc(leadId);
    const msgData = {
      content: '',
      mediaType: 'audio_ptt',
      mediaUrl: fileUrl,
      sender: 'business',
      timestamp: new Date()
    };
    await persistLeadMessage(leadRef, msgData, sent?.key?.id || null);
    await leadRef.update(buildLeadLastMessagePatch(msgData));
  }
}

export async function sendVideoNote(phone, videoUrlOrPath, secondsHint = null) {
  assertConnectedWhatsAppSock();

  const num = normalizePhoneForWA(phone);
  const jid = `${num}@s.whatsapp.net`;

  const opts = { timeoutMs: 120_000, sendSeen: false };

  const buildMsg = (video) => {
    const msg = { video, ptv: true, mimetype: 'video/mp4' };
    if (Number.isFinite(secondsHint)) {
      msg.seconds = Math.max(1, Math.round(secondsHint));
    }
    return msg;
  };

  const isHttp = String(videoUrlOrPath).startsWith('http');
  let sentMsg = null;

  if (isHttp) {
    try {
      sentMsg = await sendWhatsAppMessage(jid, buildMsg({ url: videoUrlOrPath }), opts);
      console.log(`✅ videonota enviada por URL a ${jid}`);
    } catch (e1) {
      if (e1?.code === 'WA_NOT_CONNECTED' || e1?.isWaUnavailable === true) throw e1;
      console.warn(`[videonota] fallo por URL: ${e1?.message || e1}`);
      try {
        const res = await axios.get(videoUrlOrPath, { responseType: 'arraybuffer' });
        const buf = Buffer.from(res.data);

        const ct = String(res.headers?.['content-type'] || '').toLowerCase();
        const msg = buildMsg(buf);
        if (ct.startsWith('video/')) msg.mimetype = ct;

        sentMsg = await sendWhatsAppMessage(jid, msg, opts);
        console.log(`✅ videonota enviada como buffer a ${jid} (mime=${msg.mimetype})`);
      } catch (e2) {
        console.error(`❌ videonota falló también con buffer: ${e2?.message || e2}`);
        throw e2;
      }
    }
  } else {
    const buf = fs.readFileSync(videoUrlOrPath);
    sentMsg = await sendWhatsAppMessage(jid, buildMsg(buf), opts);
    console.log(`✅ videonota enviada desde archivo local a ${jid}`);
  }

  const q = await db.collection('leads').where('telefono', '==', num).limit(1).get();
  if (!q.empty) {
    const leadId = q.docs[0].id;
    const leadRef = db.collection('leads').doc(leadId);
    const msgData = {
      content: '',
      mediaType: 'video_note',
      mediaUrl: isHttp ? videoUrlOrPath : null,
      sender: 'business',
      timestamp: new Date()
    };
    await persistLeadMessage(leadRef, msgData, sentMsg?.key?.id || null);
    await leadRef.update(buildLeadLastMessagePatch(msgData));
  }

  return sentMsg;
}
