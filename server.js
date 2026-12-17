// server.js - COMPLETO CON SISTEMA DE PIN + STRIPE WEBHOOK FIX
import express from 'express';
import { createServer } from 'node:http';
import { registerWhatsAppCalls } from './services/whatsappCalls.js';
import { createWhatsAppCallStore } from './services/whatsappCallStore.js';
import { registerManualConversationRoute } from './services/manualConversation.js';
import { sendUploadedWhatsAppAudio } from './services/uploadedWhatsAppAudio.js';
import { registerBusinessUnitAudioRoutes } from './services/businessUnitAudios.js';
import { createBusinessUnitStore, unitSessionId } from './services/businessUnits.js';
import { createBusinessUnitAgent, interpretBusinessUnitTurn } from './services/businessUnitAgent.js';
import { createVenboDemoInterpreter } from './services/venboDemoAgent.mjs';
import { createBusinessUnitChannels } from './services/businessUnitChannels.js';
import { registerBusinessUnitRoutes } from './routes/businessUnitRoutes.js';
import { downloadMediaMessage, normalizeMessageContent } from 'baileys';
import { asAdvisorMessage, asBusinessUnitMessage } from './services/hybridConversation.js';
import cors from 'cors';
import bodyParser from 'body-parser';
import dotenv from 'dotenv';
import cron from 'node-cron';
import multer from 'multer';
import path from 'path';
import fs from 'fs';
import ffmpeg from 'fluent-ffmpeg';
import ffmpegInstaller from '@ffmpeg-installer/ffmpeg';
import ffprobeInstaller from '@ffprobe-installer/ffprobe';
import dayjs from 'dayjs';
import slugify from 'slugify';
import axios from 'axios';
import sharp from 'sharp';
import { createHash, randomUUID } from 'node:crypto';
import { Timestamp } from 'firebase-admin/firestore';
import CapiParamBuilder from 'capi-param-builder-nodejs';
import { createMetaSampleSentTracker } from './services/metaSampleSent.js';

dotenv.config();

const { ParamBuilder: MetaParamBuilder, PII_DATA_TYPE: META_PII_DATA_TYPE } = CapiParamBuilder;

// ================ FFmpeg ================
ffmpeg.setFfmpegPath(ffmpegInstaller.path);
ffmpeg.setFfprobePath(ffprobeInstaller.path);

function getAudioDurationSeconds(filePath) {
  return new Promise((resolve) => {
    ffmpeg.ffprobe(filePath, (error, data) => {
      if (error) return resolve(null);
      const seconds = Number(data?.format?.duration || 0);
      if (!Number.isFinite(seconds) || seconds <= 0) return resolve(null);
      return resolve(seconds);
    });
  });
}

function transcodeAudioToMp3(inputPath, outputPath) {
  return new Promise((resolve, reject) => {
    ffmpeg(inputPath)
      .noVideo()
      .audioCodec('libmp3lame')
      .audioChannels(1)
      .audioFrequency(44100)
      .audioBitrate('96k')
      .toFormat('mp3')
      .save(outputPath)
      .on('end', resolve)
      .on('error', reject);
  });
}

// ================ Firebase / WhatsApp ================
import { admin, db, getLeadArchivePreviewSecret } from './firebaseAdmin.js';
import {
  connectToWhatsApp,
  getLatestQR,
  getConnectionStatus,
  getLastConnectionError,
  getWhatsAppSock,
  resolveLeadCallTarget,
  logoutWhatsAppSession,
  sendMessageToLead,
  sendImageToLead,
  sendMediaUrlToLead,
  sendAudioUrlToLead,
  getSessionPhone,
  sendAudioMessage,
  sendVideoNote,
  refreshLeadProfilePicture,
  refreshLeadProfilePicturesBatch,
  setWhatsappLeadConversionTracker,
  setSampleConversationHandler, setClosingConversationHandler, setBusinessUnitHandler,
} from './whatsappService.js';

// ================ SUSCRIPCIONES STRIPE ================
import subscriptionRoutes, { subscriptionRedirectSuccess, subscriptionRedirectCancel } from './subscriptionRoutes.js';

// ================ MERCADO PAGO CHECKOUT PRO ================
import mercadopagoRoutes from './mercadopagoRoutes.js';

// ================ STRIPE PAGOS ÚNICOS ================
import stripeOneTimeRoutes, { PLANES as STRIPE_ONE_TIME_PLANS } from './stripeOneTimeRoutes.js';
import { stripe, STRIPE_CONFIG } from './stripeConfig.js';
import { createSampleWelcomeRecovery } from './services/sampleWelcomeRecovery.js';
import { createClosingConfigStore, offerAvailable, offerPlanId } from './services/closingConfig.js';
import { createClosingAgent } from './services/closingAgent.js';
import { registerClosingRoutes } from './services/closingRoutes.js';
import { createClosingFulfillment } from './services/closingFulfillment.js';
import { registerPlanDepositRoutes, configurePlanDepositFulfillment } from './services/planDeposits.js';
import { createOxxoVoucherRenderer } from './services/oxxoVoucherImage.js';
import { createSpeiPaymentRenderer } from './services/speiPaymentImage.js';

// ================ Secuencias / Scheduler (web) ================
import {
  processSequences,
  generateSiteSchemas,
  archivarNegociosAntiguos,
  enviarSitiosPendientes,
  ensureSampleOpenTracking,
} from './scheduler.js';
import { generateCompleteSchema } from './schemaGenerator.js';
import { AI_SAMPLE_VERSION, samplePageDocument } from './services/aiSampleGenerator.js';
import { registerBasicPageRoutes } from './services/basicPage.js';
import { createPresentationContextReader } from './services/presentationContext.js';
import { queueBasicPageJob, runBasicPageJob, resumeBasicPageJobs } from './services/basicPageJobs.js';
import { isBasicPage, basicPageJobOf } from './services/basicPagePolicy.js';
import { queueAiSampleJob, runAiSampleJob, resumeAiSampleJobs, scheduleAiSampleFollowup, controlAiSampleJob } from './services/aiSampleJobs.js';
import { canGenerateAiSample, readAiSampleUser, isAiSampleAvailable } from './services/aiSampleAccess.js';
import { buildAiSamplePublicUrl } from './services/sampleUrls.js';
import { createSampleConversationAgent, createSampleConversationContextLoader, agentCanReply, extractConversationBrief } from './services/sampleConversationAgent.js';
import { createSampleLogoPreparer } from './services/sampleLogoPreparation.js';
import { registerSamplePackageRoutes, createSamplePackageSender } from './services/samplePackages.js';
import { createSampleSalesKnowledgeLoader } from './services/sampleSalesKnowledge.js';
import { WEBSITE_SALES_MODE, WEBSITE_PAYMENT_PLANS } from './services/websiteSalesConversation.js';
import { registerSampleReactivationRoutes } from './services/sampleAgentReactivation.js';
import { registerSampleProgressRoutes } from './services/sampleProgress.js';
import { registerSampleRecoveryRoutes } from './services/sampleRecovery.js';
import { registerSampleFunnelRoutes, recordProposalDelivery, recordProposalOpen } from './services/sampleFunnel.js';
import { registerAiPageEditorRoutes } from './services/aiPageEditor.js';
import { registerProSampleRoutes } from './services/proSampleRoutes.mjs';
import { configureOpenAiUsage } from './services/openAiUsage.js';
import { createSampleAudioTranscriber } from './services/sampleAudioTranscription.js';
import { registerSampleAgentAudioRoutes, createSampleFlowAudioSender, loadSampleFlowAudioOptions } from './services/sampleAgentAudioLibrary.js';

// ================ 🆕 SISTEMA DE PIN ================
import { activarPlan, reenviarPIN } from './activarPlanRoutes.js';

// ================ 🆕 AUTENTICACIÓN DE CLIENTE ================
import {
  loginCliente,
  verificarSesion,
  logoutCliente,
  listCuentaNegocios,
  switchNegocio,
  createNegocioLink,
  adminAddNegocio,
  verifyAddNegocioToken,
  linkNegocioToCuenta,
} from './clienteAuthRoutes.js';
import {
  connectClienteWhatsApp,
  createClienteStorageUploadUrl,
  getClienteMetaAdsIntegration,
  getClienteNegocioById,
  getClienteWhatsAppConfig,
  getClienteWhatsAppConversations,
  getClienteWhatsAppMessages,
  getClienteWhatsAppMetrics,
  getClienteWhatsAppStatus,
  loginClientePortalAuth,
  logoutClienteWhatsApp,
  logoutClientePortalAuth,
  markClienteWhatsAppRead,
  meClientePortalAuth,
  putClienteMetaAdsIntegration,
  putClienteWhatsAppConfig,
  refreshClientePortalAuth,
  rejectClienteTokenOnAdminRoutes,
  sendClienteWhatsApp,
  updateClienteWhatsAppLeadStage,
  sendWhatsAppApiMessage,
  getWhatsAppApiStatus,
} from './clientePortalAuthRoutes.js';
import {
  restoreAllSessions as restoreWhatsAppSessions,
  connectSession as connectUnitSession, getSessionState as getUnitSessionState, logoutSession as logoutUnitSession, sendText as sendUnitSessionText, sendMedia as sendUnitSessionMedia,
  setInboundHandler as setWhatsAppInboundHandler,
} from './whatsappSessionManager.js';
import { createMasmenuAuthOtpHandler } from './services/masmenuAuthOtp.mjs';
import { createMasmenuPaidAccessHandler } from './services/masmenuPaidAccess.mjs';
import { createMasmenuConfirmationHandler } from './services/masmenuConfirmation.mjs';
import { handleInbound as handleWhatsAppInbound } from './whatsappCrm.js';
import {
  createAdvancedAppsRouter,
  createHotelAppRouter,
  hotelStripeWebhook,
} from './hotelAdvancedRoutes.js';
import { createProcessInformationRouter } from './routes/processInformationRoutes.js';
import { createCorporateEmailRouter } from './routes/corporateEmailRoutes.js';
import { createProspectingRouter } from './routes/prospectingRoutes.js';
import { createAgentQueueRouter } from './routes/agentQueueRoutes.js';
import { createLeadArchiveService, registerLeadArchiveRoutes } from './services/leadArchive.js';
// ⚠️ TEMPORAL: validación de Cloudflare Email Sending (quitar tras la prueba).
import { createCloudflareEmailTestRouter } from './routes/cloudflareEmailTestRoutes.js';
import { createMailboxRouter } from './routes/mailboxRoutes.js';
import { generarPIN, generarMensajeCredenciales } from './pinUtils.js';
import {
  getLeadReactivationSettings,
  runAlwaysOnLeadReactivation,
  runLastWeekLeadReactivation,
  runLeadReactivationAutomationTick,
  updateLeadReactivationSettings,
} from './services/leadReactivationService.js';
import { classifyLeadReply } from './services/hotLeadDetector.js';
import { isSalesBrainEnabled } from './services/salesBrain/defaultMode.js';
import {
  expireCurrentSuggestion,
  recordSellerFeedback,
  runSalesBrainForInbound,
} from './services/salesBrain/index.js';
import { updateRoutingAfterInbound } from './services/salesQueue/index.js';
import { listFollowupActions, buildFollowupMessage } from './services/followupActions.js';
import {
  exportWonConversationHistory,
  generateBiReport,
  generateConversationConversionDataset,
} from './services/biReport.js';
import {
  WEB_SALES_EVENTS,
  recordWebSalesEvent,
} from './services/webSales/index.js';

// (opcional) queue helpers
let cancelSequences = null;
let cancelAllSequences = null;
let scheduleSequenceForLead = null;
let repairLeadSequence = null;
let processLeadSequences = null;
try {
  const q = await import('./queue.js');
  cancelSequences = q.cancelSequences || null;
  cancelAllSequences = q.cancelAllSequences || null;
  scheduleSequenceForLead = q.scheduleSequenceForLead || null;
  repairLeadSequence = q.repairLeadSequence || null;
  processLeadSequences = q.processLeadSequences || null;
} catch {
  /* noop */
}

const SEQUENCE_REPAIR_FALLBACK_TRIGGER = 'secuencia_respaldo';

async function applyWebSalesSequenceCancellations(leadId = '', cancellations = []) {
  const safeLeadId = String(leadId || '').trim();
  if (!safeLeadId || !Array.isArray(cancellations) || cancellations.length === 0) return 0;
  if (cancellations.includes('*')) {
    if (typeof cancelAllSequences === 'function') {
      return cancelAllSequences(safeLeadId);
    }
    return 0;
  }
  if (typeof cancelSequences === 'function') {
    return cancelSequences(safeLeadId, cancellations);
  }
  return 0;
}

// ================ OpenAI compat (para mensajes GPT) ================
import OpenAIImport from 'openai';
const OpenAICtor = OpenAIImport?.OpenAI || OpenAIImport;

import { classifyBusiness } from './utils/businessClassifier.js';

function normalizeJidCandidate(value = '') {
  const raw = String(value || '').trim();
  if (!raw) return '';
  if (!raw.includes('@')) return '';
  const [user, domain] = raw.split('@');
  const cleanUser = String(user || '').split(':')[0].replace(/\s+/g, '');
  return `${cleanUser}@${domain}`;
}

function isSuspiciousPseudoPhoneJid(value = '') {
  const normalized = normalizeJidCandidate(value);
  if (!normalized.endsWith('@s.whatsapp.net')) return false;
  const [user] = normalized.split('@');
  const digits = String(user || '').replace(/\D/g, '');
  return digits.length > 13;
}

function isSafeMxPhone(value = '') {
  const digits = String(value || '').replace(/\D/g, '');
  return /^\d{10}$/.test(digits) || /^52\d{10}$/.test(digits) || /^521\d{10}$/.test(digits);
}

function getUnsafeLeadTargetError(leadId, leadData = {}) {
  if (leadData?.allowUnsafeTarget === true) return '';

  const resolvedJid = String(leadData.resolvedJid || '').trim();
  const jid = String(leadData.jid || '').trim();
  const lidJid = String(leadData.lidJid || '').trim();
  const phone = String(leadData.telefono || '').replace(/\D/g, '');

  const suspicious = [resolvedJid, jid].find((candidate) => isSuspiciousPseudoPhoneJid(candidate));
  if (!suspicious) return '';
  if (lidJid && /@lid$/i.test(lidJid)) return '';
  if (isSafeMxPhone(phone)) return '';

  return `Lead ${leadId} tiene un destino WhatsApp no confiable (${suspicious}). Espera un mensaje entrante para resolver su JID real.`;
}

function getUnsafeIdentifierTargetError(identifier = '') {
  const raw = String(identifier || '').trim();
  if (!raw) return 'Lead sin identificador de destino.';

  const normalizedJid = normalizeJidCandidate(raw);
  if (normalizedJid) {
    if (isSuspiciousPseudoPhoneJid(normalizedJid)) {
      return `Destino WhatsApp no confiable (${normalizedJid}). Espera un mensaje entrante para resolver su JID real.`;
    }
    return '';
  }

  const digits = raw.replace(/\D/g, '');
  if (!digits) {
    return `Lead ${raw} no existe y no tiene un identificador de WhatsApp válido para registrarlo automáticamente.`;
  }
  if (!isSafeMxPhone(digits)) {
    return `Destino WhatsApp no confiable (${raw}). Usa un número MX válido o espera un mensaje entrante.`;
  }
  return '';
}

function buildUnsplashFeaturedQueries(summary = {}) {
  const objetivoMap = {
    ecommerce: 'tienda online,productos',
    booking: 'reservas,servicios,agenda',
    info: 'negocio local',
  };
  const objetivo =
    objetivoMap[String(summary.templateId || '').toLowerCase()] ||
    'negocio local';

  const nombre = (
    summary.companyName ||
    summary.name ||
    summary.slug ||
    ''
  )
    .toString()
    .trim();

  const descTop = (summary.description || '')
    .toString()
    .replace(/https?:\/\/\S+/g, '')
    .replace(/[^\p{L}\p{N}\s]/gu, '')
    .split(/\s+/)
    .filter(Boolean)
    .slice(0, 4)
    .join(' ');

  const terms = [objetivo, nombre, descTop].filter(Boolean).join(',');
  const q = encodeURIComponent(terms);
  const w = 1200,
    h = 800;

  return [
    `https://source.unsplash.com/featured/${w}x${h}/?${q}&sig=1`,
    `https://source.unsplash.com/featured/${w}x${h}/?${q}&sig=2`,
    `https://source.unsplash.com/featured/${w}x${h}/?${q}&sig=3`,
  ];
}

async function resolveUnsplashFinalUrl(sourceUrl) {
  try {
    const res = await axios.get(sourceUrl, {
      maxRedirects: 0,
      validateStatus: (s) => s === 302 || (s >= 200 && s < 300),
    });
    return res.headers?.location || sourceUrl;
  } catch {
    try {
      const res2 = await axios.head(sourceUrl, {
        maxRedirects: 0,
        validateStatus: (s) => s === 302 || (s >= 200 && s < 300),
      });
      return res2.headers?.location || sourceUrl;
    } catch {
      return sourceUrl;
    }
  }
}

async function getStockPhotoUrls(summary, count = 3) {
  const { sector, keywords } = await classifyBusiness(summary);

  const objetivoMap = {
    ecommerce: 'tienda online productos',
    booking: 'reservas servicios agenda',
    info: 'negocio local',
  };
  const objetivo =
    objetivoMap[String(summary?.templateId || '').toLowerCase()] ||
    'negocio local';
  const nombre = (
    summary?.companyName ||
    summary?.name ||
    summary?.slug ||
    ''
  )
    .toString()
    .trim();

  const query = [sector, keywords, objetivo, nombre]
    .filter(Boolean)
    .join(' ')
    .trim();

  const apiKey = process.env.PEXELS_API_KEY;
  if (apiKey) {
    try {
      const url = `https://api.pexels.com/v1/search?query=${encodeURIComponent(
        query
      )}&per_page=${count}&orientation=landscape&locale=es-ES`;
      const { data } = await axios.get(url, {
        headers: { Authorization: apiKey },
      });
      const photos = Array.isArray(data?.photos) ? data.photos : [];
      const pexelsUrls = photos
        .slice(0, count)
        .map(
          (p) =>
            p?.src?.landscape ||
            p?.src?.large2x ||
            p?.src?.large ||
            p?.src?.original
        )
        .filter(Boolean);
      if (pexelsUrls.length) return pexelsUrls;
    } catch (e) {
      console.error('[getStockPhotoUrls] Pexels error:', e?.message || e);
    }
  }

  const termsForUnsplash = [sector, keywords, objetivo, nombre]
    .filter(Boolean)
    .join(',');
  const q = encodeURIComponent(termsForUnsplash);
  const w = 1200,
    h = 800;
  const sourceList = [
    `https://source.unsplash.com/featured/${w}x${h}/?${q}&sig=1`,
    `https://source.unsplash.com/featured/${w}x${h}/?${q}&sig=2`,
    `https://source.unsplash.com/featured/${w}x${h}/?${q}&sig=3`,
  ];
  const finals = [];
  for (const u of sourceList) finals.push(await resolveUnsplashFinalUrl(u));
  return finals.filter(Boolean);
}

async function uploadBase64Image({
  base64,
  folder = 'web-assets',
  filenamePrefix = 'img',
  contentType = 'image/png',
}) {
  if (!base64) return null;
  try {
    const matches = String(base64).match(
      /^data:(image\/[a-zA-Z0-9.+-]+);base64,(.*)$/
    );
    const mime = matches ? matches[1] : contentType || 'image/png';
    const b64 = matches ? matches[2] : base64;

    const buffer = Buffer.from(b64, 'base64');
    const ts = Date.now();
    const fileName = `${folder}/${filenamePrefix}_${ts}.png`;
    const file = admin.storage().bucket().file(fileName);

    await file.save(buffer, {
      contentType: mime,
      metadata: { cacheControl: 'public,max-age=31536000' },
      resumable: false,
      public: true,
      validation: false,
    });

    try {
      await file.makePublic();
    } catch {
      /* noop */
    }

    return `https://storage.googleapis.com/${admin.storage().bucket().name}/${fileName}`;
  } catch (err) {
    console.error('[uploadBase64Image] error:', err);
    return null;
  }
}

function clampNumber(value, min, max, fallback) {
  const number = Number(value);
  if (!Number.isFinite(number)) return fallback;
  return Math.min(max, Math.max(min, number));
}

const SAMPLE_THEME_TONES = {
  light: ['light-white', 'light-cream', 'light-gray', 'light-sand', 'light-blue'],
  dark: ['dark-blue', 'dark-black', 'dark-brown', 'dark-slate', 'dark-forest'],
};

function normalizeSampleThemeMode(value = '') {
  return String(value || '').trim().toLowerCase() === 'dark' ? 'dark' : 'light';
}

function normalizeSampleThemeTone(value = '', mode = 'light') {
  const safeMode = normalizeSampleThemeMode(mode);
  const options = SAMPLE_THEME_TONES[safeMode] || SAMPLE_THEME_TONES.light;
  const normalized = String(value || '').trim().toLowerCase();
  return options.includes(normalized) ? normalized : options[0];
}

async function cropRemoteImageToDataUrl(imageUrl = '', crop = {}) {
  const safeUrl = String(imageUrl || '').trim();
  if (!safeUrl) return '';

  const response = await axios.get(safeUrl, {
    responseType: 'arraybuffer',
    timeout: 30_000,
    maxContentLength: 15 * 1024 * 1024,
    maxBodyLength: 15 * 1024 * 1024,
  });
  const input = Buffer.from(response.data);
  const image = sharp(input).rotate();
  const metadata = await image.metadata();
  const width = Math.max(1, Number(metadata.width || 0));
  const height = Math.max(1, Number(metadata.height || 0));
  let left = 0;
  let top = 0;
  let cropWidth = width;
  let cropHeight = height;
  if (
    Number.isFinite(Number(crop.left))
    && Number.isFinite(Number(crop.top))
    && Number.isFinite(Number(crop.width))
    && Number.isFinite(Number(crop.height))
  ) {
    const cropLeftPct = clampNumber(crop.left, 0, 100, 0) / 100;
    const cropTopPct = clampNumber(crop.top, 0, 100, 0) / 100;
    const cropWidthPct = clampNumber(crop.width, 1, 100, 100) / 100;
    const cropHeightPct = clampNumber(crop.height, 1, 100, 100) / 100;
    left = Math.round(Math.min(width - 1, Math.max(0, cropLeftPct * width)));
    top = Math.round(Math.min(height - 1, Math.max(0, cropTopPct * height)));
    cropWidth = Math.max(1, Math.round(Math.min(width - left, cropWidthPct * width)));
    cropHeight = Math.max(1, Math.round(Math.min(height - top, cropHeightPct * height)));
  } else {
    const zoom = clampNumber(crop.zoom, 1, 3, 1);
    const centerX = clampNumber(crop.x, 0, 100, 50) / 100;
    const centerY = clampNumber(crop.y, 0, 100, 50) / 100;
    const side = Math.max(1, Math.floor(Math.min(width, height) / zoom));
    const maxLeft = Math.max(0, width - side);
    const maxTop = Math.max(0, height - side);
    left = Math.round(Math.min(maxLeft, Math.max(0, centerX * width - side / 2)));
    top = Math.round(Math.min(maxTop, Math.max(0, centerY * height - side / 2)));
    cropWidth = side;
    cropHeight = side;
  }
  const output = await image
    .extract({ left, top, width: cropWidth, height: cropHeight })
    .resize(512, 512, { fit: 'cover' })
    .png()
    .toBuffer();
  return `data:image/png;base64,${output.toString('base64')}`;
}

function dataUrlToImageBuffer(dataUrl = '') {
  const matches = String(dataUrl || '').match(/^data:(image\/[a-zA-Z0-9.+-]+);base64,(.*)$/);
  if (!matches) return { buffer: Buffer.from(String(dataUrl || ''), 'base64'), mime: 'image/png' };
  return { buffer: Buffer.from(matches[2], 'base64'), mime: matches[1] || 'image/png' };
}

async function generateAiSampleLogoUrl({
  companyName = '',
  businessStory = '',
  objective = '',
  keyItemsText = '',
  primaryColor = '',
  leadId = '',
  logoImageUrl = '',
  logoCrop = {},
} = {}) {
  if (!process.env.OPENAI_API_KEY) {
    throw new Error('Falta OPENAI_API_KEY para generar logos con IA.');
  }
  const safeLogoImageUrl = String(logoImageUrl || '').trim();
  const safeCompanyName = String(companyName || '').trim();
  const safeBusinessStory = String(businessStory || '').trim();
  const safeObjective = String(objective || '').trim();
  const safeKeyItemsText = String(keyItemsText || '').trim();

  let imageData = null;

  if (safeLogoImageUrl) {
    const croppedLogo = await cropRemoteImageToDataUrl(safeLogoImageUrl, logoCrop || {});
    const { buffer: logoBuffer, mime } = dataUrlToImageBuffer(croppedLogo);
    if (!logoBuffer?.length) throw new Error('No se pudo preparar el logo base.');

    const prompt = [
      'Mejora este logo para usarlo en un sitio web profesional.',
      'Mantén la identidad visual, formas, simbolos, composicion y colores principales del logo original.',
      'No lo rehagas desde cero, no cambies la marca, no cambies el texto principal y no conviertas el logo en otro concepto.',
      'No inventes un logo nuevo. No agregues textos, slogans, marcas de agua ni elementos que no existan en la referencia.',
      'Limpia bordes, mejora nitidez, contraste y calidad. Entrega un logo centrado, cuadrado, con fondo transparente o limpio.',
      safeCompanyName ? `Negocio: ${safeCompanyName}.` : '',
      safeBusinessStory ? `Contexto del negocio: ${safeBusinessStory}.` : '',
      safeObjective ? `Objetivo comercial: ${safeObjective}.` : '',
      safeKeyItemsText ? `Productos o servicios clave: ${safeKeyItemsText}.` : '',
      primaryColor ? `Color de marca sugerido: ${String(primaryColor).trim()}.` : '',
    ].filter(Boolean).join('\n');

    const form = new FormData();
    form.append('model', String(process.env.OPENAI_IMAGE_MODEL || 'gpt-image-1'));
    form.append('prompt', prompt);
    form.append('size', String(process.env.OPENAI_LOGO_IMAGE_SIZE || process.env.OPENAI_IMAGE_SIZE || '1024x1024'));
    form.append('n', '1');
    form.append('image', new Blob([logoBuffer], { type: mime || 'image/png' }), 'logo-reference.png');

    const editResponse = await fetch('https://api.openai.com/v1/images/edits', {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${process.env.OPENAI_API_KEY}`,
      },
      body: form,
    });
    const editData = await editResponse.json().catch(() => ({}));
    if (!editResponse.ok) {
      throw new Error(editData?.error?.message || `OpenAI logo edit ${editResponse.status}`);
    }
    imageData = editData;
  } else {
    if (!safeCompanyName) {
      throw new Error('Falta el nombre del negocio para crear el logo.');
    }
    const prompt = [
      'Crea un logotipo profesional, llamativo, original y comercial para una marca de negocio.',
      `Incluye el nombre exacto del negocio como texto principal: "${safeCompanyName}".`,
      'Debe ser legible como logo de sitio web, moderno, limpio, centrado y en formato cuadrado.',
      'Crea un isotipo o símbolo simple relacionado con el giro del negocio y combinalo con el nombre.',
      'No incluyas slogans, texto extra, marcas de agua, mockups, fotografías, personas ni fondos cargados.',
      'Evita copiar marcas registradas o estilos reconocibles de terceros.',
      safeBusinessStory ? `Contexto del negocio: ${safeBusinessStory}.` : '',
      safeObjective ? `Objetivo comercial: ${safeObjective}.` : '',
      safeKeyItemsText ? `Productos o servicios clave: ${safeKeyItemsText}.` : '',
      primaryColor ? `Color de marca sugerido: ${String(primaryColor).trim()}.` : '',
      'Entrega una composición pulida con fondo transparente o limpio, lista para usarse en una muestra web.',
    ].filter(Boolean).join('\n');

    const response = await axios.post(
      'https://api.openai.com/v1/images/generations',
      {
        model: String(process.env.OPENAI_IMAGE_MODEL || 'gpt-image-1'),
        prompt,
        size: String(process.env.OPENAI_LOGO_IMAGE_SIZE || process.env.OPENAI_IMAGE_SIZE || '1024x1024'),
        n: 1,
      },
      {
        headers: {
          Authorization: `Bearer ${process.env.OPENAI_API_KEY}`,
          'Content-Type': 'application/json',
        },
        timeout: 120_000,
        maxContentLength: 25 * 1024 * 1024,
        maxBodyLength: 25 * 1024 * 1024,
      }
    );
    imageData = response?.data || null;
  }

  const item = imageData?.data?.[0] || {};
  let base64 = String(item.b64_json || '').trim();
  if (!base64 && item.url) {
    const generated = await axios.get(String(item.url), {
      responseType: 'arraybuffer',
      timeout: 60_000,
      maxContentLength: 25 * 1024 * 1024,
      maxBodyLength: 25 * 1024 * 1024,
    });
    base64 = Buffer.from(generated.data).toString('base64');
  }
  if (!base64) throw new Error('OpenAI no devolvio logo.');

  const uploadedUrl = await uploadBase64Image({
    base64: `data:image/png;base64,${base64}`,
    folder: `web-assets/ai-logo/${String(leadId || 'lead').replace(/[^a-zA-Z0-9_-]+/g, '_')}`,
    filenamePrefix: 'logo',
  });
  if (!uploadedUrl) throw new Error('No se pudo guardar el logo generado.');
  return uploadedUrl;
}

async function generateAiSampleImageUrl({
  companyName = '',
  businessStory = '',
  objective = '',
  keyItemsText = '',
  primaryColor = '',
  themeMode = '',
  themeTone = '',
  templateId = 'info',
  leadId = '',
  referenceImageUrl = '',
  referenceImageUrls = [],
} = {}) {
  if (!process.env.OPENAI_API_KEY) {
    throw new Error('Falta OPENAI_API_KEY para generar imágenes con IA.');
  }
  const safeReferenceImageUrls = Array.from(new Set([
    ...(
      Array.isArray(referenceImageUrls)
        ? referenceImageUrls.map((url) => String(url || '').trim()).filter(Boolean)
        : []
    ),
    String(referenceImageUrl || '').trim(),
  ].filter(Boolean))).slice(0, 3);
  const hasReferenceImages = safeReferenceImageUrls.length > 0;
  const safeKeyItemsText = String(keyItemsText || '').trim();
  const safeThemeMode = String(themeMode || '').trim();
  const safeThemeTone = String(themeTone || '').trim();
  const prompt = [
    hasReferenceImages
      ? 'Crea una imagen hero profesional, limpia y comercial para una muestra de sitio web.'
      : 'Crea una imagen hero fotorealista, profesional, limpia y comercial para una muestra de sitio web.',
    'Formato horizontal, estilo fotografía realista, sin texto, sin letras, sin palabras, sin rótulos, sin señalética legible, sin logotipos inventados y sin pantallas/mockups con texto.',
    'Debe funcionar como fondo visual de una portada web, con espacio limpio para que el sitio coloque texto encima después.',
    hasReferenceImages
      ? `Usa ${safeReferenceImageUrls.length === 1 ? 'la imagen de referencia' : 'las imágenes de referencia'} como inspiración visual real del negocio: conserva giro, ambiente, productos, local, materiales o estilo si aparecen, pero mejora composición, luz y calidad para hero web.`
      : 'No hay imágenes de referencia del cliente: crea una escena fotorealista plausible basada únicamente en el giro, productos, servicios, objetivo y estilo del negocio. Debe verse como fotografía editorial/comercial real, no ilustración ni render 3D.',
    `Negocio: ${String(companyName || 'Negocio local').trim()}.`,
    `Descripción: ${String(businessStory || 'Servicios profesionales').trim()}.`,
    objective ? `Objetivo: ${String(objective).trim()}.` : '',
    safeKeyItemsText ? `Productos o servicios clave: ${safeKeyItemsText}.` : '',
    primaryColor ? `Usa una atmósfera visual compatible con el color ${String(primaryColor).trim()}.` : '',
    safeThemeMode || safeThemeTone ? `Estilo visual del sitio: ${[safeThemeMode, safeThemeTone].filter(Boolean).join(' / ')}.` : '',
    `Tipo de sitio: ${String(templateId || 'info').trim()}.`,
  ].filter(Boolean).join('\n');

  let imageData = null;
  if (safeReferenceImageUrls.length) {
    try {
      const references = [];
      for (const url of safeReferenceImageUrls) {
        try {
          const source = await axios.get(url, {
            responseType: 'arraybuffer',
            timeout: 30_000,
            maxContentLength: 15 * 1024 * 1024,
            maxBodyLength: 15 * 1024 * 1024,
          });
          const tile = await sharp(Buffer.from(source.data))
            .rotate()
            .resize(512, 512, { fit: 'cover' })
            .png()
            .toBuffer();
          references.push(tile);
        } catch (singleReferenceError) {
          console.warn('[generateAiSampleImageUrl] referencia omitida:', singleReferenceError?.message || singleReferenceError);
        }
      }
      if (!references.length) throw new Error('No se pudo preparar ninguna referencia.');
      const referencePng = await sharp({
        create: {
          width: 512 * references.length,
          height: 512,
          channels: 4,
          background: '#ffffff',
        },
      })
        .composite(references.map((input, index) => ({ input, left: 512 * index, top: 0 })))
        .png()
        .toBuffer();
      const form = new FormData();
      form.append('model', String(process.env.OPENAI_IMAGE_MODEL || 'gpt-image-1'));
      form.append('prompt', prompt);
      form.append('size', String(process.env.OPENAI_IMAGE_SIZE || '1024x1024'));
      form.append('n', '1');
      form.append('image', new Blob([referencePng], { type: 'image/png' }), 'reference.png');
      const editResponse = await fetch('https://api.openai.com/v1/images/edits', {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${process.env.OPENAI_API_KEY}`,
        },
        body: form,
      });
      const editData = await editResponse.json().catch(() => ({}));
      if (!editResponse.ok) {
        throw new Error(editData?.error?.message || `OpenAI image edit ${editResponse.status}`);
      }
      imageData = editData;
    } catch (referenceError) {
      console.warn('[generateAiSampleImageUrl] referencia no usable, generando sin imagen:', referenceError?.message || referenceError);
    }
  }

  if (!imageData) {
    const response = await axios.post(
      'https://api.openai.com/v1/images/generations',
      {
        model: String(process.env.OPENAI_IMAGE_MODEL || 'gpt-image-1'),
        prompt,
        size: String(process.env.OPENAI_IMAGE_SIZE || '1024x1024'),
        n: 1,
      },
      {
        headers: {
          Authorization: `Bearer ${process.env.OPENAI_API_KEY}`,
          'Content-Type': 'application/json',
        },
        timeout: 120_000,
        maxContentLength: 25 * 1024 * 1024,
        maxBodyLength: 25 * 1024 * 1024,
      }
    );
    imageData = response?.data || null;
  }

  const item = imageData?.data?.[0] || {};
  if (item.url) return String(item.url);
  const b64 = String(item.b64_json || '').trim();
  if (!b64) throw new Error('OpenAI no devolvió imagen.');

  const uploadedUrl = await uploadBase64Image({
    base64: `data:image/png;base64,${b64}`,
    folder: `web-assets/ai-hero/${String(leadId || 'lead').replace(/[^a-zA-Z0-9_-]+/g, '_')}`,
    filenamePrefix: 'hero',
  });
  if (!uploadedUrl) throw new Error('No se pudo guardar la imagen generada.');
  return uploadedUrl;
}

async function getOpenAI() {
  if (!process.env.OPENAI_API_KEY)
    throw new Error('Falta OPENAI_API_KEY');

  try {
    const client = new OpenAICtor({
      apiKey: process.env.OPENAI_API_KEY,
    });
    const hasChatCompletions =
      !!client?.chat?.completions?.create;
    if (hasChatCompletions)
      return { client, mode: 'v4-chat' };
  } catch {
    /* noop */
  }

  const { Configuration, OpenAIApi } =
    await import('openai');
  const configuration = new Configuration({
    apiKey: process.env.OPENAI_API_KEY,
  });
  const client = new OpenAIApi(configuration);
  return { client, mode: 'v3' };
}

function extractText(resp, mode) {
  try {
    if (mode === 'v4-chat') {
      return (
        resp?.choices?.[0]?.message?.content?.trim() ||
        ''
      );
    }
    if (mode === 'v4-resp') {
      return (
        resp?.output_text?.trim?.() ||
        resp?.output?.[0]?.content?.[0]?.text
          ?.trim?.() ||
        ''
      );
    }
    return (
      resp?.data?.choices?.[0]?.message?.content?.trim() ||
      ''
    );
  } catch {
    return '';
  }
}

async function chatCompletionCompat({
  model,
  messages,
  max_tokens = 300,
  temperature = 0.55,
}) {
  const { client, mode } = await getOpenAI();
  if (mode === 'v4-chat') {
    const resp = await client.chat.completions.create({
      model,
      messages,
      max_tokens,
      temperature,
    });
    return extractText(resp, mode);
  }
  if (mode === 'v4-resp') {
    const input = messages
      .map((m) => `${m.role.toUpperCase()}: ${m.content}`)
      .join('\n\n');
    const resp = await client.responses.create({
      model,
      input,
    });
    return extractText(resp, mode);
  }
  const resp = await client.createChatCompletion({
    model,
    messages,
    max_tokens,
    temperature,
  });
  return extractText(resp, 'v3');
}

// ================ Teléfonos helpers ================
import { parsePhoneNumberFromString } from 'libphonenumber-js';
function toE164(num, defaultCountry = 'MX') {
  const raw = String(num || '').replace(/\D/g, '');
  const p = parsePhoneNumberFromString(raw, defaultCountry);
  if (p && p.isValid()) return p.number;
  if (/^\d{10}$/.test(raw)) return `+52${raw}`;
  if (/^\d{11,15}$/.test(raw) && raw.startsWith('521')) return `+${raw}`;
  if (/^\d{11,15}$/.test(raw) && raw.startsWith('52')) return `+${raw}`;
  return `+${raw}`;
}
function e164ToLeadId(e164) {
  const digits = String(e164 || '').replace(/\D/g, '');
  return `${digits}@s.whatsapp.net`;
}
function firstName(n = '') {
  return String(n).trim().split(/\s+/)[0] || '';
}

function toIsoOrNull(value) {
  if (!value) return null;
  if (typeof value?.toDate === 'function') {
    try {
      return value.toDate().toISOString();
    } catch {
      return null;
    }
  }
  if (value instanceof Date) return value.toISOString();
  const parsed = new Date(value);
  if (!Number.isFinite(parsed.getTime())) return null;
  return parsed.toISOString();
}

function parseBooleanInput(value, defaultValue = false) {
  if (value === undefined || value === null || value === '') return defaultValue;
  if (typeof value === 'boolean') return value;
  return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase());
}

function normalizePhoneDigits(value = '') {
  return String(value || '').replace(/\D/g, '');
}

function expandPhoneCandidates(value = '') {
  const digits = normalizePhoneDigits(value);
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

function followMergedIntoChain(maxDepth = 5) {
  return async (snap) => {
    if (!snap?.exists) return snap;
    const leadsCol = db.collection('leads');
    let current = snap;
    const visited = new Set([snap.id]);

    for (let depth = 0; depth < maxDepth; depth += 1) {
      const data = current.data() || {};
      const mergedInto = String(data.mergedInto || '').trim();
      if (!mergedInto || mergedInto === current.id || visited.has(mergedInto)) break;
      const next = await leadsCol.doc(mergedInto).get();
      if (!next.exists) break;
      visited.add(mergedInto);
      current = next;
    }

    return current;
  };
}

const resolveCanonicalLeadSnap = followMergedIntoChain(6);

async function resolveLeadByIdentity({ leadId = '', phone = '' } = {}) {
  const leadsCol = db.collection('leads');
  const requestedLeadId = String(leadId || '').trim();
  const phoneRaw = String(phone || '').trim();

  const e164 = phoneRaw ? toE164(phoneRaw) : '';
  let phoneDigits = normalizePhoneDigits(e164 || phoneRaw);

  let leadSnap = null;
  let finalLeadId = requestedLeadId;

  if (requestedLeadId) {
    const byId = await leadsCol.doc(requestedLeadId).get();
    if (byId.exists) {
      leadSnap = await resolveCanonicalLeadSnap(byId);
      finalLeadId = leadSnap.id;
    }
  }

  if (!leadSnap && requestedLeadId.includes('@')) {
    for (const field of ['resolvedJid', 'jid', 'lidJid']) {
      const byJid = await leadsCol.where(field, '==', requestedLeadId).limit(1).get();
      if (!byJid.empty) {
        leadSnap = await resolveCanonicalLeadSnap(byJid.docs[0]);
        finalLeadId = leadSnap.id;
        break;
      }
    }
  }

  const inferredFromLeadId = normalizePhoneDigits(requestedLeadId.split('@')[0] || '');
  const phoneCandidates = expandPhoneCandidates(phoneDigits || inferredFromLeadId);

  if (!leadSnap) {
    for (const candidate of phoneCandidates) {
      const byPhone = await leadsCol.where('telefono', '==', candidate).limit(1).get();
      if (!byPhone.empty) {
        leadSnap = await resolveCanonicalLeadSnap(byPhone.docs[0]);
        finalLeadId = leadSnap.id;
        break;
      }
    }
  }

  if (!leadSnap) {
    for (const candidate of phoneCandidates) {
      const byPhoneId = await leadsCol.doc(`${candidate}@s.whatsapp.net`).get();
      if (byPhoneId.exists) {
        leadSnap = await resolveCanonicalLeadSnap(byPhoneId);
        finalLeadId = leadSnap.id;
        break;
      }
    }
  }

  let leadData = leadSnap?.data?.() || null;
  if (!phoneDigits) {
    phoneDigits = normalizePhoneDigits(leadData?.telefono || phoneCandidates[0] || '');
  }
  if (!finalLeadId && phoneDigits) {
    finalLeadId = `${phoneDigits}@s.whatsapp.net`;
  }

  return {
    requestedLeadId,
    leadId: finalLeadId,
    leadRef: finalLeadId ? leadsCol.doc(finalLeadId) : null,
    leadSnap,
    leadData,
    phoneDigits,
    phoneCandidates: expandPhoneCandidates(phoneDigits),
  };
}

async function resolveNegocioByIdentity({
  negocioId = '',
  leadId = '',
  phoneDigits = '',
} = {}) {
  const negociosCol = db.collection('Negocios');
  const requestedNegocioId = String(negocioId || '').trim();
  const finalLeadId = String(leadId || '').trim();
  const phoneCandidates = expandPhoneCandidates(phoneDigits);

  let negocioSnap = null;

  if (requestedNegocioId) {
    const byId = await negociosCol.doc(requestedNegocioId).get();
    if (byId.exists) negocioSnap = byId;
  }

  if (!negocioSnap && finalLeadId) {
    const byLeadId = await negociosCol.where('leadId', '==', finalLeadId).limit(1).get();
    if (!byLeadId.empty) negocioSnap = byLeadId.docs[0];
  }

  if (!negocioSnap) {
    for (const candidate of phoneCandidates) {
      const byLeadPhone = await negociosCol.where('leadPhone', '==', candidate).limit(1).get();
      if (!byLeadPhone.empty) {
        negocioSnap = byLeadPhone.docs[0];
        break;
      }
    }
  }

  return {
    negocioSnap,
    negocioId: negocioSnap?.id || '',
    negocioRef: negocioSnap?.ref || null,
    negocioData: negocioSnap?.data?.() || null,
  };
}

function isValidSampleOpenToken(value = '') {
  return /^[a-f0-9]{64}$/i.test(String(value || '').trim());
}

function isValidSamplePublicCode(value = '') {
  return /^[A-Za-z0-9_-]{10,24}$/.test(String(value || '').trim());
}

function resolveNegocioSlug(negocioData = {}) {
  return String(
    negocioData?.slug
      || negocioData?.schema?.slug
      || negocioData?.briefWeb?.slug
      || ''
  ).trim();
}

async function resolveNegocioBySampleOpenToken(token = '') {
  const safeToken = String(token || '').trim();
  if (!isValidSampleOpenToken(safeToken)) {
    return { error: 'invalid-format' };
  }

  const snap = await db
    .collection('Negocios')
    .where('sampleOpenTracking.token', '==', safeToken)
    .limit(1)
    .get();

  if (snap.empty) {
    return { error: 'not-found' };
  }

  const negocioSnap = snap.docs[0];
  const negocioData = negocioSnap.data() || {};
  const tracking = negocioData.sampleOpenTracking && typeof negocioData.sampleOpenTracking === 'object'
    ? negocioData.sampleOpenTracking
    : {};

  return {
    negocioSnap,
    negocioId: negocioSnap.id,
    negocioRef: negocioSnap.ref,
    negocioData,
    tracking,
  };
}

async function resolveNegocioBySamplePublicCode(publicCode = '') {
  const safePublicCode = String(publicCode || '').trim();
  if (!isValidSamplePublicCode(safePublicCode)) {
    return { error: 'invalid-format' };
  }

  const snap = await db
    .collection('Negocios')
    .where('sampleOpenTracking.publicCode', '==', safePublicCode)
    .limit(1)
    .get();

  if (snap.empty) {
    return { error: 'not-found' };
  }

  const negocioSnap = snap.docs[0];
  const negocioData = negocioSnap.data() || {};
  const tracking = negocioData.sampleOpenTracking && typeof negocioData.sampleOpenTracking === 'object'
    ? negocioData.sampleOpenTracking
    : {};

  return {
    negocioSnap,
    negocioId: negocioSnap.id,
    negocioRef: negocioSnap.ref,
    negocioData,
    tracking,
  };
}

async function resolveArchivedNegocioByIdentity({
  negocioId = '',
  leadId = '',
  phoneDigits = '',
} = {}) {
  const archivoCol = db.collection('ArchivoNegocios');
  const requestedNegocioId = String(negocioId || '').trim();
  const finalLeadId = String(leadId || '').trim();
  const phoneCandidates = expandPhoneCandidates(phoneDigits);

  let negocioSnap = null;

  if (requestedNegocioId) {
    const byId = await archivoCol.doc(requestedNegocioId).get();
    if (byId.exists) negocioSnap = byId;
  }

  if (!negocioSnap && finalLeadId) {
    const byLeadId = await archivoCol.where('leadId', '==', finalLeadId).limit(1).get();
    if (!byLeadId.empty) negocioSnap = byLeadId.docs[0];
  }

  if (!negocioSnap) {
    for (const candidate of phoneCandidates) {
      const byLeadPhone = await archivoCol.where('leadPhone', '==', candidate).limit(1).get();
      if (!byLeadPhone.empty) {
        negocioSnap = byLeadPhone.docs[0];
        break;
      }
    }
  }

  return {
    negocioSnap,
    negocioId: negocioSnap?.id || '',
    negocioRef: negocioSnap?.ref || null,
    negocioData: negocioSnap?.data?.() || null,
  };
}

function getPanelAccessUrl() {
  return process.env.CLIENT_PANEL_URL || 'https://negociosweb.mx/cliente-login';
}

function getDefaultFormUrl() {
  return process.env.WEB_FORM_URL || process.env.CLIENT_FORM_URL || 'https://app.negociosweb.mx';
}

function buildLeadFormUrl(baseUrl, { negocioId = '', leadId = '', phone = '' } = {}) {
  const safeBase = String(baseUrl || '').trim() || getDefaultFormUrl();
  const safeNegocioId = String(negocioId || '').trim();
  const safeLeadId = String(leadId || '').trim();
  const safePhone = normalizePhoneDigits(phone);

  try {
    const url = new URL(safeBase);
    if (safeNegocioId) url.searchParams.set('negocioId', safeNegocioId);
    if (safeLeadId) url.searchParams.set('leadId', safeLeadId);
    if (safePhone) url.searchParams.set('phone', safePhone);
    return url.toString();
  } catch {
    return safeBase;
  }
}

function buildSiteUrl(negocioData = {}) {
  if (isBasicPage(negocioData) || isAiSampleAvailable(negocioData)) return buildAiSamplePublicUrl(resolveSiteSlug(negocioData));
  const slug = resolveSiteSlug(negocioData);

  if (!slug) return '';
  return `https://negociosweb.mx/site/${slug}`;
}

function resolveSiteSlug(negocioData = {}) {
  return String(
    negocioData?.slug ||
      negocioData?.schema?.slug ||
      negocioData?.briefWeb?.slug ||
      ''
  ).trim();
}

function serializeNegocio(negocioId, negocioData = {}, context = {}) {
  if (!negocioId || !negocioData) return null;
  const siteUrl = buildSiteUrl(negocioData);
  const panelUrl = getPanelAccessUrl();
  const planStartAt = negocioData.planStartAt || negocioData.planStartDate || null;
  const expiresAt = negocioData.expiresAt || negocioData.planRenewalDate || null;
  const leadPhone = normalizePhoneDigits(negocioData.leadPhone || context.phoneDigits || '');

  return {
    id: negocioId,
    companyInfo: String(negocioData.companyInfo || ''),
    status: String(negocioData.status || ''),
    leadId: String(negocioData.leadId || context.leadId || ''),
    leadPhone,
    contactWhatsapp: normalizePhoneDigits(negocioData.contactWhatsapp || ''),
    contactEmail: String(negocioData.contactEmail || ''),
    plan: String(negocioData.plan || ''),
    planNombre: String(negocioData.planNombre || ''),
    pin: String(negocioData.pin || ''),
    slug: String(
      negocioData.slug ||
        negocioData?.schema?.slug ||
        negocioData?.briefWeb?.slug ||
        ''
    ),
    dominio: String(negocioData.dominio || ''),
    siteUrl,
    panelUrl,
    sampleUrl: isBasicPage(negocioData) ? '' : isAiSampleAvailable(negocioData) ? siteUrl : String(negocioData.sampleLinkSentUrl || '') || buildSampleFormUrl(leadPhone),
    trialActive: negocioData.trialActive === true,
    templateId: String(negocioData.templateId || ''),
    schema: (negocioData?.schema && typeof negocioData.schema === 'object') ? negocioData.schema : null,
    sampleGenerator: String(negocioData.sampleGenerator || ''),
    aiImageCount: negocioData.aiImageCount ?? 3,
    colorPreference: String(negocioData.colorPreference || ''),
    enhancePhotos: negocioData.enhancePhotos === true,
    primaryColor: String(negocioData.primaryColor || ''),
    businessObjective: String(negocioData.businessObjective || ''),
    keyItems: Array.isArray(negocioData.keyItems) ? negocioData.keyItems : [],
    logoURL: String(negocioData.logoURL || negocioData.schema?.brand?.logo || ''),
    photoURLs: Array.isArray(negocioData.photoURLs) ? negocioData.photoURLs : [],
    basicPageJob: isBasicPage(negocioData) ? { state: basicPageJobOf(negocioData).state || '', error: basicPageJobOf(negocioData).error || '' } : null,
    aiSampleJob: negocioData.aiSampleJob && !isBasicPage(negocioData) ? {
      purpose: String(negocioData.aiSampleJob.purpose || 'sample'),
      state: String(negocioData.aiSampleJob.state || ''),
      error: String(negocioData.aiSampleJob.error || ''),
    } : null,
    businessStory: String(negocioData.businessStory || ''),
    brief: serializeBrief(negocioData),
    createdAt: toIsoOrNull(negocioData.createdAt),
    updatedAt: toIsoOrNull(negocioData.updatedAt),
    planStartDate: toIsoOrNull(planStartAt),
    planActivatedAt: toIsoOrNull(negocioData.planActivatedAt),
    planRenewalDate: toIsoOrNull(expiresAt),
    planStartAt: toIsoOrNull(planStartAt),
    expiresAt: toIsoOrNull(expiresAt),
    planExpiresAt: toIsoOrNull(negocioData.planExpiresAt || expiresAt),
  };
}

async function sendLeadTextMessage({ leadId = '', phoneDigits = '', content = '' } = {}) {
  const target = String(leadId || '').trim() || normalizePhoneDigits(phoneDigits);
  const message = String(content || '').trim();
  if (!target) throw new Error('No se pudo resolver destino para WhatsApp');
  if (!message) throw new Error('Mensaje vacío');
  return sendMessageToLead(target, message);
}

function isPaidPlan(plan = '') {
  const key = String(plan || '').trim().toLowerCase();
  return ['basic', 'pro', 'premium', 'ventas'].includes(key);
}

function parseDateInputToTimestamp(value, fieldLabel = 'fecha') {
  if (value === undefined || value === null || value === '') return null;
  const parsed = new Date(value);
  if (!Number.isFinite(parsed.getTime())) {
    throw new Error(`Fecha inválida en ${fieldLabel}`);
  }
  return Timestamp.fromDate(parsed);
}

function parseReminderDateTimeInput(value, fieldLabel = 'sendAt') {
  if (value === undefined || value === null || value === '') {
    throw new Error(`Falta ${fieldLabel}`);
  }
  const parsed = new Date(value);
  if (!Number.isFinite(parsed.getTime())) {
    throw new Error(`Fecha inválida en ${fieldLabel}`);
  }
  return parsed;
}

function normalizeDomainInput(value = '') {
  const raw = String(value || '').trim().toLowerCase();
  if (!raw) return '';

  const withoutProto = raw.replace(/^https?:\/\//, '');
  const noPath = withoutProto.split('/')[0];
  const noPort = noPath.split(':')[0];
  const clean = noPort.replace(/^\.+|\.+$/g, '');

  if (!clean) return '';
  return clean;
}

function hasUsefulBriefData(negocioData = {}) {
  const brief = negocioData?.advancedBrief;
  if (brief && typeof brief === 'object') {
    const objectValues = Object.values(brief).flatMap((item) => {
      if (Array.isArray(item)) return item;
      if (item && typeof item === 'object') return Object.values(item);
      return [item];
    });
    const hasContent = objectValues.some((item) => String(item || '').trim().length > 0);
    if (hasContent) return true;
  }

  const infoStatus = String(negocioData?.infoStatus || '').toLowerCase();
  if (infoStatus === 'informacion pendiente' || infoStatus === 'informacion procesada') return true;
  if (negocioData?.infoSubmittedAt) return true;
  if (negocioData?.infoProcessedAt) return true;
  return false;
}

function getAppBaseUrl() {
  return (
    process.env.NEXT_PUBLIC_SITE_URL
    || process.env.REACT_APP_SITE_URL
    || process.env.CLIENT_APP_BASE_URL
    || 'https://app.negociosweb.mx'
  );
}

function buildInformationFormUrl(phoneDigits = '') {
  const safePhone = normalizePhoneDigits(phoneDigits);
  if (!safePhone) return '';
  const base = String(getAppBaseUrl()).replace(/\/+$/, '');
  return `${base}/informacion/${safePhone}`;
}

function getSampleFormBaseUrl() {
  return (
    process.env.SAMPLE_FORM_BASE_URL
    || process.env.PUBLIC_SAMPLE_FORM_URL
    || process.env.NEXT_PUBLIC_SITE_URL
    || 'https://negociosweb.mx'
  );
}

function buildSampleFormUrl(phoneDigits = '') {
  const safePhone = normalizePhoneDigits(phoneDigits);
  if (!safePhone) return '';
  const base = String(getSampleFormBaseUrl()).replace(/\/+$/, '');
  return `${base}/muestra/${safePhone}`;
}

function buildBriefInviteMessage({ companyName = '', briefUrl = '' } = {}) {
  const safeName = String(companyName || '').trim() || 'tu negocio';
  const safeUrl = String(briefUrl || '').trim();
  return (
    `Hola ${safeName}.\n\n`
    + `Te comparto tu formulario de información para preparar tu sitio:\n${safeUrl}\n\n`
    + 'Cuando lo completes, te confirmo por este medio.'
  );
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

function serializeBrief(negocioData = {}) {
  const advancedBrief = (negocioData?.advancedBrief && typeof negocioData.advancedBrief === 'object')
    ? negocioData.advancedBrief
    : null;

  return {
    isFilled: hasUsefulBriefData(negocioData),
    infoStatus: String(negocioData?.infoStatus || ''),
    infoSubmittedAt: toIsoOrNull(negocioData?.infoSubmittedAt),
    infoProcessedAt: toIsoOrNull(negocioData?.infoProcessedAt),
    advancedBrief,
  };
}

async function sendWhatsappFallbackMessage({
  leadId = '',
  phoneDigits = '',
  message = '',
} = {}) {
  const safeMessage = String(message || '').trim();
  if (!safeMessage) throw new Error('Mensaje vacío');

  const safeLeadId = String(leadId || '').trim();
  const safePhone = normalizePhoneDigits(phoneDigits || '');

  let lastError = null;

  if (safePhone) {
    try {
      await sendLeadTextMessage({ phoneDigits: safePhone, content: safeMessage });
      return { sent: true, method: 'send-direct', target: safePhone };
    } catch (error) {
      lastError = error;
    }
  }

  if (safePhone) {
    try {
      await sendLeadTextMessage({ phoneDigits: safePhone, content: safeMessage });
      return { sent: true, method: 'send-bulk-message', target: safePhone };
    } catch (error) {
      lastError = error;
    }
  }

  if (safeLeadId) {
    try {
      await sendLeadTextMessage({ leadId: safeLeadId, content: safeMessage });
      return { sent: true, method: 'send-message', target: safeLeadId };
    } catch (error) {
      lastError = error;
    }
  }

  throw new Error(lastError?.message || 'No se pudo enviar el mensaje por WhatsApp');
}

const FINANCE_SERVICES_COLLECTION = 'CrmFinanceServices';
const FINANCE_TRANSACTIONS_COLLECTION = 'CrmFinanceTransactions';
const FINANCE_CATALOG_COLLECTION = 'CrmFinanceCatalog';
const FINANCE_SERVICE_STATUSES = new Set(['pendiente', 'en_proceso', 'pagado', 'cancelado']);
const FINANCE_TRANSACTION_TYPES = new Set(['income', 'expense']);

function roundMoney(value) {
  const num = Number(value || 0);
  if (!Number.isFinite(num)) return 0;
  return Math.round((num + Number.EPSILON) * 100) / 100;
}

function toMoneyNumber(value, fallback = 0) {
  if (value === null || value === undefined || value === '') return fallback;
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  const raw = String(value).trim();
  if (!raw) return fallback;

  let normalized = raw.replace(/[^\d,.-]/g, '');
  if (normalized.includes(',') && normalized.includes('.')) {
    normalized = normalized.replace(/,/g, '');
  } else if (normalized.includes(',') && !normalized.includes('.')) {
    normalized = normalized.replace(/,/g, '.');
  }

  const amount = Number(normalized);
  return Number.isFinite(amount) ? amount : fallback;
}

function parseMoneyInput(value, fieldLabel = 'monto', {
  required = false,
  min = 0,
  allowZero = true,
} = {}) {
  if (value === null || value === undefined || value === '') {
    if (required) throw new Error(`Falta ${fieldLabel}`);
    return null;
  }

  const amount = toMoneyNumber(value, Number.NaN);
  if (!Number.isFinite(amount)) throw new Error(`${fieldLabel} inválido`);
  if (amount < min) throw new Error(`${fieldLabel} debe ser mayor o igual a ${min}`);
  if (!allowZero && amount === 0) throw new Error(`${fieldLabel} debe ser mayor a 0`);
  return roundMoney(amount);
}

function normalizeFinanceStatus(value = '') {
  const key = String(value || '').trim().toLowerCase();
  if (!key) return 'pendiente';
  if (key === 'pendiente' || key === 'nuevo') return 'pendiente';
  if (key === 'en proceso' || key === 'en_proceso' || key === 'proceso') return 'en_proceso';
  if (key === 'pagado' || key === 'completado' || key === 'cerrado') return 'pagado';
  if (key === 'cancelado' || key === 'cancelada') return 'cancelado';
  return FINANCE_SERVICE_STATUSES.has(key) ? key : 'pendiente';
}

function normalizeFinanceType(value = '') {
  const key = String(value || '').trim().toLowerCase();
  if (key === 'income' || key === 'ingreso') return 'income';
  if (key === 'expense' || key === 'egreso') return 'expense';
  return '';
}

function parseDateInputToTimestampOrNull(value, fieldLabel = 'fecha') {
  if (value === undefined || value === null || value === '') return null;
  const parsed = new Date(value);
  if (!Number.isFinite(parsed.getTime())) {
    throw new Error(`${fieldLabel} inválida`);
  }
  return Timestamp.fromDate(parsed);
}

function parseDateRangeBound(value, { endOfDay = false } = {}) {
  if (!value) return null;
  const parsed = new Date(String(value));
  if (!Number.isFinite(parsed.getTime())) return null;
  if (endOfDay) {
    parsed.setHours(23, 59, 59, 999);
  } else {
    parsed.setHours(0, 0, 0, 0);
  }
  return parsed.getTime();
}

function serializeFinanceService(serviceId, serviceData = {}) {
  if (!serviceId || !serviceData) return null;

  const totalAmount = Math.max(0, roundMoney(toMoneyNumber(serviceData.totalAmount, 0)));
  const paidAmount = Math.max(0, roundMoney(toMoneyNumber(serviceData.paidAmount, 0)));
  const pendingAmountStored = roundMoney(toMoneyNumber(serviceData.pendingAmount, Math.max(0, totalAmount - paidAmount)));
  const pendingAmount = Math.max(0, pendingAmountStored);

  const advancePercentRaw = toMoneyNumber(serviceData.advancePercent, 50);
  const advancePercent = Math.max(0, Math.min(100, roundMoney(advancePercentRaw)));
  const advanceAmount = roundMoney(
    toMoneyNumber(serviceData.advanceAmount, totalAmount * (advancePercent / 100))
  );
  const advancePendingAmount = Math.max(0, roundMoney(advanceAmount - paidAmount));

  const estimatedCostAmount = Math.max(0, roundMoney(toMoneyNumber(serviceData.estimatedCostAmount, 0)));
  const actualCostAmount = Math.max(0, roundMoney(toMoneyNumber(serviceData.actualCostAmount, 0)));
  const estimatedProfitAmount = roundMoney(totalAmount - estimatedCostAmount);
  const realizedProfitAmount = roundMoney(paidAmount - actualCostAmount);

  const status = normalizeFinanceStatus(serviceData.status || '');
  const dueDateIso = toIsoOrNull(serviceData.dueDate);
  const dueDateMs = dueDateIso ? new Date(dueDateIso).getTime() : 0;
  const isOverdue = Boolean(
    pendingAmount > 0
      && status !== 'cancelado'
      && Number.isFinite(dueDateMs)
      && dueDateMs > 0
      && dueDateMs < Date.now()
  );

  return {
    id: serviceId,
    clientName: String(serviceData.clientName || '').trim(),
    serviceName: String(serviceData.serviceName || '').trim(),
    category: String(serviceData.category || '').trim(),
    description: String(serviceData.description || '').trim(),
    catalogItemId: String(serviceData.catalogItemId || '').trim(),
    catalogItemName: String(serviceData.catalogItemName || '').trim(),
    currency: String(serviceData.currency || 'MXN'),
    status,
    leadId: String(serviceData.leadId || '').trim(),
    leadPhone: normalizePhoneDigits(serviceData.leadPhone || ''),
    negocioId: String(serviceData.negocioId || '').trim(),
    totalAmount,
    paidAmount,
    pendingAmount,
    advancePercent,
    advanceAmount,
    advancePendingAmount,
    estimatedCostAmount,
    actualCostAmount,
    estimatedProfitAmount,
    realizedProfitAmount,
    lastPaymentAt: toIsoOrNull(serviceData.lastPaymentAt),
    lastExpenseAt: toIsoOrNull(serviceData.lastExpenseAt),
    dueDate: dueDateIso,
    isOverdue,
    createdAt: toIsoOrNull(serviceData.createdAt),
    updatedAt: toIsoOrNull(serviceData.updatedAt),
  };
}

function serializeFinanceCatalogItem(itemId, itemData = {}) {
  if (!itemId || !itemData) return null;
  const unitPrice = Math.max(0, roundMoney(toMoneyNumber(itemData.unitPrice, 0)));
  return {
    id: itemId,
    name: String(itemData.name || '').trim(),
    category: String(itemData.category || '').trim(),
    description: String(itemData.description || '').trim(),
    unitPrice,
    currency: String(itemData.currency || 'MXN').trim().toUpperCase() || 'MXN',
    sku: String(itemData.sku || '').trim(),
    active: itemData.active !== false,
    createdAt: toIsoOrNull(itemData.createdAt),
    updatedAt: toIsoOrNull(itemData.updatedAt),
  };
}

function serializeFinanceTransaction(transactionId, txData = {}) {
  if (!transactionId || !txData) return null;
  const type = normalizeFinanceType(txData.type || '');
  const amount = Math.max(0, roundMoney(toMoneyNumber(txData.amount, 0)));
  const sign = type === 'expense' ? -1 : 1;
  return {
    id: transactionId,
    type,
    amount,
    signedAmount: roundMoney(amount * sign),
    category: String(txData.category || '').trim(),
    paymentMethod: String(txData.paymentMethod || '').trim(),
    notes: String(txData.notes || '').trim(),
    reference: String(txData.reference || '').trim(),
    serviceId: String(txData.serviceId || '').trim(),
    serviceName: String(txData.serviceName || '').trim(),
    clientName: String(txData.clientName || '').trim(),
    leadId: String(txData.leadId || '').trim(),
    leadPhone: normalizePhoneDigits(txData.leadPhone || ''),
    negocioId: String(txData.negocioId || '').trim(),
    isAdvance: txData.isAdvance === true,
    occurredAt: toIsoOrNull(txData.occurredAt),
    createdAt: toIsoOrNull(txData.createdAt),
    updatedAt: toIsoOrNull(txData.updatedAt),
  };
}

function buildFinanceSummary({ services = [], transactions = [] } = {}) {
  const incomeTotal = roundMoney(
    transactions
      .filter((item) => item.type === 'income')
      .reduce((acc, item) => acc + toMoneyNumber(item.amount, 0), 0)
  );
  const expenseTotal = roundMoney(
    transactions
      .filter((item) => item.type === 'expense')
      .reduce((acc, item) => acc + toMoneyNumber(item.amount, 0), 0)
  );
  const netProfit = roundMoney(incomeTotal - expenseTotal);

  const receivableTotal = roundMoney(
    services
      .filter((item) => item.status !== 'cancelado')
      .reduce((acc, item) => acc + toMoneyNumber(item.pendingAmount, 0), 0)
  );
  const advanceReceivableTotal = roundMoney(
    services
      .filter((item) => item.status !== 'cancelado')
      .reduce((acc, item) => acc + toMoneyNumber(item.advancePendingAmount, 0), 0)
  );
  const totalBilled = roundMoney(
    services
      .filter((item) => item.status !== 'cancelado')
      .reduce((acc, item) => acc + toMoneyNumber(item.totalAmount, 0), 0)
  );
  const totalCollected = roundMoney(
    services
      .filter((item) => item.status !== 'cancelado')
      .reduce((acc, item) => acc + toMoneyNumber(item.paidAmount, 0), 0)
  );
  const estimatedProfitTotal = roundMoney(
    services
      .filter((item) => item.status !== 'cancelado')
      .reduce((acc, item) => acc + toMoneyNumber(item.estimatedProfitAmount, 0), 0)
  );
  const marginPercent = incomeTotal > 0 ? roundMoney((netProfit / incomeTotal) * 100) : 0;

  const overdueCount = services.filter((item) => item.isOverdue).length;
  const paidServices = services.filter((item) => item.status === 'pagado').length;
  const pendingServices = services.filter((item) => item.pendingAmount > 0 && item.status !== 'cancelado').length;

  const categoryMap = new Map();
  transactions.forEach((item) => {
    const key = String(item.category || 'sin_categoria').trim() || 'sin_categoria';
    const current = categoryMap.get(key) || { category: key, income: 0, expense: 0, net: 0 };
    if (item.type === 'expense') {
      current.expense = roundMoney(current.expense + toMoneyNumber(item.amount, 0));
    } else {
      current.income = roundMoney(current.income + toMoneyNumber(item.amount, 0));
    }
    current.net = roundMoney(current.income - current.expense);
    categoryMap.set(key, current);
  });

  const monthlyMap = new Map();
  transactions.forEach((item) => {
    const occurredAt = item.occurredAt ? new Date(item.occurredAt) : null;
    if (!occurredAt || !Number.isFinite(occurredAt.getTime())) return;
    const ym = `${occurredAt.getFullYear()}-${String(occurredAt.getMonth() + 1).padStart(2, '0')}`;
    const current = monthlyMap.get(ym) || { month: ym, income: 0, expense: 0, net: 0 };
    if (item.type === 'expense') {
      current.expense = roundMoney(current.expense + toMoneyNumber(item.amount, 0));
    } else {
      current.income = roundMoney(current.income + toMoneyNumber(item.amount, 0));
    }
    current.net = roundMoney(current.income - current.expense);
    monthlyMap.set(ym, current);
  });

  const topReceivables = [...services]
    .filter((item) => item.pendingAmount > 0 && item.status !== 'cancelado')
    .sort((a, b) => b.pendingAmount - a.pendingAmount)
    .slice(0, 15);

  return {
    metrics: {
      incomeTotal,
      expenseTotal,
      netProfit,
      marginPercent,
      receivableTotal,
      advanceReceivableTotal,
      totalBilled,
      totalCollected,
      estimatedProfitTotal,
      totalServices: services.length,
      pendingServices,
      paidServices,
      overdueCount,
    },
    byCategory: Array.from(categoryMap.values()).sort(
      (a, b) => Math.abs(b.net) - Math.abs(a.net)
    ),
    byMonth: Array.from(monthlyMap.values())
      .sort((a, b) => a.month.localeCompare(b.month))
      .slice(-12),
    topReceivables,
  };
}

async function createFinanceTransaction({
  type = '',
  amount = 0,
  category = '',
  paymentMethod = '',
  notes = '',
  reference = '',
  serviceId = '',
  leadId = '',
  leadPhone = '',
  negocioId = '',
  isAdvance = false,
  occurredAt = null,
  createdBy = '',
  affectService = true,
} = {}) {
  const safeType = normalizeFinanceType(type);
  if (!FINANCE_TRANSACTION_TYPES.has(safeType)) {
    throw new Error('Tipo de movimiento inválido. Usa income o expense.');
  }

  const safeAmount = parseMoneyInput(amount, 'amount', {
    required: true,
    allowZero: false,
    min: 0.01,
  });
  const safeServiceId = String(serviceId || '').trim();
  const safeOccurredAt = occurredAt || Timestamp.now();
  const safeCategory = String(category || (safeType === 'income' ? 'ingreso' : 'egreso')).trim().slice(0, 80);
  const safePaymentMethod = String(paymentMethod || '').trim().slice(0, 80);
  const safeNotes = String(notes || '').trim().slice(0, 1000);
  const safeReference = String(reference || '').trim().slice(0, 120);
  const safeLeadId = String(leadId || '').trim();
  const safeLeadPhone = normalizePhoneDigits(leadPhone);
  const safeNegocioId = String(negocioId || '').trim();
  const safeCreatedBy = String(createdBy || '').trim().slice(0, 120);

  const txRef = db.collection(FINANCE_TRANSACTIONS_COLLECTION).doc();
  let updatedService = null;

  await db.runTransaction(async (trx) => {
    let serviceRef = null;
    let serviceSerialized = null;

    if (safeServiceId) {
      serviceRef = db.collection(FINANCE_SERVICES_COLLECTION).doc(safeServiceId);
      const serviceSnap = await trx.get(serviceRef);
      if (!serviceSnap.exists) {
        throw new Error('Servicio no encontrado para registrar movimiento.');
      }
      serviceSerialized = serializeFinanceService(serviceSnap.id, serviceSnap.data() || {});
      if (!serviceSerialized) {
        throw new Error('Servicio inválido para registrar movimiento.');
      }
    }

    const payload = {
      type: safeType,
      amount: safeAmount,
      category: safeCategory,
      paymentMethod: safePaymentMethod,
      notes: safeNotes,
      reference: safeReference,
      serviceId: safeServiceId,
      serviceName: String(serviceSerialized?.serviceName || ''),
      clientName: String(serviceSerialized?.clientName || ''),
      leadId: safeLeadId || String(serviceSerialized?.leadId || ''),
      leadPhone: safeLeadPhone || normalizePhoneDigits(serviceSerialized?.leadPhone || ''),
      negocioId: safeNegocioId || String(serviceSerialized?.negocioId || ''),
      isAdvance: isAdvance === true,
      occurredAt: safeOccurredAt,
      createdBy: safeCreatedBy,
      createdAt: Timestamp.now(),
      updatedAt: Timestamp.now(),
    };
    trx.set(txRef, payload);

    if (serviceRef && affectService) {
      const patch = { updatedAt: Timestamp.now() };

      if (safeType === 'income') {
        const nextPaid = roundMoney(serviceSerialized.paidAmount + safeAmount);
        const nextPending = Math.max(0, roundMoney(serviceSerialized.totalAmount - nextPaid));
        let nextStatus = serviceSerialized.status;
        if (nextStatus !== 'cancelado') {
          if (nextPending <= 0) nextStatus = 'pagado';
          else if (nextPaid > 0 && nextStatus === 'pendiente') nextStatus = 'en_proceso';
        }

        patch.paidAmount = nextPaid;
        patch.pendingAmount = nextPending;
        patch.status = nextStatus;
        patch.lastPaymentAt = safeOccurredAt;
      }

      if (safeType === 'expense') {
        const nextCost = roundMoney(serviceSerialized.actualCostAmount + safeAmount);
        patch.actualCostAmount = nextCost;
        patch.lastExpenseAt = safeOccurredAt;
      }

      trx.set(serviceRef, patch, { merge: true });
      updatedService = { id: safeServiceId };
    }
  });

  const txSnap = await txRef.get();
  const serializedTx = serializeFinanceTransaction(txSnap.id, txSnap.data() || {});

  let serializedService = null;
  if (updatedService?.id) {
    const serviceSnap = await db.collection(FINANCE_SERVICES_COLLECTION).doc(updatedService.id).get();
    if (serviceSnap.exists) {
      serializedService = serializeFinanceService(serviceSnap.id, serviceSnap.data() || {});
    }
  }

  return {
    transaction: serializedTx,
    service: serializedService,
  };
}


const DEFAULT_META_CUSTOMER_MARKERS = [
  'cliente',
  'clientes',
  'customer',
  'customers',
  'ganado',
  'ganada',
  'cerrado_ganado',
  'closed_won',
  'compro',
  'comprado',
  'compra_confirmada',
];

const DEFAULT_META_QUALIFIED_MARKERS = [
  'calificado',
  'calificados',
  'qualified',
  'qualified_lead',
  'lead_calificado',
];

const META_CAPI_WHATSAPP_LEAD_EVENT_NAME = 'WhatsAppLead';
const META_CAPI_FORM_SUBMITTED_EVENT_NAME = 'FormSubmitted';
const META_CAPI_SAMPLE_OPENED_EVENT_NAME = 'SampleOpened';

function normalizeMetaKey(value = '') {
  return String(value || '')
    .normalize('NFD')
    .replace(/[̀-ͯ]/g, '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
}

function splitCsvEnv(value = '', fallback = []) {
  const items = String(value || '')
    .split(/[;,\n]+/)
    .map((item) => normalizeMetaKey(item))
    .filter(Boolean);

  const base = items.length > 0 ? items : fallback.map((item) => normalizeMetaKey(item)).filter(Boolean);
  return new Set(base);
}

function normalizeMetaOptionalEventName(value = '') {
  const raw = String(value || '').trim();
  if (!raw) return '';

  const normalized = raw.toLowerCase();
  if (['0', 'false', 'off', 'none', 'disabled'].includes(normalized)) return '';
  return raw;
}

function logMetaCapiOutcome(scope = '', details = {}) {
  const suffix = Object.entries(details)
    .filter(([, value]) => value !== undefined && value !== null && value !== '')
    .map(([key, value]) => `${key}=${String(value)}`)
    .join(' ');

  if (suffix) {
    console.log(`[meta-capi/${scope}] ${suffix}`);
    return;
  }

  console.log(`[meta-capi/${scope}]`);
}

function getMetaCapiConfig() {
  const datasetId = String(
    process.env.META_CAPI_DATASET_ID
      || process.env.META_DATASET_ID
      || process.env.META_PIXEL_ID
      || ''
  ).trim();
  const accessToken = String(
    process.env.META_CAPI_ACCESS_TOKEN
      || process.env.META_ACCESS_TOKEN
      || ''
  ).trim();
  const graphVersion = String(process.env.META_CAPI_GRAPH_VERSION || 'v21.0').trim() || 'v21.0';
  const actionSource = String(process.env.META_CAPI_ACTION_SOURCE || 'system_generated').trim() || 'system_generated';
  const customerEventName = String(process.env.META_CAPI_CUSTOMER_EVENT_NAME || 'CRMCustomer').trim() || 'CRMCustomer';
  const customerMirrorEventName = normalizeMetaOptionalEventName(
    process.env.META_CAPI_CUSTOMER_STANDARD_EVENT_NAME || 'CompleteRegistration'
  );
  const qualifiedEventName = String(process.env.META_CAPI_QUALIFIED_EVENT_NAME || 'CRMQualified').trim() || 'CRMQualified';
  const qualifiedMirrorEventName = normalizeMetaOptionalEventName(
    process.env.META_CAPI_QUALIFIED_STANDARD_EVENT_NAME || 'Lead'
  );
  const purchaseEventName = String(process.env.META_CAPI_PURCHASE_EVENT_NAME || 'Purchase').trim() || 'Purchase';
  const testEventCode = String(process.env.META_CAPI_TEST_EVENT_CODE || '').trim();
  const enabled = parseBooleanInput(
    process.env.META_CAPI_ENABLED,
    Boolean(datasetId && accessToken)
  );

  return {
    enabled,
    datasetId,
    accessToken,
    graphVersion,
    actionSource,
    customerEventName,
    customerMirrorEventName,
    qualifiedEventName,
    qualifiedMirrorEventName,
    purchaseEventName,
    testEventCode,
    customerMarkers: splitCsvEnv(
      process.env.META_CAPI_CUSTOMER_MARKERS,
      DEFAULT_META_CUSTOMER_MARKERS
    ),
    qualifiedMarkers: splitCsvEnv(
      process.env.META_CAPI_QUALIFIED_MARKERS,
      DEFAULT_META_QUALIFIED_MARKERS
    ),
  };
}

function hashSha256(value = '') {
  return createHash('sha256').update(String(value)).digest('hex');
}

function parseMetaParamBuilderDomains() {
  const raw = [
    process.env.META_CAPI_PARAM_BUILDER_DOMAINS,
    process.env.SAMPLE_FORM_BASE_URL,
    process.env.PUBLIC_SAMPLE_FORM_URL,
    process.env.NEXT_PUBLIC_SITE_URL,
    process.env.SITE_PUBLIC_BASE_URL,
    process.env.SAMPLE_SITE_BASE_URL,
  ].filter(Boolean).join(',');

  return Array.from(new Set(
    String(raw || '')
      .split(/[,\s;]+/)
      .map((item) => item.trim())
      .filter(Boolean)
      .map((item) => {
        try {
          return new URL(item).hostname;
        } catch {
          return item.replace(/^https?:\/\//i, '').split('/')[0].split(':')[0];
        }
      })
      .filter(Boolean)
  ));
}

const META_PARAM_BUILDER_DOMAINS = parseMetaParamBuilderDomains();

function createMetaParamBuilder() {
  return META_PARAM_BUILDER_DOMAINS.length > 0
    ? new MetaParamBuilder(META_PARAM_BUILDER_DOMAINS)
    : new MetaParamBuilder();
}

function buildRequestContext(req, { browser = false } = {}) {
  if (!req) return {};
  return {
    ip: req.ip,
    userAgent: req.get?.('user-agent') || '',
    ...(browser ? { req } : {}),
  };
}

function getMetaBuilderHashedPii(value = '', type = '') {
  const raw = String(value || '').trim();
  if (!raw || !type) return '';
  try {
    return createMetaParamBuilder().getNormalizedAndHashedPII(raw, type) || '';
  } catch (error) {
    console.warn('[meta-capi] Parameter Builder PII fallback:', error?.message || error);
    return '';
  }
}

function getMetaRequestParameters(requestContext = {}) {
  const req = requestContext?.req || requestContext?.request || null;
  if (!req) return {};

  try {
    const builder = createMetaParamBuilder();
    builder.processRequestFromContext(req);
    return {
      fbc: builder.getFbc() || '',
      fbp: builder.getFbp() || '',
      clientIpAddress: builder.getClientIpAddress() || '',
      eventSourceUrl: builder.getEventSourceUrl() || '',
      referrerUrl: builder.getReferrerUrl() || '',
    };
  } catch (error) {
    console.warn('[meta-capi] Parameter Builder request fallback:', error?.message || error);
    return {};
  }
}

function normalizeMetaEmail(value = '') {
  return String(value || '').trim().toLowerCase();
}

function normalizeMetaPhone(value = '') {
  if (!value) return '';
  const e164 = toE164(value);
  return normalizePhoneDigits(e164 || value);
}

function splitPersonName(fullName = '') {
  const parts = String(fullName || '').trim().replace(/\s+/g, ' ').split(' ').filter(Boolean);
  if (parts.length === 0) return { first: '', last: '' };
  return {
    first: parts[0] || '',
    last: parts.slice(1).join(' '),
  };
}

function buildMetaUserData({ leadId = '', phone = '', email = '', name = '' } = {}) {
  const userData = {};
  const normalizedPhone = normalizeMetaPhone(phone);
  const normalizedEmail = normalizeMetaEmail(email);
  const { first, last } = splitPersonName(name);

  if (normalizedPhone) {
    userData.ph = [
      getMetaBuilderHashedPii(normalizedPhone, META_PII_DATA_TYPE.PHONE)
        || hashSha256(normalizedPhone),
    ];
  }
  if (normalizedEmail) {
    userData.em = [
      getMetaBuilderHashedPii(normalizedEmail, META_PII_DATA_TYPE.EMAIL)
        || hashSha256(normalizedEmail),
    ];
  }
  if (first) {
    const normalizedFirst = first.trim().toLowerCase();
    userData.fn = getMetaBuilderHashedPii(normalizedFirst, META_PII_DATA_TYPE.FIRST_NAME)
      || hashSha256(normalizedFirst);
  }
  if (last) {
    const normalizedLast = last.trim().toLowerCase();
    userData.ln = getMetaBuilderHashedPii(normalizedLast, META_PII_DATA_TYPE.LAST_NAME)
      || hashSha256(normalizedLast);
  }

  const externalIdSeed = String(leadId || normalizedPhone || normalizedEmail).trim();
  if (externalIdSeed) {
    userData.external_id = getMetaBuilderHashedPii(externalIdSeed, META_PII_DATA_TYPE.EXTERNAL_ID)
      || hashSha256(externalIdSeed);
  }

  return userData;
}

function hasMetaUserData(userData = {}) {
  return Boolean(
    userData?.external_id
      || (Array.isArray(userData?.ph) && userData.ph.length > 0)
      || (Array.isArray(userData?.em) && userData.em.length > 0)
  );
}

function shouldTrackMetaCustomer({ status = '', stageName = '', stageKey = '' } = {}) {
  const config = getMetaCapiConfig();
  const candidates = [status, stageName, stageKey]
    .map((item) => normalizeMetaKey(item))
    .filter(Boolean);

  return candidates.some((candidate) => config.customerMarkers.has(candidate));
}

function shouldTrackMetaQualified({ status = '', stageName = '', stageKey = '' } = {}) {
  const config = getMetaCapiConfig();
  const candidates = [status, stageName, stageKey]
    .map((item) => normalizeMetaKey(item))
    .filter(Boolean);

  return candidates.some((candidate) => config.qualifiedMarkers.has(candidate));
}

function compactMetaCustomData(data = {}) {
  return Object.entries(data).reduce((acc, [key, value]) => {
    if (value === undefined || value === null || value === '') return acc;
    if (typeof value === 'number' && !Number.isFinite(value)) return acc;
    acc[key] = value;
    return acc;
  }, {});
}

function getLeadMetaAttribution(leadData = {}) {
  const last = leadData?.lastMetaAttribution;
  const first = leadData?.metaAttribution;
  if (last && typeof last === 'object') return last;
  if (first && typeof first === 'object') return first;
  return {};
}

function hasMetaObject(value) {
  return Boolean(value && typeof value === 'object' && Object.keys(value).length > 0);
}

function isLeadMetaAdsAttributed(leadData = {}) {
  if (!leadData || typeof leadData !== 'object') return false;
  const source = String(leadData.source || '').toLowerCase();
  const campaign = String(leadData.campaign || '').toLowerCase();
  const etiquetas = Array.isArray(leadData.etiquetas)
    ? leadData.etiquetas.map((item) => String(item || '').toLowerCase())
    : [];

  return Boolean(
    source === 'meta_ads'
      || campaign === 'whatsapp_click_to_chat'
      || etiquetas.includes('metaads')
      || leadData.lastInboundFromAd === true
      || hasMetaObject(leadData.metaAttribution)
      || hasMetaObject(leadData.lastMetaAttribution)
      || leadData.metaAdId
      || leadData.metaSourceId
      || leadData.metaAdSetId
      || leadData.metaCampaignId
      || leadData.metaCampaignName
      || leadData.metaCtwaClid
  );
}

function buildLeadMetaAttributionCustomData(leadData = {}) {
  const attr = getLeadMetaAttribution(leadData);
  return compactMetaCustomData({
    meta_source: attr.source,
    meta_indicator: attr.indicator,
    meta_path: attr.path,
    meta_source_id: leadData.metaSourceId || attr.sourceId,
    meta_ad_id: leadData.metaAdId || attr.adId || attr.sourceId,
    meta_adset_id: leadData.metaAdSetId || attr.adSetId || attr.adsetId,
    meta_campaign_id: leadData.metaCampaignId || attr.campaignId,
    meta_campaign_name: leadData.metaCampaignName || attr.campaignName,
    meta_ad_name: attr.adName,
    meta_source_url: attr.sourceUrl,
    meta_ctwa_clid: leadData.metaCtwaClid || attr.ctwaClid,
    meta_trigger: attr.trigger || leadData.lastMetaSequenceTrigger,
    meta_route_id: attr.routeId || leadData.lastMetaRouteId,
    meta_route_name: attr.routeName,
    meta_route_source: attr.routeSource || leadData.lastMetaRouteSource,
  });
}

async function postMetaConversionEvent({
  eventName = '',
  eventId = '',
  eventTime = Math.floor(Date.now() / 1000),
  userData = {},
  customData = {},
  requestContext = {},
  timeoutMs = 0,
} = {}) {
  const config = getMetaCapiConfig();
  if (!config.enabled || !config.datasetId || !config.accessToken) {
    return { ok: false, skipped: true, reason: 'not-configured' };
  }
  if (!eventName) {
    return { ok: false, skipped: true, reason: 'missing-event-name' };
  }
  if (!hasMetaUserData(userData)) {
    return { ok: false, skipped: true, reason: 'missing-user-data' };
  }

  const builderParams = getMetaRequestParameters(requestContext);
  const clientIpAddress = builderParams.clientIpAddress || requestContext.ip || '';
  const userAgent = requestContext.userAgent || requestContext.req?.get?.('user-agent') || requestContext.req?.headers?.['user-agent'] || '';

  const payload = {
    data: [
      {
        event_name: eventName,
        event_time: eventTime,
        event_id: eventId,
        action_source: config.actionSource,
        ...(builderParams.eventSourceUrl ? { event_source_url: builderParams.eventSourceUrl } : {}),
        ...(builderParams.referrerUrl ? { referrer_url: builderParams.referrerUrl } : {}),
        user_data: {
          ...userData,
          ...(builderParams.fbc ? { fbc: builderParams.fbc } : {}),
          ...(builderParams.fbp ? { fbp: builderParams.fbp } : {}),
          ...(clientIpAddress ? { client_ip_address: String(clientIpAddress) } : {}),
          ...(userAgent ? { client_user_agent: String(userAgent) } : {}),
        },
        custom_data: customData,
      },
    ],
  };

  if (config.testEventCode) {
    payload.test_event_code = config.testEventCode;
  }

  const url = new URL('https://graph.facebook.com/' + config.graphVersion + '/' + config.datasetId + '/events');
  url.searchParams.set('access_token', config.accessToken);

  const response = await fetch(url, {
    method: 'POST',
    ...(timeoutMs > 0 ? { signal: AbortSignal.timeout(timeoutMs) } : {}),
    headers: {
      'Content-Type': 'application/json',
    },
    body: JSON.stringify(payload),
  });

  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = String(
      body?.error?.message
        || body?.message
        || body?.error_user_msg
        || ''
    ).trim();
    throw new Error(detail || 'Meta Conversions API HTTP ' + response.status);
  }

  return {
    ok: true,
    skipped: false,
    body,
  };
}

async function trackLeadCustomerEvent({
  leadId = '',
  leadPhone = '',
  negocioId = '',
  status = '',
  stageName = '',
  stageKey = '',
  source = 'crm',
  requestContext = {},
} = {}) {
  const config = getMetaCapiConfig();
  if (!config.enabled) {
    logMetaCapiOutcome('customer', { status: 'skip', reason: 'not-configured', lead: leadId || leadPhone });
    return { ok: false, skipped: true, reason: 'not-configured' };
  }
  if (!shouldTrackMetaCustomer({ status, stageName, stageKey })) {
    logMetaCapiOutcome('customer', { status: 'skip', reason: 'no-match', lead: leadId || leadPhone, source });
    return { ok: false, skipped: true, reason: 'no-match' };
  }

  let leadRef = null;
  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone: leadPhone });
    leadRef = leadCtx?.leadRef || null;
    if (!leadRef || !leadCtx?.leadId) {
      logMetaCapiOutcome('customer', { status: 'skip', reason: 'lead-not-found', lead: leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!leadSnap.exists) {
      logMetaCapiOutcome('customer', { status: 'skip', reason: 'lead-not-found', lead: leadCtx?.leadId || leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadData = leadSnap.data() || {};
    const customerMeta =
      leadData?.metaConversions?.customer && typeof leadData.metaConversions.customer === 'object'
        ? leadData.metaConversions.customer
        : {};
    const primaryAlreadySent = Boolean(customerMeta?.sentAt);
    const mirrorConfigured = Boolean(config.customerMirrorEventName);
    const mirrorAlreadySent = mirrorConfigured ? Boolean(customerMeta?.mirrorSentAt) : true;

    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    const finalStatus = String(status || leadData.estado || '').trim();
    const finalStageKey = String(stageKey || leadData.etapa || '').trim();
    const finalStageName = String(stageName || leadData.etapaNombre || '').trim();
    const displayName = String(
      leadData.nombre
        || negocioCtx.negocioData?.companyInfo
        || ''
    ).trim();
    const email = String(negocioCtx.negocioData?.contactEmail || '').trim();
    const userData = buildMetaUserData({
      leadId: leadCtx.leadId,
      phone: leadCtx.phoneDigits || leadData.telefono || '',
      email,
      name: displayName,
    });

    if (!hasMetaUserData(userData)) {
      logMetaCapiOutcome('customer', {
        status: 'skip',
        reason: 'missing-user-data',
        lead: leadCtx.leadId,
        source,
      });
      return { ok: false, skipped: true, reason: 'missing-user-data' };
    }

    const eventTime = Math.floor(Date.now() / 1000);
    const eventSeed = normalizeMetaKey(leadCtx.leadId || leadCtx.phoneDigits || 'lead');
    const sendPrimary = !primaryAlreadySent;
    const sendMirror = mirrorConfigured && !mirrorAlreadySent;

    if (!sendPrimary && !sendMirror) {
      logMetaCapiOutcome('customer', {
        status: 'skip',
        reason: 'already-sent',
        lead: leadCtx.leadId,
        source,
      });
      return { ok: false, skipped: true, reason: 'already-sent' };
    }

    const baseCustomData = {
      source: String(source || 'crm').trim(),
      lead_id: String(leadCtx.leadId || ''),
      lead_status: finalStatus,
      stage_key: finalStageKey,
      stage_name: finalStageName,
      negocio_id: String(negocioCtx.negocioId || '').trim(),
      channel: 'whatsapp_crm',
    };

    let primaryResult = null;
    let mirrorResult = null;
    let eventId = String(customerMeta?.eventId || '').trim();
    let mirrorEventId = String(customerMeta?.mirrorEventId || '').trim();

    if (sendPrimary) {
      eventId = `crm_customer:${eventSeed}:${eventTime}`;
      primaryResult = await postMetaConversionEvent({
        eventName: config.customerEventName,
        eventId,
        eventTime,
        userData,
        customData: baseCustomData,
        requestContext,
      });
    }

    if (sendMirror) {
      mirrorEventId = `crm_customer_alias:${eventSeed}:${eventTime}`;
      mirrorResult = await postMetaConversionEvent({
        eventName: config.customerMirrorEventName,
        eventId: mirrorEventId,
        eventTime,
        userData,
        customData: baseCustomData,
        requestContext,
      });
    }

    await leadRef.set(
      {
        metaConversions: {
          customer: {
            lastAttemptAt: Timestamp.now(),
            lastError: '',
            status: finalStatus,
            stageKey: finalStageKey,
            stageName: finalStageName,
            source: String(source || 'crm').trim(),
            ...(sendPrimary
              ? {
                  sentAt: Timestamp.now(),
                  eventId,
                  eventName: config.customerEventName,
                  fbtraceId: String(primaryResult?.body?.fbtrace_id || '').trim(),
                }
              : {}),
            ...(sendMirror
              ? {
                  mirrorSentAt: Timestamp.now(),
                  mirrorEventId,
                  mirrorEventName: config.customerMirrorEventName,
                  mirrorFbtraceId: String(mirrorResult?.body?.fbtrace_id || '').trim(),
                }
              : {}),
          },
        },
      },
      { merge: true }
    );

    logMetaCapiOutcome('customer', {
      status: 'sent',
      lead: leadCtx.leadId,
      source,
      event: sendPrimary ? config.customerEventName : '',
      mirror: sendMirror ? config.customerMirrorEventName : '',
    });

    return {
      ok: true,
      skipped: false,
      eventId,
      mirrorEventId,
      primarySent: sendPrimary,
      mirrorSent: sendMirror,
    };
  } catch (error) {
    console.error('[meta-capi/customer] Error:', error?.message || error);
    if (leadRef) {
      await leadRef.set(
        {
          metaConversions: {
            customer: {
              lastAttemptAt: Timestamp.now(),
              lastError: String(error?.message || error),
              source: String(source || 'crm').trim(),
            },
          },
        },
        { merge: true }
      ).catch(() => {});
    }
    return { ok: false, skipped: false, error: String(error?.message || error) };
  }
}

async function trackLeadQualifiedEvent({
  leadId = '',
  leadPhone = '',
  negocioId = '',
  status = '',
  stageName = '',
  stageKey = '',
  source = 'crm',
  requestContext = {},
} = {}) {
  const config = getMetaCapiConfig();
  if (!config.enabled) {
    logMetaCapiOutcome('qualified', { status: 'skip', reason: 'not-configured', lead: leadId || leadPhone });
    return { ok: false, skipped: true, reason: 'not-configured' };
  }
  if (!shouldTrackMetaQualified({ status, stageName, stageKey })) {
    logMetaCapiOutcome('qualified', { status: 'skip', reason: 'no-match', lead: leadId || leadPhone, source });
    return { ok: false, skipped: true, reason: 'no-match' };
  }

  let leadRef = null;
  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone: leadPhone });
    leadRef = leadCtx?.leadRef || null;
    if (!leadRef || !leadCtx?.leadId) {
      logMetaCapiOutcome('qualified', { status: 'skip', reason: 'lead-not-found', lead: leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!leadSnap.exists) {
      logMetaCapiOutcome('qualified', { status: 'skip', reason: 'lead-not-found', lead: leadCtx?.leadId || leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadData = leadSnap.data() || {};
    const qualifiedMeta =
      leadData?.metaConversions?.qualified && typeof leadData.metaConversions.qualified === 'object'
        ? leadData.metaConversions.qualified
        : {};
    const primaryAlreadySent = Boolean(qualifiedMeta?.sentAt);
    const mirrorConfigured = Boolean(config.qualifiedMirrorEventName);
    const mirrorAlreadySent = mirrorConfigured ? Boolean(qualifiedMeta?.mirrorSentAt) : true;

    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    const finalStatus = String(status || leadData.estado || '').trim();
    const finalStageKey = String(stageKey || leadData.etapa || '').trim();
    const finalStageName = String(stageName || leadData.etapaNombre || '').trim();
    const displayName = String(
      leadData.nombre
        || negocioCtx.negocioData?.companyInfo
        || ''
    ).trim();
    const email = String(negocioCtx.negocioData?.contactEmail || '').trim();
    const userData = buildMetaUserData({
      leadId: leadCtx.leadId,
      phone: leadCtx.phoneDigits || leadData.telefono || '',
      email,
      name: displayName,
    });

    if (!hasMetaUserData(userData)) {
      logMetaCapiOutcome('qualified', {
        status: 'skip',
        reason: 'missing-user-data',
        lead: leadCtx.leadId,
        source,
      });
      return { ok: false, skipped: true, reason: 'missing-user-data' };
    }

    const eventTime = Math.floor(Date.now() / 1000);
    const eventSeed = normalizeMetaKey(leadCtx.leadId || leadCtx.phoneDigits || 'lead');
    const sendPrimary = !primaryAlreadySent;
    const sendMirror = mirrorConfigured && !mirrorAlreadySent;

    if (!sendPrimary && !sendMirror) {
      logMetaCapiOutcome('qualified', {
        status: 'skip',
        reason: 'already-sent',
        lead: leadCtx.leadId,
        source,
      });
      return { ok: false, skipped: true, reason: 'already-sent' };
    }

    const baseCustomData = {
      source: String(source || 'crm').trim(),
      lead_id: String(leadCtx.leadId || ''),
      lead_status: finalStatus,
      stage_key: finalStageKey,
      stage_name: finalStageName,
      negocio_id: String(negocioCtx.negocioId || '').trim(),
      qualification_stage: finalStageKey || finalStageName,
      channel: 'whatsapp_crm',
    };

    let primaryResult = null;
    let mirrorResult = null;
    let eventId = String(qualifiedMeta?.eventId || '').trim();
    let mirrorEventId = String(qualifiedMeta?.mirrorEventId || '').trim();

    if (sendPrimary) {
      eventId = `crm_qualified:${eventSeed}:${eventTime}`;
      primaryResult = await postMetaConversionEvent({
        eventName: config.qualifiedEventName,
        eventId,
        eventTime,
        userData,
        customData: baseCustomData,
        requestContext,
      });
    }

    if (sendMirror) {
      mirrorEventId = `crm_qualified_alias:${eventSeed}:${eventTime}`;
      mirrorResult = await postMetaConversionEvent({
        eventName: config.qualifiedMirrorEventName,
        eventId: mirrorEventId,
        eventTime,
        userData,
        customData: baseCustomData,
        requestContext,
      });
    }

    await leadRef.set(
      {
        metaConversions: {
          qualified: {
            lastAttemptAt: Timestamp.now(),
            lastError: '',
            status: finalStatus,
            stageKey: finalStageKey,
            stageName: finalStageName,
            source: String(source || 'crm').trim(),
            ...(sendPrimary
              ? {
                  sentAt: Timestamp.now(),
                  eventId,
                  eventName: config.qualifiedEventName,
                  fbtraceId: String(primaryResult?.body?.fbtrace_id || '').trim(),
                }
              : {}),
            ...(sendMirror
              ? {
                  mirrorSentAt: Timestamp.now(),
                  mirrorEventId,
                  mirrorEventName: config.qualifiedMirrorEventName,
                  mirrorFbtraceId: String(mirrorResult?.body?.fbtrace_id || '').trim(),
                }
              : {}),
          },
        },
      },
      { merge: true }
    );

    logMetaCapiOutcome('qualified', {
      status: 'sent',
      lead: leadCtx.leadId,
      source,
      event: sendPrimary ? config.qualifiedEventName : '',
      mirror: sendMirror ? config.qualifiedMirrorEventName : '',
    });

    return {
      ok: true,
      skipped: false,
      eventId,
      mirrorEventId,
      primarySent: sendPrimary,
      mirrorSent: sendMirror,
    };
  } catch (error) {
    console.error('[meta-capi/qualified] Error:', error?.message || error);
    if (leadRef) {
      await leadRef.set(
        {
          metaConversions: {
            qualified: {
              lastAttemptAt: Timestamp.now(),
              lastError: String(error?.message || error),
              source: String(source || 'crm').trim(),
            },
          },
        },
        { merge: true }
      ).catch(() => {});
    }
    return { ok: false, skipped: false, error: String(error?.message || error) };
  }
}

export async function trackLeadWhatsappLeadEvent({
  leadId = '',
  leadPhone = '',
  source = 'whatsapp_inbound',
  requestContext = {},
} = {}) {
  const config = getMetaCapiConfig();
  if (!config.enabled) {
    logMetaCapiOutcome('whatsapp-lead', { status: 'skip', reason: 'not-configured', lead: leadId || leadPhone });
    return { ok: false, skipped: true, reason: 'not-configured' };
  }

  let leadRef = null;
  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone: leadPhone });
    leadRef = leadCtx?.leadRef || null;
    if (!leadRef || !leadCtx?.leadId) {
      logMetaCapiOutcome('whatsapp-lead', { status: 'skip', reason: 'lead-not-found', lead: leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!leadSnap.exists) {
      logMetaCapiOutcome('whatsapp-lead', { status: 'skip', reason: 'lead-not-found', lead: leadCtx?.leadId || leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadData = leadSnap.data() || {};
    const whatsappLeadMeta =
      leadData?.metaConversions?.whatsappLead && typeof leadData.metaConversions.whatsappLead === 'object'
        ? leadData.metaConversions.whatsappLead
        : {};
    if (whatsappLeadMeta?.sentAt) {
      logMetaCapiOutcome('whatsapp-lead', { status: 'skip', reason: 'already-sent', lead: leadCtx.leadId, source });
      return { ok: false, skipped: true, reason: 'already-sent' };
    }
    if (!isLeadMetaAdsAttributed(leadData)) {
      logMetaCapiOutcome('whatsapp-lead', { status: 'skip', reason: 'not-meta-ads', lead: leadCtx.leadId, source });
      return { ok: false, skipped: true, reason: 'not-meta-ads' };
    }

    const userData = buildMetaUserData({
      leadId: leadCtx.leadId,
      phone: leadCtx.phoneDigits || leadData.telefono || '',
      name: leadData.nombre || '',
    });
    if (!hasMetaUserData(userData)) {
      logMetaCapiOutcome('whatsapp-lead', {
        status: 'skip',
        reason: 'missing-user-data',
        lead: leadCtx.leadId,
        source,
      });
      return { ok: false, skipped: true, reason: 'missing-user-data' };
    }

    const eventTime = Math.floor(Date.now() / 1000);
    const eventSeed = normalizeMetaKey(leadCtx.leadId || leadCtx.phoneDigits || 'lead');
    const eventId = `whatsapp_lead:${eventSeed}:${eventTime}`;
    const eventName = META_CAPI_WHATSAPP_LEAD_EVENT_NAME;
    const result = await postMetaConversionEvent({
      eventName,
      eventId,
      eventTime,
      userData,
      customData: compactMetaCustomData({
        source: String(source || 'whatsapp_inbound').trim(),
        lead_id: String(leadCtx.leadId || ''),
        lead_source: String(leadData.source || '').trim(),
        campaign: String(leadData.campaign || '').trim(),
        channel: 'whatsapp_crm',
        ...buildLeadMetaAttributionCustomData(leadData),
      }),
      requestContext,
    });

    await leadRef.set(
      {
        metaConversions: {
          whatsappLead: {
            sentAt: Timestamp.now(),
            lastAttemptAt: Timestamp.now(),
            lastError: '',
            eventId,
            eventName,
            source: String(source || 'whatsapp_inbound').trim(),
            fbtraceId: String(result?.body?.fbtrace_id || '').trim(),
          },
        },
      },
      { merge: true }
    );

    logMetaCapiOutcome('whatsapp-lead', {
      status: 'sent',
      lead: leadCtx.leadId,
      source,
      event: eventName,
    });

    return { ok: true, skipped: false, eventId };
  } catch (error) {
    console.error('[meta-capi/whatsapp-lead] Error:', error?.message || error);
    if (leadRef) {
      await leadRef.set(
        {
          metaConversions: {
            whatsappLead: {
              lastAttemptAt: Timestamp.now(),
              lastError: String(error?.message || error),
              source: String(source || 'whatsapp_inbound').trim(),
            },
          },
        },
        { merge: true }
      ).catch(() => {});
    }
    return { ok: false, skipped: false, error: String(error?.message || error) };
  }
}

setWhatsappLeadConversionTracker(trackLeadWhatsappLeadEvent);

async function trackLeadFormSubmittedEvent({
  leadId = '',
  leadPhone = '',
  negocioId = '',
  summary = {},
  source = 'sample_submit',
  requestContext = {},
} = {}) {
  const config = getMetaCapiConfig();
  if (!config.enabled) {
    logMetaCapiOutcome('form-submitted', { status: 'skip', reason: 'not-configured', lead: leadId || leadPhone });
    return { ok: false, skipped: true, reason: 'not-configured' };
  }

  let leadRef = null;
  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone: leadPhone });
    leadRef = leadCtx?.leadRef || null;
    if (!leadRef || !leadCtx?.leadId) {
      logMetaCapiOutcome('form-submitted', { status: 'skip', reason: 'lead-not-found', lead: leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!leadSnap.exists) {
      logMetaCapiOutcome('form-submitted', { status: 'skip', reason: 'lead-not-found', lead: leadCtx?.leadId || leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadData = leadSnap.data() || {};
    const formSubmittedMeta =
      leadData?.metaConversions?.formSubmitted && typeof leadData.metaConversions.formSubmitted === 'object'
        ? leadData.metaConversions.formSubmitted
        : {};
    if (formSubmittedMeta?.sentAt) {
      logMetaCapiOutcome('form-submitted', { status: 'skip', reason: 'already-sent', lead: leadCtx.leadId, source });
      return { ok: false, skipped: true, reason: 'already-sent' };
    }

    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });
    const safeSummary = summary && typeof summary === 'object' ? summary : {};
    const displayName = String(
      leadData.nombre
        || negocioCtx.negocioData?.companyInfo
        || safeSummary.companyName
        || ''
    ).trim();
    const email = String(
      negocioCtx.negocioData?.contactEmail
        || safeSummary.contactEmail
        || ''
    ).trim();
    const userData = buildMetaUserData({
      leadId: leadCtx.leadId,
      phone: leadCtx.phoneDigits || leadData.telefono || leadPhone,
      email,
      name: displayName,
    });
    if (!hasMetaUserData(userData)) {
      logMetaCapiOutcome('form-submitted', {
        status: 'skip',
        reason: 'missing-user-data',
        lead: leadCtx.leadId,
        source,
      });
      return { ok: false, skipped: true, reason: 'missing-user-data' };
    }

    const eventTime = Math.floor(Date.now() / 1000);
    const eventSeed = normalizeMetaKey(leadCtx.leadId || leadCtx.phoneDigits || 'lead');
    const eventId = `form_submitted:${eventSeed}:${eventTime}`;
    const eventName = META_CAPI_FORM_SUBMITTED_EVENT_NAME;
    const result = await postMetaConversionEvent({
      eventName,
      eventId,
      eventTime,
      userData,
      customData: compactMetaCustomData({
        source: String(source || 'sample_submit').trim(),
        lead_id: String(leadCtx.leadId || ''),
        negocio_id: String(negocioCtx.negocioId || negocioId || '').trim(),
        slug: String(negocioCtx.negocioData?.slug || safeSummary.slug || '').trim(),
        form: 'sample_submit',
        sample_flow_mode: String(leadData?.sampleFlow?.mode || '').trim(),
        channel: 'whatsapp_crm',
        ...buildLeadMetaAttributionCustomData(leadData),
      }),
      requestContext,
    });

    await leadRef.set(
      {
        metaConversions: {
          formSubmitted: {
            sentAt: Timestamp.now(),
            lastAttemptAt: Timestamp.now(),
            lastError: '',
            eventId,
            eventName,
            source: String(source || 'sample_submit').trim(),
            fbtraceId: String(result?.body?.fbtrace_id || '').trim(),
          },
        },
      },
      { merge: true }
    );

    logMetaCapiOutcome('form-submitted', {
      status: 'sent',
      lead: leadCtx.leadId,
      source,
      event: eventName,
    });

    return { ok: true, skipped: false, eventId };
  } catch (error) {
    console.error('[meta-capi/form-submitted] Error:', error?.message || error);
    if (leadRef) {
      await leadRef.set(
        {
          metaConversions: {
            formSubmitted: {
              lastAttemptAt: Timestamp.now(),
              lastError: String(error?.message || error),
              source: String(source || 'sample_submit').trim(),
            },
          },
        },
        { merge: true }
      ).catch(() => {});
    }
    return { ok: false, skipped: false, error: String(error?.message || error) };
  }
}

async function trackLeadSampleOpenedEvent({
  leadId = '',
  leadPhone = '',
  negocioId = '',
  slug = '',
  tokenVerified = false,
  source = 'sample_open',
  requestContext = {},
} = {}) {
  if (!tokenVerified) {
    logMetaCapiOutcome('sample-opened', { status: 'skip', reason: 'token-not-verified', lead: leadId || leadPhone });
    return { ok: false, skipped: true, reason: 'token-not-verified' };
  }

  const config = getMetaCapiConfig();
  if (!config.enabled) {
    logMetaCapiOutcome('sample-opened', { status: 'skip', reason: 'not-configured', lead: leadId || leadPhone });
    return { ok: false, skipped: true, reason: 'not-configured' };
  }

  let leadRef = null;
  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone: leadPhone });
    leadRef = leadCtx?.leadRef || null;
    if (!leadRef || !leadCtx?.leadId) {
      logMetaCapiOutcome('sample-opened', { status: 'skip', reason: 'lead-not-found', lead: leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!leadSnap.exists) {
      logMetaCapiOutcome('sample-opened', { status: 'skip', reason: 'lead-not-found', lead: leadCtx?.leadId || leadId || leadPhone, source });
      return { ok: false, skipped: true, reason: 'lead-not-found' };
    }

    const leadData = leadSnap.data() || {};
    const sampleOpenedMeta =
      leadData?.metaConversions?.sampleOpened && typeof leadData.metaConversions.sampleOpened === 'object'
        ? leadData.metaConversions.sampleOpened
        : {};
    if (sampleOpenedMeta?.sentAt) {
      logMetaCapiOutcome('sample-opened', { status: 'skip', reason: 'already-sent', lead: leadCtx.leadId, source });
      return { ok: false, skipped: true, reason: 'already-sent' };
    }

    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });
    const displayName = String(
      leadData.nombre
        || negocioCtx.negocioData?.companyInfo
        || ''
    ).trim();
    const email = String(negocioCtx.negocioData?.contactEmail || '').trim();
    const userData = buildMetaUserData({
      leadId: leadCtx.leadId,
      phone: leadCtx.phoneDigits || leadData.telefono || leadPhone,
      email,
      name: displayName,
    });
    if (!hasMetaUserData(userData)) {
      logMetaCapiOutcome('sample-opened', {
        status: 'skip',
        reason: 'missing-user-data',
        lead: leadCtx.leadId,
        source,
      });
      return { ok: false, skipped: true, reason: 'missing-user-data' };
    }

    const eventTime = Math.floor(Date.now() / 1000);
    const eventSeed = normalizeMetaKey(leadCtx.leadId || leadCtx.phoneDigits || 'lead');
    const eventId = `sample_opened:${eventSeed}:${eventTime}`;
    const eventName = META_CAPI_SAMPLE_OPENED_EVENT_NAME;
    const result = await postMetaConversionEvent({
      eventName,
      eventId,
      eventTime,
      userData,
      customData: compactMetaCustomData({
        source: String(source || 'sample_open').trim(),
        lead_id: String(leadCtx.leadId || ''),
        negocio_id: String(negocioCtx.negocioId || negocioId || '').trim(),
        slug: String(slug || negocioCtx.negocioData?.slug || '').trim(),
        token_verified: true,
        channel: 'whatsapp_crm',
        ...buildLeadMetaAttributionCustomData(leadData),
      }),
      requestContext,
    });

    await leadRef.set(
      {
        metaConversions: {
          sampleOpened: {
            sentAt: Timestamp.now(),
            lastAttemptAt: Timestamp.now(),
            lastError: '',
            eventId,
            eventName,
            source: String(source || 'sample_open').trim(),
            fbtraceId: String(result?.body?.fbtrace_id || '').trim(),
          },
        },
      },
      { merge: true }
    );

    logMetaCapiOutcome('sample-opened', {
      status: 'sent',
      lead: leadCtx.leadId,
      source,
      event: eventName,
    });

    return { ok: true, skipped: false, eventId };
  } catch (error) {
    console.error('[meta-capi/sample-opened] Error:', error?.message || error);
    if (leadRef) {
      await leadRef.set(
        {
          metaConversions: {
            sampleOpened: {
              lastAttemptAt: Timestamp.now(),
              lastError: String(error?.message || error),
              source: String(source || 'sample_open').trim(),
            },
          },
        },
        { merge: true }
      ).catch(() => {});
    }
    return { ok: false, skipped: false, error: String(error?.message || error) };
  }
}

async function trackServicePurchaseEvent({
  service = null,
  source = 'finance',
  requestContext = {},
} = {}) {
  const config = getMetaCapiConfig();
  if (!config.enabled) {
    logMetaCapiOutcome('purchase', { status: 'skip', reason: 'not-configured', service: service?.id || '' });
    return { ok: false, skipped: true, reason: 'not-configured' };
  }

  const serviceId = String(service?.id || '').trim();
  if (!serviceId) {
    logMetaCapiOutcome('purchase', { status: 'skip', reason: 'missing-service-id' });
    return { ok: false, skipped: true, reason: 'missing-service-id' };
  }

  const serviceRef = db.collection(FINANCE_SERVICES_COLLECTION).doc(serviceId);
  try {
    const serviceSnap = await serviceRef.get();
    if (!serviceSnap.exists) {
      logMetaCapiOutcome('purchase', { status: 'skip', reason: 'service-not-found', service: serviceId, source });
      return { ok: false, skipped: true, reason: 'service-not-found' };
    }

    const rawService = serviceSnap.data() || {};
    if (rawService?.metaConversions?.purchase?.sentAt) {
      logMetaCapiOutcome('purchase', { status: 'skip', reason: 'already-sent', service: serviceId, source });
      return { ok: false, skipped: true, reason: 'already-sent' };
    }

    const currentService = serializeFinanceService(serviceSnap.id, rawService);
    if (!currentService || currentService.status !== 'pagado') {
      logMetaCapiOutcome('purchase', {
        status: 'skip',
        reason: 'service-not-paid',
        service: serviceId,
        source,
        currentStatus: currentService?.status || '',
      });
      return { ok: false, skipped: true, reason: 'service-not-paid' };
    }

    const leadCtx = await resolveLeadByIdentity({
      leadId: currentService.leadId,
      phone: currentService.leadPhone,
    });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId: currentService.negocioId,
      leadId: leadCtx?.leadId || currentService.leadId,
      phoneDigits: leadCtx?.phoneDigits || currentService.leadPhone,
    });

    const displayName = String(
      currentService.clientName
        || leadCtx?.leadData?.nombre
        || negocioCtx.negocioData?.companyInfo
        || ''
    ).trim();
    const email = String(negocioCtx.negocioData?.contactEmail || '').trim();
    const userData = buildMetaUserData({
      leadId: leadCtx?.leadId || currentService.leadId,
      phone: leadCtx?.phoneDigits || currentService.leadPhone,
      email,
      name: displayName,
    });

    if (!hasMetaUserData(userData)) {
      logMetaCapiOutcome('purchase', {
        status: 'skip',
        reason: 'missing-user-data',
        service: serviceId,
        source,
      });
      return { ok: false, skipped: true, reason: 'missing-user-data' };
    }

    const eventDate = currentService.lastPaymentAt || currentService.updatedAt || new Date().toISOString();
    const eventTime = Math.floor(new Date(eventDate).getTime() / 1000) || Math.floor(Date.now() / 1000);
    const eventId = 'purchase:' + serviceId + ':' + eventTime;
    const result = await postMetaConversionEvent({
      eventName: config.purchaseEventName,
      eventId,
      eventTime,
      userData,
      customData: {
        source: String(source || 'finance').trim(),
        value: Number(currentService.totalAmount || 0),
        currency: String(currentService.currency || 'MXN').trim() || 'MXN',
        order_id: serviceId,
        content_name: String(currentService.serviceName || 'Servicio CRM').trim(),
        lead_id: String(leadCtx?.leadId || currentService.leadId || '').trim(),
        negocio_id: String(negocioCtx.negocioId || currentService.negocioId || '').trim(),
        channel: 'whatsapp_crm',
      },
      requestContext,
    });

    await serviceRef.set(
      {
        metaConversions: {
          purchase: {
            sentAt: Timestamp.now(),
            lastAttemptAt: Timestamp.now(),
            lastError: '',
            eventId,
            eventName: config.purchaseEventName,
            source: String(source || 'finance').trim(),
            value: Number(currentService.totalAmount || 0),
            currency: String(currentService.currency || 'MXN').trim() || 'MXN',
            fbtraceId: String(result?.body?.fbtrace_id || '').trim(),
          },
        },
      },
      { merge: true }
    );

    logMetaCapiOutcome('purchase', {
      status: 'sent',
      service: serviceId,
      source,
      event: config.purchaseEventName,
      value: Number(currentService.totalAmount || 0),
      currency: String(currentService.currency || 'MXN').trim() || 'MXN',
    });

    return { ok: true, skipped: false, eventId };
  } catch (error) {
    console.error('[meta-capi/purchase] Error:', error?.message || error);
    await serviceRef.set(
      {
        metaConversions: {
          purchase: {
            lastAttemptAt: Timestamp.now(),
            lastError: String(error?.message || error),
            source: String(source || 'finance').trim(),
          },
        },
      },
      { merge: true }
    ).catch(() => {});

    return { ok: false, skipped: false, error: String(error?.message || error) };
  }
}

function getVercelHeaders() {
  const token = String(process.env.VERCEL_TOKEN || '').trim();
  if (!token) throw new Error('Falta VERCEL_TOKEN');
  return {
    Authorization: `Bearer ${token}`,
    'Content-Type': 'application/json',
  };
}

async function syncCustomDomain({
  slug = '',
  domain = '',
  previousDomain = '',
} = {}) {
  const projectId = String(process.env.VERCEL_PROJECT_ID || '').trim();
  const edgeConfigId = String(process.env.VERCEL_EDGE_CONFIG || '').trim();
  if (!projectId) throw new Error('Falta VERCEL_PROJECT_ID');
  if (!edgeConfigId) throw new Error('Falta VERCEL_EDGE_CONFIG');

  const headers = getVercelHeaders();
  const nextDomain = normalizeDomainInput(domain);
  const prevDomain = normalizeDomainInput(previousDomain);
  const safeSlug = String(slug || '').trim();

  const edgeItems = [];
  if (prevDomain && prevDomain !== nextDomain) {
    edgeItems.push({ operation: 'delete', key: prevDomain });
  }
  if (nextDomain) {
    edgeItems.push({ operation: 'upsert', key: nextDomain, value: safeSlug });
  }

  if (edgeItems.length > 0) {
    await axios.patch(
      `https://api.vercel.com/v1/edge-config/${edgeConfigId}/items`,
      { items: edgeItems },
      { headers }
    );
  }

  if (prevDomain && prevDomain !== nextDomain) {
    try {
      await axios.delete(
        `https://api.vercel.com/v10/projects/${projectId}/domains/${encodeURIComponent(prevDomain)}`,
        { headers }
      );
    } catch {
      // Best-effort: un dominio previo puede no existir en Vercel.
    }
  }

  if (nextDomain) {
    try {
      await axios.post(
        `https://api.vercel.com/v10/projects/${projectId}/domains`,
        { name: nextDomain },
        { headers }
      );
    } catch (error) {
      const detail = String(error?.response?.data?.error?.message || error?.message || '');
      if (!/already|exists|conflict|in use/i.test(detail)) {
        throw error;
      }
    }
  }

  return { domain: nextDomain, previousDomain: prevDomain };
}

// ================== Personalización por giro ==================
const GIRO_ALIAS = {
  restaurantes: ['restaurante', 'cafetería', 'bar'],
  tiendaretail: ['tienda física', 'retail'],
  ecommerce: ['ecommerce', 'tienda online'],
  saludbienestar: ['salud y bienestar', 'wellness'],
  belleza: ['belleza', 'estética', 'cuidado personal'],
  serviciosprofesionales: ['servicios profesionales', 'consultoría'],
  educacioncapacitacion: ['educación', 'capacitaciones', 'cursos'],
  artecultura: ['arte', 'cultura', 'entretenimiento'],
  hosteleria: ['hotelería', 'turismo', 'hospedaje'],
  salonpeluqueria: ['salón de belleza', 'barbería'],
  fitnessdeporte: ['fitness', 'gimnasio', 'yoga', 'deportes'],
  hogarjardin: ['hogar', 'jardinería'],
  mascotas: ['mascotas', 'veterinaria'],
  construccion: ['construcción', 'remodelación'],
  medicina: ['medicina', 'clínica'],
  finanzas: ['finanzas', 'banca'],
  marketing: ['marketing', 'diseño', 'publicidad'],
  tecnologia: ['tecnología', 'software', 'SaaS'],
  transporte: ['transporte', 'logística'],
  automotriz: ['automotriz', 'taller'],
  legal: ['servicios legales', 'despacho'],
  agricultura: ['agricultura', 'ganadería'],
  inmobiliario: ['bienes raíces', 'inmobiliario'],
  eventos: ['eventos', 'banquetes'],
  comunicaciones: ['comunicaciones', 'medios'],
  industria: ['industria', 'manufactura'],
  otros: ['negocio'],
};

function humanizeGiro(code = '') {
  const c = String(code || '').toLowerCase();
  if (GIRO_ALIAS[c]) return GIRO_ALIAS[c][0];
  return (
    c
      .replace(/([a-z])([A-Z])/g, '$1 $2')
      .replace(/[_-]+/g, ' ')
      .trim() || 'negocio'
  );
}

function pickOpportunityTriplet(giroHumano = '') {
  const base = giroHumano.toLowerCase();
  const common = [
    'Que el botón principal invite a escribir por WhatsApp',
    'Contar historias de clientes reales con resultados',
    'Pocos pasos para contactar, nada complicado',
  ];
  if (/(restaurante|cafeter|bar)/.test(base)) {
    return [
      'Muestra menú sencillo con fotos y precios claros',
      'Facilita reservar o pedir por WhatsApp en un paso',
      'En Google, mantén horarios y ubicación bien visibles',
    ];
  }
  if (/(tienda|retail|ecommerce)/.test(base)) {
    return [
      'Ordena productos por categorías fáciles de entender',
      'Permite comprar o preguntar por WhatsApp rápidamente',
      'Aclara cambios, envíos y formas de pago desde el inicio',
    ];
  }
  if (/(servicio|consultor|profesional|legal|médic|clínic)/.test(base)) {
    return [
      'Agendar cita o consulta en un paso por WhatsApp',
      'Muestra casos de éxito con fotos o datos simples',
      'Explica cada servicio con beneficios y precio de referencia',
    ];
  }
  if (/(belleza|salón|barber|estética)/.test(base)) {
    return [
      'Galería antes y después para generar confianza',
      'Reservación rápida por WhatsApp sin registro',
      'Ubicación y horarios visibles en la página principal',
    ];
  }
  return common;
}

function normalizeFold(text = '') {
  return String(text || '')
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase();
}

function uniqueClean(items = []) {
  const out = [];
  const seen = new Set();
  for (const item of items) {
    const clean = String(item || '')
      .replace(/\s+/g, ' ')
      .trim();
    if (!clean) continue;
    const key = clean.toLowerCase();
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(clean);
  }
  return out;
}

function normalizeKeyItems(keyItems = []) {
  if (!Array.isArray(keyItems)) return [];
  return keyItems
    .map((item) => {
      if (item && typeof item === 'object') {
        return String(
          item.label ||
            item.name ||
            item.title ||
            item.text ||
            item.value ||
            ''
        ).trim();
      }
      return String(item || '').trim();
    })
    .filter(Boolean);
}

function formatTriplet(items = []) {
  const top = uniqueClean(items).slice(0, 3);
  return top
    .map((line, i) => `${i + 1}) ${line}`)
    .join('\n');
}

function parseRecommendations(raw = '') {
  const txt = String(raw || '').replace(/\r/g, '\n').trim();
  if (!txt) return [];

  let lines = txt
    .split('\n')
    .map((l) => l.trim())
    .filter(Boolean);

  if (lines.length < 3) {
    lines = txt
      .split(/(?:\n|;\s+|\.\s+)/g)
      .map((l) => l.trim())
      .filter(Boolean);
  }

  return uniqueClean(
    lines.map((line) =>
      line
        .replace(/^\s*\d+\s*[.)-]?\s*/, '')
        .replace(/^\s*[-*•]+\s*/, '')
        .trim()
    )
  ).slice(0, 3);
}

async function buildAfterFormRecommendations({
  summary = {},
  giroHumano = 'negocio',
  fallbackTriplet = [],
}) {
  const probe = normalizeFold(
    [
      summary?.companyName,
      summary?.name,
      summary?.description,
      summary?.businessStory,
      summary?.templateId,
      giroHumano,
    ]
      .filter(Boolean)
      .join(' ')
  );
  let sectorClassified = giroHumano || 'negocio';
  if (/(restaurante|comida|cafeteria|pizza|taquer|bar)/.test(probe)) {
    sectorClassified = 'restaurante';
  } else if (/(spa|belleza|barber|estetica|unas)/.test(probe)) {
    sectorClassified = 'spa y belleza';
  } else if (/(clinica|salud|dent|medic|terapia|psicolog)/.test(probe)) {
    sectorClassified = 'clinica/salud';
  } else if (/(inmobili|bienes raices|departament|casa|renta|venta)/.test(probe)) {
    sectorClassified = 'inmobiliaria';
  } else if (/(tienda|ecommerce|producto|catalogo|ropa|boutique)/.test(probe)) {
    sectorClassified = 'tienda online';
  } else if (/(curso|academ|escuela|clase|capacitacion|taller)/.test(probe)) {
    sectorClassified = 'escuela/cursos';
  } else if (/(abogad|conta|consultor|agencia|marketing|diseno)/.test(probe)) {
    sectorClassified = 'servicios profesionales';
  } else if (/(booking|reserva|agenda|cita)/.test(probe)) {
    sectorClassified = 'servicios con reservas';
  }

  const templateId = String(
    summary?.templateId || ''
  ).toLowerCase();
  const normalizedKeyItems = normalizeKeyItems(summary?.keyItems);
  const keyItems = normalizedKeyItems.slice(0, 4);
  const sectorNorm = normalizeFold(sectorClassified);

  const personalized = [];

  if (keyItems[0]) {
    personalized.push(
      `Destaca "${keyItems[0]}" en portada con beneficio claro y CTA a WhatsApp`
    );
  }
  if (keyItems[1]) {
    personalized.push(
      `Crea bloque específico para "${keyItems[1]}" con precio base y tiempos`
    );
  }

  if (/(restaurante|cafeteria|bar)/.test(sectorNorm)) {
    personalized.push(
      'Menu y precios visibles desde el primer scroll con fotos reales'
    );
    personalized.push(
      'Boton fijo para pedir o reservar por WhatsApp en todo momento'
    );
    personalized.push(
      'Horarios, ubicacion y mapa accesibles sin navegar varias secciones'
    );
  } else if (
    /(clinica|salud|dent|medic|terapia)/.test(
      sectorNorm
    )
  ) {
    personalized.push(
      'Explica cada servicio con sintomas que resuelve y rango de precio'
    );
    personalized.push(
      'Agenda por WhatsApp en 1 paso con horarios disponibles'
    );
    personalized.push(
      'Refuerza confianza con credenciales, reseñas y protocolos visibles'
    );
  } else if (
    /(spa|belleza|barber|estetica)/.test(sectorNorm)
  ) {
    personalized.push(
      'Galeria antes/despues con resultados reales y servicios destacados'
    );
    personalized.push(
      'Reservacion rapida por WhatsApp con promos de primera visita'
    );
    personalized.push(
      'Muestra paquetes, duracion y cuidados posteriores por servicio'
    );
  } else if (
    /(tienda online|ecommerce|tienda de ropa|retail)/.test(
      sectorNorm
    )
  ) {
    personalized.push(
      'Categorias simples para encontrar productos en menos clics'
    );
    personalized.push(
      'Incluye envios, cambios y metodos de pago antes de comprar'
    );
    personalized.push(
      'Productos estrella con prueba social y CTA de compra/WhatsApp'
    );
  } else if (
    /(inmobiliaria|bienes raices|propiedad)/.test(
      sectorNorm
    )
  ) {
    personalized.push(
      'Fichas por propiedad con precio, zona, metraje y fotos reales'
    );
    personalized.push(
      'Boton para agendar visita por WhatsApp desde cada inmueble'
    );
    personalized.push(
      'Filtros por presupuesto, ubicacion y tipo para reducir friccion'
    );
  } else if (
    /(servicios profesionales|consultor|abogad|conta|marketing)/.test(
      sectorNorm
    )
  ) {
    personalized.push(
      'Presenta servicios por resultado esperado, no solo por nombre'
    );
    personalized.push(
      'Incluye casos de exito cortos con metrica de impacto'
    );
    personalized.push(
      'CTA para diagnostico inicial por WhatsApp con respuesta rapida'
    );
  } else {
    personalized.push(
      'Propuesta de valor clara en portada y llamada a la accion inmediata'
    );
    personalized.push(
      'Bloques cortos por servicio/producto con beneficio y prueba social'
    );
    personalized.push(
      'Contacto por WhatsApp visible en toda la navegacion'
    );
  }

  if (templateId === 'ecommerce') {
    personalized.push(
      'Checkout simple: pocos pasos, costos claros y pago confiable'
    );
  }
  if (templateId === 'booking') {
    personalized.push(
      'Agenda de disponibilidad con confirmacion por WhatsApp automatizada'
    );
  }

  const fallback = uniqueClean([
    ...personalized,
    ...(Array.isArray(fallbackTriplet)
      ? fallbackTriplet
      : []),
    ...pickOpportunityTriplet(sectorClassified),
  ]).slice(0, 3);
  const fallbackText = formatTriplet(fallback);

  if (!process.env.OPENAI_API_KEY) {
    return {
      text: fallbackText,
      source: 'fallback_no_api_key',
      sector: sectorClassified,
    };
  }

  const companyName = String(
    summary?.companyName ||
      summary?.name ||
      'Negocio sin nombre'
  ).trim();
  const description = String(
    summary?.description ||
      summary?.businessStory ||
      ''
  ).trim();
  const keyItemsText = normalizedKeyItems
    .slice(0, 6)
    .join(', ');
  try {
    const raw = await chatCompletionCompat({
      model:
        process.env.WEB_AFTER_FORM_GPT_MODEL ||
        process.env.OPENAI_MODEL ||
        'gpt-4o-mini',
      messages: [
        {
          role: 'system',
          content:
            'Eres consultor CRO/UX para sitios de negocio local. Devuelve 3 recomendaciones accionables, concretas y utiles para vender mas. Escribe en espanol neutro, en formato numerado 1) 2) 3), sin saludos ni cierre.',
        },
        {
          role: 'user',
          content: `Genera recomendaciones para una muestra web.
Negocio: ${companyName}
Tipo de negocio: ${sectorClassified}
Template: ${templateId || 'no definido'}
Descripcion: ${description || 'sin descripcion'}
Puntos clave: ${keyItemsText || 'sin puntos clave'}

Contexto: Las recomendaciones se enviaran por WhatsApp a un cliente real.
Necesito recomendaciones faciles de implementar en una landing/muestra.

Devuelve solo los 3 puntos numerados.`,
        },
      ],
      max_tokens: 280,
      temperature: 0.35,
    });

    const parsed = parseRecommendations(raw);
    if (!parsed.length) {
      return {
        text: fallbackText,
        source: 'fallback_empty_gpt',
        sector: sectorClassified,
      };
    }

    const merged = uniqueClean([...parsed, ...fallback]).slice(
      0,
      3
    );
    return {
      text: formatTriplet(merged),
      source: 'gpt',
      sector: sectorClassified,
    };
  } catch (err) {
    console.error(
      '[after-form] recomendaciones GPT fallback:',
      err?.message || err
    );
    return {
      text: fallbackText,
      source: 'fallback_error_gpt',
      sector: sectorClassified,
    };
  }
}

// ================ App base ================
const app = express();
const port = process.env.PORT || 3001;
const upload = multer({ dest: path.resolve('./uploads') });

// 1) CORS primero
app.use(cors());

/**
 * 2) Webhook de Stripe - debe ir ANTES del bodyParser.json
 *    para tener acceso al cuerpo RAW y validar la firma.
 */
app.post(
  '/api/subscription/webhook',
  express.raw({ type: 'application/json' }),
  subscriptionRoutes.stripeWebhook
);

app.post(
  '/api/public/hotel/webhook',
  express.raw({ type: 'application/json' }),
  hotelStripeWebhook
);

// Redirecciones para limpiar session_id y evitar ModSecurity
app.get('/api/subscription/redirect-success', subscriptionRedirectSuccess);
app.get('/api/subscription/redirect-cancel', subscriptionRedirectCancel);

/**
 * 3) Body parsers para el resto de rutas
 */
// Supabase Auth hook: signature verification requires raw bytes before JSON middleware.
app.post('/api/integrations/masmenu/auth-otp',
  bodyParser.raw({ type: 'application/json', limit: '20kb' }),
  createMasmenuAuthOtpHandler({ db, getSocket: getWhatsAppSock }),
);

app.use(bodyParser.json({ limit: '50mb' }));
app.use(
  bodyParser.urlencoded({ extended: true, limit: '50mb' })
);

// ============== 🆕 RUTAS DEL SISTEMA DE PIN ==============
app.post('/api/activar-plan', activarPlan);
app.post('/api/reenviar-pin', reenviarPIN);

// ============== 🆕 RUTAS DE SUSCRIPCIÓN CON STRIPE ==============
app.post(
  '/api/subscription/create-checkout',
  subscriptionRoutes.createCheckoutSession
);
app.post(
  '/api/subscription/cancel',
  subscriptionRoutes.cancelSubscription
);
app.post(
  '/api/subscription/portal',
  subscriptionRoutes.createPortalSession
);
app.post('/api/subscription/trial', subscriptionRoutes.activateTrial);
app.get(
  '/api/subscription/status/:negocioId',
  subscriptionRoutes.getSubscriptionStatus
);

// ============== 🆕 RUTAS DE MERCADO PAGO ==============
app.use('/api/mp', mercadopagoRoutes);

// ============== 🆕 RUTAS DE STRIPE PAGOS ÚNICOS ==============
app.use('/api/stripe-onetime', stripeOneTimeRoutes);

// ============== 🆕 RUTAS DE AUTENTICACIÓN DE CLIENTE ==============
app.post('/api/cliente/login', loginCliente);
app.post('/api/cliente/verificar-sesion', verificarSesion);
registerAiPageEditorRoutes(app, {
  db,
  bucket: admin.storage().bucket(),
  authenticate: async (req) => {
    const token = String(req.headers.authorization || '').replace(/^Bearer\s+/i, '').trim();
    if (!token) return null;
    let payload, status = 401;
    await verificarSesion({ body: { token } }, {
      status(code) { status = code; return this; },
      json(value) { payload = value; return value; },
    });
    return payload?.success ? payload.data : { status, error: payload?.error };
  },
});
app.post('/api/cliente/logout', logoutCliente);

// Cuenta multinegocio: listar / cambiar de negocio / generar enlace de alta.
app.get('/api/cliente/account/negocios', listCuentaNegocios);
app.post('/api/cliente/account/switch', switchNegocio);
app.post('/api/cliente/account/create-web-link', createNegocioLink);

// ============== 🆕 RUTAS CLIENTE PORTAL (EMAIL/PASSWORD + REALM) ==============
app.post('/api/cliente/auth/login', loginClientePortalAuth);
app.get('/api/cliente/auth/me', meClientePortalAuth);
app.post('/api/cliente/auth/refresh', refreshClientePortalAuth);
app.post('/api/cliente/auth/logout', logoutClientePortalAuth);
app.get('/api/cliente/negocios/:negocioId', getClienteNegocioById);
app.post('/api/cliente/storage/upload-url', createClienteStorageUploadUrl);
// Integración Meta Ads (lectura de campañas desde el panel del cliente)
app.get('/api/cliente/integrations/meta-ads', getClienteMetaAdsIntegration);
app.put('/api/cliente/integrations/meta-ads', putClienteMetaAdsIntegration);
// WhatsApp CRM multi-tenant (cada negocio conecta su propio dispositivo)
app.get('/api/cliente/whatsapp/status', getClienteWhatsAppStatus);
app.post('/api/cliente/whatsapp/connect', connectClienteWhatsApp);
app.post('/api/cliente/whatsapp/logout', logoutClienteWhatsApp);
app.post('/api/cliente/whatsapp/send', sendClienteWhatsApp);
app.get('/api/cliente/whatsapp/conversations', getClienteWhatsAppConversations);
app.get('/api/cliente/whatsapp/messages', getClienteWhatsAppMessages);
app.post('/api/cliente/whatsapp/read', markClienteWhatsAppRead);
app.get('/api/cliente/whatsapp/config', getClienteWhatsAppConfig);
app.put('/api/cliente/whatsapp/config', putClienteWhatsAppConfig);
app.get('/api/cliente/whatsapp/metrics', getClienteWhatsAppMetrics);
app.post('/api/cliente/whatsapp/lead-stage', updateClienteWhatsAppLeadStage);

// WhatsApp API EXTERNA (machine-to-machine): el sistema externo del cliente
// envía WhatsApp con su key dedicada (negociosapi/{id}.whatsappApi). Auth propia
// por key, ligada a la sesión Baileys de ese negocio. Gestionada desde SuperAdmin.
app.post('/api/wa/v1/messages', sendWhatsAppApiMessage);
app.get('/api/wa/v1/status', getWhatsAppApiStatus);

// +Menu: credentials only after verified payment, private server-to-server API.
app.post('/api/integrations/masmenu/paid-access',
  createMasmenuPaidAccessHandler({ db, getSocket: getWhatsAppSock }),
);

// +Menu confirmation: authenticated server-to-server, primary WhatsApp session.
app.post('/api/integrations/masmenu/confirm-menu', createMasmenuConfirmationHandler({
  db,
  isConnected: () => Boolean(getWhatsAppSock()),
  sendText: (phone, text) => sendMessageToLead(phone, text),
}));

// ============== 🆕 APPS AVANZADAS + HOTEL PREMIUM ==============
app.use('/api', createAdvancedAppsRouter());
app.use('/api', createHotelAppRouter());

// ============== 🆕 FLUJO INFORMACION (SIN SECUENCIAS) ==============
app.use('/api/web', createProcessInformationRouter());
app.use('/api/web', createCorporateEmailRouter());
// ⚠️ TEMPORAL: endpoint POST /api/test/cloudflare-email para validar Cloudflare Email Sending.
// Eliminar (mount + routes/cloudflareEmailTestRoutes.js) una vez concluida la validación.
app.use('/api/test', createCloudflareEmailTestRouter());
// Prospeccion local: Google Places + deteccion de sitio/correos publicos.
app.use('/api', createProspectingRouter());
// Cola comercial para modo ventas por agente.
app.use('/api', createAgentQueueRouter());
registerLeadArchiveRoutes(app, {
  service: createLeadArchiveService({ db, FieldValue: admin.firestore.FieldValue, secret: getLeadArchivePreviewSecret() }),
  readUser: req => readAiSampleUser(req, { admin, db }),
});
// Mini-mail (buzones de agentes): ingesta, login, bandeja, envío.
app.use('/api', createMailboxRouter());

// ============== RUTAS EXISTENTES ==============

// Ruta de bienvenida
app.get('/', (req, res) => {
  res.json({ message: 'Servidor activo y corriendo 🚀' });
});

async function requireSuperAdmin(req, res, next) {
  try {
    const header = String(req.headers.authorization || '');
    const token = header.startsWith('Bearer ') ? header.slice(7).trim() : '';
    if (!token) {
      return res.status(401).json({ error: 'Falta token de autenticación.' });
    }

    const decoded = await admin.auth().verifyIdToken(token);
    const claimRole = String(decoded?.role || '').trim().toLowerCase();
    if (claimRole === 'superadmin' || claimRole === 'super_admin') {
      req.adminUser = decoded;
      return next();
    }

    const userSnap = await db.collection('users').doc(decoded.uid).get();
    const role = String(userSnap.data()?.role || '').trim().toLowerCase();
    if (role !== 'superadmin' && role !== 'super_admin') {
      return res.status(403).json({ error: 'Solo super admin puede operar la sesión de WhatsApp.' });
    }

    req.adminUser = decoded;
    return next();
  } catch (error) {
    console.error('[whatsapp admin guard] Error:', error?.message || error);
    return res.status(401).json({ error: 'Token de autenticación inválido.' });
  }
}

// WhatsApp status / número
app.get('/api/whatsapp/status', (_req, res) => {
  res.json({
    status: getConnectionStatus(),
    qr: getLatestQR(),
    lastError: getLastConnectionError(),
  });
});

app.post('/api/whatsapp/reconnect', requireSuperAdmin, async (_req, res) => {
  try {
    await connectToWhatsApp();
    res.json({
      ok: true,
      status: getConnectionStatus(),
      qr: getLatestQR(),
      lastError: getLastConnectionError(),
    });
  } catch (error) {
    res.status(500).json({
      error: error?.message || 'No se pudo reintentar la conexión de WhatsApp',
      lastError: getLastConnectionError(),
    });
  }
});

app.post('/api/whatsapp/logout', requireSuperAdmin, async (_req, res) => {
  try {
    const state = await logoutWhatsAppSession();
    res.json(state);
  } catch (error) {
    res.status(500).json({
      error: error?.message || 'No se pudo cerrar la sesión de WhatsApp',
      lastError: getLastConnectionError(),
    });
  }
});

app.get('/api/whatsapp/number', (_req, res) => {
  const phone = getSessionPhone();
  if (phone) return res.json({ phone });
  return res.status(503).json({ error: 'WhatsApp no conectado' });
});

app.get('/api/media/audio-playback', async (req, res) => {
  const rawUrl = String(req.query?.url || '').trim();
  if (!rawUrl) {
    return res.status(400).json({ error: 'Falta url de audio.' });
  }

  let parsedUrl;
  try {
    parsedUrl = new URL(rawUrl);
  } catch {
    return res.status(400).json({ error: 'URL de audio inválida.' });
  }

  if (!['http:', 'https:'].includes(parsedUrl.protocol)) {
    return res.status(400).json({ error: 'URL de audio no permitida.' });
  }

  const tempRoot = path.resolve('./uploads/audio-playback');
  fs.mkdirSync(tempRoot, { recursive: true });
  const cacheKey = createHash('sha1').update(rawUrl).digest('hex');
  const inputPath = path.join(tempRoot, `${cacheKey}.source`);
  const outputPath = path.join(tempRoot, `${cacheKey}.mp3`);

  try {
    if (!fs.existsSync(outputPath)) {
      const response = await axios.get(rawUrl, {
        responseType: 'arraybuffer',
        timeout: 20000,
        maxContentLength: 25 * 1024 * 1024,
      });
      fs.writeFileSync(inputPath, Buffer.from(response.data));
      await transcodeAudioToMp3(inputPath, outputPath);
    }

    res.setHeader('Content-Type', 'audio/mpeg');
    res.setHeader('Cache-Control', 'public, max-age=86400');
    return res.sendFile(outputPath);
  } catch (error) {
    console.error('[audio-playback] No se pudo preparar audio:', error?.message || error);
    return res.status(502).json({ error: 'No se pudo preparar el audio para reproducción.' });
  } finally {
    try {
      if (fs.existsSync(inputPath)) fs.unlinkSync(inputPath);
    } catch {}
  }
});

app.post('/api/whatsapp/send-direct', async (req, res) => {
  const { phone = '', message = '', leadId = '' } = req.body || {};
  const safePhone = normalizePhoneDigits(phone);
  const safeLeadId = String(leadId || '').trim();
  const safeMessage = String(message || '').trim();

  if (!safeMessage) {
    return res.status(400).json({ error: 'Falta message.' });
  }
  if (!safePhone && !safeLeadId) {
    return res.status(400).json({ error: 'Falta phone o leadId.' });
  }

  try {
    const result = await sendLeadTextMessage({
      leadId: safeLeadId,
      phoneDigits: safePhone,
      content: safeMessage,
    });
    return res.json({ success: true, result });
  } catch (error) {
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.use('/api/admin', rejectClienteTokenOnAdminRoutes);
registerProSampleRoutes(app, { admin, db });

// SuperAdmin: agrega un negocio nuevo a la cuenta de un cliente y activa su plan.
app.post('/api/admin/account/add-negocio', adminAddNegocio);

app.post('/api/admin/custom-domain', async (req, res) => {
  const {
    negocioId = '',
    slug = '',
    domain = '',
    previousDomain = '',
  } = req.body || {};

  const safeNegocioId = String(negocioId || '').trim();
  const safeSlug = String(slug || '').trim();
  const safeDomain = normalizeDomainInput(domain);
  const safePreviousDomain = normalizeDomainInput(previousDomain);

  if (!safeNegocioId) {
    return res.status(400).json({ error: 'Falta negocioId.' });
  }
  if (safeDomain && !safeSlug) {
    return res.status(400).json({ error: 'Slug requerido cuando domain tiene valor.' });
  }

  try {
    const sync = await syncCustomDomain({
      slug: safeSlug,
      domain: safeDomain,
      previousDomain: safePreviousDomain,
    });
    return res.json({ success: true, ...sync });
  } catch (error) {
    console.error('[admin/custom-domain] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/admin/lead-reactivation/last-week', async (req, res) => {
  const {
    commit = false,
    limit = 0,
    fromDate = '',
    toDate = '',
    timezone = '',
    minSilenceHours = 24,
    baseDelayMinutes = 3,
    spacingSeconds = 95,
  } = req.body || {};

  const parseBool = (value, defaultValue = false) => {
    if (value === undefined || value === null || value === '') return defaultValue;
    if (typeof value === 'boolean') return value;
    return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase());
  };

  const safeLimit = Math.max(0, Number(limit || 0) || 0);
  const safeMinSilenceHours = Math.max(12, Number(minSilenceHours || 24) || 24);
  const safeBaseDelayMinutes = Math.max(1, Number(baseDelayMinutes || 3) || 3);
  const safeSpacingSeconds = Math.max(45, Number(spacingSeconds || 95) || 95);
  const safeTimezone = String(timezone || '').trim() || 'America/Monterrey';

  try {
    const result = await runLastWeekLeadReactivation({
      commit: parseBool(commit, false),
      limit: safeLimit,
      fromDate: String(fromDate || '').trim(),
      toDate: String(toDate || '').trim(),
      timezone: safeTimezone,
      minSilenceHours: safeMinSilenceHours,
      baseDelayMinutes: safeBaseDelayMinutes,
      spacingSeconds: safeSpacingSeconds,
    });

    return res.json({
      success: true,
      ...result,
    });
  } catch (error) {
    console.error('[admin/lead-reactivation/last-week] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/admin/lead-reactivation/settings', async (_req, res) => {
  try {
    const settings = await getLeadReactivationSettings();
    return res.json({ success: true, settings });
  } catch (error) {
    console.error('[admin/lead-reactivation/settings:get] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/admin/lead-reactivation/settings', async (req, res) => {
  const {
    enabled,
    timezone,
    minSilenceHours,
    baseDelayMinutes,
    spacingSeconds,
    maxTouches,
    limitPerRun,
    cadenceHours,
    targetStages,
    priorityMode,
    sendWindowStartHour,
    sendWindowEndHour,
    dailyCap,
    warmupEnabled,
    warmupStartCap,
    warmupDailyIncrement,
    warmupStartDate,
  } = req.body || {};

  try {
    const settings = await updateLeadReactivationSettings(
      {
        enabled,
        timezone,
        minSilenceHours,
        baseDelayMinutes,
        spacingSeconds,
        maxTouches,
        limitPerRun,
        cadenceHours,
        targetStages,
        priorityMode,
        sendWindowStartHour,
        sendWindowEndHour,
        dailyCap,
        warmupEnabled,
        warmupStartCap,
        warmupDailyIncrement,
        warmupStartDate,
        updatedBy: String(req.headers['x-user-email'] || req.headers['x-user-id'] || 'crm'),
      }
    );
    return res.json({ success: true, settings });
  } catch (error) {
    console.error('[admin/lead-reactivation/settings:save] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

// Informe de Business Intelligence para pegar en Claude.
// ?format=md devuelve Markdown como texto plano (facil de copiar en el navegador).
app.get('/api/admin/bi-report', async (req, res) => {
  try {
    const { data, markdown } = await generateBiReport();
    const format = String(req.query?.format || '').toLowerCase();
    if (format === 'md' || format === 'markdown' || format === 'text') {
      res.set('Content-Type', 'text/plain; charset=utf-8');
      return res.send(markdown);
    }
    return res.json({ success: true, data, markdown });
  } catch (error) {
    console.error('[admin/bi-report] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

// Exporta el historial de conversaciones de clientes que compraron.
// ?format=md devuelve Markdown como texto plano para descarga directa.
app.get('/api/admin/bi-report/won-conversations', async (req, res) => {
  try {
    const maxLeads = Number(req.query?.maxLeads || 1000);
    const { data, markdown } = await exportWonConversationHistory({ maxLeads });
    const format = String(req.query?.format || '').toLowerCase();
    if (format === 'md' || format === 'markdown' || format === 'text') {
      res.set('Content-Type', 'text/plain; charset=utf-8');
      return res.send(markdown);
    }
    return res.json({ success: true, data, markdown });
  } catch (error) {
    console.error('[admin/bi-report/won-conversations] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

// Dataset crudo para analizar patrones que predicen compra.
// Devuelve conversations.json + leads.csv en una sola respuesta JSON.
app.get('/api/admin/bi-report/conversation-dataset', async (req, res) => {
  try {
    const { data, leadsCsv } = await generateConversationConversionDataset({
      nonBuyersPerBuyer: Number(req.query?.nonBuyersPerBuyer || 4),
      minNonBuyerAgeDays: Number(req.query?.minNonBuyerAgeDays || 30),
      maxBuyers: Number(req.query?.maxBuyers || 0),
      maxNonBuyers: Number(req.query?.maxNonBuyers || 220),
    });
    return res.json({ success: true, data, leadsCsv });
  } catch (error) {
    console.error('[admin/bi-report/conversation-dataset] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

// Prueba del detector de respuestas calientes: clasifica un texto o un lead real
// (con su historial) sin crear tareas ni modificar el lead.
app.post('/api/admin/hot-lead/classify', async (req, res) => {
  const { leadId = '', text = '' } = req.body || {};
  try {
    let leadData = {};
    let recentMessages = [];
    let latestText = String(text || '').trim();

    if (leadId) {
      const ref = db.collection('leads').doc(String(leadId));
      const snap = await ref.get();
      if (!snap.exists) {
        return res.status(404).json({ error: 'Lead no encontrado.' });
      }
      leadData = { id: snap.id, ...(snap.data() || {}) };
      const msgsSnap = await ref
        .collection('messages')
        .orderBy('timestamp', 'desc')
        .limit(12)
        .get();
      recentMessages = msgsSnap.docs
        .map((d) => d.data() || {})
        .reverse()
        .map((m) => ({ sender: m.sender === 'lead' ? 'lead' : 'business', content: String(m.content || '').trim() }))
        .filter((m) => m.content);
      if (!latestText) {
        const lastLead = [...recentMessages].reverse().find((m) => m.sender === 'lead');
        latestText = lastLead?.content || '';
      }
    }

    if (!latestText) {
      return res.status(400).json({ error: 'Falta texto a clasificar (text o un lead con mensajes).' });
    }

    const classification = await classifyLeadReply({ lead: leadData, recentMessages, latestText });
    return res.json({ success: true, latestText, classification });
  } catch (error) {
    console.error('[admin/hot-lead/classify] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/admin/sales-brain/feedback', async (req, res) => {
  if (!isSalesBrainEnabled()) return res.status(410).json({ error: 'Sales Brain está desactivado.' });
  const {
    leadId = '',
    eventId = '',
    decision = '',
    finalReply = '',
    suggestedReply = '',
  } = req.body || {};

  try {
    const result = await recordSellerFeedback({
      leadId: String(leadId || '').trim(),
      eventId: String(eventId || '').trim(),
      decision: String(decision || '').trim(),
      finalReply: String(finalReply || ''),
      suggestedReply: String(suggestedReply || ''),
      actor: String(req.headers['x-user-email'] || req.headers['x-user-id'] || 'crm'),
    });
    return res.json({ success: true, ...result });
  } catch (error) {
    console.error('[admin/sales-brain/feedback] Error:', error);
    return res.status(400).json({ error: error.message || String(error) });
  }
});

app.post('/api/admin/sales-brain/reanalyze', async (req, res) => {
  if (!isSalesBrainEnabled()) return res.status(410).json({ error: 'Sales Brain está desactivado.' });
  const { leadId = '' } = req.body || {};
  const safeLeadId = String(leadId || '').trim();

  try {
    if (!safeLeadId) return res.status(400).json({ error: 'Falta leadId.' });

    const leadRef = db.collection('leads').doc(safeLeadId);
    const leadSnap = await leadRef.get();
    if (!leadSnap.exists) return res.status(404).json({ error: 'Lead no encontrado.' });

    const leadData = { id: leadSnap.id, ...(leadSnap.data() || {}) };
    const msgsSnap = await leadRef
      .collection('messages')
      .orderBy('timestamp', 'desc')
      .limit(12)
      .get();
    const recentMessages = msgsSnap.docs
      .map((doc) => ({ id: doc.id, ...(doc.data() || {}) }))
      .reverse()
      .map((msg) => ({
        id: msg.id,
        sender: msg.sender === 'lead' ? 'lead' : 'business',
        content: String(msg.content || '').trim(),
        mediaType: String(msg.mediaType || '').trim(),
      }))
      .filter((msg) => msg.content);
    const lastLeadMessage = [...recentMessages].reverse().find((msg) => msg.sender === 'lead');
    const latestText = lastLeadMessage?.content || '';
    if (!latestText) return res.status(400).json({ error: 'No hay mensaje reciente del cliente para reanalizar.' });

    if (leadData?.salesBrainCurrent?.eventId) {
      await expireCurrentSuggestion({
        leadRef,
        reason: 'manual_context_reanalysis',
      }).catch(() => {});
    }

    const result = await runSalesBrainForInbound({
      db,
      leadRef,
      leadId: safeLeadId,
      leadData,
      latestText,
      inputMessageId: `manual-context-${Date.now()}-${lastLeadMessage.id || 'latest'}`,
      recentMessages,
    });

    const routing = await updateRoutingAfterInbound({
      db,
      leadRef,
      leadId: safeLeadId,
      leadData,
      latestText,
      analysis: result?.analysis || {},
      salesBrain: result,
    });

    return res.json({ success: true, ...result, routing });
  } catch (error) {
    console.error('[admin/sales-brain/reanalyze] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/admin/lead-reactivation/always-on', async (req, res) => {
  const {
    commit = false,
    limit = 40,
    minSilenceHours = 24,
    baseDelayMinutes = 3,
    spacingSeconds = 95,
    maxTouches = 6,
    cadenceHours = [24, 72, 168],
    targetStages = ['leads_nuevos', 'interesados_01', 'seguimiento'],
    priorityMode = 'newest',
    timezone = 'America/Monterrey',
  } = req.body || {};

  const parseBool = (value, defaultValue = false) => {
    if (value === undefined || value === null || value === '') return defaultValue;
    if (typeof value === 'boolean') return value;
    return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase());
  };

  try {
    const result = await runAlwaysOnLeadReactivation({
      commit: parseBool(commit, false),
      limit: Math.max(1, Number(limit || 40) || 40),
      minSilenceHours: Math.max(12, Number(minSilenceHours || 24) || 24),
      baseDelayMinutes: Math.max(1, Number(baseDelayMinutes || 3) || 3),
      spacingSeconds: Math.max(45, Number(spacingSeconds || 95) || 95),
      maxTouches: Math.max(1, Number(maxTouches || 6) || 6),
      cadenceHours,
      targetStages,
      priorityMode,
      timezone: String(timezone || '').trim() || 'America/Monterrey',
    });
    return res.json({ success: true, ...result });
  } catch (error) {
    console.error('[admin/lead-reactivation/always-on] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/leads/:leadId/status', async (req, res) => {
  const requestedLeadId = String(req.params?.leadId || '').trim();
  const { status = '', phone = '', negocioId = '' } = req.body || {};

  try {
    const leadCtx = await resolveLeadByIdentity({
      leadId: requestedLeadId,
      phone,
    });
    if (!leadCtx?.leadRef || !leadCtx?.leadId) {
      return res.status(404).json({ error: 'Lead no encontrado.' });
    }

    const nextStatus = String(status || '').trim().slice(0, 80);
    await leadCtx.leadRef.set(
      {
        estado: nextStatus,
        lastStatusChangeAt: new Date(),
      },
      { merge: true }
    );

    await trackLeadCustomerEvent({
      leadId: leadCtx.leadId,
      leadPhone: leadCtx.phoneDigits || phone || '',
      negocioId,
      status: nextStatus,
      source: 'manual-status',
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    });

    await trackLeadQualifiedEvent({
      leadId: leadCtx.leadId,
      leadPhone: leadCtx.phoneDigits || phone || '',
      negocioId,
      status: nextStatus,
      source: 'manual-status',
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    });

    return res.json({
      success: true,
      leadId: leadCtx.leadId,
      status: nextStatus,
    });
  } catch (error) {
    console.error('[crm/leads/status] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/crm/lead-business', async (req, res) => {
  const { leadId = '', phone = '', negocioId = '' } = req.query || {};

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });
    const archivedNegocioCtx = await resolveArchivedNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    const negocio = serializeNegocio(
      negocioCtx.negocioId,
      negocioCtx.negocioData,
      { leadId: leadCtx.leadId, phoneDigits: leadCtx.phoneDigits }
    );
    const archivedNegocio = serializeNegocio(
      archivedNegocioCtx.negocioId,
      archivedNegocioCtx.negocioData,
      { leadId: leadCtx.leadId, phoneDigits: leadCtx.phoneDigits }
    );

    const formUrl = buildLeadFormUrl(getDefaultFormUrl(), {
      negocioId: negocioCtx.negocioId,
      leadId: leadCtx.leadId,
      phone: leadCtx.phoneDigits,
    });
    const sampleUrl = buildSampleFormUrl(
      normalizePhoneDigits(
      negocioCtx.negocioData?.contactWhatsapp
      || negocioCtx.negocioData?.leadPhone
      || archivedNegocioCtx.negocioData?.contactWhatsapp
      || archivedNegocioCtx.negocioData?.leadPhone
      || leadCtx.phoneDigits
      || leadCtx.leadData?.telefono
      || ''
    )
  );
    const sampleEnabled = leadCtx.leadData?.sampleFlow?.enabled === true;
    const activeSlug = resolveSiteSlug(negocioCtx.negocioData || {});
    const archivedSlug = resolveSiteSlug(archivedNegocioCtx.negocioData || {});
    const canRestoreSample = Boolean(
      archivedNegocio
      || (negocio && sampleEnabled !== true)
      || (negocio && !activeSlug && archivedSlug)
    );

    return res.json({
      success: true,
      lead: {
        id: String(leadCtx.leadId || ''),
        phone: normalizePhoneDigits(leadCtx.phoneDigits || leadCtx.leadData?.telefono || ''),
        name: String(leadCtx.leadData?.nombre || ''),
        estado: String(leadCtx.leadData?.estado || ''),
        etapa: String(leadCtx.leadData?.etapa || leadCtx.leadData?.etapaNombre || ''),
      },
      negocio,
      archivedNegocio,
      canRestoreSample,
      panelUrl: getPanelAccessUrl(),
      formUrl,
      sampleUrl,
      sampleReadyTrigger: String(
        leadCtx.leadData?.sampleFlow?.onReadyTrigger
        || negocioCtx.negocioData?.sampleOnReadyTrigger
        || ''
      ),
      sampleReadyStageKey: String(
        leadCtx.leadData?.sampleFlow?.onReadyStageKey
        || negocioCtx.negocioData?.sampleOnReadyStageKey
        || ''
      ),
      sampleEnabled,
      sampleExpiresAt: toIsoOrNull(leadCtx.leadData?.sampleFlow?.expiresAt),
    });
  } catch (error) {
    console.error('[crm/lead-business] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/restore-sample', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    resend = false,
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const activeCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });
    const archivedCtx = await resolveArchivedNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    if (!activeCtx.negocioData && !archivedCtx.negocioData) {
      return res.status(404).json({ error: 'No se encontró muestra archivada para este lead.' });
    }

    const now = new Date();
    const windowDays = Math.max(1, Number(process.env.SAMPLE_WINDOW_DAYS || 14));
    const sampleExpiresAt = new Date(now.getTime() + windowDays * 24 * 60 * 60 * 1000);
    const activeSlug = resolveSiteSlug(activeCtx.negocioData || {});
    const archivedSlug = resolveSiteSlug(archivedCtx.negocioData || {});
    const shouldUseArchivedSite = Boolean(archivedCtx.negocioData && (!activeCtx.negocioData || (!activeSlug && archivedSlug)));
    const sourceData = shouldUseArchivedSite
      ? archivedCtx.negocioData
      : (activeCtx.negocioData || archivedCtx.negocioData || {});
    const restoredNegocioId = activeCtx.negocioId || archivedCtx.negocioId;
    const targetPhone = normalizePhoneDigits(
      sourceData.contactWhatsapp
      || sourceData.leadPhone
      || leadCtx.phoneDigits
      || leadCtx.leadData?.telefono
      || ''
    );
    if (!targetPhone) {
      return res.status(400).json({ error: 'No se pudo resolver teléfono para restaurar la muestra.' });
    }

    let negocioRef = activeCtx.negocioRef;
    if (!negocioRef) {
      negocioRef = db.collection('Negocios').doc(restoredNegocioId);
      const restoredData = { ...sourceData };
      delete restoredData.archivedAt;
      delete restoredData.archivedReason;
      delete restoredData.reactivatedAt;
      delete restoredData.reactivatedNegocioId;
      const restoredPlan = isPaidPlan(restoredData.plan) ? restoredData.plan : '';

      await negocioRef.set({
        ...restoredData,
        leadId: String(sourceData.leadId || leadCtx.leadId || ''),
        leadPhone: normalizePhoneDigits(sourceData.leadPhone || targetPhone),
        contactWhatsapp: targetPhone,
        plan: restoredPlan,
        createdAt: now,
        originalCreatedAt: sourceData.createdAt || null,
        restoredFromArchiveAt: now,
        restoredFromArchiveReason: 'sample_recovery',
        websiteArchived: false,
        updatedAt: now,
      }, { merge: false });

      await archivedCtx.negocioRef?.set({
        restoredAt: now,
        restoredNegocioId,
        restoredReason: 'sample_recovery',
      }, { merge: true }).catch((error) => {
        console.warn('[crm/restore-sample] No se pudo marcar ArchivoNegocios:', error?.message || error);
      });
    } else {
      const sitePatch = {};
      if (shouldUseArchivedSite) {
        for (const key of [
          'slug',
          'schema',
          'briefWeb',
          'templateId',
          'businessStory',
          'advancedBrief',
          'logoURL',
          'photoURLs',
          'keyItems',
          'primaryColor',
          'descripcion',
        ]) {
          if (sourceData[key] !== undefined && sourceData[key] !== null && sourceData[key] !== '') {
            sitePatch[key] = sourceData[key];
          }
        }
      }

      await negocioRef.set({
        ...sitePatch,
        websiteArchived: false,
        restoredFromArchiveAt: sourceData.restoredFromArchiveAt || now,
        updatedAt: now,
      }, { merge: true });
    }

    const sampleUrl = String(
      sourceData.sampleLinkSentUrl
      || leadCtx.leadData?.sampleFlow?.sampleUrl
      || buildSampleFormUrl(targetPhone)
    ).trim();

    if (leadCtx.leadRef) {
      await leadCtx.leadRef.set({
        archived: false,
        archivedAt: null,
        archivedBy: '',
        sampleFlow: {
          ...(leadCtx.leadData?.sampleFlow && typeof leadCtx.leadData.sampleFlow === 'object'
            ? leadCtx.leadData.sampleFlow
            : {}),
          enabled: true,
          enabledAt: leadCtx.leadData?.sampleFlow?.enabledAt || now,
          restoredAt: now,
          source: 'crm_restore_sample',
          phone: targetPhone,
          sampleUrl,
          mode: 'funnel',
          expiresAt: sampleExpiresAt,
        },
        sampleLinkSentAt: leadCtx.leadData?.sampleLinkSentAt || now,
        sampleLinkSentUrl: sampleUrl,
        etiquetas: admin.firestore.FieldValue.arrayUnion('MuestraActiva', 'SampleLinkSent'),
      }, { merge: true });
    }

    await negocioRef.set({
      sampleFlowType: 'funnel',
      sampleEnabledAt: now,
      sampleExpiresAt,
      sampleLinkSentUrl: sampleUrl,
      sampleRestoredAt: now,
      updatedAt: now,
    }, { merge: true });

    let sentVia = '';
    if (parseBooleanInput(resend, false)) {
      const finalMessage = buildSampleInviteMessage({
        companyName: String(sourceData.companyInfo || leadCtx.leadData?.nombre || ''),
        sampleUrl,
      });
      const sent = await sendWhatsappFallbackMessage({
        leadId: String(leadCtx.leadId || sourceData.leadId || ''),
        phoneDigits: targetPhone,
        message: finalMessage,
      });
      sentVia = sent.method;
    }

    const updatedSnap = await negocioRef.get();
    return res.json({
      success: true,
      restored: !activeCtx.negocioData,
      negocioId: restoredNegocioId,
      negocio: serializeNegocio(updatedSnap.id, updatedSnap.data() || {}, {
        leadId: leadCtx.leadId,
        phoneDigits: targetPhone,
      }),
      sampleUrl,
      sampleExpiresAt: sampleExpiresAt.toISOString(),
      sentVia,
    });
  } catch (error) {
    console.error('[crm/restore-sample] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/activate-plan', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    plan = '',
    email = '',
    sendAccess = true,
    autoCreateBusiness = true,
  } = req.body || {};

  const safePlan = String(plan || '').trim().toLowerCase();
  if (!safePlan || !['basic', 'pro', 'premium', 'ventas'].includes(safePlan)) {
    return res.status(400).json({ error: 'Plan inválido. Usa: basic, pro, premium o ventas.' });
  }

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    let negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    const shouldAutoCreate = parseBooleanInput(autoCreateBusiness, true);
    if (!negocioCtx.negocioRef) {
      if (!shouldAutoCreate) {
        return res.status(404).json({ error: 'No existe negocio vinculado para este lead.' });
      }

      const leadPhone = normalizePhoneDigits(leadCtx.phoneDigits || leadCtx.leadData?.telefono || '');
      if (!leadCtx.leadId && !leadPhone) {
        return res.status(400).json({ error: 'No se pudo resolver lead para crear negocio.' });
      }

      const newData = {
        leadId: String(leadCtx.leadId || ''),
        leadPhone,
        companyInfo: String(leadCtx.leadData?.nombre || '').trim() || 'Cliente',
        status: 'Sin procesar',
        createdAt: Timestamp.now(),
        updatedAt: Timestamp.now(),
      };
      const ref = await db.collection('Negocios').add(newData);
      const snap = await ref.get();
      negocioCtx = {
        negocioRef: ref,
        negocioId: ref.id,
        negocioSnap: snap,
        negocioData: snap.data() || newData,
      };
    }

    const current = negocioCtx.negocioData || {};
    const currentPin = String(current.pin || '').trim();
    const finalPin = /^\d{4}$/.test(currentPin) ? currentPin : generarPIN();

    let planDurationDays = 30;
    if (safePlan === 'premium') planDurationDays = 365;
    if (safePlan === 'basic') planDurationDays = 365;

    const nowDate = new Date();
    const renewalDate = dayjs(nowDate).add(planDurationDays, 'day').toDate();
    const leadPhone = normalizePhoneDigits(
      current.leadPhone || leadCtx.phoneDigits || leadCtx.leadData?.telefono || ''
    );
    const contactWhatsapp = normalizePhoneDigits(current.contactWhatsapp || leadPhone || '');

    const updateData = {
      plan: safePlan,
      pin: finalPin,
      pinCreatedAt: Timestamp.now(),
      planStartDate: Timestamp.fromDate(nowDate),
      planRenewalDate: Timestamp.fromDate(renewalDate),
      planDurationDays,
      planActivatedAt: Timestamp.now(),
      updatedAt: Timestamp.now(),
      subscriptionStatus: 'active',
      websiteArchived: false,
      leadId: String(current.leadId || leadCtx.leadId || ''),
      leadPhone,
      contactWhatsapp,
    };
    if (String(email || '').trim()) {
      updateData.contactEmail = String(email || '').trim();
    }

    await negocioCtx.negocioRef.set(updateData, { merge: true });
    const updatedSnap = await negocioCtx.negocioRef.get();
    const updatedData = updatedSnap.data() || {};

    const shouldSendAccess = parseBooleanInput(sendAccess, true);
    let whatsappSent = false;
    let whatsappError = '';

    if (shouldSendAccess) {
      const companyName = String(updatedData.companyInfo || current.companyInfo || leadCtx.leadData?.nombre || 'Tu negocio');
      const accessPhone = normalizePhoneDigits(updatedData.leadPhone || updatedData.contactWhatsapp || leadPhone);
      const panelUrl = getPanelAccessUrl();
      const message = generarMensajeCredenciales({
        companyName,
        pin: finalPin,
        phone: accessPhone || leadCtx.phoneDigits || '',
        plan: safePlan,
        loginUrl: panelUrl,
      });

      try {
        await sendLeadTextMessage({
          leadId: String(leadCtx.leadId || updatedData.leadId || ''),
          phoneDigits: accessPhone || leadCtx.phoneDigits,
          content: message,
        });
        whatsappSent = true;
      } catch (sendError) {
        whatsappError = String(sendError?.message || sendError);
        console.warn('[crm/activate-plan] No se pudo enviar acceso por WhatsApp:', whatsappError);
      }
    }

    return res.json({
      success: true,
      negocio: serializeNegocio(updatedSnap.id, updatedData, {
        leadId: leadCtx.leadId,
        phoneDigits: leadCtx.phoneDigits,
      }),
      panelUrl: getPanelAccessUrl(),
      formUrl: buildLeadFormUrl(getDefaultFormUrl(), {
        negocioId: updatedSnap.id,
        leadId: String(updatedData.leadId || leadCtx.leadId || ''),
        phone: normalizePhoneDigits(updatedData.leadPhone || leadCtx.phoneDigits || ''),
      }),
      whatsappSent,
      ...(whatsappError ? { whatsappError } : {}),
    });
  } catch (error) {
    console.error('[crm/activate-plan] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/send-access', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    autoGeneratePin = true,
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    if (!negocioCtx.negocioRef || !negocioCtx.negocioData) {
      return res.status(404).json({ error: 'No existe negocio vinculado para este lead.' });
    }

    const current = negocioCtx.negocioData || {};
    const shouldAutoGeneratePin = parseBooleanInput(autoGeneratePin, true);
    let finalPin = String(current.pin || '').trim();
    if (!/^\d{4}$/.test(finalPin)) {
      if (!shouldAutoGeneratePin) {
        return res.status(400).json({ error: 'Este negocio no tiene PIN. Activa un plan primero.' });
      }
      finalPin = generarPIN();
      await negocioCtx.negocioRef.set(
        {
          pin: finalPin,
          pinCreatedAt: Timestamp.now(),
          updatedAt: Timestamp.now(),
        },
        { merge: true }
      );
    }

    const companyName = String(current.companyInfo || leadCtx.leadData?.nombre || 'Tu negocio');
    const accessPhone = normalizePhoneDigits(
      current.leadPhone || current.contactWhatsapp || leadCtx.phoneDigits || leadCtx.leadData?.telefono || ''
    );
    const panelUrl = getPanelAccessUrl();
    const message = generarMensajeCredenciales({
      companyName,
      pin: finalPin,
      phone: accessPhone || leadCtx.phoneDigits || '',
      plan: String(current.plan || 'basic'),
      loginUrl: panelUrl,
    });

    await sendLeadTextMessage({
      leadId: String(leadCtx.leadId || current.leadId || ''),
      phoneDigits: accessPhone || leadCtx.phoneDigits,
      content: message,
    });

    const updatedSnap = await negocioCtx.negocioRef.get();
    return res.json({
      success: true,
      negocio: serializeNegocio(updatedSnap.id, updatedSnap.data() || {}, {
        leadId: leadCtx.leadId,
        phoneDigits: leadCtx.phoneDigits,
      }),
      panelUrl,
    });
  } catch (error) {
    console.error('[crm/send-access] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/send-form-link', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    formUrl = '',
    message = '',
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    const safeFormUrl = buildLeadFormUrl(formUrl || getDefaultFormUrl(), {
      negocioId: negocioCtx.negocioId || negocioId,
      leadId: leadCtx.leadId,
      phone: leadCtx.phoneDigits,
    });

    const customMessage = String(message || '').trim();
    const finalMessage =
      customMessage ||
      `¡Hola! 👋 Gracias por tu interés.\n\nPara crear tu muestra GRATIS, llena este formulario de 2 minutos:\n${safeFormUrl}\n\nCuando lo termines me avisas por aquí y continuamos.`;

    await sendLeadTextMessage({
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
      content: finalMessage,
    });

    if (leadCtx.leadRef) {
      await leadCtx.leadRef.set(
        {
          formLinkSentAt: new Date(),
          formLinkSentUrl: safeFormUrl,
          etiquetas: admin.firestore.FieldValue.arrayUnion('FormLinkSent'),
        },
        { merge: true }
      );
    }

    return res.json({
      success: true,
      formUrl: safeFormUrl,
      negocioId: negocioCtx.negocioId || '',
    });
  } catch (error) {
    console.error('[crm/send-form-link] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/send-sample-link', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    sampleUrl = '',
    message = '',
    onReadyTrigger = '',
    onReadyStageKey = '',
    forceFormLink = false,
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    const negocio = negocioCtx.negocioData || {};
    const shouldForceFormLink = parseBooleanInput(forceFormLink, false);
    const targetPhone = normalizePhoneDigits(
      shouldForceFormLink
        ? (leadCtx.phoneDigits || leadCtx.leadData?.telefono || negocio.leadPhone || negocio.contactWhatsapp || '')
        : (negocio.contactWhatsapp || negocio.leadPhone || leadCtx.phoneDigits || leadCtx.leadData?.telefono || '')
    );
    if (!targetPhone) {
      return res.status(400).json({ error: 'No se encontró teléfono para enviar la muestra.' });
    }

    const normalizedStageKey = String(onReadyStageKey || '')
      .trim()
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '_')
      .replace(/^_+|_+$/g, '');
    const normalizedTrigger = String(onReadyTrigger || '').trim();
    const sampleSlug = String(negocio.slug || negocio?.schema?.slug || negocio?.briefWeb?.slug || '').trim();
    const publicSampleTracking = !shouldForceFormLink && sampleSlug && negocioCtx.negocioId
      ? await ensureSampleOpenTracking(
          { id: negocioCtx.negocioId, ...negocio },
          {
            slug: sampleSlug,
            leadId: String(negocio.leadId || leadCtx.leadId || ''),
            leadPhone: targetPhone,
          }
        ).catch((trackingError) => {
          console.warn('[crm/send-sample-link] No se pudo preparar enlace público de muestra:', trackingError?.message || trackingError);
          return null;
        })
      : null;
    const isPublicSampleLink = Boolean(publicSampleTracking?.sampleUrl);
    const resolvedSampleUrl = shouldForceFormLink
      ? buildSampleFormUrl(targetPhone)
      : (String(
        publicSampleTracking?.sampleUrl
          || sampleUrl
          || ''
      ).trim() || buildSampleFormUrl(targetPhone));
    if (!resolvedSampleUrl) {
      return res.status(500).json({ error: 'No se pudo construir la URL de muestra.' });
    }

    const companyName = String(negocio.companyInfo || leadCtx.leadData?.nombre || '');
    const finalMessage = String(message || '').trim() || (isPublicSampleLink
      ? (
        `Hola ${companyName || 'tu negocio'}.\n\n`
        + `Aquí tienes tu muestra:\n${resolvedSampleUrl}\n\n`
        + 'Revísala y me dices qué ajustes quieres.'
      )
      : buildSampleInviteMessage({
          companyName,
          sampleUrl: resolvedSampleUrl,
        }));

    const sent = await sendWhatsappFallbackMessage({
      leadId: String(leadCtx.leadId || negocio.leadId || ''),
      phoneDigits: targetPhone,
      message: finalMessage,
    });

    const now = new Date();
    const expiresAt = new Date(now.getTime() + 24 * 60 * 60 * 1000);
    if (leadCtx.leadRef) {
      await leadCtx.leadRef.set(
        {
          sampleFlow: {
            enabled: true,
            enabledAt: now,
            source: 'crm_send_sample_link',
            phone: targetPhone,
            sampleUrl: resolvedSampleUrl,
            mode: 'funnel',
            onReadyTrigger: normalizedTrigger,
            onReadyStageKey: normalizedStageKey,
            expiresAt,
          },
          sampleLinkSentAt: now,
          sampleLinkSentUrl: resolvedSampleUrl,
          etiquetas: admin.firestore.FieldValue.arrayUnion('SampleLinkSent', 'MuestraActiva'),
        },
        { merge: true }
      );
      const webEvent = await recordWebSalesEvent({
        leadRef: leadCtx.leadRef,
        leadId: leadCtx.leadId,
        type: WEB_SALES_EVENTS.SAMPLE_FORM_SENT,
        source: 'seller',
        timestamp: now,
        metadata: {
          sampleUrl: resolvedSampleUrl,
          negocioId: negocioCtx.negocioId || '',
          onReadyTrigger: normalizedTrigger,
          onReadyStageKey: normalizedStageKey,
          idempotencyKey: `send_sample_link_${String(leadCtx.leadId || targetPhone || '').trim()}`,
        },
        requestContext: {
          ip: req.ip,
          userAgent: req.get('user-agent') || '',
        },
      }).catch((eventError) => {
        console.warn('[crm/send-sample-link] webSales event:', eventError?.message || eventError);
        return null;
      });
      if (webEvent?.sequenceCancellations?.length) {
        await applyWebSalesSequenceCancellations(leadCtx.leadId, webEvent.sequenceCancellations).catch((cancelError) => {
          console.warn('[crm/send-sample-link] webSales cancellations:', cancelError?.message || cancelError);
        });
      }
    }

    if (negocioCtx.negocioRef) {
      await negocioCtx.negocioRef.set(
        {
          sampleFlowType: 'funnel',
          suppressDefaultFollowups: true,
          sampleEnabledAt: now,
          sampleExpiresAt: expiresAt,
          sampleLinkSentAt: now,
          sampleLinkSentUrl: resolvedSampleUrl,
          sampleOnReadyTrigger: normalizedTrigger || admin.firestore.FieldValue.delete(),
          sampleOnReadyStageKey: normalizedStageKey || admin.firestore.FieldValue.delete(),
          updatedAt: now,
        },
        { merge: true }
      );
    }

    return res.json({
      success: true,
      sampleUrl: resolvedSampleUrl,
      sentVia: sent.method,
      target: sent.target,
      leadId: String(leadCtx.leadId || ''),
      negocioId: negocioCtx.negocioId || '',
    });
  } catch (error) {
    console.error('[crm/send-sample-link] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/repair-sequence', async (req, res) => {
  const {
    leadId = '',
    phone = '',
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId o phone.' });
  }
  if (typeof repairLeadSequence !== 'function') {
    return res.status(503).json({ error: 'El reparador de secuencias no está disponible.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const result = await repairLeadSequence(leadCtx.leadId, {
      source: 'crm_button',
    });
    const canUseFallback = !result?.repaired
      && result?.issue !== 'hard_stop'
      && result?.issue !== 'missing_destination_unresolved'
      && result?.before?.hasDestination
      && typeof scheduleSequenceForLead === 'function';
    if (canUseFallback) {
      const fallbackSteps = await scheduleSequenceForLead(
        leadCtx.leadId,
        SEQUENCE_REPAIR_FALLBACK_TRIGGER,
        new Date(),
        {
          allowReschedule: true,
          debug: true,
          source: 'crm_button_repair_fallback',
        }
      ).catch((fallbackError) => {
        console.warn('[crm/repair-sequence] fallback:', fallbackError?.message || fallbackError);
        return 0;
      });
      let fallbackProcessResult = null;
      if (fallbackSteps > 0 && typeof processLeadSequences === 'function') {
        fallbackProcessResult = await processLeadSequences(leadCtx.leadId).catch((processError) => ({
          processed: 0,
          error: processError?.message || String(processError),
        }));
      }
      return res.json({
        ...result,
        success: true,
        repaired: fallbackSteps > 0,
        fallbackActivated: fallbackSteps > 0,
        fallbackTrigger: SEQUENCE_REPAIR_FALLBACK_TRIGGER,
        fallbackSteps,
        fallbackProcessed: Number(fallbackProcessResult?.processed || 0),
        fallbackProcessResult,
        leadId: leadCtx.leadId,
        message: fallbackSteps > 0
          ? `No había reparación directa; se activó ${SEQUENCE_REPAIR_FALLBACK_TRIGGER}.`
          : `${result?.message || 'No se pudo reparar la secuencia.'} Tampoco se pudo activar ${SEQUENCE_REPAIR_FALLBACK_TRIGGER}.`,
      });
    }
    return res.json({
      ...result,
      leadId: leadCtx.leadId,
    });
  } catch (error) {
    console.error('[crm/repair-sequence] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/generate-sample-image', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    companyName = '',
    businessStory = '',
    objective = '',
    keyItemsText = '',
    primaryColor = '',
    themeMode = '',
    themeTone = '',
    templateId = 'info',
    referenceImageUrl = '',
    referenceImageUrls = [],
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId o phone.' });
  }
  if (!String(companyName || businessStory || '').trim()) {
    return res.status(400).json({ error: 'Falta información del negocio para generar la imagen.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const referenceCount = Array.isArray(referenceImageUrls)
      ? referenceImageUrls.map((url) => String(url || '').trim()).filter(Boolean).length
      : 0;
    console.log('[crm/generate-sample-image] request:', {
      leadId: String(leadCtx.leadId || leadId || ''),
      phone: normalizePhoneDigits(phone || leadCtx.phoneDigits || ''),
      companyName: String(companyName || '').trim(),
      templateId: String(templateId || '').trim(),
      referenceCount,
      hasSingleReference: Boolean(String(referenceImageUrl || '').trim()),
    });
    let imageUrl = '';
    let imageWarning = '';
    try {
      imageUrl = await generateAiSampleImageUrl({
        companyName,
        businessStory,
        objective,
        keyItemsText,
        primaryColor,
        themeMode,
        themeTone,
        templateId,
        referenceImageUrl,
        referenceImageUrls,
        leadId: leadCtx.leadId || phone,
      });
      console.log('[crm/generate-sample-image] success:', {
        leadId: String(leadCtx.leadId || leadId || ''),
        imageUrl: String(imageUrl || '').slice(0, 180),
      });
    } catch (imageError) {
      imageWarning = String(imageError?.response?.data?.error?.message || imageError?.message || imageError).trim();
      console.warn('[crm/generate-sample-image] OpenAI fallo, usando respaldo contextual:', {
        leadId: String(leadCtx.leadId || leadId || ''),
        status: imageError?.response?.status || '',
        code: imageError?.response?.data?.error?.code || imageError?.code || '',
        type: imageError?.response?.data?.error?.type || '',
        message: imageWarning,
      });
      const fallbackSummary = {
        companyName,
        businessStory,
        objective,
        keyItems: String(keyItemsText || '')
          .split(/\r?\n|,/)
          .map((item) => item.trim())
          .filter(Boolean)
          .slice(0, 8),
        primaryColor,
        themeMode,
        themeTone,
        templateId,
      };
      const stockUrls = await getStockPhotoUrls(fallbackSummary, 1).catch((stockError) => {
        console.warn('[crm/generate-sample-image] respaldo stock fallo:', stockError?.message || stockError);
        return [];
      });
      imageUrl = String(stockUrls?.[0] || buildUnsplashFeaturedQueries(fallbackSummary)?.[0] || '').trim();
      if (!imageUrl) throw imageError;
      console.log('[crm/generate-sample-image] fallback success:', {
        leadId: String(leadCtx.leadId || leadId || ''),
        imageUrl: imageUrl.slice(0, 180),
      });
    }
    return res.json({
      success: true,
      imageUrl,
      ...(imageWarning ? { imageWarning, fallback: true } : {}),
    });
  } catch (error) {
    console.error('[crm/generate-sample-image] Error:', error);
    const detail = String(error?.response?.data?.error?.message || error?.message || error).trim();
    return res.status(500).json({ error: detail || 'No se pudo generar la imagen.' });
  }
});

app.post('/api/crm/lead-business/generate-sample-logo', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    companyName = '',
    businessStory = '',
    objective = '',
    keyItemsText = '',
    primaryColor = '',
    logoImageUrl = '',
    logoCrop = {},
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId o phone.' });
  }
  if (!String(logoImageUrl || companyName || businessStory || '').trim()) {
    return res.status(400).json({ error: 'Falta información del negocio para generar el logo.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const logoUrl = await generateAiSampleLogoUrl({
      companyName,
      businessStory,
      objective,
      keyItemsText,
      primaryColor,
      logoImageUrl,
      logoCrop,
      leadId: leadCtx.leadId || phone,
    });
    return res.json({
      success: true,
      logoUrl,
    });
  } catch (error) {
    console.error('[crm/generate-sample-logo] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/web/ai-sample/:publicCode', async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  res.setHeader('X-Robots-Tag', 'noindex, nofollow');
  res.setHeader('X-Content-Type-Options', 'nosniff');
  try {
    const context = await resolveNegocioBySamplePublicCode(req.params.publicCode);
    const data = context.negocioData || {};
    if (isBasicPage(data)) return res.status(404).json({ error: 'Las páginas básicas se consultan por su dirección pública.' });
    if (!isAiSampleAvailable(data)) return res.status(404).json({ error: 'Esta muestra no está disponible.' });
    return res.json({ title: data.schema.aiPage.title, document: samplePageDocument(data.schema.aiPage, data.schema.brand?.logo) });
  } catch (error) {
    console.warn('[ai-sample-page]', error?.message || error);
    return res.status(500).json({ error: 'No se pudo cargar la muestra.' });
  }
});

const metaSampleSentTracker = createMetaSampleSentTracker({
  db,
  postEvent: event => postMetaConversionEvent({ ...event, timeoutMs: 10_000 }),
  buildEventData: async ({ negocioId, negocio, source }) => {
    const leadCtx = await resolveLeadByIdentity({ leadId: negocio.leadId, phone: negocio.leadPhone });
    const lead = leadCtx?.leadRef ? (await leadCtx.leadRef.get()).data() || {} : {};
    return {
      userData: buildMetaUserData({
        leadId: leadCtx?.leadId || negocio.leadId,
        phone: leadCtx?.phoneDigits || negocio.leadPhone,
        email: negocio.contactEmail || '',
        name: lead.nombre || '',
      }),
      customData: compactMetaCustomData({
        source, lead_id: leadCtx?.leadId || negocio.leadId,
        negocio_id: negocioId, slug: negocio.slug,
        sample_flow_mode: 'ai', channel: 'whatsapp_crm',
        ...buildLeadMetaAttributionCustomData(lead),
      }),
    };
  },
});

async function deliverAiSample(negocio) {
  if (isBasicPage(negocio)) throw new Error('Una página básica no admite entrega ni seguimiento de muestras.');
  const currentJob = (await db.collection('Negocios').doc(negocio.id).get()).data()?.aiSampleJob;
  if (currentJob?.id !== negocio.aiSampleJob?.id || currentJob?.state !== 'sending') throw new Error('La entrega de esta muestra no está autorizada.');
  const sampleUrl = buildAiSamplePublicUrl(resolveSiteSlug(negocio));
  if (!sampleUrl || !isAiSampleAvailable(negocio)) throw new Error('La muestra todavía no está lista.');
  const leadCtx = await resolveLeadByIdentity({ leadId: negocio.leadId, phone: negocio.leadPhone });
  if (!leadCtx?.leadRef) throw new Error('No se pudo resolver el contacto de la muestra.');
  if (negocio.source === 'whatsapp_sample_agent') {
    const lead = (await leadCtx.leadRef.get()).data() || {};
    if (lead.sampleAgent?.deliveryPaused || lead.stopSequences || lead.humanControl || lead.salesBrainHumanControl || lead.archived || lead.archivedAt) throw new Error('La entrega automática fue pausada para este contacto.');
  }
  await recordWebSalesEvent({ leadRef: leadCtx.leadRef, leadId: leadCtx.leadId, type: WEB_SALES_EVENTS.SAMPLE_GENERATED, source: 'crm', metadata: { negocioId: negocio.id, slug: negocio.slug, idempotencyKey: `sample_generated_${negocio.id}${negocio.regenerationId ? `_${negocio.regenerationId}` : ''}` } }).catch((error) => console.warn('[ai-sample] evento de generación:', error?.message));
  const alreadyDelivered = negocio.aiSampleLastSentHash === negocio.schema.aiPage.inputHash;
  if (!alreadyDelivered) {
    if (negocio.aiSampleIntroSentHash !== negocio.schema.aiPage.inputHash) {
      await sendWhatsappFallbackMessage({
        leadId: leadCtx.leadId, phoneDigits: negocio.leadPhone,
        message: negocio.sampleDeliveryIntro || '¡Tu muestra ya está lista! 🎉\n\nTe comparto el enlace en el siguiente mensaje. Revísala con calma y cuéntame qué te gustaría ajustar. 👇',
      });
      await db.collection('Negocios').doc(negocio.id).update({ aiSampleIntroSentHash: negocio.schema.aiPage.inputHash });
    }
    await sendWhatsappFallbackMessage({
      leadId: leadCtx.leadId, phoneDigits: negocio.leadPhone,
      message: sampleUrl,
    });
    const sentAt = new Date();
    await metaSampleSentTracker.recordDelivery({
      negocioRef: db.collection('Negocios').doc(negocio.id),
      inputHash: negocio.schema.aiPage.inputHash, sampleUrl, sentAt,
      source: negocio.source || 'ai_sample_delivery',
    });
    await leadCtx.leadRef.set({ sampleLinkSentAt: sentAt, sampleLinkSentUrl: sampleUrl, webLinkSentAt: sentAt, etiquetas: admin.firestore.FieldValue.arrayUnion('MuestraLista', 'WebLinkSent', 'SampleLinkSent') }, { merge: true }).catch((error) => console.warn('[ai-sample] estado del contacto:', error?.message));
  }
  await metaSampleSentTracker.send(db.collection('Negocios').doc(negocio.id))
    .catch(error => console.warn('[meta-capi/sample-sent] envío pendiente:', error?.message || error));
  if (negocio.source === 'whatsapp_sample_agent') {
    await leadCtx.leadRef.update({ 'sampleAgent.enabled': false, 'sampleAgent.status': 'completed', 'sampleAgent.updatedAt': new Date() });
  }
  await recordProposalDelivery(db, leadCtx.leadRef, negocio.regenerationId);
  await recordWebSalesEvent({ leadRef: leadCtx.leadRef, leadId: leadCtx.leadId, type: WEB_SALES_EVENTS.SAMPLE_SENT, source: 'crm', metadata: { negocioId: negocio.id, slug: negocio.slug, sampleUrl, isFunnelSample: true, idempotencyKey: `sample_sent_${negocio.id}${negocio.regenerationId ? `_${negocio.regenerationId}` : ''}` } }).catch((error) => console.warn('[ai-sample] evento de entrega:', error?.message));
  await scheduleAiSampleFollowup({ leadRef: leadCtx.leadRef, schedule: scheduleSequenceForLead });
}

const aiSampleJobOptions = () => ({ db, bucket: admin.storage().bucket(), sendReady: deliverAiSample });

async function queueConversationSample({ leadRef, leadId, lead, input }) {
  input = { ...input, regenerationId: input.regenerationId || lead.sampleAgent?.regenerationId || '', designDirection: input.designDirection || lead.sampleAgent?.designDirection || '' };
  const phone = normalizePhoneDigits(lead.telefono || input.contactWhatsapp);
  if (!phone) throw new Error('El contacto no tiene teléfono válido.');
  const context = await resolveNegocioByIdentity({ leadId, phoneDigits: phone });
  const current = context.negocioData || {};
  if (current.leadId && current.leadId !== leadId) throw new Error('El negocio pertenece a otro contacto.');
  const ref = context.negocioRef || (lead.sampleAgent?.negocioId ? db.collection('Negocios').doc(lead.sampleAgent.negocioId) : db.collection('Negocios').doc());
  const slug = current.slug || await ensureUniqueSlug(input.companyInfo);
  const now = new Date();
  const patch = {
    ...input, slug, leadId, leadPhone: phone, contactWhatsapp: phone,
    sampleGenerator: AI_SAMPLE_VERSION, designVersion: AI_SAMPLE_VERSION,
    reviewBeforeSend: input.reviewBeforeSend === true || lead.sampleAgent?.reviewBeforeSend === true,
    businessObjective: input.businessObjective, sampleFlowType: 'funnel', suppressDefaultFollowups: true,
    source: 'whatsapp_sample_agent', sampleSubmittedAt: now, updatedAt: now, createdAt: current.createdAt || now,
    sampleDeliveryIntro: input.regenerationId ? String(lead.sampleAgent?.deliveryMessage || '').replace(/\{\{negocio\}\}/g, () => input.companyInfo).slice(0, 2800) : '',
    reusableAiAssets: input.regenerationId ? [] : (current.schema?.aiPage?.assets || []).filter((asset) => asset.visualKey).map(({ url, visualKey }) => ({ url, visualKey })).slice(0, 3),
  };
  await leadRef.update({ 'sampleAgent.negocioId': ref.id });
  await ensureSampleOpenTracking({ id: ref.id, ...current, ...patch }, { slug, leadId, leadPhone: phone });
  const queued = await queueAiSampleJob(db, ref, patch);
  await leadRef.set({
    briefWeb: { ...input, companyName: input.companyInfo, objective: input.businessObjective, slug },
    sampleSubmittedAt: now, sampleLastNegocioId: ref.id,
    sampleFlow: { enabled: true, phone, submittedAt: now, lastNegocioId: ref.id, expiresAt: new Date(now.getTime() + Math.max(1, Number(process.env.SAMPLE_WINDOW_DAYS || 14)) * 86400_000), source: 'whatsapp_sample_agent' },
  }, { merge: true });
  // The job is durable; the existing minute worker starts it after the acknowledgement.
  return { negocioId: ref.id, slug, queued: queued.queued, ready: queued.ready === true, sampleUrl: buildAiSamplePublicUrl(slug) };
}

const loadSampleSalesKnowledge = createSampleSalesKnowledgeLoader(db);
configureOpenAiUsage(db);
registerSampleProgressRoutes(app, { db, readUser: (req) => readAiSampleUser(req, { admin, db }), generate: queueConversationSample, resume: (leadId, user) => sampleReactivation.activate(leadId, user, { generateWhenReady: false }), cancelSequences: (leadId) => cancelAllSequences(leadId) });
const prepareSampleLogo = createSampleLogoPreparer({ bucket: admin.storage().bucket() });
const extractSampleBrief = (params) => extractConversationBrief({ ...params, prepareLogo: prepareSampleLogo });
registerBasicPageRoutes(app, {
  db, readUser: (req) => readAiSampleUser(req, { admin, db }),
  resolveBusiness: resolveNegocioByIdentity, extract: extractSampleBrief,
  readDocument: createPresentationContextReader({ bucket: admin.storage().bucket() }),
  createSlug: ensureUniqueSlug,
  uploadLogo: (base64, slug, kind = 'logo') => uploadBase64Image({ base64, folder: `web-assets/${slug.toLowerCase()}`, filenamePrefix: `basic_${kind}_${randomUUID()}` }),
  queue: queueBasicPageJob,
  run: (negocioRef) => runBasicPageJob({ db, bucket: admin.storage().bucket(), negocioRef }),
});
registerSamplePackageRoutes(app, { db, bucket: admin.storage().bucket(), readUser: (req) => readAiSampleUser(req, { admin, db }), invalidate: () => loadSampleSalesKnowledge.invalidate() });
const closingStore = createClosingConfigStore(db);
const welcomeRecovery = createSampleWelcomeRecovery({ db, store: closingStore, send: sendMessageToLead });
const pauseSalesAutomation = ref => Promise.all([closingAgent.pause(ref), welcomeRecovery.cancel(ref)]);
const readChatDocument = createPresentationContextReader({ bucket: admin.storage().bucket(), mode: 'chat' });
const closingAgent = createClosingAgent({ readDocument: readChatDocument, db, store: closingStore, bucket: admin.storage().bucket(), send: sendMessageToLead, sendImage: sendImageToLead, sendAudio: sendAudioUrlToLead,
  preparePayment: (leadId, body) => planDepositService.prepare(leadId, body), sendPayment: (leadId, id) => planDepositService.send(leadId, id),
  cancelSequences: leadId => cancelAllSequences(leadId), transcribe: createSampleAudioTranscriber({ bucket: admin.storage().bucket() }) });
const closingFulfillment = createClosingFulfillment({ db, store: closingStore, bucket: admin.storage().bucket(), send: sendMessageToLead, sendImage: sendImageToLead, cancelSequences: leadId => cancelAllSequences(leadId) });
configurePlanDepositFulfillment(closingFulfillment.enqueue);
registerClosingRoutes(app, { db, bucket: admin.storage().bucket(), store: closingStore, agent: closingAgent, welcomeRecovery, readUser: req => readAiSampleUser(req, { admin, db }) });
setClosingConversationHandler({ ...closingAgent, pause: pauseSalesAutomation, isSending: id => closingAgent.isSending(id) || welcomeRecovery.isSending(id) });

const sampleConversationAgent = createSampleConversationAgent({
  preparePayment: (leadId, body) => planDepositService.prepare(leadId, body),
  sendPayment: (leadId, id, options) => planDepositService.send(leadId, id, options),
  onWelcomeSent: welcomeRecovery.enroll, onInbound: welcomeRecovery.cancelInTransaction,
  extract: extractSampleBrief, readDocument: readChatDocument,
  loadConversationContext: createSampleConversationContextLoader({ readDocument: readChatDocument, transcribe: createSampleAudioTranscriber({ bucket: admin.storage().bucket() }) }),
  sendPackage: createSamplePackageSender({ db, bucket: admin.storage().bucket(), sendAudio: sendAudioUrlToLead, sendImage: sendImageToLead, sendText: sendMessageToLead }),
  loadSalesKnowledge: loadSampleSalesKnowledge, db, send: sendMessageToLead, generate: queueConversationSample,
  transcribe: createSampleAudioTranscriber({ bucket: admin.storage().bucket() }),
  sendFlowAudio: createSampleFlowAudioSender({ db, bucket: admin.storage().bucket(), sendAudio: sendAudioUrlToLead }),
  loadAudioOptions: () => loadSampleFlowAudioOptions(db),
});
const businessUnitStore = createBusinessUnitStore({ db });
registerManualConversationRoute(app, { db, resolveLead: resolveLeadByIdentity,
  readUnit: id => businessUnitStore.get(id, { fresh: true }), canAccess: canGenerateAiSample,
  readUser: req => readAiSampleUser(req, { admin, db }) });
let businessUnitChannels;
const businessUnitAgent = createBusinessUnitAgent({ readDocument: readChatDocument, db, store: businessUnitStore,
  interpret: createVenboDemoInterpreter({ fallback: interpretBusinessUnitTurn }),
  send: input => businessUnitChannels.send(input), sendMedia: input => businessUnitChannels.sendMedia(input), transcribe: createSampleAudioTranscriber({ bucket: admin.storage().bucket() }) });
businessUnitChannels = createBusinessUnitChannels({ db, store: businessUnitStore, agent: businessUnitAgent,
  sharedSend: sendMessageToLead,
  sessionSend: (id, target, text) => {
    if (!getUnitSessionState(id).connected) throw Object.assign(Error('El WhatsApp de la unidad no está conectado.'), { code: 'WA_NOT_CONNECTED' });
    return sendUnitSessionText(id, target, text);
  },
  sessionMediaSend: (id, target, media) => {
    if (!getUnitSessionState(id).connected) throw Object.assign(Error('El WhatsApp de la unidad no está conectado.'), { code: 'WA_NOT_CONNECTED' });
    return sendUnitSessionMedia(id, target, media);
  },
  sharedMediaSend: (leadId, media) => media.mediaType === 'audio' ? sendAudioUrlToLead(leadId, media.mediaUrl, { ptt: media.ptt !== false, forwarded: false }) : sendMediaUrlToLead(leadId, media),
  persistShared: ({ leadId, unitId, text }) => asBusinessUnitMessage({ businessUnitId: unitId, channelId: 'shared', routing: true }, () => sendMessageToLead(leadId, text)),
  downloadMedia: async (raw, unitId, parsed) => {
    const body = normalizeMessageContent(raw.message) || {};
    const media = body.imageMessage || body.audioMessage || body.videoMessage || body.documentMessage;
    if (Number(media?.fileLength || 0) > 20 * 1024 * 1024) return '';
    const data = await downloadMediaMessage(raw, 'buffer', {});
    if (data.length > 20 * 1024 * 1024) return '';
    const file = admin.storage().bucket().file(`crm-unit-media/${unitId}/${randomUUID()}`);
    await file.save(data, { resumable: false, contentType: parsed.mimetype || 'application/octet-stream' });
    return (await file.getSignedUrl({ action: 'read', expires: Date.now() + 365 * 86400000 }))[0];
  },
});
setBusinessUnitHandler(businessUnitChannels);
registerBusinessUnitAudioRoutes(app, { db, bucket: admin.storage().bucket(), store: businessUnitStore, readUser: req => readAiSampleUser(req, { admin, db }) });
async function maybeSendBusinessUnitMedia(req, leadId, media) {
  if (!leadId) return null;
  const ref = db.collection('leads').doc(String(leadId)), lead = (await ref.get()).data();
  if (!lead?.activeBusinessUnitId || lead.activeBusinessUnitId === 'web') return null;
  const user = await readAiSampleUser(req, { admin, db });
  if (!canGenerateAiSample(user, lead)) throw Object.assign(Error('No tienes acceso a este contacto.'), { status: user ? 403 : 401 });
  if (lead.archived || lead.archivedAt || lead.isArchived) throw Error('Restaura el contacto antes de enviar.');
  const unit = await businessUnitStore.get(lead.activeBusinessUnitId, { fresh: true });
  if (!unit) throw Error('Unidad no encontrada.');
  await businessUnitAgent.manualMedia({ leadRef: ref, unit, media, userId: user.uid });
  return { success: true, businessUnitId: unit.id };
}

registerBusinessUnitRoutes(app, { db, store: businessUnitStore, agent: businessUnitAgent, readUser: req => readAiSampleUser(req, { admin, db }),
  sessions: { state: getUnitSessionState, connect: connectUnitSession, disconnect: logoutUnitSession } });
const sampleReactivation = registerSampleReactivationRoutes(app, { readDocument: readChatDocument, db, onWelcomeSent: welcomeRecovery.enroll, extract: extractSampleBrief, generate: queueConversationSample, loadAudioOptions: () => loadSampleFlowAudioOptions(db), sendFlowAudio: createSampleFlowAudioSender({ db, bucket: admin.storage().bucket(), sendAudio: sendAudioUrlToLead }), readUser: (req) => readAiSampleUser(req, { admin, db }), transcribe: createSampleAudioTranscriber({ bucket: admin.storage().bucket() }), send: sendMessageToLead, cancelSequences: (leadId) => cancelAllSequences(leadId) });
setSampleConversationHandler(sampleConversationAgent.receive);
registerSampleAgentAudioRoutes(app, { db, bucket: admin.storage().bucket(), readUser: (req) => readAiSampleUser(req, { admin, db }) });
const sampleRecoveryService = registerSampleRecoveryRoutes(app, {
  db, readUser: (req) => readAiSampleUser(req, { admin, db }), extract: extractSampleBrief,
  readBusiness: async (leadId, lead) => {
    const business = (await resolveNegocioByIdentity({ leadId, phoneDigits: normalizePhoneDigits(lead.telefono || '') })).negocioData || {};
    if (business.leadId && business.leadId !== leadId) throw Object.assign(new Error('El negocio pertenece a otro contacto.'), { status: 403 });
    return business;
  },
  transcribe: createSampleAudioTranscriber({ bucket: admin.storage().bucket() }),
  sendAudio: createSampleFlowAudioSender({ db, bucket: admin.storage().bucket(), sendAudio: sendAudioUrlToLead }),
  send: sendMessageToLead, generate: queueConversationSample, cancelSequences: (leadId) => cancelAllSequences(leadId),
});
registerSampleFunnelRoutes(app, {
  bucket: admin.storage().bucket(),
  send: sendMessageToLead,
  prepareLogo: prepareSampleLogo,
  db, readUser: (req) => readAiSampleUser(req, { admin, db }), cancelSequences: (leadId) => cancelAllSequences(leadId),
  resolveLead: async (identity) => { const result = await resolveLeadByIdentity({ leadId: identity.includes('@') ? identity : '', phone: normalizePhoneDigits(identity) }); return result?.leadId ? { id: result.leadId } : null; },
  reactivate: async (leadId, user, settings) => {
    const preview = await sampleRecoveryService.preview({ leadId, mode: 'audio', promotion: settings.promotion, designDirection: settings.designDirection }, user);
    return sampleRecoveryService.execute({ leadId, draftId: preview.draftId }, user);
  },
  controlJob: async (leadId, action, user) => {
    const leadRef = db.collection('leads').doc(leadId);
    const lead = (await leadRef.get()).data() || {};
    if (!canGenerateAiSample(user, lead)) throw Object.assign(Error('No tienes acceso a este contacto.'), { status: 403 });
    const context = await resolveNegocioByIdentity({ negocioId: lead.sampleAgent?.negocioId || '', leadId, phoneDigits: normalizePhoneDigits(lead.telefono || '') });
    if (!context.negocioRef) throw Object.assign(Error('No hay una muestra pendiente.'), { status: 404 });
    return controlAiSampleJob({ db, negocioRef: context.negocioRef, leadRef, action });
  },
  renew: async (leadId, user, settings) => {
    const message = `${settings.renewalMessage}${settings.applyPromotionToRenewal && settings.promotion ? `\n\n${settings.promotion}` : ''}`;
    const preview = await sampleRecoveryService.preview({ leadId, mode: 'renew', reviewBeforeSend: true, designDirection: settings.designDirection, deliveryMessage: message }, user);
    return sampleRecoveryService.execute({ leadId, draftId: preview.draftId }, user);
  },
});

app.post('/api/crm/lead-business/sample-agent', async (req, res) => {
  const user = await readAiSampleUser(req, { admin, db });
  if (!user) return res.status(401).json({ error: 'Inicia sesión para activar el asistente.' });
  const leadId = String(req.body?.leadId || '').trim();
  const enabled = req.body?.enabled;
  if (!leadId || leadId.includes('/') || typeof enabled !== 'boolean') return res.status(400).json({ error: 'Faltan contacto y estado del asistente.' });
  if (enabled && !process.env.OPENAI_API_KEY) return res.status(503).json({ error: 'Falta configurar OPENAI_API_KEY en el servidor.' });
  try {
    if (enabled) return res.json(await (req.body.startWithWelcome === true ? sampleReactivation.startWelcome(leadId, user) : sampleReactivation.activate(leadId, user)));
    const ref = db.collection('leads').doc(leadId);
    await db.runTransaction(async (tx) => {
      const snap = await tx.get(ref);
      if (!snap.exists) throw Object.assign(new Error('Contacto no encontrado.'), { status: 404 });
      const lead = snap.data();
      if (!canGenerateAiSample(user, lead)) throw Object.assign(new Error('No tienes acceso a este contacto.'), { status: 403 });
      if (enabled && !agentCanReply({ ...lead, sampleAgent: { enabled: true } })) throw Object.assign(new Error('Libera la atención humana o el bloqueo del contacto antes de activar el asistente.'), { status: 409 });
      if (enabled && lead.sampleAgent?.status === 'generating') throw Object.assign(new Error('La muestra ya se está generando.'), { status: 409 });
      const reset = !lead.sampleAgent || lead.sampleAgent.status === 'completed';
      tx.update(ref, {
        ...(reset ? { sampleAgent: { enabled, mode: WEBSITE_SALES_MODE, sales: {}, version: randomUUID(), status: enabled ? 'collecting' : 'paused', history: [], images: [], brief: {}, confirmationHash: '', updatedAt: new Date() } } : {
          'sampleAgent.version': randomUUID(),
          'sampleAgent.enabled': enabled, 'sampleAgent.status': enabled ? 'collecting' : 'paused', 'sampleAgent.updatedAt': new Date(), 'sampleAgent.error': '', 'sampleAgent.confirmationHash': '', 'sampleAgent.deliveryPaused': !enabled,
        }),
      });
    });
    if (enabled && typeof cancelAllSequences === 'function') await cancelAllSequences(leadId);
    const sampleAgent = (await ref.get()).data()?.sampleAgent || {};
    res.json({ success: true, sampleAgent });
  } catch (error) {
    res.status(error.status || 500).json({ error: error.message || 'No se pudo actualizar el asistente.' });
  }
});

app.post('/api/crm/lead-business/create-sample', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    summary = {},
  } = req.body || {};
  const useAiSample = summary?.sampleGenerator === AI_SAMPLE_VERSION;
  const aiUser = useAiSample ? await readAiSampleUser(req, { admin, db }) : null;
  if (useAiSample && !aiUser) return res.status(401).json({ error: 'Inicia sesión para generar la muestra con IA.' });

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }
  if (!summary || typeof summary !== 'object') {
    return res.status(400).json({ error: 'Falta summary.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({
      leadId,
      phone: normalizePhoneDigits(phone || summary.contactWhatsapp || ''),
    });
    if (!leadCtx?.leadRef || !leadCtx?.leadId) {
      return res.status(404).json({ error: 'No se pudo resolver el lead.' });
    }

    const leadSnap = leadCtx.leadSnap || await leadCtx.leadRef.get();
    const leadData = leadSnap.exists ? leadSnap.data() || {} : {};
    if (useAiSample && !canGenerateAiSample(aiUser, leadData)) return res.status(403).json({ error: 'No tienes acceso para generar muestras de este contacto.' });
    const expectedPhone = normalizePhoneDigits(
      phone || summary.contactWhatsapp || leadCtx.phoneDigits || leadData.telefono || ''
    );
    if (!expectedPhone) {
      return res.status(400).json({ error: 'No se pudo resolver teléfono para la muestra.' });
    }

    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: expectedPhone,
    });
    const currentNegocio = negocioCtx.negocioData || {};
    if (useAiSample && currentNegocio.leadId && currentNegocio.leadId !== leadCtx.leadId) return res.status(403).json({ error: 'El negocio no corresponde a este contacto.' });
    if (['queued', 'running', 'sending'].includes(currentNegocio.aiSampleJob?.state)) {
      return res.status(202).json({ success: true, queued: true, negocioId: negocioCtx.negocioId, slug: currentNegocio.slug, negocio: serializeNegocio(negocioCtx.negocioId, currentNegocio) });
    }
    const now = new Date();
    const currentSlug = String(currentNegocio.slug || '').trim();
    const requestedSlug = String(summary.slug || '').trim();
    let finalSlug = currentSlug;
    if (requestedSlug && requestedSlug !== currentSlug) {
      finalSlug = await ensureUniqueSlug(requestedSlug);
    }
    if (!finalSlug) {
      const fallbackSlug = String(
        summary.companyName || currentNegocio.companyInfo || leadData.nombre || `muestra-${expectedPhone}`
      ).trim();
      finalSlug = await ensureUniqueSlug(fallbackSlug);
    }

    let uploadedLogoURL = '';
    let uploadedPhotos = [];
    try {
      const assets = summary?.assets || {};
      const logoCrop = summary?.logoCrop || {};
      if (logoCrop?.sourceUrl) {
        const croppedLogo = await cropRemoteImageToDataUrl(logoCrop.sourceUrl, logoCrop);
        if (croppedLogo) {
          uploadedLogoURL = await uploadBase64Image({
            base64: croppedLogo,
            folder: `web-assets/${finalSlug.toLowerCase()}`,
            filenamePrefix: 'logo_crop',
          });
        }
      }
      if (assets.logo) {
        uploadedLogoURL = await uploadBase64Image({
          base64: assets.logo,
          folder: `web-assets/${finalSlug.toLowerCase()}`,
          filenamePrefix: 'logo',
        });
      }
      if (Array.isArray(assets.images)) {
        for (let i = 0; i < Math.min(assets.images.length, 3); i += 1) {
          const base64 = assets.images[i];
          if (!base64) continue;
          const imageUrl = await uploadBase64Image({
            base64,
            folder: `web-assets/${finalSlug.toLowerCase()}`,
            filenamePrefix: `photo_${i + 1}`,
          });
          if (imageUrl) uploadedPhotos.push(imageUrl);
        }
      }
    } catch (assetError) {
      console.warn('[crm/create-sample] error subiendo assets:', assetError?.message || assetError);
    }

    const fallbackPhotos = Array.isArray(summary.photoURLs)
      ? summary.photoURLs.map((item) => String(item || '').trim()).filter(Boolean).slice(0, 3)
      : [];
    if (uploadedPhotos.length === 0) uploadedPhotos = fallbackPhotos;
    if (useAiSample && !Array.isArray(summary.photoURLs) && uploadedPhotos.length === 0 && Array.isArray(currentNegocio.photoURLs)) uploadedPhotos = currentNegocio.photoURLs.slice(0, 3);
    if (uploadedPhotos.length === 0 && !useAiSample) {
      try {
        uploadedPhotos = await getStockPhotoUrls(summary);
      } catch {
        uploadedPhotos = buildUnsplashFeaturedQueries(summary);
      }
    }

    const requestedThemeMode = normalizeSampleThemeMode(
      summary.themeMode || currentNegocio.themeMode || currentNegocio?.schema?.themeMode || 'light'
    );
    const requestedThemeTone = normalizeSampleThemeTone(
      summary.themeTone || currentNegocio.themeTone || currentNegocio?.schema?.themeTone || '',
      requestedThemeMode
    );

    const safeSummary = {
      ...summary,
      companyName: String(summary.companyName || currentNegocio.companyInfo || leadData.nombre || '').trim(),
      businessStory: String(summary.businessStory || summary.description || currentNegocio.businessStory || '').trim(),
      objective: String(summary.objective || currentNegocio.businessObjective || '').trim(),
      keyItems: Array.isArray(summary.keyItems) ? summary.keyItems : [],
      primaryColor: String(summary.primaryColor || currentNegocio.primaryColor || (useAiSample ? '' : '#2563eb')).trim(),
      colorPreference: String(summary.colorPreference || currentNegocio.colorPreference || '').trim().slice(0, 200),
      enhancePhotos: summary.enhancePhotos === true,
      themeMode: requestedThemeMode,
      themeTone: requestedThemeTone,
      contactWhatsapp: normalizePhoneDigits(summary.contactWhatsapp || currentNegocio.contactWhatsapp || expectedPhone),
      contactEmail: String(summary.contactEmail || currentNegocio.contactEmail || '').trim(),
      slug: finalSlug,
      templateId: String(summary.templateId || currentNegocio.templateId || 'info').toLowerCase(),
      logoURL: String(uploadedLogoURL || summary.logoURL || currentNegocio.logoURL || '').trim(),
      photoURLs: uploadedPhotos,
      designVersion: useAiSample ? AI_SAMPLE_VERSION : 'v2',
      sampleGenerator: useAiSample ? AI_SAMPLE_VERSION : 'legacy',
      aiImageCount: Math.max(useAiSample ? 1 : 0, Math.min(3, Math.floor(Number(summary.aiImageCount ?? 3)) || 0)),
      source: 'crm_chat_sample_builder',
    };

    const negocioPatch = {
      leadId: String(leadCtx.leadId || ''),
      leadPhone: expectedPhone,
      contactWhatsapp: safeSummary.contactWhatsapp,
      contactEmail: safeSummary.contactEmail,
      companyInfo: safeSummary.companyName,
      businessStory: safeSummary.businessStory,
      businessObjective: safeSummary.objective,
      keyItems: safeSummary.keyItems,
      primaryColor: safeSummary.primaryColor,
      brandPalette: Array.isArray(summary.brandPalette) ? summary.brandPalette : (currentNegocio.brandPalette || []),
      referenceImageURLs: Array.isArray(summary.referenceImageURLs) ? summary.referenceImageURLs : (currentNegocio.referenceImageURLs || []),
      imageContext: Array.isArray(summary.imageContext) ? summary.imageContext : (currentNegocio.imageContext || []),
      colorPreference: safeSummary.colorPreference,
      enhancePhotos: safeSummary.enhancePhotos,
      themeMode: safeSummary.themeMode,
      themeTone: safeSummary.themeTone,
      designVersion: safeSummary.designVersion,
      sampleGenerator: safeSummary.sampleGenerator,
      aiImageCount: safeSummary.aiImageCount,
      templateId: safeSummary.templateId,
      logoURL: safeSummary.logoURL,
      photoURLs: uploadedPhotos,
      reviewBeforeSend: summary.reviewBeforeSend === true,
      reusableAiAssets: useAiSample ? (currentNegocio.schema?.aiPage?.assets || []).filter((asset) => asset.visualKey).map(({ url, visualKey }) => ({ url, visualKey })).slice(0, 3) : [],
      slug: finalSlug,
      status: useAiSample ? 'Muestra IA pendiente' : 'Sin procesar',
      sampleFlowType: 'funnel',
      suppressDefaultFollowups: true,
      sampleSubmittedAt: now,
      updatedAt: now,
      createdAt: currentNegocio.createdAt || now,
    };

    const finalNegocioRef = negocioCtx.negocioRef || db.collection('Negocios').doc();
    if (!useAiSample) await finalNegocioRef.set(negocioPatch, { merge: true });
    const finalNegocioId = finalNegocioRef.id;

    const windowDays = Math.max(1, Number(process.env.SAMPLE_WINDOW_DAYS || 14));
    const sampleExpiresAt = new Date(now.getTime() + windowDays * 24 * 60 * 60 * 1000);
    const sampleTracking = await ensureSampleOpenTracking(
      { id: finalNegocioId, ...currentNegocio, ...negocioPatch },
      {
        slug: finalSlug,
        leadId: String(leadCtx.leadId || ''),
        leadPhone: expectedPhone,
      }
    ).catch((trackingError) => {
      console.warn('[crm/create-sample] No se pudo preparar link público de muestra:', trackingError?.message || trackingError);
      return null;
    });
    const trackedSampleUrl = String(sampleTracking?.sampleUrl || '').trim();

    await leadCtx.leadRef.set(
      {
        briefWeb: safeSummary,
        sampleFlow: {
          enabled: true,
          phone: expectedPhone,
          submittedAt: now,
          lastNegocioId: finalNegocioId,
          expiresAt: sampleExpiresAt,
          source: 'crm_chat_sample_builder',
        },
        sampleSubmittedAt: now,
        sampleLastNegocioId: finalNegocioId,
        etiquetas: admin.firestore.FieldValue.arrayUnion('MuestraFormularioEnviado'),
        lastMessageAt: now,
      },
      { merge: true }
    );

    const webEvent = await recordWebSalesEvent({
      leadRef: leadCtx.leadRef,
      leadId: leadCtx.leadId,
      type: WEB_SALES_EVENTS.SAMPLE_FORM_COMPLETED,
      source: 'crm',
      timestamp: now,
      metadata: {
        phone: expectedPhone,
        negocioId: finalNegocioId,
        slug: finalSlug,
        step: 2,
        idempotencyKey: `sample_form_completed_${String(leadCtx.leadId || expectedPhone).trim()}`,
      },
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    }).catch((eventError) => {
      console.warn('[crm/create-sample] webSales event:', eventError?.message || eventError);
      return null;
    });
    if (webEvent?.sequenceCancellations?.length) {
      await applyWebSalesSequenceCancellations(leadCtx.leadId, webEvent.sequenceCancellations).catch((cancelError) => {
        console.warn('[crm/create-sample] webSales cancellations:', cancelError?.message || cancelError);
      });
    }

    if (typeof cancelSequences === 'function') {
      await cancelSequences(leadCtx.leadId, [
        'LeadWeb',
        'NuevoLead',
        'NuevoLeadWeb',
        'LeadWhatsapp',
        'WebPromo',
        'leadweb',
        'nuevolead',
        'nuevoleadweb',
        'leadwhatsapp',
        'webpromo',
      ]).catch((cancelError) => {
        console.warn('[crm/create-sample] intake sequence cancellations:', cancelError?.message || cancelError);
      });
    }

    if (useAiSample) {
      const queued = await queueAiSampleJob(db, finalNegocioRef, negocioPatch);
      if (queued.queued) {
        await leadCtx.leadRef.update({ 'sampleAgent.negocioId': finalNegocioId, 'sampleAgent.enabled': false, 'sampleAgent.status': 'generating', 'sampleAgent.deliveryPaused': false, 'sampleAgent.updatedAt': new Date() });
        void runAiSampleJob({ ...aiSampleJobOptions(), negocioRef: finalNegocioRef });
      }
      const latest = (await finalNegocioRef.get()).data() || {};
      return res.status(queued.queued ? 202 : 200).json({ success: true, ...queued, negocioId: finalNegocioId, slug: finalSlug, sampleUrl: trackedSampleUrl, negocio: serializeNegocio(finalNegocioId, latest) });
    }

    let sampleReadySent = false;
    let sampleReadyError = '';
    let sentVia = '';
    try {
      const generatedSchema = await generateCompleteSchema({
        id: finalNegocioId,
        ...currentNegocio,
        ...negocioPatch,
        sampleOpenUrl: trackedSampleUrl,
      });
      const schema = {
        ...generatedSchema,
        themeMode: safeSummary.themeMode,
        themeTone: safeSummary.themeTone,
        designVersion: safeSummary.designVersion,
      };
      await finalNegocioRef.set(
        {
          schema,
          themeMode: safeSummary.themeMode,
          themeTone: safeSummary.themeTone,
          designVersion: safeSummary.designVersion,
          status: 'Procesado',
          processedAt: Timestamp.now(),
          lastGeneratedAt: Timestamp.now(),
          updatedAt: Timestamp.now(),
        },
        { merge: true }
      );
      await recordWebSalesEvent({
        leadRef: leadCtx.leadRef,
        leadId: leadCtx.leadId,
        type: WEB_SALES_EVENTS.SAMPLE_GENERATED,
        source: 'crm',
        timestamp: now,
        metadata: {
          negocioId: finalNegocioId,
          slug: finalSlug,
          idempotencyKey: `sample_generated_${finalNegocioId}`,
        },
      }).catch((eventError) => {
        console.warn('[crm/create-sample] webSales sample_generated:', eventError?.message || eventError);
      });

      if (!trackedSampleUrl) {
        throw new Error('No se pudo construir el enlace trackeado /m/{publicCode}.');
      }
      const sampleUrlToSend = trackedSampleUrl;
      const readyMessage = (
        `¡Tu muestra ya está lista! 🎉\n\n`
        + 'Te comparto el enlace en el siguiente mensaje. 👇\n\n'
        + 'Es una primera propuesta, así que revísala con calma. Si quieres cambiar algo después, lo vemos contigo.'
      );
      await sendWhatsappFallbackMessage({
        leadId: String(leadCtx.leadId || ''),
        phoneDigits: expectedPhone,
        message: readyMessage,
      });
      const sent = await sendWhatsappFallbackMessage({
        leadId: String(leadCtx.leadId || ''), phoneDigits: expectedPhone, message: sampleUrlToSend,
      });
      sentVia = sent?.method || '';
      sampleReadySent = true;

      await finalNegocioRef.set(
        {
          status: 'Web enviada',
          siteSentAt: Timestamp.now(),
          sampleLinkSentAt: Timestamp.now(),
          sampleLinkSentUrl: sampleUrlToSend,
          siteSendMode: 'crm_chat_create_sample',
          updatedAt: Timestamp.now(),
        },
        { merge: true }
      );
      await leadCtx.leadRef.set(
        {
          sampleLinkSentAt: now,
          sampleLinkSentUrl: sampleUrlToSend,
          webLinkSentAt: now,
          etiquetas: admin.firestore.FieldValue.arrayUnion('MuestraLista', 'WebLinkSent', 'SampleLinkSent'),
        },
        { merge: true }
      );
      await recordWebSalesEvent({
        leadRef: leadCtx.leadRef,
        leadId: leadCtx.leadId,
        type: WEB_SALES_EVENTS.SAMPLE_SENT,
        source: 'crm',
        timestamp: now,
        metadata: {
          negocioId: finalNegocioId,
          slug: finalSlug,
          sampleUrl: sampleUrlToSend,
          isFunnelSample: true,
          idempotencyKey: `sample_sent_${finalNegocioId}`,
        },
      }).catch((eventError) => {
        console.warn('[crm/create-sample] webSales sample_sent:', eventError?.message || eventError);
      });
      if (typeof scheduleSequenceForLead === 'function') {
        await scheduleSequenceForLead(
          leadCtx.leadId,
          'Web_SampleNotOpened',
          new Date(),
          { source: 'crm-create-sample-ready' }
        ).catch((sequenceError) => {
          console.warn('[crm/create-sample] Web_SampleNotOpened sequence:', sequenceError?.message || sequenceError);
        });
      }
    } catch (readyError) {
      sampleReadyError = String(readyError?.message || readyError);
      console.warn('[crm/create-sample] No se pudo generar/enviar muestra inmediata:', sampleReadyError);
    }

    if (!sampleReadySent && typeof scheduleSequenceForLead === 'function') {
      await scheduleSequenceForLead(
        leadCtx.leadId,
        'FormSubmitted',
        new Date(),
        { source: 'crm-create-sample' }
      ).catch((sequenceError) => {
        console.warn('[crm/create-sample] FormSubmitted sequence:', sequenceError?.message || sequenceError);
      });
    }

    await trackLeadFormSubmittedEvent({
      leadId: leadCtx.leadId,
      leadPhone: expectedPhone,
      negocioId: finalNegocioId,
      summary: safeSummary,
      source: 'crm_create_sample',
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    }).catch((metaError) => {
      console.warn('[crm/create-sample] meta FormSubmitted:', metaError?.message || metaError);
    });

    const updatedSnap = await finalNegocioRef.get();
    return res.json({
      success: true,
      ok: true,
      leadId: String(leadCtx.leadId || ''),
      negocioId: finalNegocioId,
      slug: finalSlug,
      sampleUrl: trackedSampleUrl,
      sampleReadySent,
      sentVia,
      ...(sampleReadyError ? { sampleReadyError } : {}),
      negocio: serializeNegocio(finalNegocioId, updatedSnap.data() || {}, {
        leadId: leadCtx.leadId,
        phoneDigits: expectedPhone,
      }),
    });
  } catch (error) {
    console.error('[crm/create-sample] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/update', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    plan = '',
    status = '',
    contactEmail = '',
    businessStory = '',
    descripcion = '',
    templateId = '',
    themeMode = '',
    themeTone = '',
    schema = null,
    slug = '',
    planStartAt = '',
    expiresAt = '',
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    if (!negocioCtx.negocioRef || !negocioCtx.negocioData) {
      return res.status(404).json({ error: 'No existe negocio vinculado para este lead.' });
    }

    const startTs = parseDateInputToTimestamp(planStartAt, 'planStartAt');
    const endTs = parseDateInputToTimestamp(expiresAt, 'expiresAt');
    if (startTs && endTs && endTs.toMillis() < startTs.toMillis()) {
      return res.status(400).json({ error: 'La fecha de expiración no puede ser menor al inicio.' });
    }

    const patch = { updatedAt: Timestamp.now() };
    const safePlan = String(plan || '').trim().toLowerCase();
    if (safePlan) patch.plan = safePlan;
    if (String(status || '').trim()) patch.status = String(status || '').trim();
    if (String(contactEmail || '').trim()) patch.contactEmail = String(contactEmail || '').trim();

    const story = String(descripcion || businessStory || '').trim();
    if (story) patch.businessStory = story;
    if (String(templateId || '').trim()) patch.templateId = String(templateId || '').trim();
    if (String(themeMode || '').trim()) {
      patch.themeMode = normalizeSampleThemeMode(themeMode);
      patch.themeTone = normalizeSampleThemeTone(themeTone || negocioCtx.negocioData?.themeTone || negocioCtx.negocioData?.schema?.themeTone || '', patch.themeMode);
    } else if (String(themeTone || '').trim()) {
      patch.themeMode = normalizeSampleThemeMode(negocioCtx.negocioData?.themeMode || negocioCtx.negocioData?.schema?.themeMode || 'light');
      patch.themeTone = normalizeSampleThemeTone(themeTone, patch.themeMode);
    }
    if (String(slug || '').trim()) patch.slug = String(slug || '').trim();
    if (schema && typeof schema === 'object') {
      patch.schema = {
        ...schema,
        ...(patch.themeMode ? { themeMode: patch.themeMode } : {}),
        ...(patch.themeTone ? { themeTone: patch.themeTone } : {}),
      };
    }

    if (startTs) {
      patch.planStartAt = startTs;
      patch.planStartDate = startTs;
    }
    if (endTs) {
      patch.expiresAt = endTs;
      patch.planRenewalDate = endTs;
      patch.planExpiresAt = endTs;
    }

    await negocioCtx.negocioRef.set(patch, { merge: true });
    const updatedSnap = await negocioCtx.negocioRef.get();
    const updatedData = updatedSnap.data() || {};

    return res.json({
      success: true,
      negocio: serializeNegocio(updatedSnap.id, updatedData, {
        leadId: leadCtx.leadId,
        phoneDigits: leadCtx.phoneDigits,
      }),
    });
  } catch (error) {
    console.error('[crm/lead-business/update] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/domain', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    domain = '',
    slug = '',
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    if (!negocioCtx.negocioRef || !negocioCtx.negocioData) {
      return res.status(404).json({ error: 'No existe negocio vinculado para este lead.' });
    }

    const current = negocioCtx.negocioData || {};
    const safeDomain = normalizeDomainInput(domain);
    const safePreviousDomain = normalizeDomainInput(current.dominio || '');
    const safeSlug = String(slug || current.slug || current?.schema?.slug || '').trim();
    const currentPlan = String(current.plan || '').trim().toLowerCase();

    if (safeDomain && currentPlan !== 'premium') {
      return res.status(400).json({ error: 'Solo el plan premium puede usar dominio personalizado.' });
    }
    if (safeDomain && !safeSlug) {
      return res.status(400).json({ error: 'Slug requerido para asignar dominio personalizado.' });
    }

    const changedDomain = safeDomain !== safePreviousDomain;
    const changedSlug = Boolean(safeSlug) && safeSlug !== String(current.slug || '').trim();
    const shouldSync = Boolean(safeDomain || safePreviousDomain);

    if (changedDomain || changedSlug) {
      await negocioCtx.negocioRef.set(
        {
          dominio: safeDomain || null,
          ...(safeSlug ? { slug: safeSlug } : {}),
          updatedAt: Timestamp.now(),
        },
        { merge: true }
      );
    } else if (!shouldSync) {
      return res.json({
        success: true,
        noChange: true,
        negocio: serializeNegocio(negocioCtx.negocioId, current, {
          leadId: leadCtx.leadId,
          phoneDigits: leadCtx.phoneDigits,
        }),
      });
    }

    if (shouldSync) {
      await syncCustomDomain({
        slug: safeSlug,
        domain: safeDomain,
        previousDomain: safePreviousDomain,
      });
    }

    const updatedSnap = await negocioCtx.negocioRef.get();
    return res.json({
      success: true,
      negocio: serializeNegocio(updatedSnap.id, updatedSnap.data() || {}, {
        leadId: leadCtx.leadId,
        phoneDigits: leadCtx.phoneDigits,
      }),
    });
  } catch (error) {
    console.error('[crm/lead-business/domain] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/resend-info', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    message = '',
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    if (!negocioCtx.negocioData) {
      return res.status(404).json({ error: 'No existe negocio vinculado para este lead.' });
    }

    const negocio = negocioCtx.negocioData;
    const targetPhone = normalizePhoneDigits(
      negocio.contactWhatsapp || negocio.leadPhone || leadCtx.phoneDigits || leadCtx.leadData?.telefono || ''
    );
    if (!targetPhone) {
      return res.status(400).json({ error: 'No se encontró teléfono para reenviar información.' });
    }

    const briefUrl = buildInformationFormUrl(targetPhone);
    if (!briefUrl) {
      return res.status(500).json({ error: 'No se pudo construir la URL del formulario.' });
    }

    const finalMessage = String(message || '').trim() || buildBriefInviteMessage({
      companyName: String(negocio.companyInfo || leadCtx.leadData?.nombre || ''),
      briefUrl,
    });

    const sent = await sendWhatsappFallbackMessage({
      leadId: String(leadCtx.leadId || negocio.leadId || ''),
      phoneDigits: targetPhone,
      message: finalMessage,
    });

    return res.json({
      success: true,
      briefUrl,
      sentVia: sent.method,
      target: sent.target,
    });
  } catch (error) {
    console.error('[crm/lead-business/resend-info] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/lead-business/delete', async (req, res) => {
  const {
    leadId = '',
    phone = '',
    negocioId = '',
    force = false,
  } = req.body || {};

  if (!String(leadId || '').trim() && !String(phone || '').trim() && !String(negocioId || '').trim()) {
    return res.status(400).json({ error: 'Falta leadId, phone o negocioId.' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    if (!negocioCtx.negocioRef || !negocioCtx.negocioData) {
      return res.status(404).json({ error: 'No existe negocio vinculado para este lead.' });
    }

    const negocio = negocioCtx.negocioData || {};
    const paidActive = isPaidPlan(negocio.plan) && String(negocio.status || '').toLowerCase() === 'activo';
    if (paidActive && !parseBooleanInput(force, false)) {
      return res.status(409).json({
        error: 'Este negocio tiene plan pagado activo. Confirma eliminación con force=true.',
      });
    }

    const domain = normalizeDomainInput(negocio.dominio || '');
    const slug = String(negocio.slug || negocio?.schema?.slug || '').trim();
    let customDomainCleared = false;
    let archivoDeleted = false;

    if (domain && slug) {
      try {
        await syncCustomDomain({
          slug,
          domain: '',
          previousDomain: domain,
        });
        customDomainCleared = true;
      } catch (error) {
        console.warn('[crm/lead-business/delete] No se pudo limpiar custom domain:', error?.message || error);
      }
    }

    await negocioCtx.negocioRef.delete();

    try {
      await db.collection('ArchivoNegocios').doc(negocioCtx.negocioId).delete();
      archivoDeleted = true;
    } catch (error) {
      console.warn('[crm/lead-business/delete] ArchivoNegocios best-effort falló:', error?.message || error);
    }

    return res.json({
      success: true,
      negocioId: negocioCtx.negocioId,
      customDomainCleared,
      archivoDeleted,
    });
  } catch (error) {
    console.error('[crm/lead-business/delete] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/crm/finance/catalog', async (req, res) => {
  try {
    const onlyActive = parseBooleanInput(req.query?.active, false);
    const maxDocs = Math.max(20, Math.min(1000, Number(req.query?.maxDocs || 300)));

    const snap = await db
      .collection(FINANCE_CATALOG_COLLECTION)
      .orderBy('updatedAt', 'desc')
      .limit(maxDocs)
      .get();

    let items = snap.docs
      .map((docSnap) => serializeFinanceCatalogItem(docSnap.id, docSnap.data() || {}))
      .filter(Boolean);

    if (onlyActive) {
      items = items.filter((item) => item.active !== false);
    }

    return res.json({
      success: true,
      items,
    });
  } catch (error) {
    console.error('[crm/finance/catalog] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/finance/catalog', async (req, res) => {
  const {
    name = '',
    category = '',
    description = '',
    unitPrice = '',
    currency = 'MXN',
    sku = '',
    active = true,
  } = req.body || {};

  try {
    const safeName = String(name || '').trim();
    if (!safeName) {
      return res.status(400).json({ error: 'Falta name.' });
    }

    const safePrice = parseMoneyInput(unitPrice, 'unitPrice', {
      required: true,
      allowZero: true,
      min: 0,
    });
    const safeCategory = String(category || '').trim().slice(0, 120);
    const safeDescription = String(description || '').trim().slice(0, 2000);
    const safeCurrency = String(currency || 'MXN').trim().toUpperCase().slice(0, 8) || 'MXN';
    const safeSku = String(sku || '').trim().slice(0, 60);
    const safeActive = parseBooleanInput(active, true);

    const ref = await db.collection(FINANCE_CATALOG_COLLECTION).add({
      name: safeName,
      category: safeCategory,
      description: safeDescription,
      unitPrice: safePrice,
      currency: safeCurrency,
      sku: safeSku,
      active: safeActive,
      createdAt: Timestamp.now(),
      updatedAt: Timestamp.now(),
    });

    const created = await ref.get();
    return res.status(201).json({
      success: true,
      item: serializeFinanceCatalogItem(created.id, created.data() || {}),
    });
  } catch (error) {
    console.error('[crm/finance/catalog:create] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/finance/catalog/:itemId', async (req, res) => {
  const itemId = String(req.params?.itemId || '').trim();
  if (!itemId) return res.status(400).json({ error: 'Falta itemId.' });

  const {
    name,
    category,
    description,
    unitPrice,
    currency,
    sku,
    active,
  } = req.body || {};

  try {
    const ref = db.collection(FINANCE_CATALOG_COLLECTION).doc(itemId);
    const snap = await ref.get();
    if (!snap.exists) return res.status(404).json({ error: 'Item de catálogo no encontrado.' });

    const patch = { updatedAt: Timestamp.now() };
    if (name !== undefined) patch.name = String(name || '').trim().slice(0, 160);
    if (category !== undefined) patch.category = String(category || '').trim().slice(0, 120);
    if (description !== undefined) patch.description = String(description || '').trim().slice(0, 2000);
    if (unitPrice !== undefined) {
      patch.unitPrice = parseMoneyInput(unitPrice, 'unitPrice', {
        required: true,
        allowZero: true,
        min: 0,
      });
    }
    if (currency !== undefined) {
      patch.currency = String(currency || 'MXN').trim().toUpperCase().slice(0, 8) || 'MXN';
    }
    if (sku !== undefined) patch.sku = String(sku || '').trim().slice(0, 60);
    if (active !== undefined) patch.active = parseBooleanInput(active, true);

    await ref.set(patch, { merge: true });
    const updated = await ref.get();
    return res.json({
      success: true,
      item: serializeFinanceCatalogItem(updated.id, updated.data() || {}),
    });
  } catch (error) {
    console.error('[crm/finance/catalog:update] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.delete('/api/crm/finance/catalog/:itemId', async (req, res) => {
  const itemId = String(req.params?.itemId || '').trim();
  if (!itemId) return res.status(400).json({ error: 'Falta itemId.' });

  try {
    const ref = db.collection(FINANCE_CATALOG_COLLECTION).doc(itemId);
    const snap = await ref.get();
    if (!snap.exists) return res.status(404).json({ error: 'Item de catálogo no encontrado.' });
    await ref.delete();
    return res.json({ success: true, itemId });
  } catch (error) {
    console.error('[crm/finance/catalog:delete] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/crm/finance/overview', async (req, res) => {
  try {
    const fromMs = parseDateRangeBound(req.query?.from);
    const toMs = parseDateRangeBound(req.query?.to, { endOfDay: true });
    const maxServices = Math.max(100, Math.min(2500, Number(req.query?.maxServices || 1200)));
    const maxTransactions = Math.max(100, Math.min(6000, Number(req.query?.maxTransactions || 2000)));

    const [servicesSnap, transactionsSnap] = await Promise.all([
      db.collection(FINANCE_SERVICES_COLLECTION).orderBy('updatedAt', 'desc').limit(maxServices).get(),
      db.collection(FINANCE_TRANSACTIONS_COLLECTION).orderBy('occurredAt', 'desc').limit(maxTransactions).get(),
    ]);

    const services = servicesSnap.docs
      .map((docSnap) => serializeFinanceService(docSnap.id, docSnap.data() || {}))
      .filter(Boolean);

    const transactionsRaw = transactionsSnap.docs
      .map((docSnap) => serializeFinanceTransaction(docSnap.id, docSnap.data() || {}))
      .filter(Boolean);

    const transactions = transactionsRaw.filter((item) => {
      const ms = item.occurredAt ? new Date(item.occurredAt).getTime() : 0;
      if (!Number.isFinite(ms) || ms <= 0) return false;
      if (Number.isFinite(fromMs) && ms < fromMs) return false;
      if (Number.isFinite(toMs) && ms > toMs) return false;
      return true;
    });

    const summary = buildFinanceSummary({ services, transactions });

    return res.json({
      success: true,
      range: {
        from: Number.isFinite(fromMs) ? new Date(fromMs).toISOString() : null,
        to: Number.isFinite(toMs) ? new Date(toMs).toISOString() : null,
      },
      summary,
      sampled: {
        services: services.length,
        transactions: transactions.length,
      },
    });
  } catch (error) {
    console.error('[crm/finance/overview] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/crm/finance/pending-balances', async (req, res) => {
  try {
    // Include older sales without updatedAt or a stored pendingAmount, too.
    const snap = await db.collection(FINANCE_SERVICES_COLLECTION)
      .select('leadId', 'leadPhone', 'currency', 'status', 'totalAmount', 'paidAmount', 'pendingAmount')
      .get();
    const items = snap.docs
      .map((snapshot) => serializeFinanceService(snapshot.id, snapshot.data()))
      .filter((item) => item.pendingAmount > 0 && item.status !== 'cancelado')
      .map(({ id, leadId, leadPhone, currency, pendingAmount }) => ({ id, leadId, leadPhone, currency, pendingAmount }));
    res.set('Cache-Control', 'no-store');
    return res.json({ success: true, items });
  } catch (error) {
    console.error('[crm/finance/pending-balances] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/crm/finance/services', async (req, res) => {
  try {
    const page = Math.max(1, Number(req.query?.page || 1));
    const pageSize = Math.max(5, Math.min(200, Number(req.query?.pageSize || 30)));
    const maxDocs = Math.max(100, Math.min(4000, Number(req.query?.maxDocs || 1800)));
    const safeStatusRaw = String(req.query?.status || '').trim().toLowerCase();
    const safeSearch = String(req.query?.search || '').trim().toLowerCase();
    const safeLeadId = String(req.query?.leadId || '').trim();
    const safeLeadPhone = normalizePhoneDigits(req.query?.leadPhone || '');
    const safeNegocioId = String(req.query?.negocioId || '').trim();
    const onlyPending = parseBooleanInput(req.query?.onlyPending, false);

    const snap = await db
      .collection(FINANCE_SERVICES_COLLECTION)
      .orderBy('updatedAt', 'desc')
      .limit(maxDocs)
      .get();

    let items = snap.docs
      .map((docSnap) => serializeFinanceService(docSnap.id, docSnap.data() || {}))
      .filter(Boolean);

    if (safeStatusRaw && safeStatusRaw !== 'all') {
      const normalizedStatus = normalizeFinanceStatus(safeStatusRaw);
      items = items.filter((item) => item.status === normalizedStatus);
    }

    if (safeLeadId) {
      items = items.filter((item) => String(item.leadId || '').trim() === safeLeadId);
    }
    if (safeLeadPhone) {
      items = items.filter((item) => normalizePhoneDigits(item.leadPhone || '') === safeLeadPhone);
    }
    if (safeNegocioId) {
      items = items.filter((item) => String(item.negocioId || '').trim() === safeNegocioId);
    }

    if (onlyPending) {
      items = items.filter((item) => item.pendingAmount > 0 && item.status !== 'cancelado');
    }

    if (safeSearch) {
      items = items.filter((item) => {
        const haystack = [
          item.clientName,
          item.serviceName,
          item.description,
          item.category,
          item.leadPhone,
          item.leadId,
          item.negocioId,
        ]
          .join(' ')
          .toLowerCase();
        return haystack.includes(safeSearch);
      });
    }

    items.sort((a, b) => {
      const aMs = new Date(a.updatedAt || a.createdAt || 0).getTime();
      const bMs = new Date(b.updatedAt || b.createdAt || 0).getTime();
      return bMs - aMs;
    });

    const totalItems = items.length;
    const totalPages = Math.max(1, Math.ceil(totalItems / pageSize));
    const safePage = Math.min(page, totalPages);
    const start = (safePage - 1) * pageSize;
    const pagedItems = items.slice(start, start + pageSize);

    const totals = {
      billed: roundMoney(items.reduce((acc, item) => acc + item.totalAmount, 0)),
      collected: roundMoney(items.reduce((acc, item) => acc + item.paidAmount, 0)),
      pending: roundMoney(items.reduce((acc, item) => acc + item.pendingAmount, 0)),
      advancePending: roundMoney(items.reduce((acc, item) => acc + item.advancePendingAmount, 0)),
      estimatedProfit: roundMoney(items.reduce((acc, item) => acc + item.estimatedProfitAmount, 0)),
    };

    return res.json({
      success: true,
      items: pagedItems,
      totals,
      pagination: {
        page: safePage,
        pageSize,
        totalItems,
        totalPages,
      },
    });
  } catch (error) {
    console.error('[crm/finance/services] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/finance/services', async (req, res) => {
  const {
    clientName = '',
    serviceName = '',
    catalogItemId = '',
    catalogItemName = '',
    category = '',
    description = '',
    leadId = '',
    leadPhone = '',
    negocioId = '',
    currency = 'MXN',
    totalAmount = '',
    advancePercent = 50,
    estimatedCostAmount = 0,
    status = 'pendiente',
    dueDate = '',
    initialPaymentAmount = 0,
    initialPaymentMethod = '',
    initialPaymentNotes = '',
    initialPaymentDate = '',
    createdBy = '',
  } = req.body || {};

  try {
    const safeClientName = String(clientName || '').trim();
    const safeServiceName = String(serviceName || '').trim();
    if (!safeServiceName) {
      return res.status(400).json({ error: 'Falta serviceName.' });
    }
    if (!safeClientName && !String(leadId || '').trim() && !normalizePhoneDigits(leadPhone)) {
      return res.status(400).json({ error: 'Falta clientName o referencia del lead.' });
    }

    const safeTotalAmount = parseMoneyInput(totalAmount, 'totalAmount', {
      required: true,
      allowZero: false,
      min: 0.01,
    });
    const safeAdvancePercent = Math.max(0, Math.min(100, roundMoney(toMoneyNumber(advancePercent, 50))));
    const safeAdvanceAmount = roundMoney(safeTotalAmount * (safeAdvancePercent / 100));
    const safeEstimatedCostAmount = Math.max(
      0,
      parseMoneyInput(estimatedCostAmount, 'estimatedCostAmount', {
        required: false,
        allowZero: true,
        min: 0,
      }) || 0
    );
    const safeStatus = normalizeFinanceStatus(status);
    const safeDueDate = parseDateInputToTimestampOrNull(dueDate, 'dueDate');
    const safeLeadId = String(leadId || '').trim();
    const safeLeadPhone = normalizePhoneDigits(leadPhone);
    const safeNegocioId = String(negocioId || '').trim();
    const safeCatalogItemId = String(catalogItemId || '').trim();
    const safeCatalogItemName = String(catalogItemName || '').trim();
    const safeCurrency = String(currency || 'MXN').trim().toUpperCase().slice(0, 8) || 'MXN';
    const safeCategory = String(category || '').trim().slice(0, 120);
    const safeDescription = String(description || '').trim().slice(0, 2000);
    const safeCreatedBy = String(createdBy || '').trim().slice(0, 120);

    const safeInitialPayment = Math.max(
      0,
      parseMoneyInput(initialPaymentAmount, 'initialPaymentAmount', {
        required: false,
        allowZero: true,
        min: 0,
      }) || 0
    );
    if (safeInitialPayment > safeTotalAmount) {
      return res.status(400).json({ error: 'El anticipo inicial no puede ser mayor al total del servicio.' });
    }
    const initialPaymentAt = parseDateInputToTimestampOrNull(initialPaymentDate, 'initialPaymentDate')
      || Timestamp.now();

    const serviceRef = db.collection(FINANCE_SERVICES_COLLECTION).doc();
    const initialTxRef = safeInitialPayment > 0 ? db.collection(FINANCE_TRANSACTIONS_COLLECTION).doc() : null;

    await db.runTransaction(async (trx) => {
      const basePayload = {
        clientName: safeClientName || safeLeadPhone || safeLeadId || 'Cliente',
        serviceName: safeServiceName,
        catalogItemId: safeCatalogItemId,
        catalogItemName: safeCatalogItemName,
        category: safeCategory,
        description: safeDescription,
        leadId: safeLeadId,
        leadPhone: safeLeadPhone,
        negocioId: safeNegocioId,
        currency: safeCurrency,
        totalAmount: safeTotalAmount,
        advancePercent: safeAdvancePercent,
        advanceAmount: safeAdvanceAmount,
        paidAmount: 0,
        pendingAmount: safeTotalAmount,
        estimatedCostAmount: safeEstimatedCostAmount,
        actualCostAmount: 0,
        status: safeStatus,
        dueDate: safeDueDate,
        createdBy: safeCreatedBy,
        createdAt: Timestamp.now(),
        updatedAt: Timestamp.now(),
      };
      trx.set(serviceRef, basePayload);

      if (initialTxRef) {
        const pendingAfterPayment = Math.max(0, roundMoney(safeTotalAmount - safeInitialPayment));
        const nextStatus = pendingAfterPayment <= 0
          ? 'pagado'
          : safeStatus === 'pendiente'
            ? 'en_proceso'
            : safeStatus;

        trx.set(initialTxRef, {
          type: 'income',
          amount: safeInitialPayment,
          category: 'anticipo',
          paymentMethod: String(initialPaymentMethod || '').trim().slice(0, 80),
          notes: String(initialPaymentNotes || '').trim().slice(0, 1000),
          reference: '',
          serviceId: serviceRef.id,
          serviceName: safeServiceName,
          clientName: safeClientName || safeLeadPhone || safeLeadId || 'Cliente',
          leadId: safeLeadId,
          leadPhone: safeLeadPhone,
          negocioId: safeNegocioId,
          isAdvance: true,
          occurredAt: initialPaymentAt,
          createdBy: safeCreatedBy,
          createdAt: Timestamp.now(),
          updatedAt: Timestamp.now(),
        });

        trx.set(
          serviceRef,
          {
            paidAmount: safeInitialPayment,
            pendingAmount: pendingAfterPayment,
            status: nextStatus,
            lastPaymentAt: initialPaymentAt,
            updatedAt: Timestamp.now(),
          },
          { merge: true }
        );
      }
    });

    const createdServiceSnap = await serviceRef.get();
    const createdService = serializeFinanceService(serviceRef.id, createdServiceSnap.data() || {});

    let initialPayment = null;
    if (initialTxRef) {
      const initialTxSnap = await initialTxRef.get();
      initialPayment = serializeFinanceTransaction(initialTxRef.id, initialTxSnap.data() || {});
    }

    if (createdService?.status === 'pagado') {
      await trackServicePurchaseEvent({
        service: createdService,
        source: initialPayment ? 'finance-service-create-initial-payment' : 'finance-service-create',
        requestContext: {
          ip: req.ip,
          userAgent: req.get('user-agent') || '',
        },
      });
    }

    return res.status(201).json({
      success: true,
      service: createdService,
      ...(initialPayment ? { initialPayment } : {}),
    });
  } catch (error) {
    console.error('[crm/finance/services:create] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/finance/services/:serviceId', async (req, res) => {
  const serviceId = String(req.params?.serviceId || '').trim();
  if (!serviceId) {
    return res.status(400).json({ error: 'Falta serviceId.' });
  }

  try {
    const serviceRef = db.collection(FINANCE_SERVICES_COLLECTION).doc(serviceId);
    const serviceSnap = await serviceRef.get();
    if (!serviceSnap.exists) {
      return res.status(404).json({ error: 'Servicio no encontrado.' });
    }

    const current = serializeFinanceService(serviceSnap.id, serviceSnap.data() || {});
    const body = req.body || {};
    const patch = { updatedAt: Timestamp.now() };

    if (Object.prototype.hasOwnProperty.call(body, 'clientName')) {
      patch.clientName = String(body.clientName || '').trim().slice(0, 120);
    }
    if (Object.prototype.hasOwnProperty.call(body, 'serviceName')) {
      patch.serviceName = String(body.serviceName || '').trim().slice(0, 160);
    }
    if (Object.prototype.hasOwnProperty.call(body, 'catalogItemId')) {
      patch.catalogItemId = String(body.catalogItemId || '').trim();
    }
    if (Object.prototype.hasOwnProperty.call(body, 'catalogItemName')) {
      patch.catalogItemName = String(body.catalogItemName || '').trim().slice(0, 180);
    }
    if (Object.prototype.hasOwnProperty.call(body, 'category')) {
      patch.category = String(body.category || '').trim().slice(0, 120);
    }
    if (Object.prototype.hasOwnProperty.call(body, 'description')) {
      patch.description = String(body.description || '').trim().slice(0, 2000);
    }
    if (Object.prototype.hasOwnProperty.call(body, 'leadId')) {
      patch.leadId = String(body.leadId || '').trim();
    }
    if (Object.prototype.hasOwnProperty.call(body, 'leadPhone')) {
      patch.leadPhone = normalizePhoneDigits(body.leadPhone);
    }
    if (Object.prototype.hasOwnProperty.call(body, 'negocioId')) {
      patch.negocioId = String(body.negocioId || '').trim();
    }
    if (Object.prototype.hasOwnProperty.call(body, 'currency')) {
      patch.currency = String(body.currency || 'MXN').trim().toUpperCase().slice(0, 8) || 'MXN';
    }
    if (Object.prototype.hasOwnProperty.call(body, 'status')) {
      patch.status = normalizeFinanceStatus(body.status);
    }
    if (Object.prototype.hasOwnProperty.call(body, 'dueDate')) {
      patch.dueDate = parseDateInputToTimestampOrNull(body.dueDate, 'dueDate');
    }

    const totalAmountInput = Object.prototype.hasOwnProperty.call(body, 'totalAmount')
      ? parseMoneyInput(body.totalAmount, 'totalAmount', {
          required: true,
          allowZero: false,
          min: 0.01,
        })
      : current.totalAmount;
    const advancePercentInput = Object.prototype.hasOwnProperty.call(body, 'advancePercent')
      ? Math.max(0, Math.min(100, roundMoney(toMoneyNumber(body.advancePercent, current.advancePercent))))
      : current.advancePercent;
    const estimatedCostInput = Object.prototype.hasOwnProperty.call(body, 'estimatedCostAmount')
      ? Math.max(
          0,
          parseMoneyInput(body.estimatedCostAmount, 'estimatedCostAmount', {
            required: true,
            allowZero: true,
            min: 0,
          }) || 0
        )
      : current.estimatedCostAmount;

    if (current.paidAmount > totalAmountInput) {
      return res.status(400).json({
        error: 'El total del servicio no puede ser menor al monto ya cobrado.',
      });
    }

    const nextPending = Math.max(0, roundMoney(totalAmountInput - current.paidAmount));
    const nextAdvanceAmount = roundMoney(totalAmountInput * (advancePercentInput / 100));
    const autoStatus = nextPending <= 0 ? 'pagado' : (patch.status || current.status || 'pendiente');

    patch.totalAmount = totalAmountInput;
    patch.pendingAmount = nextPending;
    patch.advancePercent = advancePercentInput;
    patch.advanceAmount = nextAdvanceAmount;
    patch.estimatedCostAmount = estimatedCostInput;
    patch.status = normalizeFinanceStatus(autoStatus);

    await serviceRef.set(patch, { merge: true });
    const updatedSnap = await serviceRef.get();
    const updatedService = serializeFinanceService(updatedSnap.id, updatedSnap.data() || {});

    if (updatedService?.status === 'pagado' && current.status !== 'pagado') {
      await trackServicePurchaseEvent({
        service: updatedService,
        source: 'finance-service-update',
        requestContext: {
          ip: req.ip,
          userAgent: req.get('user-agent') || '',
        },
      });
    }

    return res.json({
      success: true,
      service: updatedService,
    });
  } catch (error) {
    console.error('[crm/finance/services:update] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.delete('/api/crm/finance/services/:serviceId', async (req, res) => {
  const serviceId = String(req.params?.serviceId || '').trim();
  if (!serviceId) {
    return res.status(400).json({ error: 'Falta serviceId.' });
  }

  try {
    const serviceRef = db.collection(FINANCE_SERVICES_COLLECTION).doc(serviceId);
    const serviceSnap = await serviceRef.get();
    if (!serviceSnap.exists) {
      return res.status(404).json({ error: 'Servicio no encontrado.' });
    }

    const cascade = parseBooleanInput(req.query?.cascade, false);
    const probe = await db
      .collection(FINANCE_TRANSACTIONS_COLLECTION)
      .where('serviceId', '==', serviceId)
      .limit(1)
      .get();

    if (!probe.empty && !cascade) {
      return res.status(409).json({
        error: 'Este servicio tiene movimientos financieros. Usa cascade=true para eliminar todo.',
      });
    }

    let deletedTransactions = 0;
    if (cascade) {
      while (true) {
        const snap = await db
          .collection(FINANCE_TRANSACTIONS_COLLECTION)
          .where('serviceId', '==', serviceId)
          .limit(400)
          .get();
        if (snap.empty) break;

        const batch = db.batch();
        snap.docs.forEach((docSnap) => {
          batch.delete(docSnap.ref);
        });
        deletedTransactions += snap.docs.length;
        await batch.commit();

        if (snap.docs.length < 400) break;
      }
    }

    await serviceRef.delete();

    return res.json({
      success: true,
      serviceId,
      deletedTransactions,
    });
  } catch (error) {
    console.error('[crm/finance/services:delete] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/finance/services/:serviceId/payments', async (req, res) => {
  const serviceId = String(req.params?.serviceId || '').trim();
  if (!serviceId) {
    return res.status(400).json({ error: 'Falta serviceId.' });
  }

  const {
    amount = '',
    paymentMethod = '',
    notes = '',
    reference = '',
    occurredAt = '',
    category = 'cobro_servicio',
    isAdvance = false,
    createdBy = '',
  } = req.body || {};

  try {
    const paymentTimestamp = parseDateInputToTimestampOrNull(occurredAt, 'occurredAt') || Timestamp.now();
    const result = await createFinanceTransaction({
      type: 'income',
      amount,
      category,
      paymentMethod,
      notes,
      reference,
      serviceId,
      occurredAt: paymentTimestamp,
      isAdvance: parseBooleanInput(isAdvance, false),
      createdBy,
      affectService: true,
    });

    if (result?.service?.status === 'pagado') {
      await trackServicePurchaseEvent({
        service: result.service,
        source: 'finance-service-payment',
        requestContext: {
          ip: req.ip,
          userAgent: req.get('user-agent') || '',
        },
      });
    }

    return res.status(201).json({
      success: true,
      ...result,
    });
  } catch (error) {
    console.error('[crm/finance/services:payment] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/crm/finance/transactions', async (req, res) => {
  try {
    const page = Math.max(1, Number(req.query?.page || 1));
    const pageSize = Math.max(5, Math.min(200, Number(req.query?.pageSize || 40)));
    const maxDocs = Math.max(100, Math.min(8000, Number(req.query?.maxDocs || 3000)));
    const safeType = normalizeFinanceType(req.query?.type || '');
    const safeServiceId = String(req.query?.serviceId || '').trim();
    const safeSearch = String(req.query?.search || '').trim().toLowerCase();
    const fromMs = parseDateRangeBound(req.query?.from);
    const toMs = parseDateRangeBound(req.query?.to, { endOfDay: true });

    const snap = await db
      .collection(FINANCE_TRANSACTIONS_COLLECTION)
      .orderBy('occurredAt', 'desc')
      .limit(maxDocs)
      .get();

    let items = snap.docs
      .map((docSnap) => serializeFinanceTransaction(docSnap.id, docSnap.data() || {}))
      .filter(Boolean);

    if (safeType) {
      items = items.filter((item) => item.type === safeType);
    }
    if (safeServiceId) {
      items = items.filter((item) => item.serviceId === safeServiceId);
    }
    if (safeSearch) {
      items = items.filter((item) => {
        const haystack = [
          item.category,
          item.paymentMethod,
          item.notes,
          item.reference,
          item.clientName,
          item.serviceName,
          item.leadPhone,
          item.negocioId,
        ]
          .join(' ')
          .toLowerCase();
        return haystack.includes(safeSearch);
      });
    }

    items = items.filter((item) => {
      const ms = item.occurredAt ? new Date(item.occurredAt).getTime() : 0;
      if (!Number.isFinite(ms) || ms <= 0) return false;
      if (Number.isFinite(fromMs) && ms < fromMs) return false;
      if (Number.isFinite(toMs) && ms > toMs) return false;
      return true;
    });

    items.sort((a, b) => {
      const aMs = new Date(a.occurredAt || a.createdAt || 0).getTime();
      const bMs = new Date(b.occurredAt || b.createdAt || 0).getTime();
      return bMs - aMs;
    });

    const totalItems = items.length;
    const totalPages = Math.max(1, Math.ceil(totalItems / pageSize));
    const safePage = Math.min(page, totalPages);
    const start = (safePage - 1) * pageSize;
    const pagedItems = items.slice(start, start + pageSize);

    const totals = {
      income: roundMoney(items.filter((item) => item.type === 'income').reduce((acc, item) => acc + item.amount, 0)),
      expense: roundMoney(items.filter((item) => item.type === 'expense').reduce((acc, item) => acc + item.amount, 0)),
    };
    totals.net = roundMoney(totals.income - totals.expense);

    return res.json({
      success: true,
      items: pagedItems,
      totals,
      pagination: {
        page: safePage,
        pageSize,
        totalItems,
        totalPages,
      },
    });
  } catch (error) {
    console.error('[crm/finance/transactions] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/crm/finance/transactions', async (req, res) => {
  const {
    type = '',
    amount = '',
    category = '',
    paymentMethod = '',
    notes = '',
    reference = '',
    serviceId = '',
    leadId = '',
    leadPhone = '',
    negocioId = '',
    isAdvance = false,
    occurredAt = '',
    createdBy = '',
    affectService = true,
  } = req.body || {};

  try {
    const occurredTimestamp = parseDateInputToTimestampOrNull(occurredAt, 'occurredAt') || Timestamp.now();
    const result = await createFinanceTransaction({
      type,
      amount,
      category,
      paymentMethod,
      notes,
      reference,
      serviceId,
      leadId,
      leadPhone,
      negocioId,
      isAdvance: parseBooleanInput(isAdvance, false),
      occurredAt: occurredTimestamp,
      createdBy,
      affectService: parseBooleanInput(affectService, true),
    });

    return res.status(201).json({
      success: true,
      ...result,
    });
  } catch (error) {
    console.error('[crm/finance/transactions:create] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

// Enviar mensaje manual
app.post('/api/whatsapp/send-message', async (req, res) => {
  const {
    leadId,
    message,
    replyToWaMessageId = '',
    replyPreview = '',
    replySender = '',
    salesBrainEventId = '',
    salesBrainDecision = '',
    salesBrainSuggestedReply = '',
  } = req.body || {};
  if (!leadId || !message)
    return res.status(400).json({ error: 'Faltan leadId o message' });

  try {
    const leadDoc = await db.collection('leads').doc(leadId).get();
    const unitId = leadDoc.data()?.activeBusinessUnitId;
    if (req.body.businessUnitId && req.body.businessUnitId !== (unitId || 'web')) return res.status(409).json({ error: 'La unidad de la conversación cambió. Revisa el chat antes de enviar.' });
    if (unitId && unitId !== 'web') {
      const user = await readAiSampleUser(req, { admin, db });
      if (!canGenerateAiSample(user, leadDoc.data())) return res.status(user ? 403 : 401).json({ error: 'No tienes acceso a este contacto.' });
      const unit = await businessUnitStore.get(unitId, { fresh: true });
      if (!unit) return res.status(409).json({ error: 'La unidad seleccionada ya no existe.' });
      await businessUnitAgent.manualSend({ leadRef: leadDoc.ref, unit, message, userId: user.uid });
      return res.json({ success: true, businessUnitId: unitId });
    }

    if (leadDoc.exists) {
      const unsafeTargetError = leadDoc.data()?.activeBusinessUnitChannelId === 'dedicated' ? '' : getUnsafeLeadTargetError(String(leadId), leadDoc.data() || {});
      if (unsafeTargetError) {
        return res.status(409).json({ error: unsafeTargetError });
      }
    } else {
      const unsafeIdentifierError = getUnsafeIdentifierTargetError(String(leadId));
      if (unsafeIdentifierError) {
        return res.status(409).json({ error: unsafeIdentifierError });
      }
    }
    await pauseSalesAutomation(db.collection('leads').doc(String(leadId)));
    const result = await asAdvisorMessage(() => sendMessageToLead(leadId, message, {
      replyToWaMessageId,
      replyPreview,
      replySender,
    }));
    const safeSalesBrainEventId = String(salesBrainEventId || '').trim();
    const safeSalesBrainDecision = String(salesBrainDecision || '').trim();
    if (safeSalesBrainEventId && ['accepted', 'edited'].includes(safeSalesBrainDecision)) {
      await recordSellerFeedback({
        leadId,
        eventId: safeSalesBrainEventId,
        decision: safeSalesBrainDecision,
        finalReply: String(message || ''),
        suggestedReply: String(salesBrainSuggestedReply || ''),
        actor: String(req.headers['x-user-email'] || req.headers['x-user-id'] || 'crm'),
      }).catch((feedbackErr) => {
        console.warn('[SalesBrain] feedback:send_message_error', feedbackErr?.message || feedbackErr);
      });
    } else {
      await expireCurrentSuggestion({
        leadId,
        reason: 'manual_reply',
      }).catch((expireErr) => {
        console.warn('[SalesBrain] suggestion:expire_manual_error', expireErr?.message || expireErr);
      });
    }
    return res.json(result);
  } catch (error) {
    console.error('Error enviando WhatsApp:', error);
    return res.status(500).json({ error: error.message });
  }
});

app.post('/api/whatsapp/lead-profile-photo', async (req, res) => {
  const leadId = String(req.body?.leadId || '').trim();
  const phone = String(req.body?.phone || '').trim();
  const resolvedJid = String(req.body?.resolvedJid || '').trim();
  const jid = String(req.body?.jid || '').trim();
  const lidJid = String(req.body?.lidJid || '').trim();
  const target = leadId || phone || resolvedJid || jid || lidJid;

  if (!target) {
    return res.status(400).json({ error: 'Falta leadId o phone.' });
  }

  try {
    const result = await refreshLeadProfilePicture({
      leadId,
      phone,
      resolvedJid,
      jid,
      lidJid,
    });
    return res.json(result);
  } catch (error) {
    const status = error?.code === 'WA_NOT_CONNECTED' || error?.isWaUnavailable ? 503 : 500;
    console.error('[whatsapp/lead-profile-photo] Error:', error?.message || error);
    return res.status(status).json({ error: error?.message || 'No se pudo consultar la foto de WhatsApp.' });
  }
});

app.post('/api/whatsapp/lead-profile-photos', async (req, res) => {
  const leads = Array.isArray(req.body?.leads) ? req.body.leads : [];
  if (leads.length === 0) {
    return res.status(400).json({ error: 'Falta leads.' });
  }

  try {
    const result = await refreshLeadProfilePicturesBatch(leads);
    return res.json(result);
  } catch (error) {
    const status = error?.code === 'WA_NOT_CONNECTED' || error?.isWaUnavailable ? 503 : 500;
    console.error('[whatsapp/lead-profile-photos] Error:', error?.message || error);
    return res.status(status).json({ error: error?.message || 'No se pudieron consultar las fotos de WhatsApp.' });
  }
});

// Acciones de seguimiento de un clic: lista de botones disponibles.
app.get('/api/whatsapp/followup-actions', (_req, res) => {
  try {
    return res.json({ success: true, actions: listFollowupActions() });
  } catch (error) {
    console.error('[followup-actions:list] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

function compactLeadForCopyPrompt(lead = {}) {
  return {
    nombre: String(lead.nombre || lead.name || '').trim().slice(0, 120),
    telefono: String(lead.telefono || lead.phone || '').trim().slice(0, 40),
    estado: String(lead.estado || lead.status || '').trim().slice(0, 80),
    etapa: String(lead.stageName || lead.funnelStageName || lead.etapa || '').trim().slice(0, 80),
    ultimoMensaje: String(
      lead.lastMessage ||
      lead.lastMessageText ||
      lead.ultimoMensaje ||
      ''
    ).trim().slice(0, 500),
    plan: String(lead.plan || lead.planNombre || '').trim().slice(0, 80),
    negocio: String(
      lead.negocioNombre ||
      lead.businessName ||
      lead.negocio?.nombre ||
      ''
    ).trim().slice(0, 120),
  };
}

async function rewriteFollowupMessageWithAi({
  lead = {},
  actionKey = '',
  actionLabel = '',
  currentMessage = '',
} = {}) {
  const safeCurrentMessage = String(currentMessage || '').trim();
  if (!safeCurrentMessage) {
    throw new Error('No hay mensaje base para regenerar.');
  }

  const leadContext = compactLeadForCopyPrompt(lead);
  const messages = [
    {
      role: 'system',
      content: [
        'Actua como copywriter senior de WhatsApp para ventas consultivas B2B/B2C.',
        'Usa principios actuales de neuromarketing, chatmarketing y conversion conversacional: claridad, relevancia, microcompromiso, especificidad, friccion baja, prueba implicita, urgencia honesta y tono humano.',
        'No uses hype, promesas exageradas, lenguaje corporativo, signos excesivos ni emojis si no aportan.',
        'Escribe en espanol latino, natural para WhatsApp, con maximo 420 caracteres.',
        'Debe sentirse como un vendedor profesional que conoce el contexto, no como IA.',
        'Conserva links, telefonos, CLABE, montos, referencias de pago y datos criticos exactamente si aparecen en el mensaje base.',
        'Devuelve solo el mensaje final, sin explicaciones ni comillas.',
      ].join(' '),
    },
    {
      role: 'user',
      content: JSON.stringify({
        objetivo: 'Regenera esta respuesta rapida para aumentar probabilidad de respuesta y avance comercial.',
        actionKey,
        actionLabel,
        contextoLead: leadContext,
        mensajeBase: safeCurrentMessage,
        criterios: [
          'Abrir con nombre si existe.',
          'Ser directo y conversacional.',
          'Cerrar con una pregunta o siguiente paso facil.',
          'Evitar sonar insistente o generico.',
          'Mantener datos sensibles intactos.',
        ],
      }),
    },
  ];

  const model = process.env.OPENAI_COPY_MODEL || process.env.OPENAI_MODEL || 'gpt-4o-mini';
  const rewritten = await chatCompletionCompat({
    model,
    messages,
    max_tokens: 180,
    temperature: 0.72,
  });

  const finalMessage = String(rewritten || '').trim();
  if (!finalMessage) {
    throw new Error('La IA no devolvio una respuesta util.');
  }
  return finalMessage;
}

function normalizePaymentCatalogPrice(item = {}) {
  const centsValue =
    item.priceCents
    ?? item.precioCentavos
    ?? item.amountCents
    ?? item.unitAmountCents
    ?? item.unit_amount;
  const cents = toMoneyNumber(centsValue, 0);
  if (cents > 0) return roundMoney(cents / 100);

  const directPrice = toMoneyNumber(
    item.price
    ?? item.precio
    ?? item.unitPrice
    ?? item.amount
    ?? item.totalAmount
    ?? item.monthlyPrice
    ?? item.oneTimePrice
    ?? item.basePrice
    ?? item.precioBase
    ?? item.precioDesde
    ?? item.startingPrice
    ?? item.minPrice
    ?? item.cost
    ?? item.costo
    ?? item.valor
    ?? item.total
    ?? 0,
    0
  );
  if (directPrice > 0) return roundMoney(directPrice);

  const nestedItems = [
    ...(Array.isArray(item.variants) ? item.variants : []),
    ...(Array.isArray(item.prices) ? item.prices : []),
    ...(Array.isArray(item.options) ? item.options : []),
  ];
  for (const nested of nestedItems) {
    const nestedPrice = normalizePaymentCatalogPrice(nested || {});
    if (nestedPrice > 0) return nestedPrice;
  }

  return 0;
}

function normalizePaymentCatalogImage(item = {}) {
  const imageCandidates = [
    item.imageUrl,
    item.imageURL,
    item.image,
    item.photoUrl,
    item.photoURL,
    item.thumbnail,
    item.thumbnailUrl,
  ];
  const fromArray = Array.isArray(item.images) ? item.images[0] : '';
  const fromUrls = Array.isArray(item.imageUrls) ? item.imageUrls[0] : '';
  return String(imageCandidates.find(Boolean) || fromArray || fromUrls || '').trim();
}

function normalizePaymentCatalogItem(source, item = {}, fallbackId = '') {
  if (!item || typeof item !== 'object') return null;
  const id = String(item.id || item.key || item.slug || item.sku || fallbackId || '').trim();
  const name = String(
    item.name
    || item.nombre
    || item.title
    || item.titulo
    || item.label
    || item.planName
    || item.serviceName
    || item.productName
    || ''
  ).trim();
  const price = normalizePaymentCatalogPrice(item);
  if (!name || price <= 0) return null;

  return {
    id: `${source}:${id || name.toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-+|-+$/g, '')}`,
    source,
    sourceId: id,
    name: name.slice(0, 160),
    description: String(item.description || item.descripcion || item.text || item.summary || '').trim().slice(0, 260),
    category: String(item.category || item.categoria || item.type || '').trim().slice(0, 80),
    price,
    currency: String(item.currency || 'MXN').trim().toUpperCase() || 'MXN',
    imageUrl: normalizePaymentCatalogImage(item),
  };
}

function normalizePaymentCatalogList(source, list = []) {
  const items = Array.isArray(list)
    ? list
    : (list && typeof list === 'object' ? Object.entries(list).map(([key, value]) => ({ id: key, ...(value || {}) })) : []);
  return items
    .map((item, index) => normalizePaymentCatalogItem(source, item, String(index + 1)))
    .filter(Boolean);
}

const planDepositService = registerPlanDepositRoutes(app, {
  db, stripe, paymentsReady: Boolean(STRIPE_CONFIG.webhookSecret), readUser: req => readAiSampleUser(req, { admin, db }), canAccess: canGenerateAiSample,
  loadPlans: async (lead) => {
    const cfg = await closingStore.get();
    const offers = [...cfg.offers.filter(o => offerAvailable(o))];
    if (lead?.closing?.offer && offerAvailable(lead.closing.offer) && !offers.some(o => offerPlanId(o) === offerPlanId(lead.closing.offer))) offers.push(lead.closing.offer);
    const closingPlans = [
      ...(lead?.sampleAgent?.sales ? WEBSITE_PAYMENT_PLANS : []),
      ...offers.map(o => ({ id: offerPlanId(o), name: o.name, totalCents: o.totalCents, closingOffer: o })),
    ];
    const [site, catalog] = await Promise.all([
      db.collection('SiteConfig').doc('catalog').get(),
      db.collection(FINANCE_CATALOG_COLLECTION).orderBy('updatedAt', 'desc').limit(300).get(),
    ]);
    const configured = site.data()?.plans || [];
    const available = (Array.isArray(configured) ? configured : Object.entries(configured).map(([id, plan]) => ({ id, ...plan }))).filter(plan => plan.active !== false && plan.enabled !== false);
    const items = [
      ...normalizePaymentCatalogList('global_plan', available),
      ...normalizePaymentCatalogList('finance_catalog', catalog.docs.map(doc => ({ id: doc.id, ...doc.data() })).filter(item => item.active !== false)),
    ].filter(item => item.currency === 'MXN');
    if (!items.length) return [...closingPlans, ...Object.values(STRIPE_ONE_TIME_PLANS).map(plan => ({ id: plan.id, name: plan.nombre, totalCents: plan.precioCentavos }))];
    return [...closingPlans, ...items.map(item => ({ id: item.id, name: item.name, totalCents: Math.round(item.price * 100) }))];
  },
  resolveBusiness: async (leadId, lead) => {
    const context = await resolveNegocioByIdentity({ leadId, phoneDigits: normalizePhoneDigits(lead.telefono || '') });
    if (context.negocioData?.leadId && context.negocioData.leadId !== leadId) throw Object.assign(Error('El negocio no corresponde al contacto.'), { status: 403 });
    return context.negocioId || '';
  },
  send: sendMessageToLead, sendImage: sendImageToLead,
  renderVoucher: createOxxoVoucherRenderer({ bucket: admin.storage().bucket() }),
  renderSpei: createSpeiPaymentRenderer({ bucket: admin.storage().bucket() }),
});

app.get('/api/whatsapp/payment-catalog', async (req, res) => {
  const { leadId = '', phone = '', negocioId = '' } = req.query || {};

  try {
    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const leadNegocioId = String(
      leadCtx.leadData?.negocioId
      || leadCtx.leadData?.businessId
      || leadCtx.leadData?.negocio?.id
      || ''
    ).trim();
    const negocioCtx = await resolveNegocioByIdentity({
      negocioId: negocioId || leadNegocioId,
      leadId: leadCtx.leadId,
      phoneDigits: leadCtx.phoneDigits,
    });

    const negocioSchema = negocioCtx.negocioData?.schema || {};
    const negocioProducts = normalizePaymentCatalogList(
      'business_product',
      negocioSchema?.products?.items || []
    );
    const negocioServices = normalizePaymentCatalogList(
      'business_service',
      negocioSchema?.services?.items || []
    );

    const catalogSnap = await db.collection('SiteConfig').doc('catalog').get();
    const catalogData = catalogSnap.exists ? catalogSnap.data() || {} : {};
    const globalServices = normalizePaymentCatalogList('global_service', catalogData.services || []);
    const globalPlans = normalizePaymentCatalogList('global_plan', catalogData.plans || []);
    const financeCatalogSnap = await db
      .collection(FINANCE_CATALOG_COLLECTION)
      .orderBy('updatedAt', 'desc')
      .limit(300)
      .get();
    const financeCatalog = normalizePaymentCatalogList(
      'finance_catalog',
      financeCatalogSnap.docs
        .map((docSnap) => ({ id: docSnap.id, ...(docSnap.data() || {}) }))
        .filter((item) => item.active !== false)
    );

    return res.json({
      success: true,
      leadId: leadCtx.leadId || '',
      negocioId: negocioCtx.negocioId || '',
      items: [
        ...negocioProducts,
        ...negocioServices,
        ...globalServices,
        ...globalPlans,
        ...financeCatalog,
      ],
      groups: {
        businessProducts: negocioProducts.length,
        businessServices: negocioServices.length,
        globalServices: globalServices.length,
        globalPlans: globalPlans.length,
        financeCatalog: financeCatalog.length,
      },
    });
  } catch (error) {
    console.error('[payment-catalog] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/whatsapp/followup-actions/rewrite', async (req, res) => {
  const {
    leadId = '',
    actionKey = '',
    actionLabel = '',
    message = '',
  } = req.body || {};
  const safeLeadId = String(leadId || '').trim();
  const safeActionKey = String(actionKey || '').trim();
  const safeMessage = String(message || '').trim();

  if (!safeLeadId || !safeActionKey || !safeMessage) {
    return res.status(400).json({ error: 'Faltan leadId, actionKey o message.' });
  }

  try {
    const leadDoc = await db.collection('leads').doc(safeLeadId).get();
    const leadData = leadDoc.exists
      ? { id: leadDoc.id, ...(leadDoc.data() || {}) }
      : { id: safeLeadId };
    const rewritten = await rewriteFollowupMessageWithAi({
      lead: leadData,
      actionKey: safeActionKey,
      actionLabel,
      currentMessage: safeMessage,
    });

    return res.json({
      success: true,
      actionKey: safeActionKey,
      message: rewritten,
    });
  } catch (error) {
    console.error('[followup-actions/rewrite] Error:', error);
    return res.status(500).json({ error: error.message || 'No se pudo regenerar la respuesta con IA.' });
  }
});

// Genera (y opcionalmente envia) el mensaje de una accion de seguimiento.
// preview=true -> solo devuelve el texto para revisar/editar antes de enviar.
app.post('/api/whatsapp/followup-actions/send', async (req, res) => {
  const {
    leadId,
    actionKey,
    preview = false,
    customMessage = '',
    paymentAmount = '',
    paymentConcept = '',
    paymentCatalogItem = null,
  } = req.body || {};
  const safeLeadId = String(leadId || '').trim();
  const safeActionKey = String(actionKey || '').trim();
  if (!safeLeadId || !safeActionKey) {
    return res.status(400).json({ error: 'Faltan leadId o actionKey.' });
  }

  const isPreview = preview === true || String(preview).toLowerCase() === 'true';

  try {
    const leadDoc = await db.collection('leads').doc(safeLeadId).get();
    const leadData = leadDoc.exists ? { id: leadDoc.id, ...(leadDoc.data() || {}) } : { id: safeLeadId };

    let message = String(customMessage || '').trim();
    let built = null;
    if (!message) {
      built = await buildFollowupMessage(safeActionKey, leadData, {
        req,
        paymentAmount,
        paymentConcept,
        paymentCatalogItem,
      });
      message = built.message;
    }

    if (isPreview) {
      return res.json({
        success: true,
        preview: true,
        actionKey: safeActionKey,
        message,
        linkType: built?.linkType || null,
      });
    }

    // Validacion de destino (igual que /send-message).
    if (leadDoc.exists) {
      const unsafeTargetError = getUnsafeLeadTargetError(safeLeadId, leadDoc.data() || {});
      if (unsafeTargetError) {
        return res.status(409).json({ error: unsafeTargetError });
      }
    } else {
      const unsafeIdentifierError = getUnsafeIdentifierTargetError(safeLeadId);
      if (unsafeIdentifierError) {
        return res.status(409).json({ error: unsafeIdentifierError });
      }
    }

    await pauseSalesAutomation(db.collection('leads').doc(safeLeadId));
    const result = await asAdvisorMessage(() => sendMessageToLead(safeLeadId, message, {}));

    // Deja rastro del seguimiento manual en el lead (para metricas/visibilidad).
    await db.collection('leads').doc(safeLeadId).set({
      lastManualFollowupAt: admin.firestore.FieldValue.serverTimestamp(),
      lastManualFollowupAction: safeActionKey,
    }, { merge: true }).catch(() => {});

    return res.json({ success: true, sent: true, actionKey: safeActionKey, message, result });
  } catch (error) {
    const status = error?.code === 'UNKNOWN_ACTION'
      ? 400
      : (error?.code === 'INVALID_PAYMENT_AMOUNT'
          ? 400
          : (error?.code === 'NO_LINK_AVAILABLE'
              ? 409
              : (error?.code === 'STRIPE_PAYMENT_REFERENCE_FAILED' ? 502 : 500)));
    console.error('[followup-actions/send] Error:', error);
    return res.status(status).json({
      error: error.message || String(error),
      ...(error?.details ? { details: error.details } : {}),
    });
  }
});

// Enviar imagen manual
app.post('/api/whatsapp/send-image', async (req, res) => {
  const { leadId, imageUrl, caption = '' } = req.body || {};
  if (!leadId || !imageUrl) {
    return res.status(400).json({ error: 'Faltan leadId o imageUrl' });
  }

  try {
    const unitResult = await maybeSendBusinessUnitMedia(req, leadId, { mediaType: 'image', mediaUrl: imageUrl, caption });
    if (unitResult) return res.json(unitResult);
    const leadDoc = await db.collection('leads').doc(String(leadId)).get();
    if (leadDoc.exists) {
      const unsafeTargetError = leadDoc.data()?.activeBusinessUnitChannelId === 'dedicated' ? '' : getUnsafeLeadTargetError(String(leadId), leadDoc.data() || {});
      if (unsafeTargetError) {
        return res.status(409).json({ error: unsafeTargetError });
      }
    } else {
      const unsafeIdentifierError = getUnsafeIdentifierTargetError(String(leadId));
      if (unsafeIdentifierError) {
        return res.status(409).json({ error: unsafeIdentifierError });
      }
    }

    await pauseSalesAutomation(db.collection('leads').doc(String(leadId)));
    const result = await asAdvisorMessage(() => sendImageToLead(String(leadId), String(imageUrl), String(caption || '')));
    return res.json(result);
  } catch (error) {
    console.error('Error enviando imagen por WhatsApp:', error);
    return res.status(error.status || 500).json({ error: error.message });
  }
});

app.post('/api/whatsapp/send-media-url', async (req, res) => {
  const {
    leadId,
    mediaType,
    mediaUrl,
    caption = '',
    fileName = '',
    mimeType = '',
  } = req.body || {};

  const safeLeadId = String(leadId || '').trim();
  const safeMediaType = String(mediaType || '').trim().toLowerCase();
  const safeMediaUrl = String(mediaUrl || '').trim();

  if (!safeLeadId || !safeMediaType || !safeMediaUrl) {
    return res.status(400).json({
      error: 'Faltan leadId, mediaType o mediaUrl',
    });
  }

  if (!['image', 'video', 'document', 'pdf'].includes(safeMediaType)) {
    return res.status(400).json({
      error: 'mediaType inválido. Usa: image, video, document o pdf',
    });
  }

  try {
    const unitResult = await maybeSendBusinessUnitMedia(req, leadId, { mediaType: safeMediaType, mediaUrl: safeMediaUrl, caption, fileName, mimeType });
    if (unitResult) return res.json(unitResult);
    const leadDoc = await db.collection('leads').doc(safeLeadId).get();
    if (leadDoc.exists) {
      const unsafeTargetError = getUnsafeLeadTargetError(safeLeadId, leadDoc.data() || {});
      if (unsafeTargetError) {
        return res.status(409).json({ error: unsafeTargetError });
      }
    } else {
      const unsafeIdentifierError = getUnsafeIdentifierTargetError(safeLeadId);
      if (unsafeIdentifierError) {
        return res.status(409).json({ error: unsafeIdentifierError });
      }
    }

    await pauseSalesAutomation(db.collection('leads').doc(safeLeadId));
    const result = await asAdvisorMessage(() => sendMediaUrlToLead(safeLeadId, {
      mediaType: safeMediaType,
      mediaUrl: safeMediaUrl,
      caption: String(caption || ''),
      fileName: String(fileName || ''),
      mimeType: String(mimeType || ''),
    }));
    return res.json(result);
  } catch (error) {
    console.error('Error enviando multimedia por WhatsApp:', {
      leadId: safeLeadId,
      mediaType: safeMediaType,
      mediaUrl: safeMediaUrl,
      fileName: String(fileName || ''),
      mimeType: String(mimeType || ''),
      message: error?.message || String(error),
      stack: error?.stack || null,
    });
    return res.status(error.status || 500).json({ error: error?.message || String(error) });
  }
});

// Reenviar audio por URL (sin subir archivo)
app.post('/api/whatsapp/send-audio-url', async (req, res) => {
  const {
    leadId,
    audioUrl,
    ptt = true,
    forwarded = true,
  } = req.body || {};

  if (!leadId || !audioUrl) {
    return res.status(400).json({ error: 'Faltan leadId o audioUrl' });
  }

  try {
    const unitResult = await maybeSendBusinessUnitMedia(req, leadId, { mediaType: 'audio', mediaUrl: audioUrl, ptt });
    if (unitResult) return res.json(unitResult);
    const leadDoc = await db.collection('leads').doc(String(leadId)).get();
    if (leadDoc.exists) {
      const unsafeTargetError = leadDoc.data()?.activeBusinessUnitChannelId === 'dedicated' ? '' : getUnsafeLeadTargetError(String(leadId), leadDoc.data() || {});
      if (unsafeTargetError) {
        return res.status(409).json({ error: unsafeTargetError });
      }
    } else {
      const unsafeIdentifierError = getUnsafeIdentifierTargetError(String(leadId));
      if (unsafeIdentifierError) {
        return res.status(409).json({ error: unsafeIdentifierError });
      }
    }

    await pauseSalesAutomation(db.collection('leads').doc(String(leadId)));
    const boolFromRequest = (value, fallback = false) => {
      if (typeof value === 'boolean') return value;
      if (typeof value === 'number') return value !== 0;
      const clean = String(value ?? '').trim().toLowerCase();
      if (['1', 'true', 'yes', 'si', 'sí'].includes(clean)) return true;
      if (['0', 'false', 'no'].includes(clean)) return false;
      return fallback;
    };

    const result = await asAdvisorMessage(() => sendAudioUrlToLead(String(leadId), String(audioUrl), {
      ptt: boolFromRequest(ptt, true),
      forwarded: boolFromRequest(forwarded, true),
    }));
    return res.json({ success: true, result });
  } catch (error) {
    console.error('Error reenviando audio por URL:', error);
    return res.status(error.status || 500).json({ error: error.message });
  }
});

// Enviar mensajes masivos (secuencia)
app.post('/api/whatsapp/send-bulk-message', async (req, res) => {
  const { phones, messages } = req.body;
  if (!phones || !Array.isArray(phones) || phones.length === 0 || !messages || !Array.isArray(messages)) {
    return res.status(400).json({ error: 'Faltan phones (array), messages (array)' });
  }

  const results = [];
  for (const phone of phones) {
    try {
      let delayAccum = 0;
      for (const msg of messages) {
        setTimeout(async () => {
          try {
            if (msg.type === 'texto') {
              await sendMessageToLead(phone, msg.contenido);
            } else if (msg.type === 'imagen') {
              const sock = getWhatsAppSock();
              if (!sock) throw new Error('No hay conexión activa con WhatsApp');
              const num = normalizePhoneForWA(phone);
              const jid = `${num}@s.whatsapp.net`;
              await sock.sendMessage(jid, {
                image: { url: msg.contenido },
                caption: msg.caption || ''
              });
            } else if (msg.type === 'audio') {
              await sendAudioMessage(phone, msg.contenido, { ptt: true });
            } else if (msg.type === 'video') {
              const sock = getWhatsAppSock();
              if (!sock) throw new Error('No hay conexión activa con WhatsApp');
              const num = normalizePhoneForWA(phone);
              const jid = `${num}@s.whatsapp.net`;
              await sock.sendMessage(jid, {
                video: { url: msg.contenido },
                caption: msg.caption || ''
              });
            }
          } catch (err) {
            console.error(`Error enviando ${msg.type} a ${phone}:`, err);
          }
        }, delayAccum);
        delayAccum += (msg.delay || 0) * 60 * 1000; // delay en minutos
      }
      results.push({ phone, success: true });
    } catch (error) {
      console.error(`Error programando para ${phone}:`, error);
      results.push({ phone, success: false, error: error.message });
    }
  }

  const successCount = results.filter(r => r.success).length;
  const failCount = results.length - successCount;

  return res.json({
    total: results.length,
    success: successCount,
    failed: failCount,
    results
  });
});
// Enviar secuencia masiva
app.post('/api/whatsapp/send-bulk-sequence', async (req, res) => {
  const { phones, sequenceId } = req.body;
  if (!phones || !Array.isArray(phones) || phones.length === 0 || !sequenceId) {
    return res.status(400).json({ error: 'Faltan phones (array), sequenceId' });
  }

  try {
    const seqDoc = await db.collection('secuencias').doc(sequenceId).get();
    if (!seqDoc.exists) {
      return res.status(404).json({ error: 'Secuencia no encontrada' });
    }
    const sequence = seqDoc.data();
    const messages = sequence.messages || [];

    const results = [];
    for (const phone of phones) {
      try {
        let delayAccum = 0;
        for (const msg of messages) {
          setTimeout(async () => {
            try {
              if (msg.type === 'texto') {
                await sendMessageToLead(phone, msg.contenido);
              } else if (msg.type === 'imagen') {
                const sock = getWhatsAppSock();
                if (!sock) throw new Error('No hay conexión activa con WhatsApp');
                const num = normalizePhoneForWA(phone);
                const jid = `${num}@s.whatsapp.net`;
                await sock.sendMessage(jid, {
                  image: { url: msg.contenido },
                  caption: msg.caption || ''
                });
              } else if (msg.type === 'audio') {
                await sendAudioMessage(phone, msg.contenido, { ptt: true });
              } else if (msg.type === 'video') {
                const sock = getWhatsAppSock();
                if (!sock) throw new Error('No hay conexión activa con WhatsApp');
                const num = normalizePhoneForWA(phone);
                const jid = `${num}@s.whatsapp.net`;
                await sock.sendMessage(jid, {
                  video: { url: msg.contenido },
                  caption: msg.caption || ''
                });
              } else if (msg.type === 'videonota') {
                await sendVideoNote(phone, msg.contenido, msg.seconds || null);
              } else if (msg.type === 'formulario') {
                await sendMessageToLead(phone, msg.contenido);
              }
            } catch (err) {
              console.error(`Error enviando ${msg.type} a ${phone}:`, err);
            }
          }, delayAccum);
          delayAccum += (msg.delay || 0) * 60 * 1000; // delay en minutos
        }
        results.push({ phone, success: true });
      } catch (error) {
        console.error(`Error programando para ${phone}:`, error);
        results.push({ phone, success: false, error: error.message });
      }
    }

    const successCount = results.filter(r => r.success).length;
    const failCount = results.length - successCount;

    return res.json({
      total: results.length,
      success: successCount,
      failed: failCount,
      results
    });
  } catch (error) {
    console.error('Error obteniendo secuencia:', error);
    return res.status(500).json({ error: error.message });
  }
});

// Enviar audio
app.post(
  '/api/whatsapp/send-audio',
  upload.single('audio'),
  async (req, res) => {
    const {
      phone,
      leadId,
      forwarded,
      ptt,
      salesBrainEventId = '',
      salesBrainSuggestedReply = '',
    } = req.body;
    if (!req.file) {
      return res
        .status(400)
        .json({ success: false, error: 'Falta archivo de audio' });
    }
    if (!phone && !leadId) {
      return res
        .status(400)
        .json({ success: false, error: 'Falta phone o leadId' });
    }

    const uploadPath = req.file.path;
    const oggPath = `${uploadPath}.ogg`;
    const parseBool = (value, defaultValue = false) => {
      if (value === undefined || value === null || value === '') return defaultValue;
      if (typeof value === 'boolean') return value;
      return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase());
    };

    if (leadId) {
      const unitLead = (await db.collection('leads').doc(String(leadId)).get()).data();
      if (unitLead?.activeBusinessUnitId && unitLead.activeBusinessUnitId !== 'web') {
        const user = await readAiSampleUser(req, { admin, db });
        if (!canGenerateAiSample(user, unitLead)) {
          try { fs.unlinkSync(uploadPath); } catch {}
          return res.status(user ? 403 : 401).json({ error: 'No tienes acceso a este contacto.' });
        }
      } else await pauseSalesAutomation(db.collection('leads').doc(String(leadId)));
    }
    let target = phone;
    const isPttExplicit = ptt !== undefined && ptt !== null && ptt !== '';
    const shouldPtt = parseBool(ptt, true);
    const shouldForward = parseBool(forwarded, false);

    try {
      if (leadId) {
        const leadDoc = await db.collection('leads').doc(String(leadId)).get();
        if (leadDoc.exists) {
          const unsafeTargetError = leadDoc.data()?.activeBusinessUnitChannelId === 'dedicated' ? '' : getUnsafeLeadTargetError(String(leadId), leadDoc.data() || {});
          if (unsafeTargetError) {
            return res
              .status(409)
              .json({ success: false, error: unsafeTargetError });
          }
        } else {
          const unsafeIdentifierError = getUnsafeIdentifierTargetError(String(leadId));
          if (unsafeIdentifierError) {
            return res
              .status(409)
              .json({ success: false, error: unsafeIdentifierError });
          }
        }
        // Delegar resolución de destino a whatsappService para evitar enviar a IDs @lid convertidos.
        target = String(leadId);
      }
      if (!target) {
        return res
          .status(400)
          .json({ success: false, error: 'Lead sin destino de WhatsApp' });
      }

      let sourcePath = uploadPath;
      let sourceMime = req.file.mimetype || 'audio/ogg; codecs=opus';
      let finalPtt = shouldPtt;

      // Para notas de voz o formatos no compatibles, normalizar a OGG/Opus.
      await new Promise((resolve, reject) => {
        ffmpeg(uploadPath)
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
          .save(oggPath)
          .on('end', resolve)
          .on('error', reject);
      });
      sourcePath = oggPath;
      sourceMime = 'audio/ogg; codecs=opus';
      finalPtt = isPttExplicit ? shouldPtt : true;
      const sourceSizeBytes = fs.statSync(sourcePath).size;
      console.log('[send-audio] Enviando audio convertido', {
        target: String(target),
        ptt: finalPtt,
        mimetype: sourceMime,
        bytes: sourceSizeBytes,
      });
      let sentAudio = null;
      const unitLead = leadId ? (await db.collection('leads').doc(String(leadId)).get()).data() : null;
      if (unitLead?.activeBusinessUnitId && unitLead.activeBusinessUnitId !== 'web') {
        const file = admin.storage().bucket().file(`crm-unit-media/${unitLead.activeBusinessUnitId}/${randomUUID()}.ogg`);
        await file.save(fs.readFileSync(sourcePath), { resumable: false, contentType: sourceMime });
        const mediaUrl = (await file.getSignedUrl({ action: 'read', expires: Date.now() + 365 * 86400000 }))[0];
        await maybeSendBusinessUnitMedia(req, leadId, { mediaType: 'audio', mediaUrl, ptt: finalPtt, mimeType: sourceMime });
      } else {
      sentAudio = await asAdvisorMessage(() => sendUploadedWhatsAppAudio({
        bucket: admin.storage().bucket(), send: sendAudioUrlToLead, target, sourcePath,
        ptt: finalPtt,
        forwarded: shouldForward,
        mimetype: sourceMime,
      }));
      }
      const safeSalesBrainEventId = String(salesBrainEventId || '').trim();
      if (leadId && safeSalesBrainEventId) {
        await recordSellerFeedback({
          leadId: String(leadId || '').trim(),
          eventId: safeSalesBrainEventId,
          decision: 'spoken',
          finalReply: '[Enviado por audio]',
          suggestedReply: String(salesBrainSuggestedReply || ''),
          actor: String(req.headers['x-user-email'] || req.headers['x-user-id'] || 'crm'),
        }).catch((feedbackError) => {
          console.warn('[send-audio] salesBrain feedback:', feedbackError?.message || feedbackError);
        });
      }
      console.log('[send-audio] Audio enviado OK', { target: String(target) });

      try {
        fs.unlinkSync(uploadPath);
      } catch {}
      try {
        fs.unlinkSync(oggPath);
      } catch {}

      return res.json({ success: true, waMessageId: sentAudio?.waMessageId || sentAudio?.key?.id || '',
        ...(sentAudio?.mediaUrl ? { mediaUrl: sentAudio.mediaUrl } : {}) });
    } catch (error) {
      console.error('Error enviando audio:', error);
      try {
        fs.unlinkSync(uploadPath);
      } catch {}
      try {
        fs.unlinkSync(oggPath);
      } catch {}
      return res
        .status(error.status || 500)
        .json({ success: false, error: error.message });
    }
  }
);

// Crear usuario + bienvenida WA
app.post('/api/crear-usuario', async (req, res) => {
  const { email, negocioId } = req.body;
  if (!email || !negocioId)
    return res
      .status(400)
      .json({ error: 'Faltan email o negocioId' });

  try {
    const tempPassword = Math.random().toString(36).slice(-8);
    let userRecord,
      isNewUser = false;
    try {
      userRecord = await admin.auth().getUserByEmail(email);
    } catch {
      userRecord = await admin
        .auth()
        .createUser({ email, password: tempPassword });
      isNewUser = true;
    }

    await db
      .collection('Negocios')
      .doc(negocioId)
      .update({
        ownerUID: userRecord.uid,
        ownerEmail: email,
      });

    const negocioDoc = await db
      .collection('Negocios')
      .doc(negocioId)
      .get();
    const negocio = negocioDoc.data() || {};
    let telefono = toE164(negocio?.leadPhone);
    const urlAcceso = 'https://negociosweb.mx/login';

    let mensaje = `¡Bienvenido a tu panel de administración de tu página web! 👋

🔗 Accede aquí: ${urlAcceso}
📧 Usuario: ${email}
`;
    if (isNewUser)
      mensaje += `🔑 Contraseña temporal: ${tempPassword}\n`;
    else
      mensaje +=
        `🔄 Si no recuerdas tu contraseña, usa "¿Olvidaste tu contraseña?"\n`;

    let fechaCorte = '-';
    const d = negocio.planRenewalDate;
    if (d?.toDate)
      fechaCorte = dayjs(d.toDate()).format('DD/MM/YYYY');
    else if (d instanceof Date)
      fechaCorte = dayjs(d).format('DD/MM/YYYY');
    else if (
      typeof d === 'string' ||
      typeof d === 'number'
    )
      fechaCorte = dayjs(d).format('DD/MM/YYYY');
    mensaje += `\n🗓️ Tu plan termina el día: ${fechaCorte}\n\nPor seguridad, cambia tu contraseña después de ingresar.\n`;

    if (telefono && telefono.length >= 12) {
      try {
        await sendMessageToLead(telefono, mensaje);
      } catch (waError) {
        console.error('[CREAR USUARIO] Error WA:', waError);
      }
    }

    if (!isNewUser)
      await admin.auth().generatePasswordResetLink(email);
    return res.json({
      success: true,
      uid: userRecord.uid,
      email,
    });
  } catch (err) {
    console.error('Error creando usuario:', err);
    return res.status(500).json({ error: err.message });
  }
});

// Marcar como leídos
app.post(
  '/api/whatsapp/mark-read',
  async (req, res) => {
    const { leadId } = req.body;
    if (!leadId)
      return res
        .status(400)
        .json({ error: 'Falta leadId' });
    try {
      await db
        .collection('leads')
        .doc(leadId)
        .update({ unreadCount: 0 });
      return res.json({ success: true });
    } catch (err) {
      console.error('Error mark-read:', err);
      return res.status(500).json({ error: err.message });
    }
  }
);

// Recordatorios manuales por lead (mensaje diferido)
app.post('/api/whatsapp/reminders', async (req, res) => {
  const {
    leadId: inputLeadId = '',
    phone = '',
    leadPhone = '',
    message = '',
    sendAt = '',
  } = req.body || {};

  const phoneInput = String(phone || leadPhone || '').trim();
  const reminderMessage = String(message || '').trim();

  if (!String(inputLeadId || '').trim() && !phoneInput) {
    return res.status(400).json({ error: 'Falta leadId o phone' });
  }
  if (!reminderMessage) {
    return res.status(400).json({ error: 'Falta message' });
  }
  if (reminderMessage.length > 4096) {
    return res.status(400).json({ error: 'El mensaje es demasiado largo (máximo 4096 caracteres).' });
  }

  try {
    const sendAtDate = parseReminderDateTimeInput(sendAt, 'sendAt');
    const nowMs = Date.now();
    if ((sendAtDate.getTime() - nowMs) < 15_000) {
      return res.status(400).json({ error: 'La fecha/hora del recordatorio debe ser al menos 15 segundos en el futuro.' });
    }

    const leadCtx = await resolveLeadByIdentity({
      leadId: inputLeadId,
      phone: phoneInput,
    });

    const finalLeadId = String(leadCtx.leadId || '').trim();
    if (!finalLeadId) {
      return res.status(400).json({ error: 'No se pudo resolver leadId.' });
    }

    const leadRef = leadCtx.leadRef || db.collection('leads').doc(finalLeadId);
    const leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!leadSnap.exists) {
      return res.status(404).json({ error: `Lead no encontrado: ${finalLeadId}` });
    }

    const leadData = leadSnap.data() || {};
    const unsafeTargetError = leadData.activeBusinessUnitChannelId === 'dedicated' ? '' : getUnsafeLeadTargetError(finalLeadId, leadData);
    if (unsafeTargetError) {
      return res.status(409).json({ error: unsafeTargetError });
    }

    if (leadData.activeBusinessUnitId && leadData.activeBusinessUnitId !== 'web') {
      const user = await readAiSampleUser(req, { admin, db });
      if (!canGenerateAiSample(user, leadData)) return res.status(user ? 403 : 401).json({ error: 'No tienes acceso a este contacto.' });
      const unit = await businessUnitStore.get(leadData.activeBusinessUnitId, { fresh: true });
      if (!unit) return res.status(409).json({ error: 'Unidad no encontrada.' });
      const reminder = await businessUnitAgent.scheduleManual({ leadRef, unit, message: reminderMessage, sendAt: sendAtDate, userId: user.uid });
      return res.status(201).json({ success: true, reminder });
    }

    const createdAt = new Date();
    const reminderRef = db.collection('sequenceQueue').doc();
    await reminderRef.set({
      leadId: finalLeadId,
      status: 'pending',
      dueAt: sendAtDate,
      payload: {
        type: 'texto',
        contenido: reminderMessage,
      },
      jobType: 'reminder',
      source: 'manual-reminder',
      idx: 0,
      retry: 0,
      createdAt: Timestamp.fromDate(createdAt),
      reminder: {
        message: reminderMessage,
        requestedLeadId: String(inputLeadId || '').trim(),
        requestedPhone: phoneInput,
        createdBy: String(req.headers['x-user-email'] || req.headers['x-user-id'] || 'crm'),
      },
    });

    return res.status(201).json({
      success: true,
      reminder: {
        id: reminderRef.id,
        leadId: finalLeadId,
        status: 'pending',
        message: reminderMessage,
        sendAt: sendAtDate.toISOString(),
        createdAt: createdAt.toISOString(),
      },
    });
  } catch (error) {
    console.error('[whatsapp/reminders:create] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/whatsapp/reminders', async (req, res) => {
  const { leadId = '', phone = '', status = 'pending' } = req.query || {};

  try {
    const hasLeadIdentity = Boolean(String(leadId || '').trim() || String(phone || '').trim());
    const statusFilter = String(status || 'pending').trim().toLowerCase();

    if (!hasLeadIdentity) {
      const snap = await db.collection('sequenceQueue')
        .where('jobType', '==', 'reminder')
        .limit(500)
        .get();

      const rows = snap.docs
        .map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }))
        .filter((item) => {
          if (statusFilter === 'all') return true;
          return String(item.status || '').toLowerCase() === statusFilter;
        })
        .sort((a, b) => {
          const aDue = a?.dueAt?.toMillis?.() || new Date(a?.dueAt || 0).getTime() || 0;
          const bDue = b?.dueAt?.toMillis?.() || new Date(b?.dueAt || 0).getTime() || 0;
          return aDue - bDue;
        })
        .slice(0, 300)
        .map((item) => ({
          id: item.id,
          leadId: String(item.leadId || ''),
          status: String(item.status || ''),
          message: String(item?.reminder?.message || item?.payload?.contenido || ''),
          sendAt: toIsoOrNull(item.dueAt),
          createdAt: toIsoOrNull(item.createdAt),
          processedAt: toIsoOrNull(item.processedAt),
          error: String(item.error || ''),
        }));

      return res.json({
        success: true,
        leadId: '',
        reminders: rows,
      });
    }

    const leadCtx = await resolveLeadByIdentity({ leadId, phone });
    const finalLeadId = String(leadCtx.leadId || '').trim();
    if (!finalLeadId) {
      return res.status(400).json({ error: 'Falta leadId o phone válido.' });
    }

    const snap = await db.collection('sequenceQueue')
      .where('leadId', '==', finalLeadId)
      .limit(160)
      .get();

    const rows = snap.docs
      .map((docSnap) => ({ id: docSnap.id, ...docSnap.data() }))
      .filter((item) => String(item.jobType || '').toLowerCase() === 'reminder')
      .filter((item) => {
        if (statusFilter === 'all') return true;
        return String(item.status || '').toLowerCase() === statusFilter;
      })
      .sort((a, b) => {
        const aDue = a?.dueAt?.toMillis?.() || new Date(a?.dueAt || 0).getTime() || 0;
        const bDue = b?.dueAt?.toMillis?.() || new Date(b?.dueAt || 0).getTime() || 0;
        return aDue - bDue;
      })
      .slice(0, 60)
      .map((item) => ({
        id: item.id,
        leadId: finalLeadId,
        status: String(item.status || ''),
        message: String(item?.reminder?.message || item?.payload?.contenido || ''),
        sendAt: toIsoOrNull(item.dueAt),
        createdAt: toIsoOrNull(item.createdAt),
        processedAt: toIsoOrNull(item.processedAt),
        error: String(item.error || ''),
      }));

    return res.json({
      success: true,
      leadId: finalLeadId,
      reminders: rows,
    });
  } catch (error) {
    console.error('[whatsapp/reminders:list] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.delete('/api/whatsapp/reminders/:reminderId', async (req, res) => {
  const reminderId = String(req.params?.reminderId || '').trim();
  const { leadId = '', phone = '' } = req.query || {};

  if (!reminderId) {
    return res.status(400).json({ error: 'Falta reminderId' });
  }

  try {
    const ref = db.collection('sequenceQueue').doc(reminderId);
    const snap = await ref.get();
    if (!snap.exists) {
      return res.status(404).json({ error: 'Recordatorio no encontrado.' });
    }

    const data = snap.data() || {};
    if (String(data.jobType || '').toLowerCase() !== 'reminder') {
      return res.status(400).json({ error: 'El job indicado no es un recordatorio.' });
    }

    const resolved = await resolveLeadByIdentity({ leadId, phone });
    const expectedLeadId = String(resolved.leadId || '').trim();
    const jobLeadId = String(data.leadId || '').trim();

    if (expectedLeadId && expectedLeadId !== jobLeadId) {
      return res.status(403).json({ error: 'El recordatorio no pertenece al lead indicado.' });
    }

    if (data.source === 'business-unit') {
      const user = await readAiSampleUser(req, { admin, db });
      const targetLead = (await db.collection('leads').doc(jobLeadId).get()).data();
      if (!canGenerateAiSample(user, targetLead || {})) return res.status(user ? 403 : 401).json({ error: 'No tienes acceso a este contacto.' });
    }

    const currentStatus = String(data.status || '').toLowerCase();
    if (currentStatus !== 'pending') {
      return res.status(409).json({ error: `No se puede cancelar recordatorio en estado ${currentStatus || 'desconocido'}.` });
    }

    await db.runTransaction(async tx => {
      const leadRef = db.collection('leads').doc(jobLeadId);
      const currentJob = (await tx.get(ref)).data();
      const lead = (await tx.get(leadRef)).data();
      const oppRef = data.source === 'business-unit' && /^[a-f0-9]{64}$/.test(data.opportunityId || '') ? db.collection('BusinessUnitOpportunities').doc(data.opportunityId) : null;
      const opp = oppRef ? (await tx.get(oppRef)).data() : null;
      const unitJobRef = oppRef ? db.collection('BusinessUnitJobs').doc(oppRef.id) : null;
      const unitJob = unitJobRef ? (await tx.get(unitJobRef)).data() : null;
      if (unitJob?.sending && opp?.reminderId === reminderId) throw Object.assign(Error('El recordatorio ya se está enviando.'), { status: 409 });

      if (currentJob?.status !== 'pending') throw Object.assign(Error('El recordatorio ya cambió de estado.'), { status: 409 });
      tx.update(ref, { status: 'canceled', processedAt: Timestamp.now(), error: 'Cancelado manualmente' });
      if (opp?.reminderId === reminderId) {
        tx.update(oppRef, { reminderId: '', nextAt: null, revision: (opp.revision || 0) + 1 });
        if (unitJob?.kind === 'reminder') tx.delete(unitJobRef);
      }
      if (lead?.agentReminder?.id === reminderId) tx.update(leadRef, { 'agentReminder.status': 'canceled', 'agentReminder.awaitingDate': false });
    });

    return res.json({ success: true, canceled: true, reminderId, leadId: jobLeadId });
  } catch (error) {
    console.error('[whatsapp/reminders:cancel] Error:', error);
    return res.status(error.status || 500).json({ error: error.message || String(error) });
  }
});

// Forzar secuencia para rescate manual (crea/actualiza lead si falta)
app.post('/api/whatsapp/force-sequence', async (req, res) => {
  const {
    leadId: inputLeadId,
    phone,
    leadPhone,
    trigger: rawTrigger = 'LeadWhatsapp',
    markAsMetaAd = true,
    forceRestart = false,
  } = req.body || {};

  const trigger = String(rawTrigger || '').trim() || 'LeadWhatsapp';
  const phoneInput = String(phone || leadPhone || '').trim();

  if (!inputLeadId && !phoneInput) {
    return res.status(400).json({ error: 'Falta leadId o phone' });
  }
  if (typeof scheduleSequenceForLead !== 'function') {
    return res.status(503).json({ error: 'Scheduler de secuencias no disponible' });
  }

  try {
    const leadCtx = await resolveLeadByIdentity({
      leadId: inputLeadId,
      phone: phoneInput,
    });

    let phoneDigits = normalizePhoneDigits(leadCtx.phoneDigits || phoneInput);
    let finalLeadId = String(leadCtx.leadId || '').trim();
    if (!finalLeadId) {
      return res.status(400).json({ error: 'No se pudo resolver leadId' });
    }

    if (String(inputLeadId || '').trim() && String(inputLeadId || '').trim() !== finalLeadId) {
      console.log(`[force-sequence] lead canonicalizado ${String(inputLeadId || '').trim()} -> ${finalLeadId}`);
    }

    let leadRef = leadCtx.leadRef || db.collection('leads').doc(finalLeadId);
    let leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!phoneDigits) phoneDigits = normalizePhoneDigits(leadSnap.data()?.telefono || '');

    const existingData = leadSnap.exists ? (leadSnap.data() || {}) : {};
    const existingResolvedJid = String(existingData.resolvedJid || '');
    const existingJid = String(existingData.jid || '');
    const candidateJid =
      (existingResolvedJid.includes('@s.whatsapp.net') && existingResolvedJid) ||
      (existingJid.includes('@s.whatsapp.net') && existingJid) ||
      (String(finalLeadId).includes('@s.whatsapp.net') ? String(finalLeadId) : '') ||
      (phoneDigits ? `${phoneDigits}@s.whatsapp.net` : '');

    if (!phoneDigits && !candidateJid) {
      return res.status(400).json({
        error: 'Lead sin teléfono/JID enrutable. Envía phone para rescatarlo.',
      });
    }

    const now = new Date();
    const tags = markAsMetaAd
      ? [trigger, 'RescateManual', 'MetaAds']
      : [trigger, 'RescateManual'];

    const baseLeadPatch = {
      lastMessageAt: now,
      estado: 'nuevo',
      hasActiveSequences: true,
      needsJidResolution: false,
      ...(phoneDigits ? { telefono: phoneDigits } : {}),
      ...(candidateJid ? { jid: candidateJid, resolvedJid: candidateJid } : {}),
      ...(markAsMetaAd
        ? {
            source: 'meta_ads',
            campaign: 'whatsapp_click_to_chat',
            lastInboundFromAd: true,
            lastInboundAt: now,
          }
        : {}),
    };

    if (!leadSnap.exists) {
      await leadRef.set({
        ...baseLeadPatch,
        nombre: '',
        fecha_creacion: now,
        unreadCount: 0,
        etiquetas: tags,
      });
    } else {
      await leadRef.set(
        {
          ...baseLeadPatch,
          etiquetas: admin.firestore.FieldValue.arrayUnion(...tags),
        },
        { merge: true }
      );
    }

    if (forceRestart && typeof cancelSequences === 'function') {
      await cancelSequences(finalLeadId, [trigger]).catch((err) => {
        console.warn('[force-sequence] cancelSequences:', err?.message || err);
      });
    }

    await scheduleSequenceForLead(finalLeadId, trigger, now, {
      allowReschedule: Boolean(forceRestart),
      debug: true,
      source: 'force-sequence',
    });

    await leadRef.set(
      {
        hasActiveSequences: true,
        estado: 'nuevo',
        etiquetas: admin.firestore.FieldValue.arrayUnion(...tags),
      },
      { merge: true }
    );

    return res.json({
      ok: true,
      leadId: finalLeadId,
      trigger,
      createdLead: !leadSnap.exists,
      markAsMetaAd: !!markAsMetaAd,
      forceRestart: !!forceRestart,
    });
  } catch (err) {
    console.error('[force-sequence] Error:', err);
    return res.status(500).json({ error: err.message || String(err) });
  }
});

// Aplicar etapa de embudo: cancela secuencias previas y activa la configurada para la etapa
app.post('/api/whatsapp/apply-stage', async (req, res) => {
  const {
    leadId: inputLeadId,
    phone,
    leadPhone,
    stageId: inputStageId,
    stageName: rawStageName,
    stageKey: rawStageKey,
    stageColor: rawStageColor,
    sequenceTrigger: rawSequenceTrigger,
    stopSequences: rawStopSequences,
    isClosed: rawIsClosed,
    leadStatus: rawLeadStatus,
    clearStage: rawClearStage,
  } = req.body || {};

  const phoneInput = String(phone || leadPhone || '').trim();
  const stageId = String(inputStageId || '').trim();
  const stageNameInput = String(rawStageName || '').trim();
  const stageKeyInput = String(rawStageKey || '').trim();

  if (!inputLeadId && !phoneInput) {
    return res.status(400).json({ error: 'Falta leadId o phone' });
  }
  const parseBool = (value, defaultValue = false) => {
    if (value === undefined || value === null || value === '') return defaultValue;
    if (typeof value === 'boolean') return value;
    return ['1', 'true', 'yes', 'on'].includes(String(value).toLowerCase());
  };

  const boolStopInput = parseBool(rawStopSequences, false);
  const boolClosedInput = parseBool(rawIsClosed, false);
  const clearStage = parseBool(rawClearStage, false);
  if (!clearStage && !stageId && !stageNameInput && !stageKeyInput) {
    return res.status(400).json({ error: 'Falta stageId o stageName' });
  }
  const stageStatusInput = String(rawLeadStatus || '').trim();
  const stageColorInput = String(rawStageColor || '').trim();
  const sequenceTriggerInput = String(rawSequenceTrigger || '').trim();
  const normalizeStageKey = (value) => {
    const slug = slugify(String(value || ''), { lower: true, strict: true });
    if (slug) return slug;
    return String(value || '')
      .trim()
      .toLowerCase()
      .replace(/\s+/g, '_');
  };
  const normalizeStageColor = (value, fallback = '#2563eb') => {
    const raw = String(value || '').trim();
    if (!raw) return fallback;
    if (/^#[0-9a-fA-F]{6}$/.test(raw)) return raw.toLowerCase();
    return fallback;
  };

  try {
    const leadCtx = await resolveLeadByIdentity({
      leadId: inputLeadId,
      phone: phoneInput,
    });

    let phoneDigits = normalizePhoneDigits(leadCtx.phoneDigits || phoneInput);
    let finalLeadId = String(leadCtx.leadId || '').trim();
    if (!finalLeadId) {
      return res.status(400).json({ error: 'No se pudo resolver leadId' });
    }

    if (String(inputLeadId || '').trim() && String(inputLeadId || '').trim() !== finalLeadId) {
      console.log(`[apply-stage] lead canonicalizado ${String(inputLeadId || '').trim()} -> ${finalLeadId}`);
    }

    let leadRef = leadCtx.leadRef || db.collection('leads').doc(finalLeadId);
    let leadSnap = leadCtx.leadSnap || await leadRef.get();
    if (!phoneDigits) phoneDigits = normalizePhoneDigits(leadSnap.data()?.telefono || '');

    let stageDocId = '';
    let stageData = null;
    if (!clearStage && stageId) {
      const stageSnap = await db.collection('funnelStages').doc(stageId).get();
      if (stageSnap.exists) {
        stageDocId = stageSnap.id;
        stageData = stageSnap.data() || {};
      }
    }

    const stageName = clearStage
      ? ''
      : String(stageData?.name || stageNameInput || stageKeyInput || stageId || '').trim();
    const stageKey = clearStage
      ? ''
      : normalizeStageKey(stageData?.key || stageKeyInput || stageName);
    const sequenceTrigger = clearStage
      ? ''
      : String(stageData?.sequenceTrigger || sequenceTriggerInput || '').trim();
    const shouldStopSequences = clearStage
      ? false
      : Boolean(stageData?.stopSequences ?? boolStopInput ?? false);
    const isClosed = clearStage
      ? false
      : Boolean(stageData?.isClosed ?? boolClosedInput ?? false);
    const leadStatus = clearStage
      ? ''
      : String(stageData?.leadStatus || stageStatusInput || '').trim();
    const stageColor = clearStage
      ? ''
      : normalizeStageColor(stageData?.color || stageColorInput || '', '#2563eb');

    if (!clearStage && !stageName && !stageKey) {
      return res.status(400).json({ error: 'No se pudo resolver la etapa' });
    }
    if (!clearStage && sequenceTrigger && typeof scheduleSequenceForLead !== 'function') {
      return res.status(503).json({ error: 'Scheduler de secuencias no disponible' });
    }

    const existingData = leadSnap.exists ? (leadSnap.data() || {}) : {};
    const existingResolvedJid = String(existingData.resolvedJid || '');
    const existingJid = String(existingData.jid || '');
    const candidateJid =
      (existingResolvedJid.includes('@s.whatsapp.net') && existingResolvedJid) ||
      (existingJid.includes('@s.whatsapp.net') && existingJid) ||
      (String(finalLeadId).includes('@s.whatsapp.net') ? String(finalLeadId) : '') ||
      (phoneDigits ? `${phoneDigits}@s.whatsapp.net` : '');

    const now = new Date();

    if (!leadSnap.exists) {
      await leadRef.set({
        nombre: '',
        fecha_creacion: now,
        unreadCount: 0,
        ...(phoneDigits ? { telefono: phoneDigits } : {}),
        ...(candidateJid ? { jid: candidateJid, resolvedJid: candidateJid, needsJidResolution: false } : {}),
      });
      leadSnap = await leadRef.get();
    }

    const currentData = leadSnap.data() || {};
    const activeTriggers = Array.isArray(currentData.secuenciasActivas)
      ? currentData.secuenciasActivas
          .map((item) => String(item?.trigger || '').trim())
          .filter(Boolean)
      : [];
    const hasReachableDestination = Boolean(candidateJid || phoneDigits);

    if (typeof cancelAllSequences === 'function') {
      await cancelAllSequences(finalLeadId).catch((err) => {
        console.warn('[apply-stage] cancelAllSequences:', err?.message || err);
      });
    } else if (typeof cancelSequences === 'function' && activeTriggers.length > 0) {
      await cancelSequences(finalLeadId, activeTriggers).catch((err) => {
        console.warn('[apply-stage] cancelSequences:', err?.message || err);
      });
    }

    const stageTag = clearStage ? 'etapa:leads_nuevos' : `etapa:${stageKey || stageName}`;
    const leadPatch = {
      funnelUpdatedAt: now,
      lastStageChangeAt: now,
      hasActiveSequences: false,
      stopSequences: clearStage ? false : (shouldStopSequences || isClosed),
      etiquetas: admin.firestore.FieldValue.arrayUnion(stageTag, 'Embudo'),
      ...(phoneDigits ? { telefono: phoneDigits } : {}),
      ...(candidateJid ? { jid: candidateJid, resolvedJid: candidateJid, needsJidResolution: false } : {}),
    };

    if (clearStage) {
      leadPatch.etapa = admin.firestore.FieldValue.delete();
      leadPatch.etapaNombre = admin.firestore.FieldValue.delete();
      leadPatch.etapaColor = admin.firestore.FieldValue.delete();
      leadPatch.funnelStageId = admin.firestore.FieldValue.delete();
      if (!String(currentData.estado || '').trim()) {
        leadPatch.estado = 'nuevo';
      }
    } else {
      leadPatch.etapa = stageKey || stageName;
      leadPatch.etapaNombre = stageName || stageKey;
      leadPatch.etapaColor = stageColor;
      if (stageDocId) leadPatch.funnelStageId = stageDocId;

      if (leadStatus) {
        leadPatch.estado = leadStatus;
      } else if (isClosed) {
        leadPatch.estado = 'compro';
      }
    }

    await leadRef.set(leadPatch, { merge: true });

    const nextLeadStatus = !clearStage
      ? String(leadPatch.estado || currentData.estado || '').trim()
      : '';

    if (!clearStage) {
      await trackLeadCustomerEvent({
        leadId: finalLeadId,
        leadPhone: phoneDigits || currentData.telefono || '',
        status: nextLeadStatus,
        stageName,
        stageKey,
        source: 'apply-stage',
        requestContext: {
          ip: req.ip,
          userAgent: req.get('user-agent') || '',
        },
      });

      await trackLeadQualifiedEvent({
        leadId: finalLeadId,
        leadPhone: phoneDigits || currentData.telefono || '',
        status: nextLeadStatus,
        stageName,
        stageKey,
        source: 'apply-stage',
        requestContext: {
          ip: req.ip,
          userAgent: req.get('user-agent') || '',
        },
      });
    }

    let scheduled = false;
    if (!clearStage && sequenceTrigger && !shouldStopSequences && !isClosed && hasReachableDestination) {
      const scheduledSteps = await scheduleSequenceForLead(
        finalLeadId,
        sequenceTrigger,
        now,
        { allowReschedule: true, debug: true, source: 'apply-stage' }
      );
      if (scheduledSteps > 0) {
        await leadRef.set(
          {
            hasActiveSequences: true,
            stopSequences: false,
            etiquetas: admin.firestore.FieldValue.arrayUnion(sequenceTrigger),
          },
          { merge: true }
        );
        scheduled = true;
      } else {
        console.warn(
          `[apply-stage] no se programo secuencia lead=${finalLeadId} stage=${stageDocId || stageKey || stageName} trigger=${sequenceTrigger}`
        );
      }
    } else if (!clearStage && sequenceTrigger && !hasReachableDestination) {
      console.warn(
        `[apply-stage] sin destino enrutable lead=${finalLeadId} stage=${stageDocId || stageKey || stageName} trigger=${sequenceTrigger}`
      );
    }

    return res.json({
      ok: true,
      leadId: finalLeadId,
      stage: {
        id: clearStage ? null : (stageDocId || null),
        name: clearStage ? 'Leads nuevos' : stageName,
        key: clearStage ? 'leads_nuevos' : (stageKey || stageName),
        stopSequences: clearStage ? false : (shouldStopSequences || isClosed),
        isClosed: clearStage ? false : isClosed,
        color: clearStage ? '#60a5fa' : stageColor,
        base: clearStage,
      },
      sequence: {
        trigger: sequenceTrigger || null,
        scheduled,
      },
      canceledPrevious: activeTriggers.length,
    });
  } catch (err) {
    console.error('[apply-stage] Error:', err);
    return res.status(500).json({ error: err.message || String(err) });
  }
});

app.post('/api/web/funnel-event', async (req, res) => {
  try {
    const {
      leadId = '',
      phone = '',
      type = '',
      source = 'form',
      metadata = {},
    } = req.body || {};

    const safeType = String(type || '').trim();
    const allowed = new Set([
      WEB_SALES_EVENTS.SAMPLE_FORM_OPENED,
      WEB_SALES_EVENTS.SAMPLE_FORM_STARTED,
      WEB_SALES_EVENTS.SAMPLE_FORM_COMPLETED,
      WEB_SALES_EVENTS.SAMPLE_OPENED,
      WEB_SALES_EVENTS.SAMPLE_FEEDBACK_RECEIVED,
    ]);
    if (!allowed.has(safeType)) {
      return res.status(400).json({ error: 'Evento de funnel web no permitido desde este endpoint.' });
    }

    const phoneDigits = normalizePhoneDigits(phone || '');
    const leadCtx = await resolveLeadByIdentity({ leadId, phone: phoneDigits });
    if (!leadCtx?.leadRef || !leadCtx?.leadId) {
      return res.status(404).json({ error: 'Lead no encontrado para evento web.' });
    }

    const result = await recordWebSalesEvent({
      leadRef: leadCtx.leadRef,
      leadId: leadCtx.leadId,
      type: safeType,
      source,
      metadata: {
        ...(metadata && typeof metadata === 'object' ? metadata : {}),
        phone: phoneDigits,
      },
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    });
    if (result?.sequenceCancellations?.length) {
      await applyWebSalesSequenceCancellations(leadCtx.leadId, result.sequenceCancellations).catch((cancelError) => {
        console.warn('[web/funnel-event] webSales cancellations:', cancelError?.message || cancelError);
      });
    }
    return res.json({ success: true, ...result });
  } catch (error) {
    console.error('[web/funnel-event] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.get('/api/web/sample-access/:phone', async (req, res) => {
  try {
    const phoneDigits = normalizePhoneDigits(req.params?.phone || '');
    if (!phoneDigits) {
      return res.status(400).json({ error: 'Teléfono inválido.' });
    }

    const leadCtx = await resolveLeadByIdentity({ phone: phoneDigits });
    if (!leadCtx?.leadRef || !leadCtx?.leadId) {
      return res.status(404).json({ error: 'Lead no encontrado para este teléfono.' });
    }

    const leadSnap = leadCtx.leadSnap || await leadCtx.leadRef.get();
    if (!leadSnap.exists) {
      return res.status(404).json({ error: 'Lead no encontrado para este teléfono.' });
    }

    const leadData = leadSnap.data() || {};
    let sampleFlow = (leadData.sampleFlow && typeof leadData.sampleFlow === 'object')
      ? leadData.sampleFlow
      : {};

    const parseSampleExpiry = (value) => {
      if (!value) return null;
      if (value instanceof Date) return value;
      if (typeof value?.toDate === 'function') return value.toDate();
      const parsed = new Date(value);
      return Number.isFinite(parsed.getTime()) ? parsed : null;
    };

    // Auto-habilitar para un lead REAL si no está habilitada o ya expiró, así
    // cualquier enlace que enviemos (secuencias, auto-formulario, reactivación)
    // funciona cuando el cliente lo abre. Apagable con SAMPLE_AUTO_ENABLE=off.
    const autoEnable = String(process.env.SAMPLE_AUTO_ENABLE || '').trim().toLowerCase() !== 'off';
    const currentExpiry = parseSampleExpiry(sampleFlow.expiresAt);
    const isExpired = Boolean(currentExpiry && currentExpiry.getTime() <= Date.now());
    if (autoEnable && (sampleFlow.enabled !== true || isExpired)) {
      const nowDate = new Date();
      const windowDays = Math.max(1, Number(process.env.SAMPLE_WINDOW_DAYS || 14));
      const newExpiry = new Date(nowDate.getTime() + windowDays * 24 * 60 * 60 * 1000);
      const nextSampleFlow = {
        ...sampleFlow,
        enabled: true,
        phone: phoneDigits,
        expiresAt: newExpiry,
        autoEnabledAt: nowDate,
        source: sampleFlow.source || 'auto_access',
      };
      await leadCtx.leadRef.set({ sampleFlow: nextSampleFlow }, { merge: true }).catch((e) => {
        console.warn('[web/sample-access] no se pudo auto-habilitar:', e?.message || e);
      });
      sampleFlow = nextSampleFlow;
      console.log(`[web/sample-access] muestra auto-habilitada para ${leadCtx.leadId} (${phoneDigits})`);
    }

    if (sampleFlow.enabled !== true) {
      return res.status(403).json({ error: 'Este número no tiene muestra habilitada.' });
    }

    const sampleExpiresAt = parseSampleExpiry(sampleFlow.expiresAt);
    if (sampleExpiresAt && sampleExpiresAt.getTime() <= Date.now()) {
      return res.status(403).json({ error: 'La muestra expiró. Solicita un nuevo enlace.' });
    }

    const expectedPhone = normalizePhoneDigits(sampleFlow.phone || leadCtx.phoneDigits || leadData.telefono || '');
    const candidates = new Set(expandPhoneCandidates(phoneDigits));
    if (expectedPhone && !candidates.has(expectedPhone)) {
      return res.status(403).json({ error: 'Este enlace no coincide con la muestra habilitada.' });
    }

    const negocioCtx = await resolveNegocioByIdentity({
      leadId: leadCtx.leadId,
      phoneDigits: expectedPhone || phoneDigits,
    });
    const negocio = negocioCtx.negocioData || {};
    await recordWebSalesEvent({
      leadRef: leadCtx.leadRef,
      leadId: leadCtx.leadId,
      type: WEB_SALES_EVENTS.SAMPLE_FORM_OPENED,
      source: 'form',
      metadata: {
        phone: expectedPhone || phoneDigits,
        negocioId: negocioCtx.negocioId || '',
        sampleUrl: String(sampleFlow.sampleUrl || buildSampleFormUrl(expectedPhone || phoneDigits)),
        idempotencyKey: `sample_form_opened_${String(leadCtx.leadId || expectedPhone || phoneDigits).trim()}`,
      },
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    }).catch((eventError) => {
      console.warn('[web/sample-access] webSales event:', eventError?.message || eventError);
    });

    return res.json({
      success: true,
      allowed: true,
      leadId: String(leadCtx.leadId || ''),
      negocioId: String(negocioCtx.negocioId || ''),
      phone: expectedPhone || phoneDigits,
      sampleUrl: String(sampleFlow.sampleUrl || buildSampleFormUrl(expectedPhone || phoneDigits)),
      sampleExpiresAt: sampleExpiresAt ? sampleExpiresAt.toISOString() : null,
      prefill: {
        companyName: String(negocio.companyInfo || leadData.nombre || ''),
        objective: String(negocio.businessObjective || ''),
        businessStory: String(negocio.businessStory || leadData?.briefWeb?.description || ''),
        keyItems: Array.isArray(negocio.keyItems) ? negocio.keyItems : [],
        primaryColor: String(negocio.primaryColor || '#2563eb'),
        contactEmail: String(negocio.contactEmail || ''),
        contactWhatsapp: normalizePhoneDigits(negocio.contactWhatsapp || negocio.leadPhone || expectedPhone || phoneDigits),
        logoURL: String(negocio.logoURL || ''),
        photoURLs: Array.isArray(negocio.photoURLs) ? negocio.photoURLs : [],
      },
    });
  } catch (error) {
    console.error('[web/sample-access] Error:', error);
    return res.status(500).json({ error: error.message || String(error) });
  }
});

app.post('/api/web/sample-submit', async (req, res) => {
  const requestDebug = {
    leadId: '',
    phone: '',
    negocioId: '',
  };

  try {
    const {
      phone = '',
      leadId = '',
      negocioId = '',
      summary = {},
    } = req.body || {};

    requestDebug.leadId = String(leadId || '').trim();
    requestDebug.phone = String(phone || '').trim();
    requestDebug.negocioId = String(negocioId || '').trim();

    const rawSummary = (summary && typeof summary === 'object') ? summary : null;
    if (!rawSummary) {
      return res.status(400).json({ error: 'Falta summary.' });
    }

    const hasSummarySampleOnReadyTrigger = Object.prototype.hasOwnProperty.call(
      rawSummary,
      'sampleOnReadyTrigger'
    );

    const isFieldValueSentinel = (value) => {
      if (!value || typeof value !== 'object') return false;
      const ctorName = String(value.constructor?.name || '').toLowerCase();
      if (ctorName.includes('fieldvalue') || ctorName.includes('deletetransform')) return true;
      const methodName = String(value?._methodName || '').toLowerCase();
      return methodName.includes('fieldvalue') && methodName.includes('delete');
    };

    const sanitizeSummary = (value, visited = new WeakSet()) => {
      if (value === undefined) return undefined;
      if (value === null) return null;
      if (isFieldValueSentinel(value)) return undefined;
      if (Array.isArray(value)) {
        return value
          .map((item) => sanitizeSummary(item, visited))
          .filter((item) => item !== undefined);
      }
      if (typeof value !== 'object') return value;
      if (visited.has(value)) return undefined;
      visited.add(value);

      const out = {};
      for (const [key, nestedValue] of Object.entries(value)) {
        if (key === 'sampleOnReadyTrigger') continue;
        const cleaned = sanitizeSummary(nestedValue, visited);
        if (cleaned !== undefined) out[key] = cleaned;
      }
      return out;
    };

    const safeSummary = sanitizeSummary(rawSummary);
    if (!safeSummary || typeof safeSummary !== 'object') {
      return res.status(400).json({ error: 'Summary inválido.' });
    }

    const phoneDigits = normalizePhoneDigits(phone || safeSummary.contactWhatsapp || '');
    const leadCtx = await resolveLeadByIdentity({ leadId, phone: phoneDigits });
    if (!leadCtx?.leadRef || !leadCtx?.leadId) {
      return res.status(404).json({ error: 'No se pudo resolver el lead de la muestra.' });
    }

    const leadSnap = leadCtx.leadSnap || await leadCtx.leadRef.get();
    if (!leadSnap.exists) {
      return res.status(404).json({ error: 'Lead no encontrado para esta muestra.' });
    }

    const leadData = leadSnap.data() || {};
    const sampleFlow = (leadData.sampleFlow && typeof leadData.sampleFlow === 'object')
      ? leadData.sampleFlow
      : {};
    if (sampleFlow.enabled !== true) {
      return res.status(403).json({ error: 'Este número no tiene muestra activa.' });
    }

    const sampleExpiresAt = (() => {
      const value = sampleFlow.expiresAt;
      if (!value) return null;
      if (value instanceof Date) return value;
      if (typeof value?.toDate === 'function') return value.toDate();
      const parsed = new Date(value);
      return Number.isFinite(parsed.getTime()) ? parsed : null;
    })();
    if (sampleExpiresAt && sampleExpiresAt.getTime() <= Date.now()) {
      return res.status(403).json({ error: 'La muestra expiró. Solicita un nuevo enlace.' });
    }

    const expectedPhone = normalizePhoneDigits(
      sampleFlow.phone || leadCtx.phoneDigits || leadData.telefono || phoneDigits
    );
    if (!expectedPhone) {
      return res.status(400).json({ error: 'No se pudo resolver teléfono para la muestra.' });
    }

    const allowedCandidates = new Set(expandPhoneCandidates(expectedPhone));
    if (phoneDigits && !allowedCandidates.has(phoneDigits)) {
      return res.status(403).json({ error: 'Este enlace no corresponde a la muestra activa.' });
    }

    let uploadedLogoURL = '';
    let uploadedPhotos = [];
    try {
      const assets = safeSummary?.assets || {};
      const { logo, images = [] } = assets;

      if (logo) {
        uploadedLogoURL = await uploadBase64Image({
          base64: logo,
          folder: `web-assets/${(safeSummary.slug || 'sample').toLowerCase()}`,
          filenamePrefix: 'logo',
        });
      }

      if (Array.isArray(images)) {
        for (let i = 0; i < Math.min(images.length, 3); i += 1) {
          const base64 = images[i];
          if (!base64) continue;
          const imageUrl = await uploadBase64Image({
            base64,
            folder: `web-assets/${(safeSummary.slug || 'sample').toLowerCase()}`,
            filenamePrefix: `photo_${i + 1}`,
          });
          if (imageUrl) uploadedPhotos.push(imageUrl);
        }
      }
    } catch (error) {
      console.warn('[web/sample-submit] error subiendo assets:', error?.message || error);
    }

    const fallbackPhotos = Array.isArray(safeSummary.photoURLs)
      ? safeSummary.photoURLs.map((item) => String(item || '').trim()).filter(Boolean).slice(0, 3)
      : [];
    if (uploadedPhotos.length === 0) {
      uploadedPhotos = fallbackPhotos;
    }
    if (uploadedPhotos.length === 0) {
      try {
        uploadedPhotos = await getStockPhotoUrls(safeSummary);
      } catch {
        uploadedPhotos = buildUnsplashFeaturedQueries(safeSummary);
      }
    }

    const negocioCtx = await resolveNegocioByIdentity({
      negocioId,
      leadId: leadCtx.leadId,
      phoneDigits: expectedPhone,
    });

    const now = new Date();
    const currentNegocio = negocioCtx.negocioData || {};
    const currentSlug = String(currentNegocio.slug || '').trim();
    const requestedSlug = String(safeSummary.slug || '').trim();
    let finalSlug = currentSlug;
    if (requestedSlug && requestedSlug !== currentSlug) {
      finalSlug = await ensureUniqueSlug(requestedSlug);
    }
    if (!finalSlug) {
      const fallbackSlug = String(
        safeSummary.companyName || currentNegocio.companyInfo || `muestra-${expectedPhone}`
      ).trim();
      finalSlug = await ensureUniqueSlug(fallbackSlug);
    }
    const normalizedReadyStageKey = String(sampleFlow.onReadyStageKey || '')
      .trim()
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '_')
      .replace(/^_+|_+$/g, '');
    const readyTrigger = String(sampleFlow.onReadyTrigger || '').trim();

    const negocioPatch = {
      leadId: String(leadCtx.leadId || ''),
      leadPhone: expectedPhone,
      contactWhatsapp: normalizePhoneDigits(safeSummary.contactWhatsapp || currentNegocio.contactWhatsapp || expectedPhone),
      contactEmail: String(safeSummary.contactEmail || currentNegocio.contactEmail || ''),
      companyInfo: String(safeSummary.companyName || currentNegocio.companyInfo || ''),
      businessStory: String(safeSummary.businessStory || safeSummary.description || currentNegocio.businessStory || ''),
      businessObjective: String(safeSummary.objective || currentNegocio.businessObjective || ''),
      keyItems: Array.isArray(safeSummary.keyItems) ? safeSummary.keyItems : (currentNegocio.keyItems || []),
      primaryColor: String(safeSummary.primaryColor || currentNegocio.primaryColor || '#2563eb'),
      templateId: String(safeSummary.templateId || currentNegocio.templateId || 'info').toLowerCase(),
      logoURL: String(uploadedLogoURL || safeSummary.logoURL || currentNegocio.logoURL || ''),
      photoURLs: uploadedPhotos,
      slug: finalSlug,
      status: 'Sin procesar',
      sampleFlowType: 'funnel',
      suppressDefaultFollowups: true,
      sampleSubmittedAt: now,
      updatedAt: now,
      createdAt: currentNegocio.createdAt || now,
    };
    if (readyTrigger) {
      negocioPatch.sampleOnReadyTrigger = readyTrigger;
    }
    if (normalizedReadyStageKey) {
      negocioPatch.sampleOnReadyStageKey = normalizedReadyStageKey;
    }

    const finalNegocioRef = negocioCtx.negocioRef || db.collection('Negocios').doc();
    await finalNegocioRef.set(negocioPatch, { merge: true });
    const finalNegocioId = finalNegocioRef.id;

    const negocioCleanupPatch = {};
    if (!readyTrigger) {
      negocioCleanupPatch.sampleOnReadyTrigger = admin.firestore.FieldValue.delete();
    }
    if (!normalizedReadyStageKey) {
      negocioCleanupPatch.sampleOnReadyStageKey = admin.firestore.FieldValue.delete();
    }
    if (hasSummarySampleOnReadyTrigger) {
      negocioCleanupPatch['summary.sampleOnReadyTrigger'] = admin.firestore.FieldValue.delete();
    }
    if (Object.keys(negocioCleanupPatch).length > 0) {
      await finalNegocioRef.update(negocioCleanupPatch);
    }

    await ensureSampleOpenTracking(
      { id: finalNegocioId, ...currentNegocio, ...negocioPatch },
      {
        slug: finalSlug,
        leadId: String(leadCtx.leadId || ''),
        leadPhone: expectedPhone,
      }
    ).catch((trackingError) => {
      console.warn('[web/sample-submit] No se pudo preparar link público de muestra:', trackingError?.message || trackingError);
    });

    await leadCtx.leadRef.set(
      {
        briefWeb: safeSummary,
        sampleFlow: {
          ...sampleFlow,
          enabled: true,
          phone: expectedPhone,
          submittedAt: now,
          lastNegocioId: finalNegocioId,
        },
        sampleSubmittedAt: now,
        sampleLastNegocioId: finalNegocioId,
        etiquetas: admin.firestore.FieldValue.arrayUnion('MuestraFormularioEnviado'),
        lastMessageAt: now,
      },
      { merge: true }
    );
    const webEvent = await recordWebSalesEvent({
      leadRef: leadCtx.leadRef,
      leadId: leadCtx.leadId,
      type: WEB_SALES_EVENTS.SAMPLE_FORM_COMPLETED,
      source: 'form',
      timestamp: now,
      metadata: {
        phone: expectedPhone,
        negocioId: finalNegocioId,
        slug: finalSlug,
        step: 2,
        idempotencyKey: `sample_form_completed_${String(leadCtx.leadId || expectedPhone).trim()}`,
      },
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    }).catch((eventError) => {
      console.warn('[web/sample-submit] webSales event:', eventError?.message || eventError);
      return null;
    });
    if (webEvent?.sequenceCancellations?.length) {
      await applyWebSalesSequenceCancellations(leadCtx.leadId, webEvent.sequenceCancellations).catch((cancelError) => {
        console.warn('[web/sample-submit] webSales cancellations:', cancelError?.message || cancelError);
      });
    }
    if (typeof cancelSequences === 'function') {
      await cancelSequences(leadCtx.leadId, [
        'LeadWeb',
        'NuevoLead',
        'NuevoLeadWeb',
        'LeadWhatsapp',
        'WebPromo',
        'leadweb',
        'nuevolead',
        'nuevoleadweb',
        'leadwhatsapp',
        'webpromo',
      ]).catch((cancelError) => {
        console.warn('[web/sample-submit] intake sequence cancellations:', cancelError?.message || cancelError);
      });
    }
    if (typeof scheduleSequenceForLead === 'function') {
      await scheduleSequenceForLead(
        leadCtx.leadId,
        'FormSubmitted',
        new Date(),
        { source: 'sample-submit' }
      ).catch((sequenceError) => {
        console.warn('[web/sample-submit] FormSubmitted sequence:', sequenceError?.message || sequenceError);
      });
    }

    if (hasSummarySampleOnReadyTrigger) {
      await leadCtx.leadRef.update({
        'summary.sampleOnReadyTrigger': admin.firestore.FieldValue.delete(),
      }).catch((cleanupError) => {
        console.warn(
          '[web/sample-submit] No se pudo limpiar summary.sampleOnReadyTrigger en lead:',
          cleanupError?.message || cleanupError
        );
      });
    }

    await trackLeadFormSubmittedEvent({
      leadId: leadCtx.leadId,
      leadPhone: expectedPhone,
      negocioId: finalNegocioId,
      summary: safeSummary,
      source: 'sample_submit',
      requestContext: buildRequestContext(req, { browser: true }),
    }).catch((metaError) => {
      console.warn('[web/sample-submit] meta FormSubmitted:', metaError?.message || metaError);
    });

    return res.json({
      success: true,
      ok: true,
      leadId: String(leadCtx.leadId || ''),
      negocioId: finalNegocioId,
      slug: finalSlug,
    });
  } catch (error) {
    const errorMessage = String(error?.message || error);
    console.error('[web/sample-submit] Error detail:', {
      message: errorMessage,
      code: String(error?.code || ''),
      stack: error?.stack || '',
      leadId: requestDebug.leadId,
      phone: requestDebug.phone,
      negocioId: requestDebug.negocioId,
      summaryType: typeof req?.body?.summary,
      summaryKeys:
        req?.body?.summary && typeof req.body.summary === 'object'
          ? Object.keys(req.body.summary).slice(0, 80)
          : [],
    });
    return res.status(500).json({ error: errorMessage });
  }
});

// brief-notify: avisa al dueño por WhatsApp cuando un cliente termina un brief.
// No crea leads ni negocios; solo manda el mensaje al número indicado (o al OWNER_WHATSAPP).
app.post('/api/brief/notify', async (req, res) => {
  try {
    const {
      briefName = '',
      clientName = '',
      phone = '',
      briefText = '',
      notifyPhone = '',
    } = req.body || {};

    // Prioriza el número configurado en el panel; si no viene, usa el del dueño.
    const targetRaw = String(
      notifyPhone || process.env.OWNER_WHATSAPP || process.env.OWNER_PHONE || ''
    ).replace(/\D/g, '');

    if (targetRaw.length < 10) {
      return res
        .status(400)
        .json({ error: 'No hay número de destino (notifyPhone u OWNER_WHATSAPP).' });
    }

    const sock = getWhatsAppSock();
    if (!sock) {
      return res.status(503).json({ error: 'WhatsApp no está conectado.' });
    }

    const clientPhoneDigits = String(phone || '').replace(/\D/g, '');
    const lines = [
      '📝 *Nuevo brief completado*',
      briefName ? `Tipo: ${briefName}` : '',
      clientName ? `Cliente: ${clientName}` : '',
      clientPhoneDigits ? `WhatsApp: ${clientPhoneDigits}` : '',
      '',
      String(briefText || '').trim(),
    ].filter((line) => line !== null && line !== undefined);

    const text = lines.join('\n').slice(0, 3500);
    const jid = `${targetRaw}@s.whatsapp.net`;

    await sock.sendMessage(jid, { text, linkPreview: false }, { timeoutMs: 60_000 });
    return res.json({ ok: true });
  } catch (err) {
    console.error('[brief-notify] error:', err?.message || err);
    return res.status(500).json({ error: 'No se pudo enviar la alerta de brief.' });
  }
});

// after-form (web)
app.post('/api/web/after-form', async (req, res) => {
  try {
    const { leadId, leadPhone, summary, negocioId, addToken } =
      req.body || {};

    // Alta desde una cuenta multinegocio: el token lleva el teléfono de la
    // cuenta y autoriza crear un negocio NUEVO con el mismo WhatsApp (salta el
    // dedup 409). El negocio nuevo queda "sin plan" (requiere pagar).
    let accountPhone = '';
    let targetNegocioId = '';
    if (addToken) {
      const addCheck = verifyAddNegocioToken(addToken);
      if (!addCheck.valid) {
        return res.status(401).json({ error: 'Enlace de alta inválido o expirado.' });
      }
      accountPhone = addCheck.phone;
      // Si el token trae negocioId, el negocio ya existe (lo creó SuperAdmin con
      // su plan): el brief solo RELLENA su info para que la IA genere la web.
      targetNegocioId = addCheck.negocioId || '';
    }

    if (!leadId && !leadPhone && !accountPhone)
      return res
        .status(400)
        .json({ error: 'Faltan leadId o leadPhone' });
    if (!summary)
      return res
        .status(400)
        .json({ error: 'Falta summary' });

    const e164 = toE164(
      accountPhone || leadPhone || (leadId || '').split('@')[0]
    );
    const finalLeadId =
      leadId || e164ToLeadId(e164);
    const leadPhoneDigits =
      e164.replace('+', '');

    const leadRef = db
      .collection('leads')
      .doc(finalLeadId);
    const leadSnap = await leadRef.get();
    if (!leadSnap.exists) {
      await leadRef.set(
        {
          telefono: leadPhoneDigits,
          nombre: '',
          source: 'Web',
          fecha_creacion: new Date(),
          estado: 'nuevo',
          etiquetas: ['FormularioCompletado'],
          unreadCount: 0,
          lastMessageAt: new Date(),
        },
        { merge: true }
      );
    }
    await leadRef.set(
      {
        briefWeb: summary || {},
        etiquetas:
          admin.firestore.FieldValue.arrayUnion(
            'FormularioCompletado'
          ),
        lastMessageAt: new Date(),
      },
      { merge: true }
    );
    const completedWebEvent = await recordWebSalesEvent({
      leadRef,
      leadId: finalLeadId,
      type: WEB_SALES_EVENTS.SAMPLE_FORM_COMPLETED,
      source: 'form',
      metadata: {
        phone: leadPhoneDigits,
        negocioId: negocioId || targetNegocioId || '',
        slug: String(summary?.slug || ''),
        step: 2,
        idempotencyKey: `after_form_completed_${finalLeadId}`,
      },
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    }).catch((eventError) => {
      console.warn('[after-form] webSales event:', eventError?.message || eventError);
      return null;
    });
    if (completedWebEvent?.sequenceCancellations?.length) {
      await applyWebSalesSequenceCancellations(finalLeadId, completedWebEvent.sequenceCancellations).catch((cancelError) => {
        console.warn('[after-form] webSales cancellations:', cancelError?.message || cancelError);
      });
    }

    // F: disparar seguimiento por WhatsApp para leads de formulario Web
    // (antes estos leads quedaban sin canal de seguimiento → 0% conversión).
    try {
      if (typeof scheduleSequenceForLead === 'function' && leadPhoneDigits && leadPhoneDigits.length >= 10) {
        const webTrigger = String(process.env.WEB_FORM_TRIGGER || '').trim() || 'FormSubmitted';
        await scheduleSequenceForLead(finalLeadId, webTrigger, new Date(), {
          source: 'web_form',
          allowReschedule: false,
        });
        await leadRef.set(
          { webFollowupTrigger: webTrigger, webFollowupAt: new Date() },
          { merge: true }
        ).catch(() => {});
        console.log(`[after-form] seguimiento '${webTrigger}' programado para lead Web ${finalLeadId}`);
      }
    } catch (seqErr) {
      console.warn('[after-form] no se pudo programar seguimiento Web:', seqErr?.message || seqErr);
    }

    let uploadedLogoURL = null;
    let uploadedPhotos = [];
    try {
      const assets = summary?.assets || {};
      const { logo, images = [] } = assets;

      if (logo) {
        uploadedLogoURL =
          await uploadBase64Image({
            base64: logo,
            folder: `web-assets/${(
              summary.slug || 'site'
            ).toLowerCase()}`,
            filenamePrefix: 'logo',
          });
      }

      if (Array.isArray(images)) {
        for (
          let i = 0;
          i < Math.min(images.length, 3);
          i++
        ) {
          const b64 = images[i];
          if (!b64) continue;
          const url =
            await uploadBase64Image({
              base64: b64,
              folder: `web-assets/${(
                summary.slug || 'site'
              ).toLowerCase()}`,
              filenamePrefix: `photo_${i + 1}`,
            });
          if (url) uploadedPhotos.push(url);
        }
      }
    } catch (e) {
      console.error(
        '[after-form] error subiendo assets:',
        e
      );
    }

    if (!uploadedPhotos || uploadedPhotos.length === 0) {
      try {
        uploadedPhotos =
          await getStockPhotoUrls(summary);
      } catch (e) {
        console.error(
          '[after-form] stock photos error:',
          e
        );
        uploadedPhotos =
          buildUnsplashFeaturedQueries(summary);
      }
    }

    let negocioDocId = negocioId || targetNegocioId;
    let finalSlug = summary.slug || '';
    if (!negocioDocId) {
      // Dedup robusto: el negocio existente puede tener el teléfono guardado en
      // formato nacional (10 díg.) o con lada (52/521), y en leadPhone o
      // contactWhatsapp. Probamos todas las variantes en ambos campos para no
      // crear duplicados cuando el formato del número no coincide exactamente.
      //
      // EXCEPCIÓN: en el alta desde una cuenta multinegocio (addToken válido) el
      // cliente SÍ quiere otro negocio con el mismo número, así que saltamos el
      // dedup y creamos uno nuevo ligado a la cuenta.
      if (!accountPhone) {
        const phoneCandidates = expandPhoneCandidates(leadPhoneDigits);
        let exist = null;
        for (const field of ['leadPhone', 'contactWhatsapp']) {
          for (const candidate of phoneCandidates) {
            const snap = await db
              .collection('Negocios')
              .where(field, '==', candidate)
              .limit(1)
              .get();
            if (!snap.empty) {
              exist = snap.docs[0];
              break;
            }
          }
          if (exist) break;
        }

        if (exist) {
          const existData = exist.data() || {};
          return res.status(409).json({
            error:
              'Ya existe un negocio con ese WhatsApp.',
            negocioId: exist.id,
            slug:
              existData.slug ||
              existData?.schema?.slug ||
              '',
          });
        }
      }

      const ref = await db
        .collection('Negocios')
        .add({
          leadId: finalLeadId,
          leadPhone: leadPhoneDigits,
          // Marca de cuenta: agrupa varios negocios bajo el mismo WhatsApp.
          ...(accountPhone ? { accountPhone } : {}),
          status: 'Sin procesar',
          companyInfo:
            summary.companyName ||
            summary.name ||
            '',
          businessSector: '',
          businessStory:
            summary.description || '',
          templateId: String(
            summary.templateId || 'info'
          ).toLowerCase(),
          primaryColor:
            summary.primaryColor || null,
          palette:
            summary.palette ||
            (summary.primaryColor
              ? [summary.primaryColor]
              : []),
          keyItems: summary.keyItems || [],
          contactWhatsapp:
            summary.contactWhatsapp || '',
          contactEmail:
            summary.contactEmail || '',
          socialFacebook:
            summary.socialFacebook || '',
          socialInstagram:
            summary.socialInstagram || '',
          logoURL:
            uploadedLogoURL ||
            summary.logoURL ||
            '',
          photoURLs:
            uploadedPhotos &&
            uploadedPhotos.length
              ? uploadedPhotos
              : summary.photoURLs || [],
          slug: summary.slug || '',
          createdAt: new Date(),
        });
      negocioDocId = ref.id;
      finalSlug = summary.slug || '';

      // Liga el negocio nuevo a la cuenta y le asigna el PIN de la cuenta para
      // que el cliente entre con el mismo teléfono+PIN. Queda sin plan activo
      // (requiere pagar) hasta que active un plan desde el panel.
      if (accountPhone) {
        try {
          const accountPin = await linkNegocioToCuenta(accountPhone, ref.id);
          if (/^\d{4}$/.test(String(accountPin || ''))) {
            await ref.update({ pin: String(accountPin).trim() });
          }
        } catch (linkErr) {
          console.error('[after-form] no se pudo ligar el negocio a la cuenta:', linkErr?.message || linkErr);
        }
      }
    } else if (targetNegocioId) {
      // Alta desde SuperAdmin: el negocio ya existe con su plan. Rellenamos su
      // info con el brief y lo marcamos 'Sin procesar' para que la IA genere la
      // web (generateSiteSchemas procesa los negocios con ese status).
      const targetRef = db.collection('Negocios').doc(negocioDocId);
      const targetSnap = await targetRef.get();
      if (targetSnap.exists) {
        const targetData = targetSnap.data() || {};
        const fill = {
          companyInfo: summary.companyName || summary.name || targetData.companyInfo || '',
          businessStory: summary.description || summary.businessStory || targetData.businessStory || '',
          templateId: String(summary.templateId || targetData.templateId || 'info').toLowerCase(),
          primaryColor: summary.primaryColor || targetData.primaryColor || null,
          palette:
            summary.palette ||
            (summary.primaryColor ? [summary.primaryColor] : (targetData.palette || [])),
          keyItems: summary.keyItems || targetData.keyItems || [],
          contactWhatsapp: summary.contactWhatsapp || targetData.contactWhatsapp || '',
          contactEmail: summary.contactEmail || targetData.contactEmail || '',
          socialFacebook: summary.socialFacebook || targetData.socialFacebook || '',
          socialInstagram: summary.socialInstagram || targetData.socialInstagram || '',
          logoURL: uploadedLogoURL || summary.logoURL || targetData.logoURL || '',
          photoURLs:
            uploadedPhotos && uploadedPhotos.length
              ? uploadedPhotos
              : (summary.photoURLs || targetData.photoURLs || []),
          status: 'Sin procesar',
          updatedAt: new Date(),
        };
        if (!targetData.slug && summary.slug) fill.slug = summary.slug;
        await targetRef.update(fill);
        finalSlug = targetData.slug || summary.slug || '';
      }
    }

    const giroBase = (() => {
      const t = String(
        summary?.templateId || ''
      ).toLowerCase();
      if (t === 'ecommerce') return 'tienda online';
      if (t === 'booking')
        return 'servicio con reservas';
      return 'negocio';
    })();

    const giroHumano = humanizeGiro
      ? humanizeGiro(giroBase)
      : giroBase;
    const fallbackTriplet =
      pickOpportunityTriplet
        ? pickOpportunityTriplet(giroHumano)
        : [
            'clarificar propuesta de valor',
            'CTA visible a WhatsApp',
            'pruebas sociales (reseñas)',
          ];
    const recomendacionesData =
      await buildAfterFormRecommendations({
        summary,
        giroHumano,
        fallbackTriplet,
      });
    const recomendacionesGpt = recomendacionesData.text;

    const afterFormRecommendations = {
      source:
        recomendacionesData.source || 'unknown',
      sector:
        recomendacionesData.sector || giroHumano,
      text: recomendacionesGpt,
      generatedAt: new Date(),
    };

    const writes = [
      leadRef.set(
        {
          etapa: 'form_submitted',
          afterFormRecommendations,
          etiquetas:
            admin.firestore.FieldValue.arrayUnion(
              'FormOK'
            ),
        },
        { merge: true }
      ),
    ];

    if (typeof cancelSequences === 'function') {
      const intakeTriggers = [
        'LeadWeb',
        'NuevoLead',
        'NuevoLeadWeb',
        'LeadWhatsapp',
        'WebPromo',
        'leadweb',
        'nuevolead',
        'nuevoleadweb',
        'leadwhatsapp',
        'webpromo',
      ];
      writes.push(
        cancelSequences(finalLeadId, intakeTriggers).catch((err) => {
          console.warn('[after-form] cancelSequences:', err?.message || err);
          return 0;
        })
      );
    }

    if (negocioDocId) {
      writes.push(
        db.collection('Negocios')
          .doc(negocioDocId)
          .set(
            { afterFormRecommendations },
            { merge: true }
          )
      );
    }

    await Promise.all(writes);

    return res.json({
      ok: true,
      negocioId: negocioDocId,
      slug: finalSlug,
      // Alta self-service del cliente (sin plan) => debe pagar. Alta desde
      // SuperAdmin (targetNegocioId) ya viene con plan activo => no.
      needsPayment: !!accountPhone && !targetNegocioId,
    });
  } catch (e) {
    console.error(
      '/api/web/after-form error:',
      e
    );
    return res
      .status(500)
      .json({ error: String(e?.message || e) });
  }
});

// Activar seguimiento de muestra no abierta tras mandar link
app.post('/api/web/sample-sent', async (req, res) => {
  try {
    const { leadId, leadPhone } = req.body || {};
    if (!leadId && !leadPhone)
      return res
        .status(400)
        .json({ error: 'Faltan leadId o leadPhone' });

    const e164 = toE164(
      leadPhone || (leadId || '').split('@')[0]
    );
    const finalLeadId =
      leadId || e164ToLeadId(e164);

    if (!scheduleSequenceForLead) {
      return res.status(500).json({
        error:
          'scheduleSequenceForLead no disponible',
      });
    }

    if (cancelSequences) {
      await cancelSequences(finalLeadId, [
        'LeadWhatsapp',
        'NuevoLeadWeb',
        'LeadWeb',
      ]).catch((err) => {
        console.warn(
          '[sample-sent] cancelSequences:',
          err?.message || err
        );
      });
    }

    const startAt = new Date();
    await scheduleSequenceForLead(
      finalLeadId,
      'Web_SampleNotOpened',
      startAt
    );

    await db
      .collection('leads')
      .doc(finalLeadId)
      .set(
        {
          webLinkSentAt: new Date(),
          etiquetas:
            admin.firestore.FieldValue.arrayUnion(
              'WebLinkSent'
            ),
        },
        { merge: true }
      );
    const webEvent = await recordWebSalesEvent({
      leadId: finalLeadId,
      type: WEB_SALES_EVENTS.SAMPLE_SENT,
      source: 'seller',
      timestamp: new Date(),
      metadata: {
        leadPhone: leadPhone || '',
        sequenceTrigger: 'Web_SampleNotOpened',
        scheduledAt: startAt.toISOString(),
        idempotencyKey: `sample_sent_${finalLeadId}`,
      },
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    }).catch((eventError) => {
      console.warn('[sample-sent] webSales event:', eventError?.message || eventError);
      return null;
    });
    if (webEvent?.sequenceCancellations?.length) {
      await applyWebSalesSequenceCancellations(finalLeadId, webEvent.sequenceCancellations).catch((cancelError) => {
        console.warn('[sample-sent] webSales cancellations:', cancelError?.message || cancelError);
      });
    }

    return res.json({
      ok: true,
      scheduledAt: startAt.toISOString(),
    });
  } catch (e) {
    console.error(
      '/api/web/sample-sent error:',
      e
    );
    return res
      .status(500)
      .json({ error: String(e?.message || e) });
  }
});

// tracking: link abierto
app.post('/api/track/link-open', async (req, res) => {
  try {
    let { leadId, leadPhone, slug, token, publicCode } =
      req.body || {};
    const safePublicCode = String(publicCode || '').trim();
    const safeToken = String(token || '').trim();
    let leadRef = null;
    let leadSnap = null;
    let negocioId = '';
    let tokenVerified = false;
    let publicCodeResponseSlug = '';

    if (safePublicCode) {
      if (!isValidSamplePublicCode(safePublicCode)) {
        return res.status(400).json({ error: 'Código inválido.' });
      }

      const negocioCtx = await resolveNegocioBySamplePublicCode(safePublicCode);
      if (negocioCtx?.error || !negocioCtx?.negocioSnap) {
        return res.status(404).json({ error: 'Código inválido.' });
      }

      const negocioData = negocioCtx.negocioData || {};
      const tracking = negocioCtx.tracking || {};
      negocioId = String(negocioCtx.negocioId || tracking.negocioId || '').trim();
      if (isBasicPage(negocioData)) return res.json({ success: true, ignored: true });
      slug = String(resolveNegocioSlug(negocioData) || tracking.slug || '').trim();
      publicCodeResponseSlug = slug;
      leadId = String(tracking.leadId || negocioData.leadId || '').trim();
      leadPhone = normalizePhoneDigits(
        tracking.leadPhone || negocioData.leadPhone || negocioData.contactWhatsapp || ''
      );

      const leadCtx = await resolveLeadByIdentity({ leadId, phone: leadPhone });
      if (!leadCtx?.leadRef || !leadCtx?.leadId) {
        return res.status(404).json({ error: 'Lead no encontrado' });
      }
      leadId = leadCtx.leadId;
      leadPhone = leadCtx.phoneDigits || leadPhone;
      leadRef = leadCtx.leadRef;
      leadSnap = leadCtx.leadSnap || await leadRef.get();
      tokenVerified = true;
    } else if (safeToken) {
      if (!isValidSampleOpenToken(safeToken)) {
        return res.status(400).json({ error: 'Token inválido.' });
      }

      const safeSlug = String(slug || '').trim();
      if (!safeSlug) {
        return res.status(400).json({ error: 'Falta slug.' });
      }

      const negocioCtx = await resolveNegocioBySampleOpenToken(safeToken);
      if (negocioCtx?.error || !negocioCtx?.negocioSnap) {
        return res.status(404).json({ error: 'Token inválido.' });
      }

      const negocioData = negocioCtx.negocioData || {};
      const tracking = negocioCtx.tracking || {};
      const expectedSlug = String(resolveNegocioSlug(negocioData) || tracking.slug || '').trim();
      if (isBasicPage(negocioData)) return res.json({ success: true, ignored: true });
      if (!expectedSlug || safeSlug !== expectedSlug) {
        return res.status(403).json({ error: 'Token inválido para esta muestra.' });
      }

      negocioId = String(negocioCtx.negocioId || tracking.negocioId || '').trim();
      leadId = String(tracking.leadId || negocioData.leadId || '').trim();
      leadPhone = normalizePhoneDigits(
        tracking.leadPhone || negocioData.leadPhone || negocioData.contactWhatsapp || ''
      );
      slug = expectedSlug;

      const leadCtx = await resolveLeadByIdentity({ leadId, phone: leadPhone });
      if (!leadCtx?.leadRef || !leadCtx?.leadId) {
        return res.status(404).json({ error: 'Lead no encontrado' });
      }
      leadId = leadCtx.leadId;
      leadPhone = leadCtx.phoneDigits || leadPhone;
      leadRef = leadCtx.leadRef;
      leadSnap = leadCtx.leadSnap || await leadRef.get();
      tokenVerified = true;
    } else if (slug && !leadPhone && !leadId) {
      const snap = await db
        .collection('Negocios')
        .where('slug', '==', String(slug))
        .limit(1)
        .get();
      if (!snap.empty) {
        const d = snap.docs[0].data() || {};
        if (isBasicPage(d)) return res.json({ success: true, ignored: true });
        leadPhone = d.leadPhone || leadPhone;
      }
    }

    if (!leadId && leadPhone) {
      const e164 = toE164(leadPhone);
      leadId = e164ToLeadId(e164);
    }
    if (!leadId)
      return res.status(400).json({
        error:
          'Falta leadId/leadPhone/slug',
      });

    if (!leadRef) {
      leadRef = db
        .collection('leads')
        .doc(leadId);
    }
    if (!leadSnap) {
      leadSnap = await leadRef.get();
    }
    if (!leadSnap.exists)
      return res.status(404).json({
        error: 'Lead no encontrado',
      });

    const leadData = leadSnap.data() || {};
    const alreadyOpened = Boolean(leadData.linkOpenedAt);

    const webEvent = await recordWebSalesEvent({
      leadRef,
      leadId,
      type: WEB_SALES_EVENTS.SAMPLE_OPENED,
      source: 'sample_page',
      metadata: {
        leadPhone: leadPhone || '',
        slug: slug || '',
        ...(leadData.sampleProposalCycle?.id ? { sampleCycleId: leadData.sampleProposalCycle.id } : {}),
        ...(tokenVerified ? { negocioId, tokenVerified: true } : {}),
      },
      requestContext: {
        ip: req.ip,
        userAgent: req.get('user-agent') || '',
      },
    }).catch((eventError) => {
      console.warn('[track/link-open] webSales event:', eventError?.message || eventError);
      return null;
    });

    if (webEvent?.ignored !== true) {
      const closingStarted = tokenVerified && webEvent ? await closingAgent.start(leadRef) : false;
      if (tokenVerified && leadData.sampleProposalCycle?.id) await recordProposalOpen(db, leadRef, leadData.sampleProposalCycle.id);
      try {
        if (cancelSequences) {
          await cancelSequences(leadId, [
            'WebEnviada',
            'Web_SampleNotOpened',
          ]);
        }
        if (scheduleSequenceForLead && !closingStarted && !leadData.closing) {
          await scheduleSequenceForLead(
            leadId,
            'LinkAbierto',
            new Date(),
            { source: 'sample-opened' }
          );
        }
      } catch (seqErr) {
        console.warn(
          '[track/link-open] secuencias:',
          seqErr?.message
        );
      }

      if (webEvent?.sequenceCancellations?.length) {
        await applyWebSalesSequenceCancellations(leadId, webEvent.sequenceCancellations).catch((cancelError) => {
          console.warn('[track/link-open] webSales cancellations:', cancelError?.message || cancelError);
        });
      }

      if (tokenVerified && webEvent) {
        await trackLeadSampleOpenedEvent({
          leadId,
          leadPhone,
          negocioId,
          slug,
          tokenVerified: true,
          source: 'sample_open_token',
          requestContext: buildRequestContext(req, { browser: true }),
        }).catch((metaError) => {
          console.warn('[track/link-open] meta SampleOpened:', metaError?.message || metaError);
        });
      }
    } else {
      console.log('[track/link-open] apertura ignorada; no se programan secuencias ni CAPI', {
        slug: slug || '',
        tokenVerified,
      });
    }

    return res.json({
      ok: true,
      already: alreadyOpened,
      openCount: webEvent?.webSales?.sample?.openCount || null,
      ignored: webEvent?.ignored === true,
      ...(publicCodeResponseSlug ? { slug: publicCodeResponseSlug } : {}),
    });
  } catch (err) {
    console.error(
      '/api/track/link-open error:',
      err
    );
    return res
      .status(500)
      .json({ error: err.message });
  }
});

// Enviar video note (PTV)
app.post(
  '/api/whatsapp/send-video-note',
  async (req, res) => {
    try {
      const { phone, url, seconds } =
        req.body || {};
      if (!phone || !url) {
        return res.status(400).json({
          ok: false,
          error: 'Faltan phone y url',
        });
      }

      console.log(
        `[API] send-video-note → ${phone} ${url} s=${
          seconds ?? 'n/a'
        }`
      );
      await sendVideoNote(
        phone,
        url,
        Number.isFinite(+seconds)
          ? +seconds
          : null
      );

      return res.json({ ok: true });
    } catch (e) {
      console.error(
        '/api/whatsapp/send-video-note error:',
        e
      );
      return res.status(500).json({
        ok: false,
        error: String(e?.message || e),
      });
    }
  }
);

// sample-create (turbo)
app.post('/api/web/sample-create', async (req, res) => {
  try {
    const { leadPhone, summary } =
      req.body || {};
    if (!leadPhone)
      return res
        .status(400)
        .json({ error: 'Falta leadPhone' });
    if (
      !summary?.companyName ||
      !summary?.businessStory ||
      !summary?.slug
    ) {
      return res.status(400).json({
        error:
          'Faltan companyName, businessStory o slug',
      });
    }

    const e164 = toE164(leadPhone || '');
    const finalLeadId =
      e164ToLeadId(e164);
    const leadPhoneDigits =
      e164.replace('+', '');

    // Dedup robusto por variantes de teléfono (nacional/con lada) en ambos
    // campos, para no crear duplicados si el formato no coincide exactamente.
    const phoneCandidates = expandPhoneCandidates(leadPhoneDigits);
    let exist = null;
    for (const field of ['leadPhone', 'contactWhatsapp']) {
      for (const candidate of phoneCandidates) {
        const snap = await db
          .collection('Negocios')
          .where(field, '==', candidate)
          .limit(1)
          .get();
        if (!snap.empty) {
          exist = snap.docs[0];
          break;
        }
      }
      if (exist) break;
    }
    if (exist) {
      const existData = exist.data() || {};
      return res.status(409).json({
        error:
          'Ya existe un negocio con ese WhatsApp.',
        negocioId: exist.id,
        slug:
          existData.slug ||
          existData?.schema?.slug ||
          '',
      });
    }

    const finalSlug =
      await ensureUniqueSlug(
        summary.slug || summary.companyName
      );

    const leadRef = db
      .collection('leads')
      .doc(finalLeadId);
    const leadSnap = await leadRef.get();
    if (!leadSnap.exists) {
      await leadRef.set(
        {
          telefono: leadPhoneDigits,
          nombre: '',
          source: 'WebTurbo',
          fecha_creacion: new Date(),
          estado: 'nuevo',
          etiquetas: ['FormularioTurbo'],
          unreadCount: 0,
          lastMessageAt: new Date(),
        },
        { merge: true }
      );
    }

    let uploadedLogoURL = null;
    let uploadedPhotos = [];
    try {
      const assets = summary?.assets || {};
      const { logo, images = [] } = assets;

      if (logo) {
        uploadedLogoURL =
          await uploadBase64Image({
            base64: logo,
            folder: `web-assets/${(
              finalSlug || 'site'
            ).toLowerCase()}`,
            filenamePrefix: 'logo',
          });
      }

      if (Array.isArray(images)) {
        for (
          let i = 0;
          i < Math.min(images.length, 3);
          i++
        ) {
          const b64 = images[i];
          if (!b64) continue;
          const url =
            await uploadBase64Image({
              base64: b64,
              folder: `web-assets/${(
                finalSlug || 'site'
              ).toLowerCase()}`,
              filenamePrefix: `photo_${
                i + 1
              }`,
            });
          if (url) uploadedPhotos.push(url);
        }
      }
    } catch (e) {
      console.error(
        '[sample-create] error subiendo assets:',
        e
      );
    }

    const ref = await db
      .collection('Negocios')
      .add({
        leadId: finalLeadId,
        leadPhone: leadPhoneDigits,
        status: 'Sin procesar',
        companyInfo: summary.companyName,
        businessSector: '',
        businessStory:
          summary.businessStory,
        templateId:
          summary.templateId || 'info',
        primaryColor:
          summary.primaryColor || null,
        palette: summary.primaryColor
          ? [summary.primaryColor]
          : [],
        keyItems: [],
        contactWhatsapp:
          summary.contactWhatsapp || '',
        contactEmail:
          summary.email || '',
        socialFacebook:
          summary.socialFacebook || '',
        socialInstagram:
          summary.socialInstagram || '',
        logoURL:
          uploadedLogoURL ||
          summary.logoURL || '',
        photoURLs:
          uploadedPhotos &&
          uploadedPhotos.length
            ? uploadedPhotos
            : summary.photoURLs || [],
        slug: finalSlug,
        createdAt: new Date(),
      });

    await leadRef.set(
      {
        briefWeb: {
          companyName:
            summary.companyName,
          businessStory:
            summary.businessStory,
          slug: finalSlug,
          templateId:
            summary.templateId || 'info',
          primaryColor:
            summary.primaryColor || null,
          turbo: true,
        },
        etiquetas:
          admin.firestore.FieldValue.arrayUnion(
            'FormularioTurbo'
          ),
        lastMessageAt: new Date(),
      },
      { merge: true }
    );

    return res.json({
      ok: true,
      negocioId: ref.id,
      slug: finalSlug,
    });
  } catch (e) {
    console.error(
      '/api/web/sample-create error:',
      e
    );
    return res
      .status(500)
      .json({ error: String(e?.message || e) });
  }
});

// ============== Arranque servidor + WA ==============
const httpServer = createServer(app);
registerWhatsAppCalls({
  app, server: httpServer, getSocket: getWhatsAppSock,
  ...createWhatsAppCallStore(db),
  readUser: req => readAiSampleUser(req, { admin, db }),
  readLead: async id => (await db.collection('leads').doc(id).get()).data(),
  canAccess: canGenerateAiSample, resolveTarget: resolveLeadCallTarget,
});
httpServer.listen(port, () => {
  console.log(`🚀 Servidor corriendo en puerto ${port}`);
  console.log(`✅ Sistema de PIN activado`);
  console.log(`✅ Autenticación de cliente activada`);
  console.log(`✅ Webhook de Stripe configurado con raw body`);
  console.log(`✅ Mercado Pago Checkout Pro activado`);
  console.log(`✅ Stripe Pagos Únicos activado`);
  connectToWhatsApp().catch((err) =>
    console.error(
      'Error al conectar WhatsApp en startup:',
      err
    )
  );
  // WhatsApp CRM multi-tenant: conecta el pipeline de inbound (leads por negocio)
  // y restaura las sesiones por negocio guardadas en disco.
  setWhatsAppInboundHandler(async (sessionId, payload) => {
    if (!await businessUnitChannels.dedicated(sessionId, payload)) await handleWhatsAppInbound(sessionId, payload);
  });
  restoreWhatsAppSessions().catch((err) =>
    console.error('Error restaurando sesiones WhatsApp multi-tenant:', err)
  );
});

// ============== CRON JOBS ==============
cron.schedule('*/30 * * * * *', () => {
  console.log(
    '⏱️ processSequences:',
    new Date().toISOString()
  );
  processSequences().catch((err) =>
    console.error('Error en processSequences:', err)
  );
});

cron.schedule('* * * * *', () => {
  metaSampleSentTracker.retryPending().catch(err => console.warn('[meta-capi/sample-sent] reintentos:', err.message));
  businessUnitChannels.recover().then(() => businessUnitAgent.tick()).catch(err => console.warn('[business-unit-agent]', err.message));
  welcomeRecovery.tick().catch(err => console.warn('[welcome-recovery]', err.message));
  closingAgent.tick().catch(err => console.warn('[closing-agent]', err.message));
  closingFulfillment.tick().catch(err => console.warn('[closing-fulfillment]', err.message));
  sampleConversationAgent.resume().catch((err) => console.warn('[sample-agent] recuperación:', err?.message || err));
  resumeAiSampleJobs(aiSampleJobOptions()).catch((err) => console.warn('[ai-sample] recuperación:', err?.message || err));
  resumeBasicPageJobs({ db, bucket: admin.storage().bucket() }).catch(err => console.warn('[basic-page] recuperación:', err.message));
  console.log(
    '⏱️ generateSiteSchemas:',
    new Date().toISOString()
  );
  generateSiteSchemas().catch((err) =>
    console.error(
      'Error en generateSiteSchemas:',
      err
    )
  );
});

cron.schedule('*/15 * * * *', () => {
  console.log(
    '⏱️ enviarSitiosPendientes:',
    new Date().toISOString()
  );
  enviarSitiosPendientes().catch((err) =>
    console.error(
      'Error en enviarSitiosPendientes:',
      err
    )
  );
});

cron.schedule('0 * * * *', () => {
  console.log(
    '⏱️ archivarNegociosAntiguos:',
    new Date().toISOString()
  );
  archivarNegociosAntiguos().catch((err) =>
    console.error(
      'Error en archivarNegociosAntiguos:',
      err
    )
  );
});

// Verificar trials expirados cada hora
cron.schedule('0 * * * *', async () => {
  console.log(
    '🔍 Verificando trials expirados...'
  );
  try {
    const now = Timestamp.now();
    const expiredTrials = await db
      .collection('Negocios')
      .where('trialActive', '==', true)
      .where('trialEndDate', '<=', now)
      .get();

    for (const doc of expiredTrials.docs) {
      const negocioData = doc.data() || {};
      if (isBasicPage(negocioData)) continue;
      await doc.ref.update({
        trialActive: false,
        plan: 'expired',
        websiteArchived: true,
        archivedReason: 'trial_expired',
        updatedAt: Timestamp.now(),
      });

      console.log(
        `⏰ Trial expirado para negocio: ${doc.id}`
      );

      const rawLeadId = String(
        negocioData.leadId || ''
      ).trim();
      let leadId = /@s\.whatsapp\.net$/i.test(rawLeadId)
        ? rawLeadId
        : '';

      if (!leadId) {
        const phoneSource = String(
          negocioData.leadPhone ||
            negocioData.contactWhatsapp ||
            ''
        ).trim();
        const digits = phoneSource.replace(/\D/g, '');
        if (digits.length >= 10) {
          leadId = e164ToLeadId(toE164(phoneSource));
        }
      }

      let usedTrigger = null;
      let scheduled = false;
      const triggerCandidates = [
        '#etapaLevamiento',
        'EtapaLevamiento',
        '#etapalevamiento',
        'etapaLevamiento',
        'etapalevamiento',
      ];

      if (leadId && typeof scheduleSequenceForLead === 'function') {
        for (const trigger of triggerCandidates) {
          try {
            const programmed =
              await scheduleSequenceForLead(
                leadId,
                trigger,
                new Date()
              );
            if (programmed > 0) {
              usedTrigger = trigger;
              scheduled = true;
              break;
            }
          } catch (seqErr) {
            console.warn(
              `[trial-expired] No se pudo activar '${trigger}' para ${leadId}:`,
              seqErr?.message || seqErr
            );
          }
        }
      }

      if (leadId) {
        const etiquetas = ['NegocioArchivado', '#etapaLevamiento'];
        if (usedTrigger) etiquetas.push(usedTrigger);

        const leadPatch = {
          etapa: 'negocio_archivado',
          archivedNegocioAt: new Date(),
          archivedNegocioId: doc.id,
          archivedSequenceTrigger:
            usedTrigger || '#etapaLevamiento',
          archivedSequenceScheduled: scheduled,
          etiquetas:
            admin.firestore.FieldValue.arrayUnion(
              ...etiquetas
            ),
        };
        if (scheduled) leadPatch.hasActiveSequences = true;

        await db
          .collection('leads')
          .doc(leadId)
          .set(leadPatch, { merge: true })
          .catch((err) =>
            console.warn(
              `[trial-expired] No se pudo actualizar lead ${leadId}:`,
              err?.message || err
            )
          );
      } else {
        console.warn(
          `[trial-expired] No se pudo resolver lead para negocio ${doc.id}`
        );
      }
    }
  } catch (err) {
    console.error(
      'Error verificando trials expirados:',
      err
    );
  }
});

cron.schedule('*/10 * * * *', async () => {
  try {
    const result = await runLeadReactivationAutomationTick();
    if (result?.skipped) {
      // Silenciar motivos esperados/frecuentes para no llenar el log cada 10 min.
      if (['disabled', 'outside_send_window', 'lock_active'].includes(result?.reason)) return;
      if (result?.reason === 'daily_cap_reached') {
        console.log(`[lead-reactivation:24x7] tope diario alcanzado (${result?.sentToday || 0}/${result?.cap?.cap || '?'})`);
        return;
      }
      console.log('[lead-reactivation:24x7] skip:', result?.reason || 'unknown');
      return;
    }
    if (result?.ok) {
      const scheduledCount = Number(result?.result?.summary?.scheduledCount || 0);
      const eligibleCount = Number(result?.result?.summary?.eligibleCount || 0);
      console.log(`[lead-reactivation:24x7] ok eligible=${eligibleCount} scheduled=${scheduledCount}`);
      return;
    }
    console.error('[lead-reactivation:24x7] error:', result?.error || result?.reason || 'unknown');
  } catch (error) {
    console.error('[lead-reactivation:24x7] fatal:', error?.message || error);
  }
});

// ============== Helpers ==============
async function ensureUniqueSlug(input) {
  const base =
    slugify(String(input || ''), {
      lower: true,
      strict: true,
    }).slice(0, 30) || 'sitio';
  let slug = base;
  let i = 2;
  while (true) {
    const snap = await db
      .collection('Negocios')
      .where('slug', '==', slug)
      .limit(1)
      .get();
    if (snap.empty) return slug;
    slug = `${base}-${String(i).padStart(2, '0')}`;
    i++;
    if (i > 99)
      throw new Error(
        'No fue posible generar un slug único'
      );
  }
}
