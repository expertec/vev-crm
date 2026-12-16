// History replay must never enter the live lead/automation pipeline.
export const DEFAULT_LIVE_MESSAGE_MAX_AGE_MS = 15 * 60 * 1000;

export function getMessageTimestampMs(msg) {
  const raw = msg?.messageTimestamp;
  let value;
  if (typeof raw?.toNumber === 'function') value = raw.toNumber();
  else if (raw && typeof raw === 'object' && typeof raw.low === 'number') {
    value = (raw.high || 0) * 0x100000000 + (raw.low >>> 0);
  } else value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) return null;
  return value > 1e12 ? value : value * 1000;
}

export function liveMessageMaxAgeMs(raw) {
  const value = Number(raw);
  return Number.isFinite(value) && value > 0 ? value : DEFAULT_LIVE_MESSAGE_MAX_AGE_MS;
}

export function evaluateLiveWhatsAppMessage(msg, type, {
  nowMs = Date.now(), maxAgeMs = DEFAULT_LIVE_MESSAGE_MAX_AGE_MS,
} = {}) {
  if (type !== 'notify') return { allowed: false, reason: 'history' };
  if (!String(msg?.key?.id || '').trim()) return { allowed: false, reason: 'missing_id' };
  const timestampMs = getMessageTimestampMs(msg);
  if (!timestampMs) return { allowed: false, reason: 'missing_timestamp' };
  const ageMs = nowMs - timestampMs;
  if (ageMs > maxAgeMs) return { allowed: false, reason: 'stale' };
  if (ageMs < -5 * 60 * 1000) return { allowed: false, reason: 'future_timestamp' };
  return { allowed: true, reason: 'live' };
}

export function classifyWhatsAppMessage(msg, type, options) {
  if (!['notify', 'append', 'prepend'].includes(type)) return { route: 'ignore', reason: 'unsupported_event' };
  if (!String(msg?.key?.id || '').trim()) return { route: 'ignore', reason: 'missing_id' };
  const decision = evaluateLiveWhatsAppMessage(msg, type, options);
  return { route: decision.allowed ? 'live' : 'recovery', reason: decision.reason };
}

// @lid is an addressing format, not proof of a click-to-WhatsApp ad.
export function resolveMetaAdInbound({ baseDetected, leadData }) {
  if (baseDetected) return { isMetaAd: true, reason: 'signal' };
  const source = String(leadData?.source || '').toLowerCase();
  const campaign = String(leadData?.campaign || '').toLowerCase();
  const tags = Array.isArray(leadData?.etiquetas) ? leadData.etiquetas.map(t => String(t).toLowerCase()) : [];
  if (source === 'meta_ads' || campaign === 'whatsapp_click_to_chat' || tags.includes('metaads')) {
    return { isMetaAd: true, reason: 'lead_context' };
  }
  return { isMetaAd: false, reason: 'none' };
}

export async function hasPersistedWhatsAppMessage(leadRef, messageDocId) {
  if (!messageDocId) return false;
  const snapshot = await leadRef.collection('messages').doc(messageDocId).get();
  return snapshot.exists && snapshot.data()?.recoveryPlaceholder !== true;
}
