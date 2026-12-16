import test from 'node:test';
import assert from 'node:assert/strict';
import {
  evaluateLiveWhatsAppMessage, getMessageTimestampMs, liveMessageMaxAgeMs,
  DEFAULT_LIVE_MESSAGE_MAX_AGE_MS, resolveMetaAdInbound, hasPersistedWhatsAppMessage,
} from '../utils/whatsappInboundPolicy.js';
import { extractMetaAdAttribution } from '../utils/metaAdDetector.js';
import { closingDb } from './helpers/closingDb.js';

const nowMs = Date.UTC(2026, 11, 16, 18, 45);
const message = (ageMs = 0) => ({
  key: { id: 'customer-1', remoteJid: '259192770322572@lid', fromMe: false },
  messageTimestamp: (nowMs - ageMs) / 1000,
  message: { conversation: 'Hola' },
});
const evaluate = (msg, type = 'notify') => evaluateLiveWhatsAppMessage(msg, type, { nowMs });

test('sincronizar historial no entra al flujo automático, aunque el mensaje sea reciente', () => {
  for (const type of ['append', 'prepend', undefined]) {
    assert.deepEqual(evaluate(message(), type || 'unknown'), { allowed: false, reason: 'history' });
  }
});

test('un notify antiguo reenviado al encender el teléfono queda fuera del flujo automático', () => {
  for (const age of [16 * 60 * 1000, 12 * 60 * 60 * 1000, 10 * 86400000]) {
    assert.deepEqual(evaluate(message(age)), { allowed: false, reason: 'stale' });
  }
  assert.equal(evaluate(message(5 * 60 * 1000)).allowed, true);
  assert.equal(evaluate(message(DEFAULT_LIVE_MESSAGE_MAX_AGE_MS)).allowed, true);
});

test('no se presume que un mensaje sin fecha o con fecha inválida sea nuevo', () => {
  for (const timestamp of [undefined, null, 0, '', 'invalid', Infinity]) {
    assert.equal(evaluate({ ...message(), messageTimestamp: timestamp }).reason, 'missing_timestamp');
  }
  assert.equal(evaluate(message(-6 * 60 * 1000)).reason, 'future_timestamp');
  assert.equal(evaluate(message(-60 * 1000)).allowed, true);
  assert.equal(evaluate({ ...message(), key: {} }).reason, 'missing_id');
});

test('acepta fechas Baileys en segundos, milisegundos, string y Long', () => {
  for (const timestamp of [nowMs, nowMs / 1000, String(nowMs / 1000), { toNumber: () => nowMs / 1000 }, { low: nowMs / 1000, high: 0 }]) {
    assert.equal(getMessageTimestampMs({ messageTimestamp: timestamp }), nowMs);
  }
  assert.equal(getMessageTimestampMs({ messageTimestamp: { low: -1, high: 0 } }), 4294967295000);
});

test('la configuración admite retrasos mayores sin permitir desactivar la protección con cero', () => {
  for (const raw of [undefined, '', 0, '-1', 'abc', Infinity]) {
    assert.equal(liveMessageMaxAgeMs(raw), DEFAULT_LIVE_MESSAGE_MAX_AGE_MS);
  }
  assert.equal(liveMessageMaxAgeMs('1800000'), 1800000);
  assert.equal(evaluateLiveWhatsAppMessage(message(20 * 60000), 'notify', { nowMs, maxAgeMs: 30 * 60000 }).allowed, true);
});

test('un @lid sin atribución publicitaria no se convierte en una campaña', () => {
  const attribution = extractMetaAdAttribution(message());
  assert.equal(attribution.isFromMetaAd, false);
  for (const upsertType of ['notify', 'append']) {
    assert.deepEqual(resolveMetaAdInbound({ baseDetected: false, isLidRemote: true, upsertType }), { isMetaAd: false, reason: 'none' });
  }
});

test('las campañas con atribución real y los contactos publicitarios conocidos conservan su ruta', () => {
  const attribution = extractMetaAdAttribution({ message: { extendedTextMessage: {
    text: 'Quiero informes', contextInfo: { externalAdReply: { sourceId: 'ad-123', sourceUrl: 'https://fb.me/ad/example' } },
  } } });
  assert.equal(resolveMetaAdInbound({ baseDetected: attribution.isFromMetaAd }).reason, 'signal');
  for (const leadData of [{ source: 'meta_ads' }, { campaign: 'whatsapp_click_to_chat' }, { etiquetas: ['MetaAds'] }]) {
    assert.equal(resolveMetaAdInbound({ leadData }).reason, 'lead_context');
  }
});

test('la deduplicación consulta el historial persistido, incluso con memoria nueva tras reiniciar', async () => {
  const memory = closingDb({ 'leads/contact/messages/wa_customer-1': { sender: 'lead', content: 'Hola' } });
  const leadRef = { collection: name => memory.db.collection(`leads/contact/${name}`) };
  assert.equal(await hasPersistedWhatsAppMessage(leadRef, 'wa_customer-1'), true);
  assert.equal(await hasPersistedWhatsAppMessage(leadRef, 'wa_customer-2'), false);
  assert.equal(await hasPersistedWhatsAppMessage(leadRef, null), false);
});
