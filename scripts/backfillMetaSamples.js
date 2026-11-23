import fs from 'node:fs';
import { createHash } from 'node:crypto';
import dotenv from 'dotenv';
import admin from 'firebase-admin';
import CapiParamBuilder from 'capi-param-builder-nodejs';
import { parsePhoneNumberFromString } from 'libphonenumber-js';
import { createMetaSampleSentTracker, META_SAMPLE_SENT_EVENT } from '../services/metaSampleSent.js';

dotenv.config({ quiet: true });
const commit = process.argv.includes('--commit');
const test = process.argv.includes('--test');
const arg = name => process.argv.find(value => value.startsWith(`--${name}=`))?.slice(name.length + 3);
const limit = Number(arg('limit') || (test ? 1 : 0));
if (test && commit) throw new Error('Usa --test o --commit, no ambos.');
if (!Number.isInteger(limit) || limit < 0) throw new Error('--limit debe ser un entero positivo.');

const keyPath = process.env.GOOGLE_APPLICATION_CREDENTIALS
  || (fs.existsSync('/etc/secrets/serviceAccountKey.json') ? '/etc/secrets/serviceAccountKey.json' : 'serviceAccountKey.json');
const key = process.env.FIREBASE_SERVICE_ACCOUNT_JSON
  ? JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON) : JSON.parse(fs.readFileSync(keyPath, 'utf8'));
admin.initializeApp({ credential: admin.credential.cert(key) });
const db = admin.firestore();
const clock = new Date();
const millis = value => value?.toMillis?.() || new Date(value || 0).getTime();
const datasetId = process.env.META_CAPI_DATASET_ID || process.env.META_DATASET_ID || process.env.META_PIXEL_ID;
const accessToken = process.env.META_CAPI_ACCESS_TOKEN || process.env.META_ACCESS_TOKEN;
const testCode = arg('test-code') || process.env.META_CAPI_TEST_EVENT_CODE;
const hash = value => createHash('sha256').update(String(value)).digest('hex');
const { ParamBuilder, PII_DATA_TYPE } = CapiParamBuilder;
const piiBuilder = new ParamBuilder();
const pii = (value, type) => piiBuilder.getNormalizedAndHashedPII(String(value).trim(), type);

async function eventData({ negocioId, negocio, source }) {
  let leadSnap = negocio.leadId ? await db.collection('leads').doc(negocio.leadId).get() : null;
  const lead = leadSnap?.data() || {};
  const userData = {};
  const rawPhone = String(lead.telefono || negocio.leadPhone || '').trim();
  const phone = (parsePhoneNumberFromString(rawPhone, 'MX')?.number || rawPhone).replace(/\D/g, '');
  if (phone) userData.ph = [pii(phone, PII_DATA_TYPE.PHONE) || hash(phone)];
  const email = String(negocio.contactEmail || '').trim().toLowerCase();
  if (email) userData.em = [pii(email, PII_DATA_TYPE.EMAIL) || hash(email)];
  const [first, ...last] = String(lead.nombre || '').trim().toLowerCase().split(/\s+/);
  if (first) userData.fn = pii(first, PII_DATA_TYPE.FIRST_NAME) || hash(first);
  if (last.length) userData.ln = pii(last.join(' '), PII_DATA_TYPE.LAST_NAME) || hash(last.join(' '));
  const externalId = negocio.leadId || phone || email;
  if (externalId) userData.external_id = pii(externalId, PII_DATA_TYPE.EXTERNAL_ID) || hash(externalId);
  const attr = lead.lastMetaAttribution || lead.metaAttribution || {};
  const customData = {
    source, lead_id: negocio.leadId, negocio_id: negocioId, slug: negocio.slug,
    sample_flow_mode: 'ai', channel: 'whatsapp_crm',
    meta_ad_id: lead.metaAdId || attr.adId || attr.sourceId,
    meta_adset_id: lead.metaAdSetId || attr.adSetId || attr.adsetId,
    meta_campaign_id: lead.metaCampaignId || attr.campaignId,
    meta_campaign_name: lead.metaCampaignName || attr.campaignName,
    meta_ctwa_clid: lead.metaCtwaClid || attr.ctwaClid,
  };
  return { userData, customData: Object.fromEntries(Object.entries(customData).filter(([, v]) => v !== undefined && v !== null && v !== '')) };
}

async function postEvent(event) {
  if (!event.userData.external_id && !event.userData.ph && !event.userData.em) throw new Error('Faltan datos de identidad.');
  const payload = {
    data: [{ event_name: event.eventName, event_id: event.eventId, event_time: event.eventTime,
      action_source: process.env.META_CAPI_ACTION_SOURCE || 'system_generated',
      user_data: event.userData, custom_data: event.customData }],
    ...(test ? { test_event_code: testCode } : {}),
  };
  const url = new URL(`https://graph.facebook.com/${process.env.META_CAPI_GRAPH_VERSION || 'v21.0'}/${datasetId}/events`);
  const response = await fetch(url, {
    method: 'POST', headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${accessToken}` },
    body: JSON.stringify(payload), signal: AbortSignal.timeout(15_000),
  });
  const body = await response.json();
  if (!response.ok) throw new Error(`Meta HTTP ${response.status}: ${body.error?.message || 'Solicitud rechazada'}`);
  return { ok: true, body, httpStatus: response.status };
}

try {
  const docs = await db.collection('Negocios').where('source', '==', 'whatsapp_sample_agent')
    .select('source', 'aiSampleLastSentHash', 'sampleLinkSentAt', 'sampleLinkSentUrl', 'metaConversions.sampleSent').get();
  const summary = { queriedAt: clock.toISOString(), totalAiBusinesses: docs.size, delivered: 0,
    eligible: 0, tooOld: 0, invalidDate: 0, alreadySent: 0, notDelivered: 0,
    firstDeliveredAt: null, lastDeliveredAt: null };
  const candidates = [];
  for (const doc of docs.docs) {
    const d = doc.data();
    if (!d.aiSampleLastSentHash || !d.sampleLinkSentAt || !d.sampleLinkSentUrl) { summary.notDelivered++; continue; }
    summary.delivered++;
    const deliveryTime = millis(d.sampleLinkSentAt);
    if (Number.isFinite(deliveryTime)) {
      const iso = new Date(deliveryTime).toISOString();
      if (!summary.firstDeliveredAt || iso < summary.firstDeliveredAt) summary.firstDeliveredAt = iso;
      if (!summary.lastDeliveredAt || iso > summary.lastDeliveredAt) summary.lastDeliveredAt = iso;
    }
    if (d.metaConversions?.sampleSent?.sentAt) { summary.alreadySent++; continue; }
    const age = +clock - millis(d.sampleLinkSentAt);
    if (!Number.isFinite(age) || age < 0) { summary.invalidDate++; continue; }
    if (age >= 7 * 86_400_000) { summary.tooOld++; continue; }
    summary.eligible++;
    candidates.push(doc);
  }
  candidates.sort((a, b) => millis(a.data().sampleLinkSentAt) - millis(b.data().sampleLinkSentAt));
  console.log(JSON.stringify({ mode: test ? 'test' : commit ? 'commit' : 'dry-run', ...summary }, null, 2));
  if (commit || test) {
    if (!datasetId || !accessToken) throw new Error('Faltan META_CAPI_DATASET_ID y META_CAPI_ACCESS_TOKEN en este entorno.');
    if (['0', 'false', 'off', 'no'].includes(String(process.env.META_CAPI_ENABLED || '').toLowerCase())) throw new Error('META_CAPI_ENABLED está desactivado.');
    if (test && !testCode) throw new Error('Falta --test-code=TEST... o META_CAPI_TEST_EVENT_CODE.');
    if (commit && testCode) throw new Error('Quita META_CAPI_TEST_EVENT_CODE para enviar históricos a producción.');
    if (test) {
      // A synthetic event is sent only with Meta's explicit test code. It must
      // never be mistaken for a real delivery or recorded as one in Firestore.
      const result = await postEvent({
        eventName: META_SAMPLE_SENT_EVENT, eventId: `sample_sent_test:${+clock}`,
        eventTime: Math.floor(+clock / 1000),
        userData: { external_id: hash('sample_sent_integration_test'), em: [hash('sample-sent-test@example.com')] },
        customData: { source: 'integration_test', sample_flow_mode: 'ai', channel: 'whatsapp_crm' },
      });
      if (!(Number(result.body.events_received) >= 1)) throw new Error('Meta no confirmó recepción.');
      console.log(JSON.stringify({ eventName: META_SAMPLE_SENT_EVENT, httpStatus: result.httpStatus,
        testAccepted: result.body.events_received, messages: result.body.messages || [], fbtraceId: result.body.fbtrace_id,
        productionHistoryUpdated: false }));
    } else {
      const tracker = createMetaSampleSentTracker({ db, postEvent, buildEventData: eventData });
      const selected = limit > 0 ? candidates.slice(0, limit) : candidates;
      let accepted = 0, failed = 0, skipped = 0;
      for (const doc of selected) {
        await tracker.enqueueExistingDelivery(doc.ref);
        const result = await tracker.send(doc.ref);
        if (result.ok) accepted++; else if (result.skipped) skipped++; else failed++;
      }
      console.log(JSON.stringify({ accepted, failed, skipped, test, productionHistoryUpdated: !test }));
      if (failed) process.exitCode = 1;
    }
  }
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
} finally {
  await admin.app().delete();
}
