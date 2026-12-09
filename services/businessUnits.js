import { createHash } from 'node:crypto';

export const WEB_UNIT_ID = 'web';
export const UNIT_STAGES = ['new', 'qualifying', 'demo', 'proposal', 'won', 'lost'];
export const clean = (value, max = 500) => String(value ?? '').trim().slice(0, max);
export const millis = value => value?.toMillis?.() || new Date(value || 0).getTime() || 0;
export const sharedUnitId = lead => lead.sharedBusinessUnitId || (lead.activeBusinessUnitChannelId === 'dedicated' ? 'web' : lead.activeBusinessUnitId || 'web');
export const opportunityId = (leadId, unitId) => createHash('sha256').update(JSON.stringify([leadId, unitId])).digest('hex');
export const unitSessionId = id => `crm-unit-${validUnitId(id)}`;
export function validUnitId(value) {
  if (!/^[a-z][a-z0-9-]{0,47}$/.test(String(value || ''))) throw Object.assign(Error('Usa un identificador de letras minúsculas, números y guiones.'), { status: 400 });
  return value;
}
export function canManageUnits(user) {
  return user?.active !== false && ['admin', 'superadmin'].includes(String(user?.role || '').toLowerCase().replace(/_/g, ''));
}
export function belongsToUnit(lead, id) {
  return !id || (lead.businessUnitIds?.length ? lead.businessUnitIds.includes(id) : (lead.activeBusinessUnitId || WEB_UNIT_ID) === id);
}
export function webOpportunityStage(lead) {
  const status = String(lead.estado || '').toLowerCase();
  if (['compro', 'cliente', 'ganado', 'won', 'pagado'].includes(status) || lead.planDeposit?.status === 'paid' || lead.webSales?.closing?.depositPaidAt || lead.webSales?.closing?.paidAt) return 'won';
  if (['no interesado', 'perdido', 'lost'].includes(status) || lead.webSales?.stage === 'lost') return 'lost';
  if (lead.closing || ['closing', 'payment_sent'].includes(lead.webSales?.stage)) return 'proposal';
  if (['sample_generated', 'sample_sent', 'sample_opened', 'sample_feedback'].includes(lead.webSales?.stage)) return 'demo';
  return lead.sampleAgent?.history?.length || lead.webSales?.stage && lead.webSales.stage !== 'new_lead' ? 'qualifying' : 'new';
}

export function normalizeBusinessUnit(raw, id) {
  validUnitId(id);
  if (!clean(raw.name, 100)) throw Object.assign(Error('Escribe el nombre de la unidad.'), { status: 400 });
  const hours = raw.followup?.hours ?? [24, 48];
  if (!Array.isArray(hours) || hours.length > 5 || hours.some(h => !Number.isFinite(Number(h)) || Number(h) < 1 || Number(h) > 720)) throw Object.assign(Error('Configura hasta cinco seguimientos de 1 a 720 horas.'), { status: 400 });
  const timezone = clean(raw.timezone || 'America/Monterrey', 80);
  new Intl.DateTimeFormat('es-MX', { timeZone: timezone }).format();
  const words = value => [...new Set((Array.isArray(value) ? value : []).map(v => clean(v, 100)).filter(Boolean))].slice(0, 30);
  return { id, name: clean(raw.name, 100), description: clean(raw.description, 500), active: raw.active !== false,
    engine: id === WEB_UNIT_ID ? 'legacy-web' : 'conversation', timezone,
    channel: raw.channel === 'dedicated' && id !== WEB_UNIT_ID ? 'dedicated' : 'shared',
    keywords: words(raw.keywords), campaignIds: words(raw.campaignIds),
    agent: { enabled: raw.agent?.enabled !== false, name: clean(raw.agent?.name || raw.name, 100),
      instructions: clean(raw.agent?.instructions, 6000), knowledge: clean(raw.agent?.knowledge, 14000),
      welcome: clean(raw.agent?.welcome, 1500), handoff: clean(raw.agent?.handoff || 'Reviso tu consulta para darte la información correcta. Quedo pendiente por aquí.', 1000) },
    followup: { enabled: raw.followup?.enabled === true, hours: hours.map(Number),
      message: clean(raw.followup?.message || `Hola, te escribo de ${clean(raw.name, 100)}. ¿Te gustaría que retomemos la información?`, 1500) },
  };
}

export const DEFAULT_BUSINESS_UNITS = [
  normalizeBusinessUnit({ name: 'Páginas web · Negocios Web MX', description: 'Venta y preparación de páginas web.', keywords: ['página web', 'páginas web', 'sitio web', 'negocioswebmx'], active: true }, 'web'),
  normalizeBusinessUnit({ name: 'Venbo', description: 'Sistema de control de asistencia de Negocios Web MX.', keywords: ['venbo', 'control de asistencia', 'sistema de asistencia'], active: true,
    agent: { name: 'Asistente Venbo', knowledge: 'Venbo es una unidad de negocio de Negocios Web MX. Es un sistema de control de asistencia que ya está desarrollado. No hay precios, funciones específicas, métodos de registro, integraciones ni condiciones comerciales confirmadas en esta configuración.',
      instructions: 'Atiende interesados en Venbo. Conoce el nombre, la empresa, cuántas personas necesitan registrar y qué problema buscan resolver. Pregunta solo lo pendiente, de manera natural. Si pide una demostración, registra el interés y solicita atención humana para coordinarla. No prometas una cita, acceso ni activación sin confirmación.',
      welcome: 'Hola, gracias por tu interés en Venbo, nuestro sistema de control de asistencia. ¿Para qué empresa lo estás buscando?' },
    followup: { enabled: true, hours: [24, 48], message: 'Hola, te escribo de Venbo, de Negocios Web MX. ¿Te gustaría que retomemos la información sobre el control de asistencia para tu empresa?' },
  }, 'venbo'),
];

export function createBusinessUnitStore({ db, now = Date.now }) {
  const collection = db.collection('BusinessUnits');
  let cache;
  async function list({ fresh = false } = {}) {
    if (!fresh && cache && now() - cache.at < 10000) return structuredClone(cache.units);
    const snap = await collection.limit(101).get();
    const units = new Map(DEFAULT_BUSINESS_UNITS.map(unit => [unit.id, unit]));
    for (const doc of snap.docs) units.set(doc.id, { ...doc.data(), id: doc.id });
    const result = [...units.values()].sort((a, b) => a.id === 'web' ? -1 : b.id === 'web' ? 1 : a.name.localeCompare(b.name));
    cache = { at: now(), units: result };
    return structuredClone(result);
  }
  async function get(id, options) { return (await list(options)).find(unit => unit.id === id) || null; }
  async function save(id, raw, user) {
    const config = normalizeBusinessUnit(raw, id);
    const current = await get(id, { fresh: true });
    if (!current && (await list()).length >= 100) throw Error('El máximo es de 100 unidades.');
    const ref = collection.doc(id);
    await db.runTransaction(async tx => {
      const previous = (await tx.get(ref)).data();
      tx.set(ref, { ...config, revision: (previous?.revision || 0) + 1, createdAt: previous?.createdAt || new Date(now()), updatedAt: new Date(now()), updatedBy: user.uid });
    });
    cache = null;
    return get(id, { fresh: true });
  }
  return { list, get, save };
}

const normalized = value => clean(value, 6000).normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
const mentions = (text, word) => Boolean(normalized(word) && ` ${normalized(text)} `.includes(` ${normalized(word)} `));
export function routeBusinessUnit({ units, lead = {}, text = '', campaignIds = [], dedicatedUnitId = '', existing = true }) {
  if (dedicatedUnitId) return { unitId: dedicatedUnitId };
  const eligible = units;
  const campaigns = eligible.filter(u => u.campaignIds?.some(id => campaignIds.includes(id)));
  const matches = campaigns.length ? campaigns : eligible.filter(u => [u.id, ...u.keywords || []].some(word => mentions(text, word)));
  if (matches.length === 1) return { unitId: matches[0].id };
  if (matches.length > 1) return { choices: matches.filter(u => u.active).map(u => u.id) };
  if (lead.businessUnitChoice?.length) {
    const index = /^\s*[1-9]\d?\s*$/.test(text) ? Number(text.trim()) - 1 : -1;
    if (index >= 0 && lead.businessUnitChoice[index]) return { unitId: lead.businessUnitChoice[index] };
    return { choices: lead.businessUnitChoice.filter(id => eligible.some(u => u.id === id && u.active)) };
  }
  if (lead.sharedBusinessUnitId || lead.activeBusinessUnitId && lead.activeBusinessUnitChannelId !== 'dedicated') return { unitId: sharedUnitId(lead) };
  const active = eligible.filter(u => u.active);
  if (!existing && active.length > 1 && !campaignIds.length) return { choices: active.map(u => u.id) };
  return { unitId: 'web' };
}
