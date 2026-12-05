import { SAMPLE_ROOT_DOMAIN, normalizeSampleLabel, sampleError } from './proSampleDomainInput.mjs';

export const cloudflareDnsConfigured = env => Boolean(String(env.CLOUDFLARE_DNS_API_TOKEN || env.CLOUDFLARE_API_TOKEN || '').trim());
const normalizeName = name => String(name || '').toLowerCase().replace(/\.$/, '');
const normalizeTxt = value => { try { if (value.startsWith('"') && value.endsWith('"')) return JSON.parse(value); } catch {} return value; };
const cnameTarget = value => typeof value === 'string' && /^[a-z0-9.-]+\.(?:vercel-dns\.com|vercel-dns-\d+\.com)\.?$/i.test(value);

export function createProSampleCloudflare({ env = process.env, fetchImpl = fetch }) {
  const token = String(env.CLOUDFLARE_DNS_API_TOKEN || env.CLOUDFLARE_API_TOKEN || '').trim();
  async function api(path, { method = 'GET', body, query = {} } = {}) {
    if (!token) throw sampleError('Falta conectar Cloudflare DNS en Render. Configura CLOUDFLARE_DNS_API_TOKEN una sola vez para automatizar las muestras.', 503, 'CLOUDFLARE_DNS_NOT_CONFIGURED');
    const url = new URL(`https://api.cloudflare.com/client/v4${path}`);
    for (const [key, value] of Object.entries(query)) url.searchParams.set(key, String(value));
    let response;
    try { response = await fetchImpl(url.href, { method, redirect: 'error', cache: 'no-store', headers: { Authorization: `Bearer ${token}`, 'Content-Type': 'application/json' }, ...(body ? { body: JSON.stringify(body) } : {}), signal: AbortSignal.timeout(8000) }); }
    catch { throw sampleError('Cloudflare no respondió a tiempo. El sistema volverá a intentar automáticamente.', 502, 'CLOUDFLARE_DNS_UNAVAILABLE'); }
    const payload = await response.json().catch(() => ({}));
    if (!response.ok || payload.success !== true) {
      const authFailure = [401,403].includes(response.status) || (payload.errors || []).some(e => [10000,9109].includes(e.code));
      throw sampleError(authFailure ? 'El token de Cloudflare necesita permisos DNS Edit y Zone Read sobre negociosweb.mx.' : 'Cloudflare no pudo completar la operación DNS. El sistema volverá a comprobarla.', 502, authFailure ? 'CLOUDFLARE_DNS_PERMISSION_DENIED' : 'CLOUDFLARE_DNS_REQUEST_FAILED');
    }
    return payload;
  }
  async function zoneId() {
    const configured = String(env.CLOUDFLARE_ZONE_ID || '').trim();
    let zone;
    if (configured) {
      if (!/^[a-f0-9]{32}$/i.test(configured)) throw sampleError('CLOUDFLARE_ZONE_ID no tiene un formato válido.',503,'CLOUDFLARE_ZONE_INVALID');
      zone = (await api(`/zones/${configured}`)).result;
    } else {
      const zones = (await api('/zones', { query: { name: SAMPLE_ROOT_DOMAIN, status: 'active', per_page: 50 } })).result;
      const matches = Array.isArray(zones) ? zones.filter(z => normalizeName(z.name) === SAMPLE_ROOT_DOMAIN && z.status === 'active') : [];
      if (matches.length === 1) zone = matches[0];
    }
    if (!zone || normalizeName(zone.name) !== SAMPLE_ROOT_DOMAIN || zone.status !== 'active' || !/^[a-f0-9]{32}$/i.test(zone.id)) throw sampleError('El token de Cloudflare debe tener acceso a la zona activa negociosweb.mx.',503,'CLOUDFLARE_ZONE_NOT_FOUND');
    return zone.id;
  }
  async function listRecords(id, name) {
    const records = [];
    for (let page = 1; page <= 20; page++) {
      const payload = await api(`/zones/${id}/dns_records`, { query: { name, page, per_page: 100 } });
      if (!Array.isArray(payload.result)) throw sampleError('Cloudflare devolvió una lista DNS inesperada.',502,'CLOUDFLARE_DNS_REQUEST_FAILED');
      records.push(...payload.result.filter(record => normalizeName(record.name) === name));
      if (!payload.result_info?.total_pages || page >= payload.result_info.total_pages) return records;
    }
    throw sampleError('La lista DNS supera el límite de comprobación. No se modificaron registros.',409,'CLOUDFLARE_DNS_CONFLICT');
  }
  async function ensureRecord(id, desired) {
    const existing = await listRecords(id, desired.name);
    const equal = record => record.type === desired.type && (desired.type === 'TXT' ? normalizeTxt(String(record.content || '')) === desired.content : normalizeName(record.content) === normalizeName(desired.content));
    const exact = existing.find(equal);
    if (desired.type === 'CNAME' && existing.some(record => !equal(record))) throw sampleError('Ese subdominio tiene otro registro DNS. Elige un nombre disponible; no se reemplazó el registro existente.',409,'CLOUDFLARE_DNS_CONFLICT');
    if (desired.type === 'TXT' && existing.some(record => record.type === 'CNAME')) throw sampleError('Existe un CNAME en el nombre de verificación. No se reemplazó ningún registro.',409,'CLOUDFLARE_DNS_CONFLICT');
    if (exact) {
      if (desired.type === 'CNAME' && exact.proxied) {
        if (!/^[a-f0-9]{32}$/i.test(String(exact.id))) throw sampleError('Cloudflare devolvió un identificador inesperado.',502,'CLOUDFLARE_DNS_REQUEST_FAILED');
        await api(`/zones/${id}/dns_records/${exact.id}`, { method: 'PATCH', body: { proxied: false } });
        return 'dns_only';
      }
      return 'existing';
    }
    try {
      await api(`/zones/${id}/dns_records`, { method: 'POST', body: { ...desired, ttl: 1, ...(desired.type === 'CNAME' ? { proxied: false } : {}), comment: 'Negocios Web · muestra Pro' } });
      return 'created';
    } catch(error) {
      // Recover a successful provider write whose response was lost, or a duplicate race.
      if (['CLOUDFLARE_DNS_REQUEST_FAILED','CLOUDFLARE_DNS_UNAVAILABLE'].includes(error.code)) {
        const after = await listRecords(id, desired.name);
        if (after.some(equal)) return 'existing';
      }
      throw error;
    }
  }
  return {
    async sync({ label, domain, dns, verification = [] }) {
      const safeLabel = normalizeSampleLabel(label);
      if (domain !== `${safeLabel}.${SAMPLE_ROOT_DOMAIN}` || !dns || dns.type !== 'CNAME' || dns.name !== safeLabel || !cnameTarget(dns.value)) throw sampleError('No se recibió una recomendación DNS válida de Vercel.',400,'CLOUDFLARE_DNS_INVALID');
      const txt = verification.filter(record => String(record.type || '').toUpperCase() === 'TXT').map(record => {
        const prefix = `vc-domain-verify=${domain},`;
        const value = String(record.value || '');
        if (normalizeName(record.domain) !== `_vercel.${SAMPLE_ROOT_DOMAIN}` || !value.startsWith(prefix) || !/^[a-zA-Z0-9_-]{8,128}$/.test(value.slice(prefix.length))) throw sampleError('Vercel devolvió una verificación fuera del alcance de esta muestra.',400,'CLOUDFLARE_VERIFICATION_INVALID');
        return { type: 'TXT', name: `_vercel.${SAMPLE_ROOT_DOMAIN}`, content: value };
      });
      const id = await zoneId();
      const cname = await ensureRecord(id, { type: 'CNAME', name: domain, content: normalizeName(dns.value) });
      const actions = [];
      for (const record of txt) actions.push(await ensureRecord(id, record));
      return { provider: 'cloudflare', status: 'configured', cname, txt: actions, message: 'CNAME y verificación configurados automáticamente en Cloudflare.' };
    },
  };
}
