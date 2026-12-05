import { randomUUID } from 'node:crypto';
import { cloudflareDnsConfigured, createProSampleCloudflare } from './proSampleCloudflare.mjs';
import { SAMPLE_ROOT_DOMAIN, normalizeSampleLabel, parseVercelSource, sampleError } from './proSampleDomainInput.mjs';

const COLLECTION = 'ProSampleDomainsPrivate';
const enc = encodeURIComponent;
const timestamp = () => new Date().toISOString();

export function sampleConfiguration(env) {
  return { configured: Boolean(env.VERCEL_TOKEN), missing: env.VERCEL_TOKEN ? [] : ['VERCEL_TOKEN'], rootDomain: SAMPLE_ROOT_DOMAIN, dnsAutomation: { provider: 'cloudflare', configured: cloudflareDnsConfigured(env) } };
}

export function createSampleRepository(db, now = timestamp) {
  const collection = db.collection(COLLECTION);
  return {
    async list() {
      const snapshot = await collection.orderBy('updatedAt', 'desc').limit(100).get();
      return snapshot.docs.map(doc => doc.data());
    },
    async listPending() {
      const snap = await collection.where('status', 'in', ['pending_dns', 'pending_verification', 'pending_https', 'configuring', 'needs_setup', 'error']).limit(100).get();
      return snap.docs.map(doc => doc.data());
    },
    async stopAutomatic(label) {
      await db.runTransaction(async tx => {
        const ref = collection.doc(label), previous = (await tx.get(ref)).data();
        if (!previous || previous.status === 'ready' || previous.leaseUntil > now()) return;
        tx.set(ref, { ...previous, status: 'error', autoNextCheckAt: '', autoStopped: true, message: 'No se confirmó el dominio dentro del plazo automático. Usa Verificar para iniciar otro intento.', updatedAt: now() });
      });
    },
    async get(label) { return (await collection.doc(label).get()).data() || null; },
    async reserve(input, uid) {
      const business = await db.collection('Negocios').where('dominio', '==', input.domain).limit(1).get();
      if (!business.empty) throw sampleError('Este subdominio ya pertenece a un negocio del panel. Elige otro nombre.', 409, 'DOMAIN_IN_USE');
      const lease = randomUUID();
      const ref = collection.doc(input.label);
      await db.runTransaction(async tx => {
        const previous = (await tx.get(ref)).data();
        if (previous && (previous.projectId !== input.projectId || previous.teamId !== input.teamId)) throw sampleError('Este subdominio ya está vinculado a otra web.', 409, 'DOMAIN_IN_USE');
        if (previous?.leaseUntil && previous.leaseUntil > now()) throw sampleError('Esta muestra se está configurando. Espera un momento y vuelve a verificar.', 409, 'SAMPLE_BUSY');
        tx.set(ref, { ...previous, ...input, status: 'configuring', message: 'Configurando el enlace y el DNS automáticamente.', autoAttempts: Number(previous?.autoAttempts || 0) + 1, autoStopped: false, autoUntil: previous?.autoUntil > now() ? previous.autoUntil : new Date(Date.parse(now()) + 86400000).toISOString(), autoNextCheckAt: new Date(Date.parse(now()) + 60000).toISOString(), updatedAt: now(), createdAt: previous?.createdAt || now(), createdBy: previous?.createdBy || uid, updatedBy: uid, lease, leaseUntil: new Date(Date.parse(now()) + 180000).toISOString() });
      });
      return lease;
    },
    async finish(label, lease, patch) {
      return db.runTransaction(async tx => {
        const ref = collection.doc(label), previous = (await tx.get(ref)).data();
        if (!previous || previous.lease !== lease) throw sampleError('La configuración cambió. Recarga la lista.', 409, 'SAMPLE_CHANGED');
        const pending = ['pending_dns', 'pending_verification', 'pending_https', 'needs_setup'].includes(patch.status) || patch.autoRetryable === true;
        const delay = Math.min(300000, 30000 * (2 ** Math.min(Number(previous.autoAttempts || 1), 4)));
        const record = { ...previous, ...patch, autoRetryable: patch.autoRetryable === true, autoNextCheckAt: pending ? new Date(Date.parse(now()) + delay).toISOString() : '', lease: '', leaseUntil: '', updatedAt: now() };
        tx.set(ref, record);
        return record;
      });
    },
  };
}

export function publicSample(record) {
  const { lease, leaseUntil, createdBy, updatedBy, teamId, ...safe } = record;
  return safe;
}

export function createProSampleService({ repository, env = process.env, fetchImpl = fetch, resolveNs, now = timestamp }) {
  const cloudflare = createProSampleCloudflare({ env, fetchImpl });
  const teamId = String(env.VERCEL_TEAM_ID || env.VERCEL_ORG_ID || '').trim();
  async function api(path, { method = 'GET', body, query = {}, optional404 = false } = {}) {
    if (!env.VERCEL_TOKEN) throw sampleError('Configura VERCEL_TOKEN en el servidor para conectar las muestras.', 503, 'VERCEL_NOT_CONFIGURED');
    const url = new URL(path, 'https://api.vercel.com');
    if (teamId) url.searchParams.set('teamId', teamId);
    Object.entries(query).forEach(([key, value]) => url.searchParams.set(key, String(value)));
    let response;
    try {
      response = await fetchImpl(url.href, { method, redirect: 'error', cache: 'no-store', headers: { Authorization: `Bearer ${env.VERCEL_TOKEN}`, ...(body ? { 'Content-Type': 'application/json' } : {}) }, ...(body ? { body: JSON.stringify(body) } : {}), signal: AbortSignal.timeout(10000) });
    } catch { throw sampleError('Vercel no respondió a tiempo. Puedes reintentar sin crear otra muestra.', 502, 'VERCEL_UNAVAILABLE'); }
    if (optional404 && response.status === 404) return null;
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) {
      const error = sampleError([401, 403].includes(response.status) ? 'El token de Vercel no tiene acceso a este proyecto o equipo.' : response.status === 429 ? 'Vercel limitó las solicitudes. Espera un momento antes de reintentar.' : 'Vercel no pudo completar la configuración. Verifica el proyecto y sus dominios.', 502, 'VERCEL_REQUEST_FAILED');
      error.upstreamStatus = response.status;
      throw error;
    }
    return payload;
  }

  async function resolveProject(sourceHost) {
    const alias = await api(`/v4/aliases/${enc(sourceHost)}`, { optional404: true });
    const deploymentId = alias?.deploymentId || alias?.deployment?.id || sourceHost;
    const deployment = await api(`/v13/deployments/${enc(deploymentId)}`, { optional404: true });
    const projectId = alias?.projectId || deployment?.projectId;
    if (!projectId || !deployment || deployment.projectId !== projectId) throw sampleError('No encontramos esa web en el equipo de Vercel configurado. Revisa la liga y el acceso del token.', 422, 'PROJECT_NOT_FOUND');
    if (deployment.target !== 'production' || deployment.readyState !== 'READY') throw sampleError('Usa la liga de producción de un proyecto que ya esté publicado y listo en Vercel.', 422, 'PRODUCTION_REQUIRED');
    if (projectId === env.VERCEL_PROJECT_ID) throw sampleError('No puedes usar el proyecto de la plataforma como muestra.');
    const project = await api(`/v9/projects/${enc(projectId)}`);
    return { projectId, projectName: String(project.name || sourceHost).slice(0, 150) };
  }

  const domainPath = (projectId, domain) => `/v9/projects/${enc(projectId)}/domains/${enc(domain)}`;
  async function attachDomain(projectId, domain) {
    let existing = await api(domainPath(projectId, domain), { optional404: true });
    if (!existing) {
      try { existing = await api(`/v10/projects/${enc(projectId)}/domains`, { method: 'POST', body: { name: domain } }); }
      catch (error) {
        if (![400, 409, 422].includes(error.upstreamStatus)) throw error;
        existing = await api(domainPath(projectId, domain), { optional404: true });
        if (!existing) throw sampleError('Ese subdominio está asignado a otro proyecto en Vercel. No se movió ni reemplazó.', 409, 'VERCEL_DOMAIN_IN_USE');
      }
    }
    if (existing.redirect || existing.gitBranch || existing.customEnvironmentId) throw sampleError('Este subdominio tiene una redirección o un entorno especial en Vercel. Elige otro nombre.', 409, 'DOMAIN_CONFIGURATION_CONFLICT');
    return existing;
  }

  function dnsInstructions(config, label) {
    const candidates = [...(config.recommendedCNAME || [])].sort((a, b) => Number(a.rank) - Number(b.rank));
    const target = candidates[0]?.value;
    // Only accept Vercel DNS destinations from the authenticated provider response.
    return typeof target === 'string' && /^[a-z0-9.-]+\.(?:vercel-dns\.com|vercel-dns-\d+\.com)\.?$/i.test(target)
      ? { type: 'CNAME', name: label, value: target.replace(/\.$/, '') }
      : null;
  }

  async function createDnsIfManaged(dns) {
    if (!dns || !resolveNs) return 'manual';
    const nameservers = await Promise.race([resolveNs(SAMPLE_ROOT_DOMAIN), new Promise(resolve => { const timer = setTimeout(() => resolve([]), 3000); timer.unref?.(); })]).catch(() => []);
    if (!nameservers.length || !nameservers.every(ns => /(?:^|\.)vercel-dns\.com\.?$/i.test(ns))) return 'manual';
    let until;
    for (let page = 0; page < 10; page++) {
      const payload = await api(`/v5/domains/${SAMPLE_ROOT_DOMAIN}/records`, { query: { limit: 100, ...(until ? { until } : {}) } });
      if (!Array.isArray(payload.records)) return 'manual';
      const records = payload.records.filter(record => [dns.name, `${dns.name}.${SAMPLE_ROOT_DOMAIN}`].includes(record.name));
      if (records.length) return records.every(record => record.type === 'CNAME' && record.value?.replace(/\.$/, '') === dns.value) ? 'existing' : 'conflict';
      if (!payload.pagination?.next) {
        await api(`/v2/domains/${SAMPLE_ROOT_DOMAIN}/records`, { method: 'POST', body: { ...dns, ttl: 60 } });
        return 'created';
      }
      if (until === payload.pagination.next) return 'manual';
      until = payload.pagination.next;
    }
    return 'manual';
  }

  async function inspect(record, projectDomain) {
    let config = await api(`/v6/domains/${enc(record.domain)}/config`, { query: { projectIdOrName: record.projectId } });
    const dns = dnsInstructions(config, record.label);
    let automation = null, dnsAction = 'none';
    let nameservers = [];
    if (resolveNs && (config.misconfigured !== false || projectDomain.verified !== true)) {
      nameservers = await Promise.race([resolveNs(SAMPLE_ROOT_DOMAIN), new Promise(resolve => { const timer = setTimeout(() => resolve([]), 3000); timer.unref?.(); })]).catch(() => []);
    }
    const onCloudflare = nameservers.length > 0 && nameservers.every(ns => /(?:^|\.)ns\.cloudflare\.com\.?$/i.test(ns));
    if ((config.misconfigured !== false || projectDomain.verified !== true) && onCloudflare) {
      try {
        automation = await cloudflare.sync({ ...record, dns, verification: projectDomain.verification || [] });
        dnsAction = 'automatic';
        projectDomain = await api(`${domainPath(record.projectId, record.domain)}/verify`, { method: 'POST' }).catch(() => projectDomain);
        config = await api(`/v6/domains/${enc(record.domain)}/config`, { query: { projectIdOrName: record.projectId } });
      } catch (error) {
        const setup = ['CLOUDFLARE_DNS_NOT_CONFIGURED', 'CLOUDFLARE_DNS_PERMISSION_DENIED', 'CLOUDFLARE_ZONE_NOT_FOUND', 'CLOUDFLARE_ZONE_INVALID'].includes(error.code);
        return { status: setup ? 'needs_setup' : error.code === 'CLOUDFLARE_DNS_CONFLICT' ? 'error' : 'pending_dns', message: error.message, dns, dnsAction: 'automatic', dnsAutomation: { provider: 'cloudflare', status: setup ? 'needs_setup' : 'failed', code: error.code }, verification: projectDomain.verification || [] };
      }
    } else if (config.misconfigured !== false) {
      try { dnsAction = await createDnsIfManaged(dns); } catch { dnsAction = 'manual'; }
    }
    const common = { dns, dnsAction, dnsAutomation: automation, verification: projectDomain.verification || [] };
    if (config.misconfigured !== false) return { ...common, status: 'pending_dns', message: automation ? 'DNS configurado automáticamente. Estamos esperando la propagación; el sistema seguirá verificando.' : dnsAction === 'conflict' ? 'Existe un registro DNS diferente. No se sobrescribió.' : dnsAction === 'created' ? 'Registro DNS creado automáticamente. Estamos esperando la propagación.' : 'Estamos comprobando la configuración DNS del dominio. La verificación continuará automáticamente.' };
    if (projectDomain.verified !== true) return { ...common, status: 'pending_verification', message: automation ? 'TXT de propiedad agregado automáticamente. Esperando la confirmación de Vercel.' : 'Esperando la verificación de propiedad del dominio.' };
    // Check the generated HTTPS address without forwarding tokens or following off-domain redirects.
    let current = new URL(record.url);
    for (let step = 0; step < 4; step++) {
      let response;
      try { response = await fetchImpl(current.href, { method: 'GET', redirect: 'manual', cache: 'no-store', signal: AbortSignal.timeout(6000) }); }
      catch { return { status: 'pending_https', message: 'Esperando que el certificado HTTPS y el sitio estén disponibles. Vuelve a verificar.', dns }; }
      await response.body?.cancel?.();
      if (response.status >= 200 && response.status < 300) return { ...common, status: 'ready', message: 'El enlace está listo para compartir.', verification: [], checkedAt: now() };
      const location = response.headers.get('location');
      if (response.status >= 300 && response.status < 400 && location) {
        const next = new URL(location, current);
        if (next.protocol === 'https:' && next.hostname === record.domain && !next.username && !next.password && !next.port) { current = next; continue; }
        return { status: 'pending_site', message: 'La web redirige fuera del subdominio. Revisa las redirecciones del proyecto antes de compartir.', dns };
      }
      return { status: 'pending_site', message: [401, 403].includes(response.status) ? 'El sitio pide acceso. Revisa la protección del despliegue en Vercel antes de compartir.' : 'El sitio todavía no responde correctamente. Revisa el despliegue y vuelve a verificar.', dns };
    }
    return { status: 'pending_site', message: 'El sitio tiene demasiadas redirecciones. Revisa su configuración.', dns };
  }

  return {
    async list() { return (await repository.list()).map(publicSample); },
    async configure(input, uid) {
      const { sourceUrl, sourceHost } = parseVercelSource(input.sourceUrl);
      const label = normalizeSampleLabel(input.label || sourceHost.split('.')[0]);
      const project = await resolveProject(sourceHost);
      const record = { label, domain: `${label}.${SAMPLE_ROOT_DOMAIN}`, url: `https://${label}.${SAMPLE_ROOT_DOMAIN}`, sourceUrl, sourceHost, name: String(input.name || project.projectName).trim().slice(0, 150), ...project, teamId };
      const lease = await repository.reserve(record, uid);
      try {
        const domain = await attachDomain(project.projectId, record.domain);
        // Verification is idempotent and only attempted for the exact attached domain.
        let verifiedDomain = domain;
        if (!domain.verified) verifiedDomain = await api(`${domainPath(project.projectId, record.domain)}/verify`, { method: 'POST' }).catch(() => domain);
        const result = await inspect(record, verifiedDomain);
        return publicSample(await repository.finish(label, lease, { ...result, errorCode: '' }));
      } catch (error) {
        await repository.finish(label, lease, { status: 'error', message: error.message, errorCode: error.code || 'CONFIGURATION_FAILED', autoRetryable: error.status >= 500 });
        throw error;
      }
    },
    async recheck(label, uid) {
      const previous = await repository.get(normalizeSampleLabel(label));
      if (!previous) throw sampleError('No encontramos esta muestra.', 404, 'SAMPLE_NOT_FOUND');
      if (previous.teamId !== teamId) throw sampleError('La muestra pertenece a otro equipo de Vercel. Revisa VERCEL_TEAM_ID.', 409, 'TEAM_CHANGED');
      return this.configure(previous, uid);
    },
  };
}

export function createProSampleHandler({ authorize, getRepository, env = process.env, fetchImpl, resolveNs }) {
  return async request => {
    const json = (body, status = 200) => Response.json(body, { status, headers: { 'Cache-Control': 'no-store' } });
    try {
      const context = await authorize(request);
      if (!context.ok) return json(context.response.body, context.response.status);
      const repository = getRepository();
      if (!repository) throw sampleError('El almacenamiento de muestras no está configurado en el servidor.', 503, 'STORAGE_NOT_CONFIGURED');
      const service = createProSampleService({ repository, env, fetchImpl, resolveNs });
      if (request.method === 'GET') return json({ success: true, config: sampleConfiguration(env), samples: await service.list() });
      const text = await request.text();
      if (text.length > 4096) throw sampleError('La solicitud es demasiado grande.', 413);
      let body;
      try { body = JSON.parse(text); } catch { throw sampleError('La solicitud no es válida.'); }
      if (!body || typeof body !== 'object') throw sampleError('La solicitud no es válida.');
      const sample = body.action === 'recheck' ? await service.recheck(body.label, context.uid) : body.action === 'create' ? await service.configure(body, context.uid) : (() => { throw sampleError('Acción de muestra no válida.'); })();
      return json({ success: true, sample });
    } catch (error) {
      return json({ success: false, code: error.code || 'SAMPLE_ERROR', error: error.status ? error.message : 'No se pudo configurar la muestra. Puedes reintentar desde la lista.' }, error.status || 500);
    }
  };
}
