export const SAMPLE_ROOT_DOMAIN = 'negociosweb.mx';
const RESERVED = new Set(['www', 'api', 'admin', 'super-admin', 'superadmin', 'cliente', 'clientes', 'acceso', 'login', 'app', 'panel', 'mail', 'webmail', 'smtp', 'imap', 'pop', 'ftp', 'autodiscover', 'autoconfig', 'ns1', 'ns2', 'cdn', 'assets', 'static', 'status', 'support', 'soporte', 'plataforma-nw']);

export function sampleError(message, status = 400, code = 'INVALID_SAMPLE') {
  return Object.assign(new Error(message), { status, code });
}

export function parseVercelSource(value) {
  const raw = String(value || '').trim();
  let url;
  try { url = new URL(raw.includes('://') ? raw : `https://${raw}`); }
  catch { throw sampleError('Pega una liga válida de Vercel.'); }
  if (url.protocol !== 'https:' || url.username || url.password || url.port || url.pathname !== '/' || url.search || url.hash || !/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.vercel\.app$/.test(url.hostname)) {
    throw sampleError('Usa la dirección principal HTTPS del proyecto, por ejemplo universidad-cristiana.vercel.app, sin rutas ni parámetros.');
  }
  if (url.hostname === 'plataforma-nw.vercel.app') throw sampleError('La plataforma de Negocios Web no puede usarse como muestra.');
  return { sourceUrl: url.origin, sourceHost: url.hostname };
}

export function normalizeSampleLabel(value) {
  const label = String(value || '').trim().toLowerCase();
  if (!/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(label) || RESERVED.has(label) || label.startsWith('xn--')) {
    throw sampleError('Elige un subdominio de 1 a 63 letras, números o guiones, sin espacios. Ese nombre no debe estar reservado para la plataforma.');
  }
  return label;
}

export function suggestSampleLabel(source) {
  try { return normalizeSampleLabel(parseVercelSource(source).sourceHost.split('.')[0]); }
  catch { return ''; }
}
