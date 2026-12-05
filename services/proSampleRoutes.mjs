import { startProSampleReconciler } from './proSampleReconciler.mjs';
import { resolveNs } from 'node:dns/promises';
import { createProSampleHandler, createSampleRepository } from './proSampleDomains.mjs';

const isSuperAdmin = role => ['superadmin', 'super_admin'].includes(String(role || '').trim().toLowerCase());
const denied = (status, error) => ({ ok: false, response: { status, body: { success: false, error } } });

export async function authorizeProSamples(request, { admin, db }) {
  const match = String(request.headers.get('authorization') || '').match(/^Bearer\s+(\S+)$/i);
  if (!match) return denied(401, 'Inicia sesión como super admin para gestionar las muestras.');
  let decoded;
  try { decoded = await admin.auth().verifyIdToken(match[1], true); }
  catch { return denied(401, 'Tu sesión es inválida o expiró. Vuelve a ingresar.'); }
  let user;
  try { user = (await db.collection('users').doc(decoded.uid).get()).data(); }
  catch { return denied(503, 'No se pudieron verificar los permisos. Vuelve a intentar.'); }
  if (user?.active === false || !(isSuperAdmin(decoded.role) || decoded.superAdmin === true || isSuperAdmin(user?.role))) {
    return denied(403, 'Solo super admin puede gestionar los subdominios de muestra.');
  }
  return { ok: true, uid: decoded.uid };
}

export function createCoreProSampleHandler({ admin, db, env = process.env, fetchImpl, dnsResolver = resolveNs }) {
  return createProSampleHandler({
    authorize: request => authorizeProSamples(request, { admin, db }),
    getRepository: () => db ? createSampleRepository(db) : null,
    env, fetchImpl, resolveNs: dnsResolver,
  });
}

export function registerProSampleRoutes(app, options) {
  const handler = createCoreProSampleHandler(options);
  const endpoint = async (req, res) => {
    try {
      const request = new Request('https://core.local/api/admin/pro-samples', {
        method: req.method,
        headers: { authorization: req.headers.authorization || '' },
        ...(req.method === 'POST' ? { body: JSON.stringify(req.body ?? null) } : {}),
      });
      const response = await handler(request);
      return res.status(response.status).set('Cache-Control', 'no-store').json(await response.json());
    } catch {
      return res.status(500).set('Cache-Control', 'no-store').json({ success: false, error: 'No se pudo completar la solicitud de muestras.' });
    }
  };
  app.get('/api/admin/pro-samples', endpoint);
  app.post('/api/admin/pro-samples', endpoint);
  return options.background === false ? () => {} : startProSampleReconciler(options);
}
