import { resolveNs } from 'node:dns/promises';
import { createSampleRepository, createProSampleService } from './proSampleDomains.mjs';
const iso = () => new Date().toISOString();

export function createProSampleReconcileTick({ repository, service, now = iso, logger = console }) {
  let running = false;
  return async () => {
    if (running) return;
    running = true;
    try {
      const pending = await repository.listPending();
      let processed = 0;
      for (const record of pending) {
        if (record.autoStopped || record.status === 'ready' || (record.status === 'error' && !record.autoRetryable)) continue;
        if (record.leaseUntil > now() || record.autoNextCheckAt > now()) continue;
        const deadline = record.autoUntil || new Date(Date.parse(record.createdAt || now()) + 86400000).toISOString();
        if (deadline <= now() || Number(record.autoAttempts || 0) >= 60) { await repository.stopAutomatic(record.label); continue; }
        if (processed++ >= 3) break;
        try { await service.recheck(record.label, 'system:pro-samples'); }
        catch (error) { if (!['SAMPLE_BUSY','SAMPLE_CHANGED'].includes(error.code)) logger.warn?.('[pro-samples] Reintento pendiente', record.label, error.code || 'RETRY_FAILED'); }
      }
    } catch { logger.warn?.('[pro-samples] No se pudo consultar la cola automática. Se reintentará.'); }
    finally { running = false; }
  };
}

export function startProSampleReconciler({ db, env = process.env, fetchImpl, dnsResolver = resolveNs, logger = console }) {
  if (!db || !env.VERCEL_TOKEN) return () => {};
  const repository = createSampleRepository(db);
  const service = createProSampleService({ repository, env, fetchImpl, resolveNs: dnsResolver });
  const tick = createProSampleReconcileTick({ repository, service, logger });
  const first = setTimeout(tick, 2000); first.unref?.();
  const timer = setInterval(tick, 30000); timer.unref?.();
  return () => { clearTimeout(first); clearInterval(timer); };
}
