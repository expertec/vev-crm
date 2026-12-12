import { randomUUID } from 'node:crypto';
import { AI_SAMPLE_VERSION, aiSampleInputHash, generateAiSample, normalizeAiSampleInput, publicImageUrl } from './aiSampleGenerator.js';
import { basicPageJobOf } from './basicPagePolicy.js';

const LEASE_MS = 15 * 60_000;
const running = new Set();
const pending = job => ['queued', 'running'].includes(job.state);

export async function queueBasicPageJob(db, ref, data) {
  let videos = [];
  if (data.leadId) {
    const messages = await db.collection('leads').doc(data.leadId).collection('messages')
      .where('mediaType', '==', 'video').where('sender', '==', 'lead').limit(2).get();
    videos = messages.docs.map(doc => publicImageUrl(doc.data().mediaUrl)).filter(Boolean);
  }
  const input = normalizeAiSampleInput({ ...data, videoURLs: [...videos, ...(data.videoURLs || [])] });
  const inputHash = aiSampleInputHash(input);
  return db.runTransaction(async tx => {
    const current = (await tx.get(ref)).data() || {};
    const job = basicPageJobOf(current);
    if (pending(job)) return { queued: true, duplicate: true };
    if (current.aiSampleJob?.purpose !== 'basic-page' && ['queued', 'running', 'sending', 'paused'].includes(current.aiSampleJob?.state)) throw Object.assign(Error('Espera a que termine la generación anterior.'), { status: 409 });
    const ready = current.schema?.aiPage?.inputHash === inputHash;
    tx.set(ref, {
      ...data, pageType: 'basic', generationPurpose: 'basic-page',
      basicPageJob: { id: randomUUID(), purpose: 'basic-page', state: ready ? 'completed' : 'queued', input, inputHash, requestedAt: new Date(), error: '' },
      status: ready ? 'Página básica lista' : 'Página básica pendiente', updatedAt: new Date(),
    }, { merge: true });
    return { queued: !ready, ready, duplicate: ready };
  });
}

function imageStoreFor(bucket, negocioId) {
  const fileFor = key => bucket.file(`web-assets/basic-pages/${negocioId}/${key}.webp`);
  const urlFor = async file => (await file.getSignedUrl({ action: 'read', expires: '2100-01-01' }))[0];
  return {
    async get(key) { const file = fileFor(key); return (await file.exists())[0] ? urlFor(file) : ''; },
    async put(key, buffer) { const file = fileFor(key); await file.save(buffer, { contentType: 'image/webp', resumable: false }); return urlFor(file); },
  };
}

export async function runBasicPageJob({ db, negocioRef: ref, bucket, generate = generateAiSample, logger = console }) {
  if (running.has(ref.id)) return;
  running.add(ref.id);
  let claimed;
  try {
    claimed = await db.runTransaction(async tx => {
      const data = (await tx.get(ref)).data() || {};
      if (data.basicPageJob?.state !== 'queued') return null;
      tx.update(ref, { 'basicPageJob.state': 'running', 'basicPageJob.leaseUntil': new Date(Date.now() + LEASE_MS), status: 'Generando página básica' });
      return data;
    });
    if (!claimed) return;
    const { id, input, inputHash } = claimed.basicPageJob;
    const schema = claimed.schema?.aiPage?.inputHash === inputHash ? claimed.schema : await generate(input, {
      imageStore: imageStoreFor(bucket, ref.id), usageContext: { leadId: claimed.leadId || '', negocioId: ref.id, purpose: 'basic_page' },
      savedDesign: claimed.basicPageDesignDraft?.inputHash === inputHash ? claimed.basicPageDesignDraft.design : null,
      saveDesign: design => db.runTransaction(async tx => {
        const current = (await tx.get(ref)).data() || {};
        if (current.basicPageJob?.id === id && current.basicPageJob.state === 'running') tx.update(ref, { basicPageDesignDraft: { inputHash, design } });
      }),
    });
    await db.runTransaction(async tx => {
      const current = (await tx.get(ref)).data() || {};
      if (current.basicPageJob?.id !== id || current.basicPageJob.state !== 'running') return;
      tx.update(ref, { schema, pageType: 'basic', designVersion: AI_SAMPLE_VERSION, status: 'Página básica lista',
        'basicPageJob.state': 'completed', 'basicPageJob.finishedAt': new Date(), 'basicPageJob.error': '',
        basicPageDesignDraft: null, processedAt: new Date(), lastGeneratedAt: new Date(), updatedAt: new Date() });
    });
  } catch (error) {
    logger.warn('[basic-page] generación fallida:', error.message);
    if (claimed) await db.runTransaction(async tx => {
      const current = (await tx.get(ref)).data() || {};
      if (current.basicPageJob?.id === claimed.basicPageJob.id && current.basicPageJob.state === 'running') {
        tx.update(ref, { 'basicPageJob.state': 'failed', 'basicPageJob.error': String(error.message).slice(0, 500), 'basicPageJob.finishedAt': new Date(), status: 'Error página básica' });
      }
    });
  } finally { running.delete(ref.id); }
}

export async function resumeBasicPageJobs(options) {
  const queued = await options.db.collection('Negocios').where('basicPageJob.state', '==', 'queued').limit(2).get();
  for (const doc of queued.docs) await runBasicPageJob({ ...options, negocioRef: doc.ref });
  const active = await options.db.collection('Negocios').where('basicPageJob.state', '==', 'running').limit(10).get();
  for (const doc of active.docs) await options.db.runTransaction(async tx => {
    const data = (await tx.get(doc.ref)).data() || {};
    const job = data.basicPageJob || {};
    const until = job.leaseUntil?.toMillis?.() || new Date(job.leaseUntil || 0).getTime();
    if (job.state === 'running' && until < Date.now()) tx.update(doc.ref, { 'basicPageJob.state': 'failed', 'basicPageJob.error': 'La generación se interrumpió. Puedes reintentar con el borrador guardado.', status: 'Error página básica' });
  });
}
