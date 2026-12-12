import multer from 'multer';
import { randomUUID } from 'node:crypto';
import { prepareSampleRecordedAudio } from './sampleAgentAudioLibrary.js';
import { canManageUnits, validUnitId, clean } from './businessUnits.js';

export const UNIT_AUDIO_MOMENTS = ['welcome', 'business', 'product', 'benefits', 'pricing', 'demo', 'trust', 'followup'];
const audiosFor = (db, unitId) => db.collection('BusinessUnits').doc(unitId).collection('audios');
const validPath = (unitId, moment, path) => UNIT_AUDIO_MOMENTS.includes(moment) && new RegExp(`^business-unit-audio/${validUnitId(unitId)}/${moment}/[a-f0-9-]+\\.ogg$`).test(path || '');

export async function loadBusinessUnitAudioOptions(db, unitId) {
  const snap = await audiosFor(db, validUnitId(unitId)).get();
  return snap.docs.filter(doc => doc.data().enabled && validPath(unitId, doc.id, doc.data().storagePath))
    .map(doc => ({ moment: doc.id, script: clean(doc.data().script, 1600), storagePath: doc.data().storagePath })).filter(audio => audio.script);
}

export async function resolveBusinessUnitAudio({ db, unitId, moment, expectedStoragePath }) {
  if (!UNIT_AUDIO_MOMENTS.includes(moment)) return null;
  const audio = (await audiosFor(db, validUnitId(unitId)).doc(moment).get()).data();
  if (!audio?.enabled || !audio.script || !audio.url || !validPath(unitId, moment, audio.storagePath) || audio.storagePath !== expectedStoragePath) return null;
  return audio;
}

export function registerBusinessUnitAudioRoutes(app, { db, bucket, store, readUser, prepare = prepareSampleRecordedAudio }) {
  const authorize = async (req, res, next) => {
    try {
      const user = await readUser(req);
      if (!canManageUnits(user)) return res.status(user ? 403 : 401).json({ error: 'Solo administradores pueden configurar los audios.' });
      const id = validUnitId(req.params.unitId);
      if (!await store.get(id) || id === 'web') return res.status(400).json({ error: 'Para páginas web usa Audios del asistente.' });
      req.unitAudioUser = user; next();
    } catch (error) { res.status(400).json({ error: error.message }); }
  };
  const moment = (req, res, next) => UNIT_AUDIO_MOMENTS.includes(req.params.moment) ? next() : res.status(400).json({ error: 'Momento del audio inválido.' });
  const base = '/api/crm/business-units/:unitId/audios';
  app.get(base, authorize, async (req, res) => {
    try {
      const snap = await audiosFor(db, req.params.unitId).get();
      res.json({ audios: snap.docs.filter(doc => validPath(req.params.unitId, doc.id, doc.data().storagePath)).map(doc => ({ ...doc.data(), moment: doc.id })) });
    } catch (error) { res.status(400).json({ error: error.message }); }
  });
  const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 8 * 1024 * 1024, files: 1, fields: 5 } }).single('audio');
  app.post(`${base}/:moment`, authorize, moment, (req, res) => upload(req, res, async error => {
    if (error) return res.status(400).json({ error: 'El audio debe pesar menos de 8 MB.' });
    let file;
    try {
      if (!req.file?.buffer?.length) throw Error('Graba o selecciona un audio.');
      const title = clean(req.body.title, 100), script = clean(req.body.script, 1600);
      if (!title || !script) throw Error('Escribe el nombre y lo que dice el audio.');
      const prepared = await prepare(req.file.buffer);
      const storagePath = `business-unit-audio/${req.params.unitId}/${req.params.moment}/${randomUUID()}.ogg`;
      file = bucket.file(storagePath);
      await file.save(prepared.buffer, { contentType: 'audio/ogg', resumable: false });
      const url = (await file.getSignedUrl({ action: 'read', expires: '2100-01-01' }))[0];
      const audio = { title, script, storagePath, url, enabled: req.body.enabled === 'true', duration: prepared.duration, updatedBy: req.unitAudioUser.uid, updatedAt: new Date() };
      await audiosFor(db, req.params.unitId).doc(req.params.moment).set(audio);
      res.json({ success: true, audio: { ...audio, moment: req.params.moment } });
    } catch (failure) {
      if (file) await file.delete({ ignoreNotFound: true }).catch(() => {});
      res.status(400).json({ error: failure.message });
    }
  }));
  app.patch(`${base}/:moment`, authorize, moment, async (req, res) => {
    try {
      if (typeof req.body.enabled !== 'boolean') throw Error('Indica si deseas activar o desactivar el audio.');
      const ref = audiosFor(db, req.params.unitId).doc(req.params.moment);
      if (!(await ref.get()).exists) return res.status(404).json({ error: 'Todavía no hay un audio para este momento.' });
      await ref.update({ enabled: req.body.enabled, updatedBy: req.unitAudioUser.uid, updatedAt: new Date() });
      res.json({ success: true });
    } catch (error) { res.status(400).json({ error: error.message }); }
  });
  app.delete(`${base}/:moment`, authorize, moment, async (req, res) => {
    try {
      const ref = audiosFor(db, req.params.unitId).doc(req.params.moment), audio = (await ref.get()).data();
      await ref.delete();
      if (audio && validPath(req.params.unitId, req.params.moment, audio.storagePath)) await bucket.file(audio.storagePath).delete({ ignoreNotFound: true });
      res.json({ success: true });
    } catch (error) { res.status(400).json({ error: error.message }); }
  });
}
