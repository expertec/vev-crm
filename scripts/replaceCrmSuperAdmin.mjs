// Operación solicitada por el propietario: conserva la cuenta existente de Sergio
// (incluidos sus permisos de Comapa) y retira la cuenta de prueba del CRM.
// Por defecto solo inspecciona. Preparar y finalizar son pasos separados.
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { randomBytes, randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import admin from 'firebase-admin';
import dotenv from 'dotenv';

export const SOURCE_EMAIL = 'xion@gmail.com';
export const TARGET_EMAIL = 'sergio@negociosweb.mx';
const SOURCE_UID = 'mbar538NNKc6MTJj34CuGav8sst2';
const TARGET_UID = 'comapa-admin-sergio';
const directory = path.dirname(fileURLToPath(import.meta.url));
const serverRoot = path.resolve(directory, '..');
const mappings = [
  ['leads', 'assignedTo'], ['leads', 'salesOwner'], ['tasks', 'assignedTo'],
  ['Negocios', 'ownerUID'], ['Negocios', 'ownerUid'],
  ['BusinessUnitOpportunities', 'assignedTo'],
];
const superAdmin = profile => profile?.active !== false && String(profile?.role || '').toLowerCase().replace(/_/g, '') === 'superadmin';
const userOrNull = async (auth, email) => { try { return await auth.getUserByEmail(email); } catch (error) { if (error.code === 'auth/user-not-found') return null; throw error; } };
const privateWrite = (file, data) => fs.writeFileSync(file, JSON.stringify(data, null, 2), { flag: 'wx', mode: 0o600 });

export function replacementProfile(source, target = {}) {
  if (!superAdmin(source)) throw Error('La cuenta de origen no es un superadmin activo.');
  if (target.active === false) throw Error('La cuenta de destino tiene un bloqueo explícito. Revisa antes de continuar.');
  return { ...target, email: TARGET_EMAIL, name: target.name || 'Sergio', role: 'superAdmin', active: true,
    permissions: { ...(source.permissions || {}), ...(target.permissions || {}) } };
}

export function referencePatch(data, field) {
  if (data[field] !== SOURCE_UID) return {};
  const patch = { [field]: TARGET_UID };
  if (field === 'assignedTo' || field === 'salesOwner') {
    const email = `${field}Email`;
    if (data[email] === SOURCE_EMAIL) patch[email] = TARGET_EMAIL;
    const name = `${field}Name`;
    if (data[name]) patch[name] = 'Sergio';
  }
  if (field === 'ownerUID' && data.ownerEmail === SOURCE_EMAIL) patch.ownerEmail = TARGET_EMAIL;
  return patch;
}

async function inspect(auth, db) {
  const [source, target] = await Promise.all([userOrNull(auth, SOURCE_EMAIL), userOrNull(auth, TARGET_EMAIL)]);
  if (source && source.uid !== SOURCE_UID || !target || target.uid !== TARGET_UID) throw Error('Las identidades cambiaron respecto de la revisión. No se modificó ninguna cuenta.');
  const [oldProfile, newProfile] = await Promise.all([db.collection('users').doc(SOURCE_UID).get(), db.collection('users').doc(TARGET_UID).get()]);
  const counts = await Promise.all(mappings.map(async ([collection, field]) => ({ collection, field, count: (await db.collection(collection).where(field, '==', SOURCE_UID).count().get()).data().count })));
  const [closing, oldAgent, newAgent, subcollections] = await Promise.all([
    db.collection('config').doc('closingAgent').get(), db.collection('salesAgents').doc(SOURCE_UID).get(),
    db.collection('salesAgents').doc(TARGET_UID).get(), db.collection('users').doc(SOURCE_UID).listCollections(),
  ]);
  return { source, target, sourceProfile: oldProfile.data(), targetProfile: newProfile.data(), counts,
    closingOwnedBySource: closing.data()?.ownerUid === SOURCE_UID, oldAgent: oldAgent.data(), newAgent: newAgent.data(), userSubcollections: subcollections.map(c => c.id) };
}

function apiKey() {
  const envFile = path.resolve(serverRoot, '../frontend-next-v2/.env.local');
  const env = fs.existsSync(envFile) ? dotenv.parse(fs.readFileSync(envFile)) : {};
  if (env.NEXT_PUBLIC_FIREBASE_PROJECT_ID && env.NEXT_PUBLIC_FIREBASE_PROJECT_ID !== 'merkagrama-crm') throw Error('La configuración del frontend apunta a otro proyecto.');
  const client = fs.readFileSync(path.resolve(serverRoot, '../frontend-next-v2/src/lib/firebase/client.js'), 'utf8');
  const key = env.NEXT_PUBLIC_FIREBASE_API_KEY || client.match(/apiKey:\s*'([^']+)'/)?.[1];
  if (!key) throw Error('No se encontró la clave pública de Firebase para verificar el inicio de sesión.');
  return key;
}

async function verifyAccess(auth, credentialsFile, expectedClaims) {
  const credentials = JSON.parse(fs.readFileSync(credentialsFile, 'utf8'));
  if (credentials.email !== TARGET_EMAIL) throw Error('El archivo privado no corresponde a la cuenta esperada.');
  const response = await fetch(`https://identitytoolkit.googleapis.com/v1/accounts:signInWithPassword?key=${encodeURIComponent(apiKey())}`, {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ email: TARGET_EMAIL, password: credentials.password, returnSecureToken: true }), signal: AbortSignal.timeout(20000),
  });
  const result = await response.json();
  if (!response.ok || result.localId !== TARGET_UID || !result.idToken) throw Error(`No se pudo verificar la nueva contraseña (${result.error?.message || response.status}). La cuenta de prueba se conserva.`);
  const base = 'https://firestore.googleapis.com/v1/projects/merkagrama-crm/databases/(default)/documents';
  const profileResponse = await fetch(`${base}/users/${TARGET_UID}`, { headers: { Authorization: `Bearer ${result.idToken}` }, signal: AbortSignal.timeout(20000) });
  const profile = await profileResponse.json();
  if (!profileResponse.ok || profile.fields?.role?.stringValue !== 'superAdmin' || profile.fields?.active?.booleanValue !== true) throw Error('El usuario nuevo no pudo leer su perfil superadmin. No retires la cuenta de prueba.');
  const leads = await fetch(`${base}:runQuery`, { method: 'POST', headers: { Authorization: `Bearer ${result.idToken}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ structuredQuery: { from: [{ collectionId: 'leads' }], select: { fields: [{ fieldPath: '__name__' }] }, limit: 1 } }), signal: AbortSignal.timeout(20000) });
  if (!leads.ok) throw Error('No se pudo comprobar la lectura de contactos con la cuenta nueva. La cuenta de prueba se conserva.');
  await leads.body?.cancel();
  const user = await auth.getUser(TARGET_UID);
  if (!isDeepStrictEqual(user.customClaims || {}, expectedClaims || {})) throw Error('Los permisos de Comapa cambiaron durante la operación. No retires la cuenta de prueba.');
  return { passwordLogin: true, crmProfileRead: true, crmLeadsRead: true, existingClaimsPreserved: true };
}

async function prepare(auth, db) {
  const state = await inspect(auth, db);
  if (!state.source || state.source.disabled || !superAdmin(state.sourceProfile)) throw Error('Revisa la cuenta de origen antes de continuar.');
  if (state.target.disabled || state.userSubcollections.length) throw Error('Hay un bloqueo o datos personales adicionales que requieren revisión antes de migrar.');
  replacementProfile(state.sourceProfile, state.targetProfile);
  if (state.oldAgent && state.newAgent) throw Error('Ambas cuentas tienen registros de agente; revisa su combinación antes de continuar.');
  const run = randomUUID();
  const credentialsFile = `/private/tmp/sergio-crm-access-${run}.json`;
  const stateFile = `/private/tmp/sergio-crm-migration-${run}.json`;
  privateWrite(credentialsFile, { email: TARGET_EMAIL, password: `${randomBytes(24).toString('base64url')}aA9!`, appliesTo: ['CRM Negocios Web MX', 'Comapa'] });
  const journal = { sourceUid: SOURCE_UID, targetUid: TARGET_UID, sourceEmail: SOURCE_EMAIL, targetEmail: TARGET_EMAIL, credentialsFile,
    originalSourceProfile: state.sourceProfile, originalTargetProfile: state.targetProfile || null, originalTargetClaims: state.target.customClaims || {}, preparedAt: new Date().toISOString(), stage: 'created' };
  privateWrite(stateFile, journal);
  const saveState = patch => { Object.assign(journal, patch); fs.writeFileSync(stateFile, JSON.stringify(journal, null, 2), { mode: 0o600 }); };
  await db.runTransaction(async tx => {
    const sourceRef = db.collection('users').doc(SOURCE_UID), targetRef = db.collection('users').doc(TARGET_UID);
    const old = (await tx.get(sourceRef)).data(), existing = (await tx.get(targetRef)).data();
    tx.set(targetRef, { ...replacementProfile(old, existing), updatedAt: new Date(), ...(existing ? {} : { createdAt: new Date() }) });
  });
  saveState({ stage: 'crm-access-enabled' });
  const { password } = JSON.parse(fs.readFileSync(credentialsFile, 'utf8'));
  await auth.updateUser(TARGET_UID, { password });
  await auth.revokeRefreshTokens(TARGET_UID);
  saveState({ stage: 'password-changed' });
  const verification = await verifyAccess(auth, credentialsFile, journal.originalTargetClaims);
  saveState({ stage: 'new-access-verified', verification });
  await db.collection('AdminAccountMigrations').doc(run).set({ sourceUid: SOURCE_UID, targetUid: TARGET_UID, sourceEmail: SOURCE_EMAIL, targetEmail: TARGET_EMAIL, stage: journal.stage, verification, updatedAt: new Date() });
  return { stage: journal.stage, stateFile, credentialsFile, verification, sourceAccountStillActive: true };
}

async function finalize(auth, db, stateFile) {
  const state = JSON.parse(fs.readFileSync(stateFile, 'utf8'));
  if (state.sourceUid !== SOURCE_UID || state.targetUid !== TARGET_UID || state.stage !== 'new-access-verified') throw Error('Primero completa y verifica la preparación de acceso.');
  const current = await inspect(auth, db);
  if (!superAdmin(current.targetProfile) || current.target.disabled || current.userSubcollections.length || current.oldAgent && current.newAgent) throw Error('Cambió el estado de las cuentas. No se eliminó nada.');
  await verifyAccess(auth, state.credentialsFile, state.originalTargetClaims);
  const backups = [];
  const backupFile = `${stateFile}.references.json`;
  privateWrite(backupFile, backups);
  let migrated = 0;
  for (const [collection, field] of mappings) {
    for (;;) {
      const snap = await db.collection(collection).where(field, '==', SOURCE_UID).limit(100).get();
      if (!snap.docs.length) break;
      for (const doc of snap.docs) {
        const patch = referencePatch(doc.data(), field);
        if (!Object.keys(patch).length) continue;
        backups.push({ path: doc.ref.path, values: Object.fromEntries(Object.keys(patch).map(key => [key, doc.data()[key]])) });
        fs.writeFileSync(backupFile, JSON.stringify(backups, null, 2), { mode: 0o600 });
        await db.runTransaction(async tx => { const data = (await tx.get(doc.ref)).data(); const update = referencePatch(data || {}, field); if (Object.keys(update).length) tx.update(doc.ref, update); });
        migrated++;
      }
      if (migrated > 10000) throw Error('Demasiadas referencias para retirar automáticamente. Se conservó la cuenta de prueba.');
    }
  }
  await db.runTransaction(async tx => {
    const closingRef = db.collection('config').doc('closingAgent');
    const oldAgentRef = db.collection('salesAgents').doc(SOURCE_UID), newAgentRef = db.collection('salesAgents').doc(TARGET_UID);
    const closing = (await tx.get(closingRef)).data(), oldAgent = (await tx.get(oldAgentRef)).data(), newAgent = (await tx.get(newAgentRef)).data();
    if (oldAgent && newAgent) throw Error('Cambió el registro de agentes. No se eliminó la cuenta de prueba.');
    if (closing?.ownerUid === SOURCE_UID) tx.update(closingRef, { ownerUid: TARGET_UID });
    if (oldAgent) { tx.set(newAgentRef, { ...oldAgent, uid: TARGET_UID, email: TARGET_EMAIL, name: 'Sergio' }); tx.delete(oldAgentRef); }
  });
  await verifyAccess(auth, state.credentialsFile, state.originalTargetClaims);
  // Disable and remove the old profile's privileges before deleting authentication.
  await auth.updateUser(SOURCE_UID, { disabled: true });
  await auth.revokeRefreshTokens(SOURCE_UID);
  await db.collection('users').doc(SOURCE_UID).update({ active: false, role: 'retired', permissions: {}, replacedBy: TARGET_UID, retiredAt: new Date() });
  await auth.deleteUser(SOURCE_UID);
  await db.collection('users').doc(SOURCE_UID).delete();
  if (await userOrNull(auth, SOURCE_EMAIL)) throw Error('La identidad de prueba todavía existe. Revisa la operación.');
  const result = { stage: 'complete', sourceRemoved: true, targetEmail: TARGET_EMAIL, targetUid: TARGET_UID, migratedReferences: migrated, backupFile, completedAt: new Date().toISOString() };
  fs.writeFileSync(stateFile, JSON.stringify({ ...state, ...result }, null, 2), { mode: 0o600 });
  await db.collection('AdminAccountMigrations').doc(path.basename(stateFile, '.json').replace('sergio-crm-migration-', '')).set({ stage: 'complete', sourceRemoved: true, migratedReferences: migrated, completedAt: new Date() }, { merge: true });
  return result;
}

async function main() {
  const key = process.env.GOOGLE_APPLICATION_CREDENTIALS || path.join(serverRoot, 'serviceAccountKey.json');
  const credential = process.env.FIREBASE_SERVICE_ACCOUNT_JSON ? JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON) : JSON.parse(fs.readFileSync(fs.existsSync(key) ? key : '/etc/secrets/serviceAccountKey.json', 'utf8'));
  if (credential.project_id !== 'merkagrama-crm') throw Error('Proyecto Firebase distinto del CRM esperado.');
  const app = admin.initializeApp({ credential: admin.credential.cert(credential) }, 'replace-crm-superadmin');
  try {
    const auth = app.auth(), db = app.firestore();
    const mode = process.argv[2] || '--inspect';
    if (mode === '--prepare') console.log(JSON.stringify(await prepare(auth, db)));
    else if (mode === '--finalize') {
      const stateFile = process.argv[3];
      if (!stateFile) throw Error('Indica el archivo privado de estado de la preparación.');
      console.log(JSON.stringify(await finalize(auth, db, stateFile)));
    } else if (mode === '--inspect') {
      const state = await inspect(auth, db);
      console.log(JSON.stringify({ source: { uid: state.source?.uid, role: state.sourceProfile?.role }, target: { uid: state.target.uid, role: state.targetProfile?.role, existingClaims: state.target.customClaims || {} }, references: state.counts, closingOwnedBySource: state.closingOwnedBySource, userSubcollections: state.userSubcollections, sourceHasAgentRecord: Boolean(state.oldAgent), targetHasAgentRecord: Boolean(state.newAgent) }));
    } else throw Error('Modo inválido. Usa --inspect, --prepare o --finalize.');
  } finally { await app.delete(); }
}
if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  main().catch(error => { console.error(JSON.stringify({ error: error.message, code: error.code || '' })); process.exitCode = 1; });
}
