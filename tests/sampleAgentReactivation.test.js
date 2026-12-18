import test from 'node:test';
import assert from 'node:assert/strict';
import { assertReactivationAllowed, buildReactivationPreview, registerSampleReactivationRoutes, hasDeliveredSample } from '../services/sampleAgentReactivation.js';
import { normalizeConversationBrief, sampleBriefHash } from '../services/sampleConversationAgent.js';
import { WEBSITE_SALES_MODE } from '../services/websiteSalesConversation.js';

const user = { uid: 'admin', role: 'admin' };
const complete = () => normalizeConversationBrief({ companyName: 'Taller Norte', activity: 'Mecánica', objective: 'Más clientes', offerings: ['Afinación'], customers: 'Automovilistas', differentiators: 'No definidos', serviceArea: 'Mante', logoChoice: 'none', colorPreference: 'Verde', photosChoice: 'none' });

test('Norma se puede retomar personalmente sin 409, sin mensajes automáticos y sin borrar su interés', async () => {
  const h = harness({ extractSales: async () => assert.fail('La preferencia explícita no necesita otra interpretación'), sendFlowAudio: async () => assert.fail('No debe enviar audios') });
  Object.assign(h.rows.get('leads/lead'), { nombre: 'Norma', estado: 'nuevo', sampleAgent: { mode: WEBSITE_SALES_MODE, enabled: false, status: 'paused', brief: { companyName: 'Podólogos Victoria', activity: 'Podología' } } });
  const messages = [
    ['lead', 'Eres IA ?'], ['business', 'Soy un asistente de inteligencia artificial'],
    ['lead', 'Mm gracias no me gusta con iia'], ['business', 'De acuerdo, detengo el seguimiento. Gracias por avisarme.'],
    ['business', '¿El seguimiento con IA o las páginas con IA?'], ['lead', 'Gs a ti'], ['business', 'Igual te comparto ejemplos de páginas que hemos hecho.'],
  ];
  h.rows.delete('leads/lead/messages/1');
  messages.forEach(([sender, content], index) => h.rows.set(`leads/lead/messages/${index}`, { sender, content, mediaType: 'text', timestamp: new Date(1000 + index) }));
  const preview = await h.call('preview', { leadId: 'lead' });
  assert.equal(preview.status, 200);
  assert.equal(preview.data.manualOnly, true);
  const result = await h.service.activate('lead', user);
  assert.equal(result.manualOnly, true);
  assert.equal(result.sampleAgent.enabled, false);
  assert.equal(result.sampleAgent.contactPreference, 'human');
  assert.equal(result.sampleAgent.brief.companyName, 'Podólogos Victoria');
  assert.equal(h.rows.get('leads/lead').estado, 'nuevo');
  assert.equal(h.sends.length, 0);
});

test('un stop inferido por el modelo sin rechazo del cliente abre revisión personal y no un bloqueo definitivo', async () => {
  const h = harness({ extractSales: async () => ({ stop: true }) });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: WEBSITE_SALES_MODE });
  const preview = await h.call('preview', { leadId: 'lead' });
  assert.equal(preview.status, 200);
  assert.equal(preview.data.manualOnly, true);
  assert.equal(preview.data.reviewPending, 'contact_intent_review');
  assert.equal(h.sends.length, 0);
});

test('reactivar al contacto que volvió de campaña reconoce el intercambio anterior', async () => {
  const preview = await buildReactivationPreview({
    lead: { sampleAgent: { mode: WEBSITE_SALES_MODE } },
    messages: [{ sender: 'lead', content: 'Hola' }, { sender: 'business', content: 'Cuéntame de tu negocio' },
      { sender: 'lead', content: '¡Hola! Quiero más información de la oferta de pagina web.' }],
    extractSales: async ({ returningCampaign }) => { assert.equal(returningCampaign, true); return { reply: '' }; },
  });
  assert.match(preview.reply, /ya habíamos platicado.*Con quién/s);
  assert.doesNotMatch(preview.reply, /Mi nombre es Sergio/);
});

test('el ok de César continúa el pedido de logo sin anunciar que el agente se reactivó', async () => {
  const brief = normalizeConversationBrief({ ...complete(), companyName: 'Comercializadora Prokleen', logoChoice: 'pending' });
  const messages = [{ sender: 'business', content: '¿Tienes logo de Prokleen? Puedes enviarlo junto con fotos de los productos.' }, { sender: 'lead', content: 'Ok' }];
  const expected = 'Perfecto, César. Cuando tengas el logo, me lo compartes por aquí.';
  const preview = await buildReactivationPreview({ lead: { sampleAgent: { mode: 'sample_brief', brief } }, messages,
    extract: async () => ({ brief, action: 'ask', reply: expected, resumeShouldReply: true }),
  });
  assert.equal(preview.reply, expected);
  assert.doesNotMatch(preview.reply, /retomamos|reactiv|pausad|Ya revisé|¿Tienes logo/);
  const fallback = await buildReactivationPreview({ lead: { sampleAgent: { mode: 'sample_brief', brief } }, messages,
    extract: async () => ({ brief, action: 'ask', reply: 'Hola, retomamos tu muestra. Ya revisé lo que me compartiste.' }),
  });
  assert.match(fallback.reply, /Cuando tengas el logo/);
  assert.doesNotMatch(fallback.reply, /retomamos|Ya revisé|¿/);
});

test('si César ya recibió una respuesta y está preparando fotos, activar solo habilita el asistente', async () => {
  const brief = normalizeConversationBrief({ ...complete(), photosChoice: 'pending' });
  const h = harness({ extract: async () => ({ brief, action: 'ask', reply: '', resumeShouldReply: false }), generate: async () => assert.fail('No debe generar al activar en silencio') });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: 'sample_brief', brief, history: [] });
  h.rows.set('leads/lead/messages/2', { sender: 'lead', content: 'Dame oportunidad por favor', timestamp: new Date(Date.now() + 1000) });
  h.rows.set('leads/lead/messages/3', { sender: 'business', content: 'Claro, sin prisa. Cuando tengas oportunidad, me compartes las fotos.', timestamp: new Date(Date.now() + 2000) });
  const result = await h.service.activate('lead', user);
  assert.equal(result.silent, true);
  assert.equal(result.generated, false);
  assert.equal(h.sends.length, 0);
  assert.equal(result.sampleAgent.enabled, true);
  assert.match(result.sampleAgent.history.at(-1).text, /Claro, sin prisa/);
  assert.ok(result.sampleAgent.history.every(item => item.text));
});

test('activación silenciosa en ventas no marca ejemplos ni muestra como enviados', async () => {
  const h = harness({ extractSales: async () => ({ contactName: 'César', resumeShouldReply: false, reply: '' }), generate: async () => assert.fail('No debe generar') });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: WEBSITE_SALES_MODE, brief: complete(), sales: { contactName: 'César' } });
  const result = await h.service.activate('lead', user);
  assert.equal(result.silent, true);
  assert.equal(h.sends.length, 0);
  assert.equal(result.sampleAgent.sales.basicExamplesSent, undefined);
  assert.equal(result.sampleAgent.sales.sampleOfferSent, undefined);
});

test('una duda comercial pendiente se responde sin sustituirla por el cuestionario o resumen', async () => {
  const brief = complete();
  const h = harness({ extract: async () => ({ brief, action: 'respond', reply: 'La renovación anual es de $590 MXN.', resumeShouldReply: true }), generate: async () => assert.fail('No debe generar en lugar de responder una duda') });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: 'sample_brief', brief });
  const result = await h.service.activate('lead', user);
  assert.equal(h.sends[0][1], 'La renovación anual es de $590 MXN.');
  assert.equal(result.sampleAgent.status, 'collecting');
  assert.equal(result.sampleAgent.confirmationHash, '');
});

test('silencio con brief completo no inventa un resumen enviado ni permiso para generar', async () => {
  const h = harness({ extract: async () => ({ brief: complete(), action: 'confirm', reply: '', resumeShouldReply: false }), generate: async () => assert.fail('No debe generar sin confirmación') });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: 'sample_brief', brief: complete() });
  const result = await h.service.activate('lead', user);
  assert.equal(result.silent, true);
  assert.equal(result.sampleAgent.status, 'collecting');
  assert.equal(result.sampleAgent.confirmationHash, '');
  assert.equal(h.sends.length, 0);
});

function harness(options = {}) {
  const rows = new Map(); const handlers = new Map(); const sends = []; const cancellations = [];
  const snap = (ref) => ({ id: ref.id, ref, exists: rows.has(ref.path), data: () => structuredClone(rows.get(ref.path)) });
  const patch = (ref, fields) => {
    const value = structuredClone(rows.get(ref.path) || {});
    for (const [key, item] of Object.entries(fields)) {
      const parts = key.split('.'); let target = value;
      for (const part of parts.slice(0, -1)) target = target[part] ||= {};
      target[parts.at(-1)] = structuredClone(item);
    }
    rows.set(ref.path, value);
  };
  const collection = (path, filters = [], ordering = '', count = Infinity) => ({
    doc: (id) => doc(`${path}/${id}`),
    where: (key, op, value) => collection(path, [...filters, [key, op, value]], ordering, count),
    orderBy: (key) => collection(path, filters, key, count),
    limit: (limit) => collection(path, filters, ordering, limit),
    get: async () => {
      let docs = [...rows.keys()].filter((key) => key.startsWith(`${path}/`) && key.split('/').length === path.split('/').length + 1).map((key) => snap(doc(key)));
      docs = docs.filter((d) => filters.every(([key, op, value]) => op === '>=' ? d.data()[key] >= value : d.data()[key] === value));
      if (ordering) docs.sort((a, b) => Number(b.data()[ordering]) - Number(a.data()[ordering]));
      return { docs: docs.slice(0, count) };
    },
  });
  const doc = (path) => ({ path, id: path.split('/').at(-1), get: async () => snap(doc(path)), set: async (value) => rows.set(path, structuredClone(value)), update: async (fields) => patch(doc(path), fields), collection: (name) => collection(`${path}/${name}`) });
  const db = { collection, runTransaction: async (fn) => fn({ get: async (ref) => snap(ref), update: patch }) };
  rows.set('leads/lead', { nombre: 'Sergio', telefono: '521831', lastMessageAt: new Date(), sampleAgent: { version: 'old', brief: {}, images: [] } });
  rows.set('leads/lead/messages/1', { sender: 'lead', content: 'Tengo un taller', timestamp: new Date(), mediaType: 'text' });
  const service = registerSampleReactivationRoutes({ post: (path, fn) => handlers.set(path.split('/').at(-1), fn) }, { db, readUser: async () => user, extract: async () => ({ brief: complete(), action: 'confirm' }), send: async (...args) => sends.push(args), cancelSequences: async (id) => cancellations.push(id), ...options });
  const call = async (action, body) => {
    let status = 200; let data;
    await handlers.get(action)({ body }, { status(code) { status = code; return this; }, json(value) { data = value; } });
    return { status, data };
  };
  return { rows, db, sends, cancellations, call, service };
}

test('reactivar una campaña antigua desde el panel continúa ventas con ejemplos sin generar muestra', async () => {
  let generations = 0;
  const h = harness({
    resolveLegacyMode: async () => WEBSITE_SALES_MODE,
    extractSales: async ({ sales, reactivation }) => { assert.equal(reactivation, true); assert.equal(sales.companyName, 'Prokleen'); return { contactName: 'César', reply: '' }; },
    extract: async () => assert.fail('No debe volver al cuestionario antiguo'),
    generate: async () => { generations++; return { negocioId: 'unexpected' }; },
  });
  h.rows.get('leads/lead').sampleAgent = { enabled: false, version: 'old', source: 'campaign_context', status: 'paused', brief: complete(), images: [] };
  h.rows.get('leads/lead').sampleAgent.brief.companyName = 'Prokleen';
  const result = await h.service.activate('lead', user);
  assert.equal(result.generated, false);
  assert.equal(generations, 0);
  assert.equal((h.sends[0][1].match(/https:\/\//g) || []).length, 8);
  assert.doesNotMatch(h.sends[0][1], /retomamos tu muestra|¿Tienes logo|preparar tu muestra/);
  assert.equal(h.rows.get('leads/lead').sampleAgent.mode, WEBSITE_SALES_MODE);
  assert.equal(h.rows.get('leads/lead').sampleAgent.sales.basicExamplesSent, true);
});

test('reactivar el modo ventas conserva ese modo incluso con brief completo y no consulta consentimiento otra vez', async () => {
  const h = harness({
    resolveLegacyMode: async () => assert.fail('El modo de ventas ya está definido'),
    extractSales: async () => ({ contactName: 'Ana', nextStep: 'none', reply: '¿Te gustaría continuar con el plan que elegiste?' }),
    extract: async () => assert.fail('No debe preparar muestra sin aceptación'),
    generate: async () => assert.fail('No debe generar'),
  });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: WEBSITE_SALES_MODE, brief: complete(), sales: { contactName: 'Ana', basicExamplesSent: true, premiumExamplesSent: true } });
  const result = await h.service.activate('lead', user);
  assert.equal(result.generated, false);
  assert.equal(h.rows.get('leads/lead').sampleAgent.mode, WEBSITE_SALES_MODE);
  assert.match(h.sends[0][1], /continuar con el plan/);
});

test('recupera fotos, texto y audios; distingue cliente de negocio y solo pregunta lo pendiente', async () => {
  let transcriptions = 0; let persisted = '';
  const preview = await buildReactivationPreview({
    lead: { sampleAgent: { mode: 'sample_brief' } },
    messages: [
      { sender: 'business', content: '¿Te gustaría ofrecer urgencias 24/7?' },
      { sender: 'lead', content: 'No, solo afinación' },
      { sender: 'lead', content: 'Mi taller', mediaType: 'image', mediaUrl: 'https://storage.googleapis.com/test/photo.jpg' },
      { sender: 'lead', mediaType: 'audio', mediaUrl: 'https://storage.googleapis.com/test/audio.ogg', ref: { update: async (data) => { persisted = data.transcription; } } },
      { sender: 'lead', mediaType: 'video' },
    ],
    transcribe: async () => { transcriptions++; return 'Me gustaría verde'; },
    extract: async ({ history, images, message }) => {
      assert.equal(history[0].role, 'assistant'); assert.equal(history[1].role, 'customer');
      assert.equal(history[3].text, 'Me gustaría verde'); assert.equal(images.length, 1); assert.equal(message.reactivation, true);
      return { brief: { ...complete(), objective: '', photosChoice: 'provided', images: [{ index: 0, role: 'work', description: 'Taller' }] }, action: 'generate' };
    },
  });
  assert.equal(transcriptions, 1); assert.equal(persisted, 'Me gustaría verde');
  assert.equal(preview.status, 'collecting'); assert.match(preview.reply, /Qué te gustaría lograr/);
  assert.doesNotMatch(preview.reply, /urgencias|generando|Envíame/);
  assert.equal(preview.videoCount, 1);
});

test('un contacto que vuelve por campaña conserva sus datos sin afirmar que dejó una muestra pendiente', async () => {
  const messages = [
    { sender: 'lead', content: 'Persianas, cortinas y decoración' },
    { sender: 'business', content: 'Tu página por $790 al año. Estos son ejemplos de otras páginas.' },
    { sender: 'lead', content: 'Bienvenido a Decorstyle en Puebla' },
    { sender: 'lead', content: 'Hola, tengo un negocio y quiero información sobre la página web de $990 al año.' },
  ];
  const extract = async ({ message }) => {
    assert.equal(message.returningCampaign, true);
    return { brief: { ...complete(), companyName: 'Decorstyle', activity: 'Persianas, cortinas y decoración', serviceArea: 'Puebla' }, action: 'confirm' };
  };
  const first = await buildReactivationPreview({ lead: {}, messages, extract,
    resolveLegacyMode: async () => WEBSITE_SALES_MODE,
    extractSales: async () => ({ companyName: 'Decorstyle', activity: 'Persianas, cortinas y decoración', reply: '' }),
  });
  assert.match(first.reply, /Con quién tengo el gusto/);
  assert.doesNotMatch(first.reply, /retomamos|790|preparar una muestra/);
  assert.equal(first.brief.companyName, 'Decorstyle');
  assert.equal(first.status, 'collecting');
  assert.equal(first.mode, WEBSITE_SALES_MODE);
  const pending = await buildReactivationPreview({ lead: { sampleAgent: { brief: complete() } }, messages, extract });
  assert.match(pending.reply, /¿Confirmas que prepare tu muestra/);
  assert.doesNotMatch(pending.reply, /retomamos|Ya revisé|pausad/);
});

test('al retomar recupera un logo reciente aunque ya hubiera doce fotos almacenadas', async () => {
  const images = Array.from({ length: 12 }, (_, i) => ({ url: `https://storage.googleapis.com/test/shoe${i}.jpg` }));
  const recent = 'https://storage.googleapis.com/test/late-logo.jpg';
  await buildReactivationPreview({ lead: { sampleAgent: { images, brief: complete() } }, messages: [{ sender: 'lead', mediaType: 'image', mediaUrl: recent }], extract: async ({ images }) => {
    assert.equal(images.length, 12); assert.equal(images.at(-1).url, recent);
    return { brief: complete(), action: 'ask' };
  } });
});

test('no repite la solicitud de fotos recibidas y admite transcripciones existentes', async () => {
  const result = await buildReactivationPreview({ lead: { sampleAgent: { mode: 'sample_brief' } }, messages: [{ sender: 'lead', mediaType: 'audio', transcription: 'Sí, son mías' }, { sender: 'lead', mediaType: 'image', mediaUrl: 'https://storage.googleapis.com/test/a.jpg' }], transcribe: async () => assert.fail('No debe retranscribir'), extract: async () => ({ brief: { ...complete(), photosChoice: 'pending', images: [{ index: 0, role: 'work', description: 'Producto' }] }, action: 'ask' }) });
  assert.match(result.reply, /Ya tengo 1 imagen/); assert.doesNotMatch(result.reply, /Envíame/);
});

test('excluye permisos ajenos, cancelados, atención humana y muestras enviadas', () => {
  for (const lead of [{ humanControl: true }, { estado: 'No interesado' }, { archived: true }, { sampleLinkSentAt: new Date(), sampleLinkSentUrl: 'https://negociosweb.mx/taller-norte' }, { sampleAgent: { status: 'generating' } }]) assert.throws(() => assertReactivationAllowed(user, lead));
  assert.throws(() => assertReactivationAllowed({ uid: 'other', role: 'salesAgent' }, { assignedTo: 'owner' }), /acceso/);
});

test('enviar un formulario o restaurar una invitación no equivale a entregar la página', async () => {
  const h = harness({ generate: async () => ({ negocioId: 'business', queued: true }) });
  Object.assign(h.rows.get('leads/lead'), {
    sampleLinkSentAt: new Date(), webLinkSentAt: new Date(),
    sampleLinkSentUrl: 'https://app.negociosweb.mx/muestra/5212216544471',
    sampleFlow: { source: 'crm_restore_sample' },
  });
  const result = await h.service.activate('lead', user);
  assert.equal(result.generated, true);
  assert.equal(h.sends.length, 1);
  assert.equal(hasDeliveredSample({ sampleLinkSentAt: new Date() }), false);
  assert.equal(hasDeliveredSample({ webLinkSentAt: new Date() }), false);
});

test('mantiene el bloqueo cuando hay evidencia de entrega de una muestra real', () => {
  for (const lead of [
    { webSales: { sample: { sentAt: new Date() } } },
    { sampleAgent: { status: 'completed' } },
    { siteSentAt: new Date() },
    { sampleLinkSentAt: new Date(), sampleLinkSentUrl: 'https://negociosweb.mx/sam' },
    { sampleLinkSentAt: new Date(), sampleLinkSentUrl: 'https://negociosweb.mx/m/c9NG2UICVYaO' },
  ]) {
    assert.equal(hasDeliveredSample(lead), true);
    assert.throws(() => assertReactivationAllowed(user, lead), /ya recibió/);
  }
});

test('la vista previa no contacta ni activa, y el envío conserva contexto y aprobación sin duplicados', async () => {
  const h = harness();
  h.rows.set('leads/lead/sampleAgentInbox/old', { state: 'pending', receivedAt: new Date(Date.now() - 10000) });
  const preview = await h.call('preview', { leadId: 'lead' });
  assert.equal(preview.status, 200); assert.equal(h.sends.length, 0); assert.notEqual(h.rows.get('leads/lead').sampleAgent.enabled, true);
  const body = { leadId: 'lead', draftId: preview.data.draftId };
  assert.equal((await h.call('send', body)).status, 200);
  assert.equal(h.sends.length, 1); assert.deepEqual(h.cancellations, ['lead']);
  const agent = h.rows.get('leads/lead').sampleAgent;
  assert.equal(agent.brief.companyName, 'Taller Norte'); assert.equal(agent.enabled, true);
  assert.equal(agent.confirmationHash, sampleBriefHash(agent.brief));
  assert.equal(agent.history.at(-1).text, preview.data.reply);
  assert.equal(h.rows.get('leads/lead/sampleAgentInbox/old').state, 'done');
  assert.equal((await h.call('send', body)).data.duplicate, true); assert.equal(h.sends.length, 1);
});

test('un mensaje nuevo o un bloqueo invalida la vista previa antes de enviar', async () => {
  for (const change of ['message', 'human']) {
    const h = harness(); const preview = await h.call('preview', { leadId: 'lead' });
    if (change === 'message') h.rows.set('leads/lead/messages/2', { sender: 'lead', content: 'Cambia los colores', timestamp: new Date() });
    else h.rows.get('leads/lead').humanControl = true;
    assert.equal((await h.call('send', { leadId: 'lead', draftId: preview.data.draftId })).status, 409);
    assert.equal(h.sends.length, 0);
  }
});

test('un error de envío no se reintenta automáticamente y deja el asistente pausado', async () => {
  const h = harness({ send: async () => { throw Error('WhatsApp no disponible'); } });
  const preview = await h.call('preview', { leadId: 'lead' });
  const body = { leadId: 'lead', draftId: preview.data.draftId };
  assert.equal((await h.call('send', body)).status, 500);
  assert.equal(h.rows.get('leads/lead').sampleAgent.enabled, false);
  assert.equal((await h.call('send', body)).status, 409);
});

test('filtra por mensajes del cliente aunque nuestra respuesta sea posterior al rango', async () => {
  const h = harness();
  const from = new Date(Date.now() - 86400_000), to = new Date(Date.now() - 3600_000);
  h.rows.get('leads/lead/messages/1').timestamp = new Date(Date.now() - 7200_000);
  h.rows.set('leads/lead/messages/2', { sender: 'business', content: 'Hola', timestamp: new Date() });
  const result = await h.call('candidates', { from, to });
  assert.equal(result.status, 200); assert.equal(result.data.leads.length, 1);
});

test('respeta una cancelación detectada en el historial y no guarda una reactivación', async () => {
  const h = harness({ extract: async () => assert.fail('La cancelación explícita se reconoce antes del modelo') });
  h.rows.set('leads/lead/messages/1', { sender: 'lead', content: 'No me escribas más, no me interesa la página.', timestamp: new Date(), mediaType: 'text' });
  assert.equal((await h.call('preview', { leadId: 'lead' })).status, 409);
  assert.equal(h.sends.length, 0);
});

test('reutiliza transcripciones del asistente y no vuelve a llamar al transcriptor', async () => {
  const h = harness({ transcribe: async () => assert.fail('Ya estaba transcrito'), extract: async ({ history }) => {
    assert.equal(history.at(-1).text, 'Tengo un taller');
    return { brief: complete(), action: 'confirm' };
  } });
  const mediaUrl = 'https://storage.googleapis.com/test/voice.ogg';
  h.rows.set('leads/lead/messages/1', { sender: 'lead', mediaType: 'audio', mediaUrl, timestamp: new Date() });
  h.rows.set('leads/lead/sampleAgentInbox/voice', { mediaUrl, transcription: 'Tengo un taller', receivedAt: new Date(), state: 'done' });
  assert.equal((await h.call('preview', { leadId: 'lead' })).status, 200);
});

test('un mensaje recibido mientras se cancelan secuencias detiene el envío desactualizado', async () => {
  const h = harness({ cancelSequences: async () => { h.rows.get('leads/lead').sampleAgent.inboxRevision = 1; } });
  const preview = await h.call('preview', { leadId: 'lead' });
  assert.equal((await h.call('send', { leadId: 'lead', draftId: preview.data.draftId })).status, 409);
  assert.equal(h.sends.length, 0);
});

test('rechaza acceso sin sesión y vistas previas vencidas', async () => {
  const anonymous = harness({ readUser: async () => null });
  assert.equal((await anonymous.call('preview', { leadId: 'lead' })).status, 401);
  const h = harness(); const preview = await h.call('preview', { leadId: 'lead' });
  h.rows.get(`leads/lead/sampleAgentReactivations/${preview.data.draftId}`).expiresAt = new Date(0);
  assert.equal((await h.call('send', { leadId: 'lead', draftId: preview.data.draftId })).status, 409);
  assert.equal(h.sends.length, 0);
});


test('activar continúa inmediatamente y genera cuando el historial está completo, sin otro mensaje', async () => {
  const jobs = [];
  const h = harness({ generate: async (job) => { jobs.push(job); return { negocioId: 'business', queued: true }; } });
  const result = await h.service.activate('lead', user);
  assert.equal(jobs.length, 1);
  assert.equal(jobs[0].input.companyInfo, 'Taller Norte');
  assert.equal(jobs[0].input.enhancePhotos, false);
  assert.equal(result.generated, true);
  assert.equal(result.sampleAgent.status, 'generating');
  assert.equal(h.sends.length, 1);
  assert.match(h.sends[0][1], /Voy a preparar tu muestra con los datos/);
  assert.doesNotMatch(h.sends[0][1], /¿Confirmas/);
});

test('play permite retomar para pedir confirmación aunque ya haya datos completos, sin generar', async () => {
  const h = harness({ generate: async () => assert.fail('Play debe pedir confirmar, no generar') });
  const result = await h.service.activate('lead', user, { generateWhenReady: false });
  assert.equal(result.generated, false);
  assert.equal(result.sampleAgent.enabled, true);
  assert.equal(result.sampleAgent.status, 'awaiting_confirmation');
  assert.equal(h.sends.length, 1);
  assert.match(h.sends[0][1], /¿Confirmas/);
  assert.deepEqual(h.cancellations, ['lead']);
});

test('activar con información incompleta pregunta solo lo pendiente y conserva las imágenes', async () => {
  const h = harness({ extract: async () => ({ brief: { ...complete(), objective: '', images: [{ index: 0, role: 'work', description: 'Foto del taller' }] }, action: 'ask' }), generate: async () => assert.fail('Faltan datos') });
  h.rows.set('leads/lead/messages/photo', { sender: 'lead', mediaType: 'image', mediaUrl: 'https://storage.googleapis.com/test/photo.jpg', timestamp: new Date() });
  const result = await h.service.activate('lead', user);
  assert.equal(result.generated, false);
  assert.equal(result.sampleAgent.images.length, 1);
  assert.equal(result.sampleAgent.status, 'collecting');
  assert.equal(h.sends.length, 1);
  assert.match(h.sends[0][1], /Qué te gustaría lograr/);
  assert.doesNotMatch(h.sends[0][1], /Envíame/);
});

test('dos clics simultáneos en activar comparten la operación y no duplican la muestra', async () => {
  let generated = 0;
  const h = harness({ generate: async () => { generated++; return { negocioId: 'business', queued: true }; } });
  const [first, second] = await Promise.all([h.service.activate('lead', user), h.service.activate('lead', user)]);
  assert.equal(first.generated, true); assert.equal(second.generated, true);
  assert.equal(generated, 1); assert.equal(h.sends.length, 1);
});

test('activar no genera automáticamente si hay audios pendientes de entender', async () => {
  const h = harness({ transcribe: async () => { throw Error('Inaudible'); }, generate: async () => assert.fail('Hay un audio pendiente') });
  h.rows.set('leads/lead/messages/audio', { sender: 'lead', mediaType: 'audio', mediaUrl: 'https://storage.googleapis.com/test/audio.ogg', timestamp: new Date() });
  const result = await h.service.activate('lead', user);
  assert.equal(result.generated, false);
  assert.match(h.sends[0][1], /¿Confirmas/);
});


test('un contacto de campaña sin primer mensaje descifrado puede activarse sin inventar un brief', async () => {
  const preview = await buildReactivationPreview({ lead: { etiquetas: ['MetaAds', 'MensajeNoDesencriptado'], metaAttribution: { trigger: 'LeadWhatsapp' } }, messages: [], extract: async () => assert.fail('No hay datos que interpretar') });
  assert.equal(preview.brief.companyName, '');
  assert.equal(preview.history.length, 0);
  assert.equal(preview.status, 'collecting');
  assert.match(preview.reply, /Con quién tengo el gusto/);
  await assert.rejects(buildReactivationPreview({ lead: {}, messages: [] }), /No hay mensajes/);
});

test('iniciar con bienvenida envía el audio aunque esté activo, conserva historial y no manda retomamos', async () => {
  let audios = 0;
  const h = harness({
    loadAudioOptions: async () => [{ moment: 'welcome', script: '¡Hola! Soy Sergio. ¿Cómo se llama tu negocio?' }],
    sendFlowAudio: async ({ moment, isCurrent }) => { assert.equal(moment, 'welcome'); assert.equal(await isCurrent(), true); audios++; return true; },
    extract: async () => assert.fail('La bienvenida manual no debe esperar al modelo'),
  });
  const lead = h.rows.get('leads/lead');
  lead.sampleAgent.enabled = true;
  lead.sampleAgent.history = [{ role: 'customer', text: 'También lo posicionas en Google' }];
  lead.sampleAgent.brief = { companyName: 'Negocio previo' };
  const result = await h.service.startWelcome('lead', user);
  assert.equal(audios, 1); assert.equal(h.sends.length, 0);
  assert.equal(result.sampleAgent.brief.companyName, 'Negocio previo');
  assert.equal(result.sampleAgent.history[0].text, 'También lo posicionas en Google');
  assert.match(result.sampleAgent.history.at(-1).text, /Soy Sergio/);
  assert.doesNotMatch(result.sampleAgent.history.at(-1).text, /retomamos/);
  assert.deepEqual(result.sampleAgent.audioMomentsSent, ['welcome']);
  assert.equal((await h.service.startWelcome('lead', user)).duplicate, true);
  assert.equal(audios, 1);
});

test('la bienvenida manual no requiere mensajes previos y dos clics no duplican el audio', async () => {
  let audios = 0;
  const h = harness({ loadAudioOptions: async () => [{ moment: 'welcome', script: 'Hola, cuéntame de tu negocio.' }], sendFlowAudio: async () => { audios++; return true; } });
  h.rows.delete('leads/lead/messages/1');
  const results = await Promise.all([h.service.startWelcome('lead', user), h.service.startWelcome('lead', user)]);
  assert.equal(audios, 1);
  assert.equal(results[0].sampleAgent.enabled, true);
  assert.equal(results[1].sampleAgent.enabled, true);
  assert.equal(h.sends.length, 0);
});

test('la bienvenida manual avisa si falta la grabación y respeta atención humana', async () => {
  const h = harness();
  await assert.rejects(h.service.startWelcome('lead', user), /Graba y activa/);
  assert.equal(h.sends.length, 0);
  assert.notEqual(h.rows.get('leads/lead').sampleAgent.enabled, true);
  h.rows.get('leads/lead').humanControl = true;
  await assert.rejects(h.service.startWelcome('lead', user), /atención humana/);
});

test('activar después de invitación manual y sí continúa con lo pendiente sin volver a ofrecer muestra', async () => {
  const brief = normalizeConversationBrief({ ...complete(), logoChoice: 'pending' });
  const h = harness({
    extractSales: async ({ conversationContext, reactivation }) => {
      assert.equal(reactivation, true);
      assert.equal(conversationContext.at(-2).origin, 'advisor');
      assert.match(conversationContext.at(-2).text, /quieres que te haga una muestra/i);
      assert.equal(conversationContext.at(-1).text, 'Sí');
      return { contactName: 'Miguel', nextStep: 'accept_sample' };
    },
    resolveLegacyMode: async ({ history, reactivation }) => { assert.equal(reactivation, true); assert.equal(history.at(-1).role, 'customer'); return 'sample_brief'; },
    extract: async ({ brief: seed, message, conversationContext }) => {
      assert.equal(seed.companyName, brief.companyName);
      assert.equal(message.advisorSampleAccepted, true);
      assert.equal(conversationContext.at(-2).role, 'business');
      return { brief, action: 'ask', reply: '¿Tienes el logo del taller?' };
    },
    generate: async () => assert.fail('La aceptación no genera una muestra sin datos'),
  });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { enabled: false, mode: WEBSITE_SALES_MODE, status: 'paused', brief });
  h.rows.set('leads/lead/messages/offer', { sender: 'business', origin: 'advisor', content: '¿Quieres que te haga una muestra?', timestamp: new Date(Date.now() + 1000) });
  h.rows.set('leads/lead/messages/yes', { sender: 'lead', content: 'Sí', timestamp: new Date(Date.now() + 2000) });
  const result = await h.service.activate('lead', user);
  assert.deepEqual(h.sends.map(item => item[1]), ['¿Tienes el logo del taller?']);
  assert.equal(result.sampleAgent.mode, 'sample_brief');
  assert.equal(result.sampleAgent.sales.sampleAccepted, true);
  assert.equal(result.sampleAgent.sales.contactName, 'Miguel');
  assert.equal(result.sampleAgent.enabled, true);
  assert.equal(result.generated, false);
  assert.equal(result.sampleAgent.brief.objective, brief.objective);
});

test('la oferta manual por audio se transcribe y persiste antes de resolver la aceptación', async () => {
  let transcriptions = 0;
  const h = harness({
    transcribe: async () => { transcriptions++; return '¿Quieres que prepare una muestra para tu taller?'; },
    extractSales: async ({ history }) => { assert.match(history.at(-2).text, /prepare una muestra/); return { nextStep: 'accept_sample' }; },
    resolveLegacyMode: async () => 'sample_brief',
    extract: async ({ message }) => { assert.equal(message.advisorSampleAccepted, true); return { brief: normalizeConversationBrief({ ...complete(), logoChoice: 'pending' }), action: 'ask', reply: '¿Tienes logo?' }; },
    generate: async () => assert.fail('No debe generar'),
  });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: WEBSITE_SALES_MODE, enabled: false });
  h.rows.set('leads/lead/messages/offer', { sender: 'business', origin: 'advisor', mediaType: 'audio_ptt', mediaUrl: 'https://storage.googleapis.com/test/advisor.ogg', timestamp: new Date(Date.now() + 1000) });
  h.rows.set('leads/lead/messages/yes', { sender: 'lead', content: 'Sí, por favor', timestamp: new Date(Date.now() + 2000) });
  const result = await h.service.activate('lead', user);
  assert.equal(result.sampleAgent.mode, 'sample_brief');
  assert.equal(transcriptions, 1);
  assert.match(h.rows.get('leads/lead/messages/offer').transcription, /prepare una muestra/);
  assert.equal(h.sends.length, 1);
});

test('aceptar la invitación con datos completos pide confirmar el brief antes de generar', async () => {
  const h = harness({ extractSales: async () => ({ nextStep: 'accept_sample' }), resolveLegacyMode: async () => 'sample_brief',
    extract: async () => ({ brief: complete(), action: 'confirm' }), generate: async () => assert.fail('Falta confirmar los datos del brief') });
  Object.assign(h.rows.get('leads/lead').sampleAgent, { mode: WEBSITE_SALES_MODE, enabled: false, brief: complete() });
  h.rows.set('leads/lead/messages/offer', { sender: 'business', origin: 'advisor', content: '¿Quieres que te haga una muestra?', timestamp: new Date(Date.now() + 1000) });
  h.rows.set('leads/lead/messages/yes', { sender: 'lead', content: 'Sí', timestamp: new Date(Date.now() + 2000) });
  const [first, second] = await Promise.all([h.service.activate('lead', user), h.service.activate('lead', user)]);
  assert.equal(first.generated, false);
  assert.equal(second.generated, false);
  assert.equal(h.sends.length, 1);
  assert.match(h.sends[0][1], /¿Confirmas/);
  assert.equal(first.sampleAgent.status, 'awaiting_confirmation');
  assert.equal(first.sampleAgent.sales.sampleAccepted, true);
});

test('un sí sobre otra pregunta o una aceptación retirada no inicia el brief', async () => {
  for (const conversation of [
    ['¿Quieres una muestra?', '¿Ya tienes dominio?', 'Sí'],
    ['¿Quieres una muestra?', 'Sí', 'Mejor no, después lo reviso'],
  ]) {
    const preview = await buildReactivationPreview({ lead: { sampleAgent: { mode: WEBSITE_SALES_MODE } },
      messages: conversation.map((content, index) => ({ sender: index === conversation.length - 1 || content === 'Sí' ? 'lead' : 'business', content })),
      extractSales: async () => ({ nextStep: 'accept_sample' }),
      resolveLegacyMode: async () => WEBSITE_SALES_MODE,
      extract: async () => assert.fail('No hay aceptación vigente'),
    });
    assert.equal(preview.mode, WEBSITE_SALES_MODE);
    assert.notEqual(preview.sales.sampleAccepted, true);
  }
});

test('una campaña nueva no convierte el sí antiguo en una muestra nueva', async () => {
  const preview = await buildReactivationPreview({ lead: { sampleAgent: { mode: WEBSITE_SALES_MODE } },
    messages: [{ sender: 'business', content: '¿Quieres una muestra?' }, { sender: 'lead', content: 'Sí' }, { sender: 'lead', content: 'Hola, tengo un negocio y quiero información sobre la página web de $990 al año' }],
    extractSales: async () => ({ nextStep: 'accept_sample' }), resolveLegacyMode: async () => assert.fail('No debe validar el consentimiento viejo'), extract: async () => assert.fail('No debe iniciar el brief'),
  });
  assert.equal(preview.mode, WEBSITE_SALES_MODE);
  assert.notEqual(preview.sales.sampleAccepted, true);
});


test('la activación distingue cada bloqueo y una pausa simple permite retomar', () => {
  const cases = [
    [{ humanControl: true }, /atención humana está activada/],
    [{ salesBrainHumanControl: true }, /atención humana está activada/],
    [{ stopSequences: true }, /seguimiento automático está detenido/],
    [{ communicationOptOut: true }, /no recibir comunicaciones/],
    [{ archivedAt: new Date() }, /está archivado/],
    [{ estado: 'No interesado' }, /estado del contacto es «no interesado»/],
    [{ estado: 'cliente' }, /estado del contacto es «cliente»/],
    [{ activeBusinessUnitId: 'redes' }, /otra unidad de negocio/],
  ];
  for (const [lead, expected] of cases) {
    assert.throws(() => assertReactivationAllowed(user, lead), err => err.status === 409 && expected.test(err.message));
  }
  assert.doesNotThrow(() => assertReactivationAllowed(user, { estado: 'nuevo', sampleAgent: { enabled: false, status: 'paused' } }));
  assert.throws(() => assertReactivationAllowed(user, { humanControl: true, stopSequences: true }), err =>
    /atención humana/.test(err.message) && /seguimiento automático/.test(err.message));
});

function pausedManualContact(h, pending) {
  Object.assign(h.rows.get('leads/lead'), {
    source: 'manual', etiquetas: ['CreadoManual'], stopSequences: true,
    ...(pending !== undefined ? { manualAutomationPending: pending } : {}),
    sampleAgent: { enabled: false, status: 'paused', brief: { companyName: 'Taller Norte' }, images: [] },
  });
}

test('activar un contacto manual nuevo o anterior al cambio continúa su historial y libera solo la pausa inicial', async () => {
  for (const [pending, source] of [[true, 'manual'], [undefined, 'manual'], [undefined, 'WhatsApp']]) {
    const h = harness({ extract: async ({ brief, history }) => {
      assert.equal(brief.companyName, 'Taller Norte');
      assert.ok(history.some(item => item.text === 'Tengo un taller'));
      return { brief: { ...brief, activity: 'Mecánica' }, action: 'ask', reply: '¿Qué servicios ofrece tu taller?' };
    } });
    pausedManualContact(h, pending);
    h.rows.get('leads/lead').source = source;
    const result = await h.service.activate('lead', user);
    const lead = h.rows.get('leads/lead');
    assert.equal(lead.stopSequences, false);
    assert.equal(lead.manualAutomationPending, false);
    assert.equal(result.sampleAgent.enabled, true);
    assert.equal(result.sampleAgent.brief.companyName, 'Taller Norte');
    assert.equal(h.rows.get('leads/lead/messages/1').content, 'Tengo un taller');
    assert.equal(h.sends[0][1], '¿Qué servicios ofrece tu taller?');
    assert.deepEqual(h.cancellations, ['lead']);
    // A subsequent stop is no longer the initial manual-creation pause.
    lead.stopSequences = true;
    await assert.rejects(h.service.activate('lead', user), /seguimiento automático/);
  }
});

test('la pausa de creación no se libera por preparar reactivaciones masivas ni por una preparación fallida', async () => {
  const h = harness({ extract: async () => { throw Error('No se pudo preparar'); } });
  pausedManualContact(h, true);
  assert.equal((await h.call('preview', { leadId: 'lead' })).status, 409);
  await assert.rejects(h.service.activate('lead', user), /No se pudo preparar/);
  assert.equal(h.rows.get('leads/lead').stopSequences, true);
  assert.equal(h.rows.get('leads/lead').manualAutomationPending, true);
  assert.equal(h.sends.length, 0);
});

test('iniciar bienvenida también admite contactos manuales sin historial y no duplica el audio', async () => {
  let audios = 0;
  const h = harness({ loadAudioOptions: async () => [{ moment: 'welcome', script: 'Hola, soy Sergio.' }],
    sendFlowAudio: async () => { audios++; return true; } });
  pausedManualContact(h, true);
  h.rows.delete('leads/lead/messages/1');
  const result = await h.service.startWelcome('lead', user);
  assert.equal(result.sampleAgent.enabled, true);
  assert.equal(h.rows.get('leads/lead').stopSequences, false);
  assert.equal(audios, 1);
  assert.equal((await h.service.startWelcome('lead', user)).duplicate, true);
  assert.equal(audios, 1);
});

test('la activación manual conserva bloqueos reales, permisos y solicitudes de no contacto', async () => {
  for (const patch of [{ humanControl: true }, { salesBrainHumanControl: true }, { communicationOptOut: true },
    { archived: true }, { estado: 'no interesado' }, { activeBusinessUnitId: 'redes' }]) {
    const h = harness();
    pausedManualContact(h, true);
    Object.assign(h.rows.get('leads/lead'), patch);
    await assert.rejects(h.service.activate('lead', user), err => err.status === 409);
    assert.equal(h.rows.get('leads/lead').stopSequences, true);
    assert.equal(h.sends.length, 0);
  }
  const h = harness();
  pausedManualContact(h, true);
  await assert.rejects(h.service.activate('lead', { uid: 'other', role: 'salesAgent' }), err => err.status === 403);
  h.rows.get('leads/lead/messages/1').content = 'No me escribas';
  await assert.rejects(h.service.activate('lead', user), /no recibir mensajes/);
  await assert.rejects(h.service.startWelcome('lead', user), /no recibir mensajes/);
  assert.equal(h.rows.get('leads/lead').stopSequences, true);
  assert.equal(h.sends.length, 0);
});

test('un cambio a atención humana durante la preparación impide liberar la pausa inicial', async () => {
  const h = harness({ extract: async ({ brief }) => {
    h.rows.get('leads/lead').humanControl = true;
    return { brief, action: 'ask', reply: '¿A qué te dedicas?' };
  } });
  pausedManualContact(h, true);
  await assert.rejects(h.service.activate('lead', user), /atención humana/);
  assert.equal(h.rows.get('leads/lead').stopSequences, true);
  assert.equal(h.rows.get('leads/lead').sampleAgent.enabled, false);
  assert.equal(h.sends.length, 0);
});
