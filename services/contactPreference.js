const normalize = value => String(value || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/\s+/g, ' ').trim();

export const CONTACT_PREFERENCE_INSTRUCTIONS = `PREFERENCIA DE ATENCIÓN: «no me gusta con IA», «no quiero bots», «prefiero una persona» o «quiero hablar con Sergio» NO son rechazo de la página ni permiso para cerrar la venta. Conserva nombre, negocio e interés y deja la atención al asesor sin enviar despedidas, «detengo el seguimiento» ni marcar stop=true. «Gracias», «gs a ti» y un cierre cortés tampoco son cancelación. stop=true requiere una petición clara del CLIENTE de no recibir mensajes, cancelar el servicio o rechazar la oferta. Las despedidas y pausas escritas por el negocio no prueban rechazo del cliente. Si pregunta o afirma que está hablando con IA, bot o robot, NO respondas automáticamente ni confirmes o niegues tu identidad: deja reply vacío y solicita revisión del asesor. No envíes despedidas ni marques rechazo comercial; la persona responderá desde el chat. En reactivación evalúa lo dicho por el cliente, no infieras una cancelación a partir del mensaje automático que cerró el chat.`;

export function asksAboutAI(value) {
  const text = normalize(value);
  if (/^[¿?\s]*que (?:es|son)\b/.test(text)) return false;
  return /\b(?:eres|sos|es|son|se trata de|esto es|estoy hablando con|hablo con|hablando con|hablando a|me (?:responde|contesta|atiende))\s+(?:(?:un|una|el|la|usted|tu|solo|realmente)\s+){0,3}(?:i+a+|inteligencia artificial|bots?|chatbots?|robot(?:s)?|asistente (?:virtual|automatic[oa]))\b/.test(text)
    || /\b(?:i+a+|bot|robot|inteligencia artificial)\s+(?:eres|verdad)\b/.test(text);
}

export function contactIntent(value) {
  const text = normalize(value);
  const noContact = /\bno me (?:vuelvas a |vuelvan a )?(?:escribas|escriban|contactes|contacten|mandes mensajes|envies mensajes)\b(?!\s+(?:con|por|mediante)\b)/.test(text)
    || /\b(?:dejame en paz|deja(?:n)? de (?:escribirme|contactarme)|borra(?:me)? (?:de|mi)|elimina(?:me)? de|no quiero (?:recibir )?(?:mas )?(?:mensajes|que me (?:escribas|contactes)))\b/.test(text);
  if (noContact) return 'opt_out';
  if (asksAboutAI(text)) return 'human';
  const ai = /\b(?:i+a+|inteligencia artificial|bots?|chatbots?|robot(?:s)?|automatic[oa]s?)\b/;
  const rejection = /\b(?:no (?:me|nos) gusta|no quiero|no queremos|no deseo|prefiero (?:no|sin)|sin|no me interesa)\b/;
  if (ai.test(text) && rejection.test(text)
    || /\b(?:quiero|prefiero|necesito|mejor|deseo)\b.{0,65}\b(?:persona|humano|humana|asesor|asesora|sergio)\b/.test(text)) return 'human';
  if (/\b(?:ya )?no (?:me interesa|estoy interesad[oa]|quiero (?:la |una |su |esta )?(?:pagina|web|servicio|oferta|muestra)|necesito (?:la |una )?(?:pagina|web|servicio))\b|\b(?:cancela(?:r)?|deten(?:er)?|detente|pausa(?:r)?)\b/.test(text)) return 'opt_out';
  return '';
}

export function historyContactIntent(history = [], previous = '') {
  let intent = previous === 'human' ? 'human' : '';
  for (const message of history) {
    if (!['customer', 'lead'].includes(message.role || message.sender) || ['document', 'pdf', 'image'].includes(message.mediaType)) continue;
    const text = message.transcription?.text || message.transcription || message.text || message.content || '';
    const next = contactIntent(text);
    if (next) intent = next;
    else if (/\b(?:si|puedes|pueden|acepto|de acuerdo).{0,35}(?:atenderme|responderme|continuar|seguir).{0,30}(?:\bia\b|bot|asistente virtual)/.test(normalize(text))) intent = '';
  }
  return intent;
}

export function advisorAnsweredLatestCustomer(context = []) {
  let customer = -1, advisor = -1;
  context.forEach((message, index) => {
    if (['customer', 'lead'].includes(message.role || message.sender)) customer = index;
    if (['business', 'assistant'].includes(message.role || message.sender) && message.origin === 'advisor') advisor = index;
  });
  return customer >= 0 && advisor > customer;
}

export function humanPreferencePatch({ reason = 'human_preference', text = '', now = new Date() } = {}) {
  return {
    salesBrainMode: 'copilot',
    'sampleAgent.enabled': false, 'sampleAgent.status': 'paused', 'sampleAgent.deliveryPaused': true,
    'sampleAgent.hasPendingWork': false, 'sampleAgent.contactPreference': reason === 'human_preference' ? 'human' : 'review', 'sampleAgent.pauseReason': reason,
    'sampleAgent.error': '', 'sampleAgent.review': { status: 'pending', reason, customerMessage: String(text).slice(0, 2000), createdAt: now },
    'sampleAgent.updatedAt': now,
  };
}
