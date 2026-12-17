import test from 'node:test';
import assert from 'node:assert/strict';
import { verifyManualWhatsAppRecipient } from '../services/whatsappRecipient.js';

test('consulta ambas variantes MX y usa el destinatario registrado, sin imponer 521', async () => {
  let queried;
  const result = await verifyManualWhatsAppRecipient({ onWhatsApp: async (...phones) => {
    queried = phones; return [{ jid: '528126137284@s.whatsapp.net', exists: true }];
  } }, '5218126137284');
  assert.deepEqual(queried, ['528126137284', '5218126137284']);
  assert.equal(result, '528126137284@s.whatsapp.net');
});
test('acepta el formato histórico solo si WhatsApp lo confirma', async () => {
  assert.equal(await verifyManualWhatsAppRecipient({ onWhatsApp: async () => [{ jid: '5218126137284@s.whatsapp.net', exists: true }] }, '8126137284'), '5218126137284@s.whatsapp.net');
});
test('rechaza números no registrados, destinos ajenos y respuestas inválidas', async () => {
  for (const matches of [[], [{ exists: false, jid: '528126137284@s.whatsapp.net' }], [{ exists: true, jid: '5218111111111@s.whatsapp.net' }], [{ exists: true, jid: '123@g.us' }]]) {
    await assert.rejects(verifyManualWhatsAppRecipient({ onWhatsApp: async () => matches }, '8126137284'), error => error.status === 422);
  }
  await assert.rejects(verifyManualWhatsAppRecipient({ onWhatsApp: async () => undefined }, '8126137284'), error => error.status === 503);
});
test('una sesión caída o una consulta sin respuesta no produce un destino supuesto', async () => {
  await assert.rejects(verifyManualWhatsAppRecipient(null, '8126137284'), error => error.status === 503);
  await assert.rejects(verifyManualWhatsAppRecipient({ onWhatsApp: () => new Promise(() => {}) }, '8126137284', { timeoutMs: 5 }), error => error.status === 503);
});
test('verifica números internacionales sin aplicar el prefijo mexicano', async () => {
  let phones;
  const result = await verifyManualWhatsAppRecipient({ onWhatsApp: async (...input) => { phones = input; return [{ exists: true, jid: '14155552671@s.whatsapp.net' }]; } }, '+1 415 555 2671');
  assert.deepEqual(phones, ['14155552671']); assert.equal(result, '14155552671@s.whatsapp.net');
});
