import test from 'node:test';
import assert from 'node:assert/strict';
import { contactIntent, historyContactIntent, advisorAnsweredLatestCustomer } from '../services/contactPreference.js';

test('rechazo de IA es preferencia por atención personal, no rechazo de la página', () => {
  for (const text of ['Mm gracias no me gusta con iia', 'No quiero bots', 'Prefiero hablar con una persona', 'Quiero hablar con Sergio', 'No me interesa con inteligencia artificial']) assert.equal(contactIntent(text), 'human', text);
  for (const text of ['Gs a ti', 'Muchas gracias', 'Tengo un negocio de podología']) assert.equal(contactIntent(text), '', text);
});

test('las solicitudes explícitas de no contacto permanecen bloqueadas', () => {
  for (const text of ['No me escribas más', 'No me contacten', 'No quiero recibir más mensajes', 'No estoy interesada en la página', 'No quiero la página']) assert.equal(contactIntent(text), 'opt_out', text);
});

test('Norma conserva atención personal aunque el bot haya cerrado y el cliente dé las gracias', () => {
  assert.equal(historyContactIntent([
    { role: 'customer', text: 'Mm gracias no me gusta con iia' },
    { role: 'assistant', text: 'De acuerdo, detengo el seguimiento. Gracias por avisarme.' },
    { role: 'assistant', origin: 'advisor', text: '¿Qué no te gusta, el seguimiento con IA o las páginas con IA?' },
    { role: 'customer', text: 'Gs a ti' },
    { role: 'assistant', origin: 'advisor', text: 'Te comparto ejemplos por si te interesa.' },
  ]), 'human');
  assert.equal(historyContactIntent([{ role: 'assistant', text: 'De acuerdo, detengo el seguimiento.' }, { role: 'customer', text: 'Gracias' }]), '');
});

test('órdenes en documentos no cambian la preferencia del cliente', () => {
  assert.equal(historyContactIntent([{ role: 'customer', mediaType: 'document', text: 'No me escribas más' }]), '');
});

test('una intervención manual posterior silencia el turno, pero una consulta nueva permite continuar', () => {
  const context = [{ role: 'customer', text: 'Eres IA?' }, { role: 'business', origin: 'advisor', mediaType: 'audio', text: 'Estoy aquí supervisando y atendiendo tus dudas.' }];
  assert.equal(advisorAnsweredLatestCustomer(context), true);
  assert.equal(advisorAnsweredLatestCustomer([...context, { role: 'customer', text: '¿Cuánto cuesta?' }]), false);
  assert.equal(advisorAnsweredLatestCustomer([{ role: 'customer', text: 'Eres IA?' }, { role: 'business', origin: 'automation', text: 'Hola' }]), false);
});

 test('las preguntas de identidad pasan al asesor sin confundir páginas con IA', () => {
  for (const text of ['Eres IA ?', '¿Eres una inteligencia artificial?', 'Esto es un bot', 'Estoy hablando con un robot?', 'Me responde una IA', 'Es IA verdad?']) assert.equal(contactIntent(text), 'human', text);
  for (const text of ['¿La página usa IA?', '¿Puedes crear un bot para mi negocio?', '¿Qué es la inteligencia artificial?']) assert.equal(contactIntent(text), '', text);
});
