import test from 'node:test';
import assert from 'node:assert/strict';
import { createPresenceAudioPreparer } from '../services/whatsappAudioPresence.js';

test('lee la duración real de un WAV con el lector de audio instalado', async () => {
  const samples = 24000, wav = Buffer.alloc(44 + samples * 2);
  wav.write('RIFF', 0); wav.writeUInt32LE(wav.length - 8, 4); wav.write('WAVEfmt ', 8);
  wav.writeUInt32LE(16, 16); wav.writeUInt16LE(1, 20); wav.writeUInt16LE(1, 22);
  wav.writeUInt32LE(16000, 24); wav.writeUInt32LE(32000, 28); wav.writeUInt16LE(2, 32); wav.writeUInt16LE(16, 34);
  wav.write('data', 36); wav.writeUInt32LE(samples * 2, 40);
  const result = await createPresenceAudioPreparer()({ audio: wav, mimetype: 'audio/wav' });
  assert.equal(result.seconds, 1.5);
  assert.equal(result.audio, wav);
});

test('obtiene duración de los bytes que ya se van a enviar sin descargar otra vez', async () => {
  const audio = Buffer.from('ogg-audio');
  const prepare = createPresenceAudioPreparer({ readDuration: async source => { assert.equal(source, audio); return 8.5; }, download: async () => { throw Error('No debe descargar'); } });
  const result = await prepare({ audio, ptt: true });
  assert.equal(result.seconds, 8.5);
  assert.equal(result.audio, audio);
  assert.equal(result.ptt, true);
});
test('para URL descarga una vez, obtiene duración y entrega los mismos bytes a Baileys', async () => {
  let downloads = 0;
  const prepare = createPresenceAudioPreparer({ download: async url => { downloads++; assert.equal(url, 'https://example.com/welcome.ogg'); return { data: Buffer.from('recording') }; }, readDuration: async bytes => { assert.equal(bytes.toString(), 'recording'); return 17; } });
  const result = await prepare({ audio: { url: 'https://example.com/welcome.ogg' }, ptt: true, mimetype: 'audio/ogg' });
  assert.equal(result.seconds, 17);
  assert.equal(result.audio.toString(), 'recording');
  assert.equal(downloads, 1);
});
test('con duración conocida la reutiliza; sin metadatos conserva los bytes para estimar', async () => {
  const content = { audio: { url: 'https://example.com/welcome.ogg' }, seconds: 10 };
  const prepare = createPresenceAudioPreparer({ download: async () => { throw Error('No debe descargar'); }, readDuration: async () => { throw Error('Metadatos no disponibles'); } });
  assert.equal(await prepare(content), content);
  const bytes = Buffer.alloc(40000);
  const result = await prepare({ audio: bytes });
  assert.equal(result.audio, bytes);
  assert.equal(result.seconds, undefined);
});
