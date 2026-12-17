import fs from 'node:fs';
import { randomUUID } from 'node:crypto';

// Persist the playable file before sending; the temporary upload is deleted by
// the HTTP route afterwards and WhatsApp echoes are not a durable media store.
export async function sendUploadedWhatsAppAudio({ bucket, send, target, sourcePath,
  ptt = true, forwarded = false, mimetype = 'audio/ogg; codecs=opus',
  readFile = fs.readFileSync, id = randomUUID }) {
  const bytes = readFile(sourcePath);
  if (!bytes?.length) throw Error('El archivo de audio está vacío.');
  const file = bucket.file(`audios/outbound/${id()}.ogg`);
  await file.save(bytes, { resumable: false, contentType: mimetype });
  const [mediaUrl] = await file.getSignedUrl({ action: 'read', expires: '03-01-2500' });
  if (!mediaUrl) throw Error('No se pudo crear el enlace del audio.');
  const result = await send(target, mediaUrl, { ptt, forwarded, mimetype, audioSource: sourcePath });
  return { ...result, mediaUrl };
}
