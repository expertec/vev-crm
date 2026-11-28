import { getAudioDuration } from 'baileys';
import axios from 'axios';

// Read once and pass the same bytes to Baileys, including direct URL sends.
export function createPresenceAudioPreparer({ readDuration = getAudioDuration, download = url => axios.get(url, {
  responseType: 'arraybuffer', timeout: 30000, maxContentLength: 25 * 1024 * 1024,
}) } = {}) {
  return async content => {
    if (Number(content.seconds) > 0) return content;
    let audio = content.audio;
    if (audio?.url && /^https?:\/\//i.test(String(audio.url))) {
      const response = await download(String(audio.url));
      audio = Buffer.from(response.data);
    }
    const source = Buffer.isBuffer(audio) ? audio : audio?.url ? String(audio.url) : typeof audio === 'string' ? audio : null;
    if (!source) return content;
    let seconds;
    try { seconds = await readDuration(source); } catch { /* Fallback uses bytes if metadata is unavailable. */ }
    return { ...content, audio, ...(Number.isFinite(seconds) && seconds > 0 ? { seconds } : {}) };
  };
}
