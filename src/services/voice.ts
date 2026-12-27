import {inject, injectable} from 'inversify';
import {TYPES} from '../types.js';
import Config from './config.js';

/**
 * Client for the local voice stack (whisper STT + Kokoro TTS) exposed as
 * OpenAI-compatible HTTP endpoints on the LAN. Both calls fail soft: the
 * caller decides how to surface errors without crashing the bot.
 */
@injectable()
export default class VoiceService {
  private readonly config: Config;

  constructor(@inject(TYPES.Config) config: Config) {
    this.config = config;
  }

  /** Transcribe an audio buffer via the whisper-compatible endpoint. */
  async transcribe(audio: Buffer, filename = 'voice-note.ogg'): Promise<string> {
    const base = this.config.VOICE_STT_URL.replace(/\/$/, '');
    const form = new FormData();
    form.append('file', new Blob([new Uint8Array(audio)]), filename);
    form.append('model', this.config.VOICE_STT_MODEL);
    form.append('response_format', 'json');

    const response = await fetch(`${base}/audio/transcriptions`, {
      method: 'POST',
      headers: {Authorization: `Bearer ${this.config.VOICE_API_KEY}`},
      body: form,
      signal: AbortSignal.timeout(this.config.VOICE_REQUEST_TIMEOUT_MS),
    });

    if (!response.ok) {
      throw new Error(`STT failed: HTTP ${response.status}`);
    }

    const payload = await response.json() as {text?: string};
    const text = (payload.text ?? '').trim();
    if (!text) {
      throw new Error('STT returned an empty transcript');
    }

    return text;
  }

  /** Synthesize text to a WAV buffer via the Kokoro-compatible endpoint. */
  async synthesize(text: string): Promise<Buffer> {
    const base = this.config.VOICE_TTS_URL.replace(/\/$/, '');
    const response = await fetch(`${base}/audio/speech`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${this.config.VOICE_API_KEY}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        model: this.config.VOICE_TTS_MODEL,
        voice: this.config.VOICE_TTS_VOICE,
        input: text,
        response_format: 'wav',
      }),
      signal: AbortSignal.timeout(this.config.VOICE_REQUEST_TIMEOUT_MS),
    });

    if (!response.ok) {
      throw new Error(`TTS failed: HTTP ${response.status}`);
    }

    const bytes = Buffer.from(await response.arrayBuffer());
    if (bytes.length === 0) {
      throw new Error('TTS returned empty audio');
    }

    return bytes;
  }
}
