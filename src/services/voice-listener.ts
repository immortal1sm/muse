import {inject, injectable} from 'inversify';
import {
  AudioPlayer,
  AudioPlayerStatus,
  createAudioResource,
  StreamType,
  VoiceConnection,
  VoiceConnectionStatus,
} from '@discordjs/voice';
import {Readable} from 'node:stream';
import {opus} from 'prism-media';

const OpusDecoder = opus.Decoder;
import {TYPES} from '../types.js';
import Config from './config.js';
import VoiceService from './voice.js';
import PlayerManager from '../managers/player.js';
import GetSongs from './get-songs.js';
import Player from './player.js';

/**
 * In-channel listening: taps the Discord voice connection's receiver, segments
 * user speech using Discord's speaking events plus a silence timer,
 * transcribes each utterance through the local whisper endpoint, requires a
 * wake word, maps the remainder onto player commands, and answers through the
 * voice connection with local TTS.
 */

interface UserSession {
  buffer: Buffer;
  speechStartedAt: number | null;
  lastVoiceAt: number;
  silenceTimer: NodeJS.Timeout | null;
  chunkCount: number;
}

interface Unlock {
  userId: string;
  until: number;
}

interface GuildListener {
  connection: VoiceConnection;
  replyPlayer: AudioPlayer;
  subscriptions: Map<string, {subscription: ReturnType<VoiceConnection['receiver']['subscribe']>; decoder: import('node:stream').Duplex}>;
  sessions: Map<string, UserSession>;
  unlock: Unlock | null;
  busy: boolean;
}

const MIN_SPEECH_MS = () => 400;
const SILENCE_MS = () => 1200;
const MAX_UTTERANCE_MS = () => 12000;
/** RMS amplitude above which a PCM chunk counts as speech (16-bit mono). */
const VOICE_RMS_THRESHOLD = 250;

function monoS16le(pcm: Buffer, channelCount: number): Buffer {
  if (channelCount <= 1) {
    return pcm;
  }

  const bytesPerFrame = channelCount * 2;
  const samples = Math.floor(pcm.length / bytesPerFrame);
  const out = Buffer.alloc(samples * 2);
  for (let i = 0; i < samples; i++) {
    let sum = 0;
    for (let c = 0; c < channelCount; c++) {
      sum += pcm.readInt16LE(((i * channelCount) + c) * 2);
    }

    out.writeInt16LE(Math.round(sum / channelCount), i * 2);
  }

  return out;
}

function rms(chunk: Buffer): number {
  const samples = Math.floor(chunk.length / 2);
  if (samples === 0) {
    return 0;
  }

  let sumSquares = 0;
  for (let i = 0; i < samples; i++) {
    const s = chunk.readInt16LE(i * 2);
    sumSquares += s * s;
  }

  return Math.sqrt(sumSquares / samples);
}

function pcmToWav(pcm: Buffer, sampleRate: number): Buffer {
  const header = Buffer.alloc(44);
  header.write('RIFF', 0);
  header.writeUInt32LE(36 + pcm.length, 4);
  header.write('WAVE', 8);
  header.write('fmt ', 12);
  header.writeUInt32LE(16, 16);
  header.writeUInt16LE(1, 20); // Pulse-code modulation.
  header.writeUInt16LE(1, 22); // Mono channel.
  header.writeUInt32LE(sampleRate, 24);
  header.writeUInt32LE(sampleRate * 2, 28); // Byte rate.
  header.writeUInt16LE(2, 32); // Block alignment.
  header.writeUInt16LE(16, 34); // Bits per sample.
  header.write('data', 36);
  header.writeUInt32LE(pcm.length, 40);
  return Buffer.concat([header, pcm]);
}

@injectable()
export default class VoiceListener {
  private readonly config: Config;
  private readonly voice: VoiceService;
  private readonly playerManager: PlayerManager;
  private readonly getSongs: GetSongs;
  private readonly listeners = new Map<string, GuildListener>();

  constructor(@inject(TYPES.Config) config: Config,
    @inject(TYPES.Services.Voice) voice: VoiceService,
    @inject(TYPES.Managers.Player) playerManager: PlayerManager,
    @inject(TYPES.Services.GetSongs) getSongs: GetSongs) {
    this.config = config;
    this.voice = voice;
    this.playerManager = playerManager;
    this.getSongs = getSongs;
  }

  isActive(guildId: string): boolean {
    return this.listeners.has(guildId);
  }

  start(guildId: string, connection: VoiceConnection): void {
    if (this.listeners.has(guildId)) {
      return;
    }

    const listener: GuildListener = {
      connection,
      replyPlayer: new AudioPlayer(),
      subscriptions: new Map(),
      sessions: new Map(),
      unlock: null,
      busy: false,
    };

    connection.subscribe(listener.replyPlayer);

    console.error(`[voice] listening active in guild ${guildId}`);
    connection.receiver.speaking.on('start', (userId: string): void => {
      console.error(`[voice] speaking start user=${userId}`);
      this.onSpeakingStart(guildId, listener, userId);
    });
    connection.on(VoiceConnectionStatus.Destroyed, () => {
      this.stop(guildId);
    });

    this.listeners.set(guildId, listener);
  }

  stop(guildId: string): void {
    const listener = this.listeners.get(guildId);
    if (!listener) {
      return;
    }

    for (const [id, session] of listener.sessions.entries()) {
      if (session.silenceTimer) {
        clearTimeout(session.silenceTimer);
      }

      listener.sessions.delete(id);
    }

    try {
      listener.replyPlayer.stop(true);
    } catch {}

    for (const [id, session] of listener.sessions.entries()) {
      if (session.silenceTimer) {
        clearTimeout(session.silenceTimer);
      }

      listener.sessions.delete(id);
    }

    for (const {subscription, decoder} of listener.subscriptions.values()) {
      try {
        subscription.destroy();
        decoder.destroy();
      } catch {}
    }

    this.listeners.delete(guildId);
  }

  private onSpeakingStart(guildId: string, listener: GuildListener, userId: string): void {
    let entry = listener.subscriptions.get(userId);
    if (!entry) {
      const decoder = new OpusDecoder({rate: 48_000, channels: 2, frameSize: 960});
      const subscription = listener.connection.receiver.subscribe(userId);
      subscription.pipe(decoder);
      decoder.on('data', (pcm: Buffer): void => {
        this.onPcm(guildId, listener, userId, pcm);
      });
      decoder.on('error', (error: Error): void => {
        console.error(`[voice] decoder error user=${userId}: ${error.message}`);
      });
      entry = {subscription, decoder};
      listener.subscriptions.set(userId, entry);
    }

    // Discord fires repeated 'start' bursts during one utterance; only start
    // a new session when the previous speech is clearly old.
    let session = listener.sessions.get(userId);
    const now = Date.now();
    if (session && now - session.lastVoiceAt > 2000) {
      this.clearSession(listener, userId, session);
      session = undefined;
    }

    if (!session) {
      session = {
        buffer: Buffer.alloc(0),
        speechStartedAt: now,
        lastVoiceAt: now,
        silenceTimer: null,
        chunkCount: 0,
      };
      listener.sessions.set(userId, session);
    }
  }

  private onPcm(guildId: string, listener: GuildListener, userId: string, pcm: Buffer): void {
    const session = listener.sessions.get(userId);
    if (!session) {
      return;
    }

    const mono = monoS16le(pcm, 2);
    const level = rms(mono);
    const loud = level > VOICE_RMS_THRESHOLD;
    session.chunkCount++;

    if (session.chunkCount % 100 === 1) {
      console.error(`[voice] pcm user=${userId} chunkBytes=${pcm.length} rms=${Math.round(level)} loud=${String(loud)}`);
    }

    // Keep every chunk once the session exists (Discord's speaking events
    // mark real speech): dropping quiet chunks clipped word onsets and hurt
    // transcription accuracy. RMS only marks ongoing speech for the
    // silence-based end of the utterance.
    session.buffer = Buffer.concat([session.buffer, mono]);

    if (loud) {
      session.lastVoiceAt = Date.now();

      if (session.silenceTimer) {
        clearTimeout(session.silenceTimer);
        session.silenceTimer = null;
      }

      const spokenMs = Date.now() - (session.speechStartedAt ?? Date.now());
      if (spokenMs >= MAX_UTTERANCE_MS()) {
        this.finalize(guildId, listener, userId, session);
        return;
      }
    }

    if (session.buffer.length > 0 && !session.silenceTimer) {
      session.silenceTimer = setTimeout(() => {
        if (Date.now() - session.lastVoiceAt >= SILENCE_MS()) {
          this.finalize(guildId, listener, userId, session);
        }
      }, SILENCE_MS() + 50);
    }
  }

  private clearSession(listener: GuildListener, userId: string, session: UserSession): void {
    if (session.silenceTimer) {
      clearTimeout(session.silenceTimer);
    }

    listener.sessions.delete(userId);
  }

  private finalize(guildId: string, listener: GuildListener, userId: string, session: UserSession): void {
    this.clearSession(listener, userId, session);

    const audio = session.buffer;
    console.error(`[voice] finalize user=${userId} chunks=${session.chunkCount} bytes=${audio.length}`);

    const spokenMs = ((audio.length / 2) / 48_000) * 1000;
    if (spokenMs < MIN_SPEECH_MS()) {
      return;
    }

    if (listener.busy) {
      return;
    }

    listener.busy = true;

    void this.handleUtterance(guildId, userId, pcmToWav(audio, 48_000))
      .catch(error => {
        console.error(`[voice] utterance failed: ${error instanceof Error ? error.message : String(error)}`);
        void this.speak(guildId, listener, 'Sorry, I could not process that.');
      })
      .finally(() => {
        listener.busy = false;
      });
  }

  private async handleUtterance(guildId: string, userId: string, wav: Buffer): Promise<void> {
    const transcript = await this.voice.transcribe(wav, 'utterance.wav');
    console.error(`[voice] transcript user=${userId}: "${transcript}"`);
    const listener = this.listeners.get(guildId);
    if (!listener) {
      return;
    }

    const normalize = (text: string): string => text.toLowerCase()
      .replace(/[.,!?]/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();

    const words = normalize(transcript).split(' ');
    const wakeWords = normalize(this.config.VOICE_WAKE_WORD).split(' ');
    const saidWakeWord = wakeWords.length > 0 && wakeWords.every((word, index) => words[index] === word);
    const unlocked = listener.unlock !== null
      && listener.unlock.userId === userId
      && Date.now() < listener.unlock.until;

    if (!saidWakeWord && !unlocked) {
      console.error(`[voice] no wake word and not unlocked for user=${userId}`);
      return; // Background chatter before any wake word.
    }

    if (listener.unlock && listener.unlock.userId !== userId && Date.now() < listener.unlock.until) {
      console.error(`[voice] locked to ${listener.unlock.userId}, ignoring user=${userId}`);
      return; // Locked to another user until the unlock window expires.
    }

    let command: string;
    if (saidWakeWord) {
      command = words.slice(wakeWords.length).join(' ');
    } else {
      command = words.join(' ');
    }

    listener.unlock = {userId, until: Date.now() + (this.config.VOICE_UNLOCK_SECONDS * 1000)};
    console.error(`[voice] ${saidWakeWord ? 'wake word' : 'unlocked'} command from user=${userId}: "${command}"`);

    if (!command) {
      await this.speak(guildId, listener, 'Yes?');
      return;
    }

    const reply = await this.dispatch(guildId, listener, command);
    console.error(`[voice] reply: "${reply}"`);
    await this.speak(guildId, listener, reply);
  }

  private async dispatch(guildId: string, listener: GuildListener, command: string): Promise<string> {
    const player = this.playerManager.get(guildId);
    const lower = command.toLowerCase();

    if (/^(play|put on|queue)\b/.test(lower)) {
      const query = command.replace(/^(play|put on|queue)\s*/i, '').trim();
      if (!query) {
        return 'Play what?';
      }

      try {
        const [songs] = await this.getSongs.getSongs(query, 1, false);
        if (songs.length === 0) {
          return `I could not find anything for ${query}.`;
        }

        const queuedSong = {
          ...songs[0],
          addedInChannelId: listener.connection.joinConfig.channelId ?? guildId,
          requestedBy: 'voice-wake-word',
        };
        const wasEmpty = player.isQueueEmpty() && !player.getCurrent();
        player.add(queuedSong, {immediate: wasEmpty});
        if (wasEmpty) {
          await player.play();
        }

        return `Queued ${queuedSong.title}.`;
      } catch {
        return 'I could not queue that track.';
      }
    }

    if (/^(pause|hold on)\b/.test(lower)) {
      player.pause();
      return 'Paused.';
    }

    if (/^(resume|continue|go on)\b/.test(lower)) {
      await player.play();
      return 'Resuming.';
    }

    if (/^(next|skip)\b/.test(lower)) {
      if (!player.canGoForward(1)) {
        return 'There is nothing to skip to.';
      }

      player.manualForward(1);
      return 'Skipping.';
    }

    if (/^stop\b/.test(lower)) {
      player.stop();
      return 'Stopping playback.';
    }

    if (/^(leave|disconnect)\b/.test(lower)) {
      this.stop(guildId);
      player.disconnect();
      return 'Leaving.';
    }

    if (/^shuffle\b/.test(lower)) {
      player.shuffle();
      return 'Shuffled.';
    }

    if (/^loop\b/.test(lower)) {
      player.loopCurrentSong = !player.loopCurrentSong;
      return player.loopCurrentSong ? 'Looping this song.' : 'Loop off.';
    }

    return `You said: ${command.slice(0, 120)}. I did not recognize a command.`;
  }

  private async speak(guildId: string, listener: GuildListener, text: string): Promise<void> {
    const player = this.playerManager.get(guildId);
    const original = player.getVolume();

    try {
      const audio = await this.voice.synthesize(text);
      this.fade(player, original, this.duckTarget(original));
      const resource = createAudioResource(Readable.from([audio]), {inputType: StreamType.Arbitrary, inlineVolume: false});
      listener.replyPlayer.play(resource);
      await new Promise<void>(resolve => {
        listener.replyPlayer.once(AudioPlayerStatus.Idle, resolve);
        setTimeout(resolve, 30_000); // Safety valve.
      });
    } catch {
      // Speaking is best-effort; never crash the listener on TTS failures.
    } finally {
      this.fade(player, player.getVolume(), original);
    }
  }

  /** Percentage of the current volume music drops to while Muse speaks. */
  private duckTarget(original: number): number {
    return Math.max(5, Math.round(original * (this.config.VOICE_DUCK_TARGET / 100)));
  }

  /** Ramp the music volume over ~0.4 s so ducking sounds smooth. */
  private fade(player: Player, from: number, to: number): void {
    if (from === to) {
      return;
    }

    const delays = [100, 100, 100, 100];
    const steps = delays.length;
    let waited = 0;
    for (let i = 1; i <= steps; i++) {
      const level = Math.round(from + (((to - from) * i) / steps));
      player.setVolume(level);
      waited += delays[i - 1] ?? 0;
    }

    void new Promise<void>(resolve => {
      setTimeout(resolve, waited);
    });
  }
}

