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
import {getGuildSettings} from '../utils/get-guild-settings.js';
import {prisma} from '../utils/db.js';
import Player from './player.js';
import {SongMetadata} from './player-types.js';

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
  endTimer: NodeJS.Timeout | null;
  chunkCount: number;
  maxRms: number;
}

interface Unlock {
  userId: string;
  until: number;
}

interface PendingSelection {
  userId: string;
  options: SongMetadata[];
  createdAt: number;
}

interface GuildListener {
  connection: VoiceConnection;
  replyPlayer: AudioPlayer;
  subscriptions: Map<string, {subscription: ReturnType<VoiceConnection['receiver']['subscribe']>; decoder: import('node:stream').Duplex}>;
  sessions: Map<string, UserSession>;
  unlock: Unlock | null;
  busy: boolean;
  savedGuildSettings: {secondsToWaitAfterQueueEmpties: number; leaveIfNoListeners: boolean; turnDownVolumeWhenPeopleSpeak: boolean};
  expiryTimer: NodeJS.Timeout | null;
  pendingSelection: PendingSelection | null;
  /** Music volume to restore after ducking, pinned so overlapping replies
   * never compound the duck. */
  duckRestoreLevel: number | null;
}

const SELECTION_TTL_MS = () => 60_000;
const MIN_SPEECH_MS = () => 400;
const END_GRACE_MS = () => 3000;
const MAX_UTTERANCE_MS = () => 12000;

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

/** A short two-note chime for wake-word activation, generated in code so
 * activation costs no TTS round trip. */
let chimeCache: Buffer | null = null;

function chimeWav(): Buffer {
  if (chimeCache) {
    return chimeCache;
  }

  const sampleRate = 48_000;
  const noteDuration = 0.18;
  const notes = [659.25, 987.77]; // E5 then B5
  const samplesPerNote = Math.round(sampleRate * noteDuration);
  const pcm = Buffer.alloc(samplesPerNote * notes.length * 2);

  notes.forEach((frequency, noteIndex) => {
    for (let i = 0; i < samplesPerNote; i++) {
      const t = i / sampleRate;
      const fadeIn = Math.min(1, t / 0.02);
      const fadeOut = Math.min(1, (noteDuration - t) / 0.04);
      const envelope = Math.max(0, Math.min(fadeIn, fadeOut));
      const value = Math.round(Math.sin(2 * Math.PI * frequency * t) * 12_000 * envelope);
      const offset = ((noteIndex * samplesPerNote) + i) * 2;
      pcm.writeInt16LE(value, offset);
    }
  });

  chimeCache = pcmToWav(pcm, sampleRate);
  return chimeCache;
}

/** Normalize quiet utterances before STT: find the peak sample and scale the
 * whole buffer toward 70% of full scale (gain capped so loud audio is never
 * amplified). Some mics arrive so quiet that whisper returns empty
 * transcripts without this. */
function normalizeGain(pcm: Buffer): Buffer {
  let peak = 0;
  for (let i = 0; i + 1 < pcm.length; i += 2) {
    peak = Math.max(peak, Math.abs(pcm.readInt16LE(i)));
  }

  if (peak === 0) {
    return pcm;
  }

  const target = 23_000; // ~70% of full scale
  const gain = Math.min(target / peak, 30);
  if (gain <= 1.05) {
    return pcm;
  }

  const out = Buffer.from(pcm);
  for (let i = 0; i + 1 < out.length; i += 2) {
    const scaled = Math.round(out.readInt16LE(i) * gain);
    out.writeInt16LE(Math.max(-32_767, Math.min(32_767, scaled)), i);
  }

  return out;
}

const DETECTOR_FRAME_SAMPLES = 1280; // 80 ms at 16 kHz
const DETECTOR_FRAMES_PER_BATCH = 10; // ~800 ms per request

/** 48 kHz mono int16 -> 16 kHz mono int16 by averaging each 3-sample group. */
function decimateTo16k(mono48k: Buffer): Buffer {
  const groups = Math.floor(mono48k.length / 6);
  const out = Buffer.alloc(groups * 2);
  for (let i = 0; i < groups; i++) {
    const a = mono48k.readInt16LE(i * 6);
    const b = mono48k.readInt16LE((i * 6) + 2);
    const c = mono48k.readInt16LE((i * 6) + 4);
    out.writeInt16LE(Math.round((a + b + c) / 3), i * 2);
  }

  return out;
}

@injectable()
export default class VoiceListener {
  private readonly config: Config;
  private readonly voice: VoiceService;
  private readonly playerManager: PlayerManager;
  private readonly getSongs: GetSongs;
  private readonly listeners = new Map<string, GuildListener>();
  private readonly detectorStreams = new Map<string, {frames: Buffer[]; pending: Buffer; inflight: boolean}>();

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

  async start(guildId: string, connection: VoiceConnection): Promise<void> {
    if (this.listeners.has(guildId)) {
      return;
    }

    // While listening, the bot must stay in the channel: suppress the
    // queue-empties timer and leave-if-no-listeners for this guild, and
    // restore the original values on stop.
    const settings = await getGuildSettings(guildId);
    const savedGuildSettings = {
      secondsToWaitAfterQueueEmpties: settings.secondsToWaitAfterQueueEmpties,
      leaveIfNoListeners: settings.leaveIfNoListeners,
      // Muse's built-in voice-activity ducking races with our fade;
      // disable it while the listener owns the volume.
      turnDownVolumeWhenPeopleSpeak: settings.turnDownVolumeWhenPeopleSpeak,
    };
    await prisma.setting.update({
      where: {guildId},
      data: {
        secondsToWaitAfterQueueEmpties: 0,
        leaveIfNoListeners: false,
        turnDownVolumeWhenPeopleSpeak: false,
      },
    });

    const listener: GuildListener = {
      connection,
      replyPlayer: new AudioPlayer(),
      subscriptions: new Map(),
      sessions: new Map(),
      unlock: null,
      busy: false,
      savedGuildSettings,
      expiryTimer: null,
      pendingSelection: null,
      duckRestoreLevel: null,
    };

    connection.subscribe(listener.replyPlayer);

    console.error(`[voice] listening active in guild ${guildId}`);
    connection.receiver.speaking.on('start', (userId: string): void => {
      console.error(`[voice] speaking start user=${userId}`);
      this.onSpeakingStart(guildId, listener, userId);
    });
    connection.receiver.speaking.on('end', (userId: string): void => {
      this.onSpeakingEnd(guildId, listener, userId);
    });
    connection.on(VoiceConnectionStatus.Destroyed, () => {
      void this.stop(guildId);
    });

    this.listeners.set(guildId, listener);
  }

  async stop(guildId: string): Promise<void> {
    const listener = this.listeners.get(guildId);
    if (!listener) {
      return;
    }

    for (const key of [...this.detectorStreams.keys()]) {
      if (key.startsWith(`${guildId}:`)) {
        this.detectorStreams.delete(key);
      }
    }

    if (listener.expiryTimer) {
      clearTimeout(listener.expiryTimer);
      listener.expiryTimer = null;
    }

    const player = this.playerManager.get(guildId);
    const duckRestore = listener.duckRestoreLevel;
    listener.duckRestoreLevel = null;
    if (duckRestore !== null && player.getVolume() !== duckRestore) {
      this.fade(player, player.getVolume(), duckRestore);
    }

    try {
      await prisma.setting.update({
        where: {guildId},
        data: listener.savedGuildSettings,
      });
    } catch (error: unknown) {
      console.error(`[voice] failed to restore auto-leave settings: ${error instanceof Error ? error.message : String(error)}`);
    }

    for (const [id, session] of listener.sessions.entries()) {
      if (session.endTimer) {
        clearTimeout(session.endTimer);
      }

      listener.sessions.delete(id);
    }

    try {
      listener.replyPlayer.stop(true);
    } catch {}

    for (const [id, session] of listener.sessions.entries()) {
      if (session.endTimer) {
        clearTimeout(session.endTimer);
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

    if (this.config.VOICE_OWW_URL) {
      // Detector mode: whisper sessions start lazily in onPcm once this user
      // is unlocked, so only their audio ever reaches the STT.
      return;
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
        endTimer: null,
        chunkCount: 0,
        maxRms: 0,
      };
      listener.sessions.set(userId, session);
    } else if (session.endTimer) {
      // New burst while waiting out the grace period: continue the session.
      clearTimeout(session.endTimer);
      session.endTimer = null;
    }
  }

  private onPcm(guildId: string, listener: GuildListener, userId: string, pcm: Buffer): void {
    const mono = monoS16le(pcm, 2);
    this.feedDetector(guildId, listener, userId, mono);

    let session = listener.sessions.get(userId);

    if (this.config.VOICE_OWW_URL) {
      // Detector mode: only audio from the currently unlocked user is
      // buffered for whisper; everyone else costs nothing.
      const unlocked = listener.unlock?.userId === userId && Date.now() < listener.unlock.until;
      if (!unlocked) {
        if (session) {
          // Window expired mid-stream: drop whatever was buffered.
          this.clearSession(listener, userId, session);
        }

        return;
      }

      if (!session) {
        session = {
          buffer: Buffer.alloc(0),
          speechStartedAt: Date.now(),
          lastVoiceAt: Date.now(),
          endTimer: null,
          chunkCount: 0,
          maxRms: 0,
        };
        listener.sessions.set(userId, session);
      }
    } else if (!session) {
      return;
    }

    const active = session;
    const level = rms(active.buffer.length > 0 ? mono : mono);
    active.chunkCount++;
    active.maxRms = Math.max(active.maxRms, Math.round(level));

    if (active.chunkCount % 25 === 1) {
      console.error(`[voice] pcm user=${userId} chunk=${active.chunkCount} bytes=${pcm.length} rms=${Math.round(level)}`);
    }

    // Keep every chunk once the session exists (Discord's speaking events
    // mark real speech): dropping quiet chunks clipped word onsets and hurt
    // transcription accuracy. The utterance ends via Discord's speaking-end
    // event plus a grace period, not via RMS silence detection.
    active.buffer = Buffer.concat([active.buffer, mono]);

    if (Date.now() - (active.speechStartedAt ?? Date.now()) >= MAX_UTTERANCE_MS()) {
      this.finalize(guildId, listener, userId, active);
    }
  }

  /** Discord reported the user stopped sending audio: finalize after a grace
   * period in case a new burst continues the same utterance. */
  private onSpeakingEnd(guildId: string, listener: GuildListener, userId: string): void {
    const session = listener.sessions.get(userId);
    if (!session) {
      return;
    }

    console.error(`[voice] speaking end user=${userId}`);
    if (session.endTimer) {
      clearTimeout(session.endTimer);
    }

    session.endTimer = setTimeout(() => {
      const live = listener.sessions.get(userId);
      if (live) {
        this.finalize(guildId, listener, userId, live);
      }
    }, END_GRACE_MS());
  }

  private clearSession(listener: GuildListener, userId: string, session: UserSession): void {
    if (session.endTimer) {
      clearTimeout(session.endTimer);
    }

    listener.sessions.delete(userId);
  }

  /** Feed 48 kHz mono PCM into the openWakeWord stream for this user. When
   * the configured model crosses the threshold, treat it exactly like a
   * spoken wake word: chime + open the unlock window. */
  private feedDetector(guildId: string, listener: GuildListener, userId: string, mono48k: Buffer): void {
    if (!this.config.VOICE_OWW_URL) {
      return;
    }

    const key = `${guildId}:${userId}`;
    let stream = this.detectorStreams.get(key);
    if (!stream) {
      stream = {frames: [], pending: Buffer.alloc(0), inflight: false};
      this.detectorStreams.set(key, stream);
    }

    const mono16k = decimateTo16k(mono48k);
    const combined = Buffer.concat([stream.pending, mono16k]);
    const frameBytes = DETECTOR_FRAME_SAMPLES * 2;
    const usableBytes = Math.floor(combined.length / frameBytes) * frameBytes;
    for (let offset = 0; offset + frameBytes <= usableBytes; offset += frameBytes) {
      stream.frames.push(combined.subarray(offset, offset + (DETECTOR_FRAME_SAMPLES * 2)));
    }

    stream.pending = combined.subarray(usableBytes);

    if (stream.frames.length < DETECTOR_FRAMES_PER_BATCH || stream.inflight) {
      return;
    }

    const batch = Buffer.concat(stream.frames.splice(0, stream.frames.length));
    const streamRef = stream;
    streamRef.inflight = true;
    const body = JSON.stringify({userId: key, pcm_b64: batch.toString('base64')});
    void fetch(`${this.config.VOICE_OWW_URL}/detect`, {
      method: 'POST',
      headers: {'Content-Type': 'application/json'},
      body,
      signal: AbortSignal.timeout(5000),
    }).then(async response => {
      if (!response.ok) {
        return;
      }

      const payload = (await response.json()) as {scores: Record<string, number>};
      const score = Object.entries(payload.scores)
        .filter(([name]) => name === this.config.VOICE_OWW_MODEL || name.startsWith(`${this.config.VOICE_OWW_MODEL}_`))
        .reduce((max, [, value]) => Math.max(max, value), 0);
      const top = Object.entries(payload.scores).sort((a, b) => b[1] - a[1])[0];
      if (top && top[1] > 0.1) {
        console.error(`[voice] oww user=${userId} top=${top[0]}:${top[1].toFixed(3)} model(${this.config.VOICE_OWW_MODEL})=${score.toFixed(3)}`);
      }

      if (score >= this.config.VOICE_OWW_THRESHOLD) {
        this.onDetectorWake(guildId, listener, userId, score);
      }
    }).catch(() => {
      // Detector outages are non-fatal; the next batch retries.
    }).finally(() => {
      if (streamRef) {
        streamRef.inflight = false;
      }
    });
  }

  private onDetectorWake(guildId: string, listener: GuildListener, userId: string, score: number): void {
    // Any valid window (ours or someone else's) swallows further fires;
    // during playback the song itself can score 1.0 and would otherwise
    // keep a window alive forever.
    if (listener.unlock && Date.now() < listener.unlock.until) {
      return;
    }

    const windowEnds = Date.now() + (this.config.VOICE_UNLOCK_SECONDS * 1000);
    listener.unlock = {userId, until: windowEnds};
    this.scheduleUnlockExpiry(guildId, listener, windowEnds);
    console.error(`[voice] wake detected user=${userId} score=${score.toFixed(3)}`);

    // Hold the music ducked for the whole window so the command is
    // transcribed over the song, not against it.
    const player = this.playerManager.get(guildId);
    listener.duckRestoreLevel = player.getVolume();
    this.fade(player, player.getVolume(), this.config.VOICE_DUCK_TARGET);
    void this.playAudio(guildId, listener, chimeWav());
  }

  private finalize(guildId: string, listener: GuildListener, userId: string, session: UserSession): void {
    this.clearSession(listener, userId, session);

    const audio = session.buffer;
    const boosted = normalizeGain(audio);
    console.error(`[voice] finalize user=${userId} chunks=${session.chunkCount} bytes=${audio.length} maxRms=${session.maxRms} boosted=${String(boosted.length === audio.length && boosted !== audio)}`);

    const spokenMs = ((audio.length / 2) / 48_000) * 1000;
    if (spokenMs < MIN_SPEECH_MS()) {
      return;
    }

    if (listener.busy) {
      return;
    }

    listener.busy = true;

    void this.handleUtterance(guildId, userId, pcmToWav(boosted, 48_000))
      .catch(error => {
        const message = error instanceof Error ? error.message : String(error);
        console.error(`[voice] utterance failed: ${message}`);
        // Empty transcripts are fragments/noise; dismissing them silently
        // avoids the repeated 'sorry' loop.
        if (!message.includes('empty transcript')) {
          void this.speak(guildId, listener, 'Sorry, I could not process that.');
        }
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
    // Whisper renders the wake word in variants ('Mr. DJing', 'Mister DJ');
    // require each transcript word to START WITH the wake word instead of
    // being exactly equal.
    const saidWakeWord = wakeWords.length > 0 && wakeWords.every((word, index) => words[index]?.startsWith(word));
    const unlocked = listener.unlock !== null
      && listener.unlock.userId === userId
      && Date.now() < listener.unlock.until;

    if (!saidWakeWord && !unlocked) {
      console.error(`[voice] no wake word and not unlocked for user=${userId}`);
      return; // Background chatter before any wake word: ignore.
    }

    if (listener.unlock && listener.unlock.userId !== userId && Date.now() < listener.unlock.until) {
      console.error(`[voice] locked to ${listener.unlock.userId}, ignoring user=${userId}`);
      return; // Locked to the user who said the wake word, until expiry.
    }

    let command: string;
    if (saidWakeWord || (listener.unlock?.userId === userId && wakeWords.every((word, index) => words[index]?.startsWith(word)))) {
      command = words.slice(wakeWords.length).join(' ');
    } else {
      command = words.join(' ');
    }

    // Accepted command: refresh the unlock window for this speaker, and
    // schedule a notice so the user knows when the window has lapsed.
    const windowEnds = Date.now() + (this.config.VOICE_UNLOCK_SECONDS * 1000);
    listener.unlock = {userId, until: windowEnds};
    this.scheduleUnlockExpiry(guildId, listener, windowEnds);
    console.error(`[voice] ${saidWakeWord ? 'wake word' : 'unlocked'} command from user=${userId}: "${command}"`);
    if (!command) {
      await this.playAudio(guildId, listener, chimeWav());
      return;
    }

    const reply = await this.dispatch(guildId, listener, userId, command);
    if (reply === null) {
      console.error('[voice] not a command, dismissed');
      return;
    }

    console.error(`[voice] reply: "${reply}"`);
    await this.speak(guildId, listener, reply);
  }

  private async dispatch(guildId: string, listener: GuildListener, userId: string, command: string): Promise<string | null> {
    const player = this.playerManager.get(guildId);
    const lower = command.toLowerCase();

    // Selection flow: an earlier 'play X' listed options and the user is
    // picking one now ('play B', 'b', ...).
    if (listener.pendingSelection) {
      const fresh = Date.now() - listener.pendingSelection.createdAt < SELECTION_TTL_MS();
      const pick = /^(?:play\s+|queue\s+)?([a-d])(\s|$)/.exec(lower);

      if (!fresh) {
        listener.pendingSelection = null;
      } else if (listener.pendingSelection.userId === userId && pick) {
        const index = pick[1]!.charCodeAt(0) - 97;
        const option = listener.pendingSelection.options[index];
        listener.pendingSelection = null;
        if (option) {
          const wasEmpty = this.queueSong(player, option, listener.connection.joinConfig.channelId ?? guildId, userId);
          if (wasEmpty) {
            await player.play();
          }

          return `Queued ${option.title}.`;
        }

        return 'That option does not exist. Say the song name again.';
      }
    }

    if (/^(play|put on|queue)\b/.test(lower)) {
      const query = command.replace(/^(play|put on|queue)\s*/i, '').trim();
      if (!query) {
        return 'Play what?';
      }

      try {
        const options = (await this.getSongs.searchCandidates(query, false, 4)).slice(0, 4);
        if (options.length === 0) {
          return `I could not find anything for ${query}.`;
        }

        listener.pendingSelection = {userId, options, createdAt: Date.now()};
        const listed = options
          .map((song, index) => `${String.fromCharCode(97 + index)}, ${song.title}`)
          .join(' ... ');
        return `I found these. ${listed} ... Which one? Say play A, B, C or D.`;
      } catch {
        return 'I could not search for that track.';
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
      return 'Use the slash command listen stop to disconnect me.';
    }

    if (/^shuffle\b/.test(lower)) {
      player.shuffle();
      return 'Shuffled.';
    }

    if (/^loop\b/.test(lower)) {
      player.loopCurrentSong = !player.loopCurrentSong;
      return player.loopCurrentSong ? 'Looping this song.' : 'Loop off.';
    }

    // Not a command: dismiss silently so chatter never gets replies.
    return null;
  }

  private queueSong(player: Player, song: SongMetadata, channelId: string, requestedBy: string): boolean {
    const wasEmpty = player.isQueueEmpty() && !player.getCurrent();
    player.add({
      ...song,
      addedInChannelId: channelId,
      requestedBy,
    }, {immediate: wasEmpty});
    return wasEmpty;
  }

  /** When the unlock window lapses without a refresh, tell the user so they
   * know to say the wake word again. A newer window (different token) cancels
   * the pending notice. */
  private scheduleUnlockExpiry(guildId: string, listener: GuildListener, token: number): void {
    const delay = (token - Date.now()) + 500;
    setTimeout(() => {
      if (listener.unlock?.until === token) {
        listener.unlock = null;
        void this.speak(guildId, listener, `Time is up. Say ${this.config.VOICE_WAKE_WORD} when you need me again.`);
      }
    }, delay);
  }

  /** Freeze the unlock countdown while Muse speaks, so a long query list or
   * reply never eats the window. Returns the remaining ms, or null. */
  private pauseUnlock(listener: GuildListener): number | null {
    const {unlock} = listener;
    if (!unlock || unlock.until >= Number.MAX_SAFE_INTEGER) {
      return null;
    }

    const remaining = Math.max(0, unlock.until - Date.now());
    unlock.until = Number.MAX_SAFE_INTEGER;
    if (listener.expiryTimer) {
      clearTimeout(listener.expiryTimer);
      listener.expiryTimer = null;
    }

    return remaining;
  }

  /** Resume the countdown (and its expiry notice) after speaking finishes. */
  private resumeUnlock(guildId: string, listener: GuildListener, remaining: number | null): void {
    if (remaining === null || !listener.unlock) {
      return;
    }

    const windowEnds = Date.now() + remaining;
    listener.unlock.until = windowEnds;
    this.scheduleUnlockExpiry(guildId, listener, windowEnds);
  }

  private async speak(guildId: string, listener: GuildListener, text: string): Promise<void> {
    try {
      const audio = await this.voice.synthesize(text);
      await this.playAudio(guildId, listener, audio);
    } catch {
      // Speaking is best-effort; never crash the listener on TTS failures.
    }
  }

  private async playAudio(guildId: string, listener: GuildListener, audio: Buffer): Promise<void> {
    const player = this.playerManager.get(guildId);
    const restoreLevel = listener.duckRestoreLevel ?? player.getVolume();
    listener.duckRestoreLevel = restoreLevel;
    const pausedRemaining = this.pauseUnlock(listener);

    try {
      this.fade(player, player.getVolume(), this.duckTarget(restoreLevel));
      const resource = createAudioResource(Readable.from([audio]), {inputType: StreamType.Arbitrary, inlineVolume: false});
      listener.replyPlayer.play(resource);
      await new Promise<void>(resolve => {
        listener.replyPlayer.once(AudioPlayerStatus.Idle, resolve);
        setTimeout(resolve, 30_000); // Safety valve.
      });
    } catch {
      // Playing is best-effort; never crash the listener on failures.
    } finally {
      this.resumeUnlock(guildId, listener, pausedRemaining);

      if (listener.unlock && Date.now() < listener.unlock.until) {
        // Window still open: hold the duck so follow-up commands stay
        // transcribable; expiry (or the next reply) handles the restore.
        listener.duckRestoreLevel = restoreLevel;
        this.fade(player, player.getVolume(), this.config.VOICE_DUCK_TARGET);
      } else {
        listener.duckRestoreLevel = null;
        this.fade(player, player.getVolume(), restoreLevel);
      }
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

