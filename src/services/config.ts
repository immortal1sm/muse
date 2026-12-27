import dotenv from 'dotenv';
import 'reflect-metadata';
import {injectable} from 'inversify';
import path from 'path';
import xbytes from 'xbytes';
import {ConditionalKeys} from 'type-fest';
import {ActivityType, PresenceStatusData} from 'discord.js';
import {DEFAULT_PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS} from '../utils/constants.js';
dotenv.config({path: process.env.ENV_FILE ?? path.resolve(process.cwd(), '.env')});

export const DATA_DIR = path.resolve(process.env.DATA_DIR ? process.env.DATA_DIR : './data');

const firstNonEmpty = (...values: Array<string | undefined>) => values
  .map(value => value?.trim())
  .find((value): value is string => Boolean(value));

const CONFIG_MAP = {
  DISCORD_TOKEN: firstNonEmpty(process.env.DISCORD_TOKEN),
  YOUTUBE_API_KEY: firstNonEmpty(process.env.YOUTUBE_API_KEY),
  SPOTIFY_CLIENT_ID: process.env.SPOTIFY_CLIENT_ID ?? '',
  SPOTIFY_CLIENT_SECRET: process.env.SPOTIFY_CLIENT_SECRET ?? '',
  REGISTER_COMMANDS_ON_BOT: process.env.REGISTER_COMMANDS_ON_BOT === 'true',
  DATA_DIR,
  CACHE_DIR: path.join(DATA_DIR, 'cache'),
  CACHE_LIMIT_IN_BYTES: xbytes.parseSize(process.env.CACHE_LIMIT ?? '2GB'),
  BOT_DEAFEN: process.env.BOT_DEAFEN === 'true',
  BOT_STATUS: process.env.BOT_STATUS ?? 'online',
  BOT_ACTIVITY_TYPE: process.env.BOT_ACTIVITY_TYPE ?? 'LISTENING',
  BOT_ACTIVITY_URL: process.env.BOT_ACTIVITY_URL ?? '',
  BOT_ACTIVITY: process.env.BOT_ACTIVITY ?? 'music',
  ENABLE_SPONSORBLOCK: process.env.ENABLE_SPONSORBLOCK === 'true',
  SPONSORBLOCK_TIMEOUT: parseInt(process.env.SPONSORBLOCK_TIMEOUT ?? '5', 10),
  PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS: Number(
    process.env.PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS ?? DEFAULT_PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS,
  ),
  YT_DLP_PATH: firstNonEmpty(process.env.YT_DLP_PATH, process.env.MUSE_BUNDLED_YT_DLP_PATH) ?? 'yt-dlp',
  YT_DLP_AUTO_UPDATE: process.env.YT_DLP_AUTO_UPDATE === 'true',
  VOICE_ENABLED: process.env.VOICE_ENABLED === 'true',
  VOICE_STT_URL: process.env.VOICE_STT_URL ?? 'http://192.168.1.103:8000/v1',
  VOICE_STT_MODEL: process.env.VOICE_STT_MODEL ?? 'large-v3-turbo',
  VOICE_TTS_URL: process.env.VOICE_TTS_URL ?? 'http://192.168.1.103:8880/v1',
  VOICE_TTS_MODEL: process.env.VOICE_TTS_MODEL ?? 'kokoro',
  VOICE_TTS_VOICE: process.env.VOICE_TTS_VOICE ?? 'af_heart',
  VOICE_API_KEY: process.env.VOICE_API_KEY ?? '',
  VOICE_REQUEST_TIMEOUT_MS: parseInt(process.env.VOICE_REQUEST_TIMEOUT_MS ?? '120000', 10),
  VOICE_WAKE_WORD: process.env.VOICE_WAKE_WORD ?? 'muse',
  VOICE_UNLOCK_SECONDS: parseInt(process.env.VOICE_UNLOCK_SECONDS ?? '15', 10),
  VOICE_DUCK_TARGET: parseInt(process.env.VOICE_DUCK_TARGET ?? '20', 10),
  VOICE_OWW_URL: process.env.VOICE_OWW_URL ?? '',
  VOICE_OWW_MODEL: process.env.VOICE_OWW_MODEL ?? 'hey_jarvis',
  VOICE_OWW_THRESHOLD: parseFloat(process.env.VOICE_OWW_THRESHOLD ?? '0.5'),
} as const;

const BOT_ACTIVITY_TYPE_MAP = {
  PLAYING: ActivityType.Playing,
  LISTENING: ActivityType.Listening,
  WATCHING: ActivityType.Watching,
  STREAMING: ActivityType.Streaming,
} as const;

@injectable()
export default class Config {
  readonly DISCORD_TOKEN!: string;
  readonly YOUTUBE_API_KEY!: string;
  readonly SPOTIFY_CLIENT_ID!: string;
  readonly SPOTIFY_CLIENT_SECRET!: string;
  readonly REGISTER_COMMANDS_ON_BOT!: boolean;
  readonly DATA_DIR!: string;
  readonly CACHE_DIR!: string;
  readonly CACHE_LIMIT_IN_BYTES!: number;
  readonly BOT_DEAFEN!: boolean;
  readonly BOT_STATUS!: PresenceStatusData;
  readonly BOT_ACTIVITY_TYPE!: Exclude<ActivityType, ActivityType.Custom>;
  readonly BOT_ACTIVITY_URL!: string;
  readonly BOT_ACTIVITY!: string;
  readonly ENABLE_SPONSORBLOCK!: boolean;
  readonly SPONSORBLOCK_TIMEOUT!: number;
  readonly PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS!: number;
  readonly YT_DLP_PATH!: string;
  readonly YT_DLP_AUTO_UPDATE!: boolean;
  readonly VOICE_ENABLED!: boolean;
  readonly VOICE_STT_URL!: string;
  readonly VOICE_STT_MODEL!: string;
  readonly VOICE_TTS_URL!: string;
  readonly VOICE_TTS_MODEL!: string;
  readonly VOICE_TTS_VOICE!: string;
  readonly VOICE_API_KEY!: string;
  readonly VOICE_REQUEST_TIMEOUT_MS!: number;
  readonly VOICE_WAKE_WORD!: string;
  readonly VOICE_UNLOCK_SECONDS!: number;
  readonly VOICE_DUCK_TARGET!: number;
  readonly VOICE_OWW_URL!: string;
  readonly VOICE_OWW_MODEL!: string;
  readonly VOICE_OWW_THRESHOLD!: number;

  constructor() {
    for (const [key, value] of Object.entries(CONFIG_MAP)) {
      if (typeof value === 'undefined') {
        console.error(`Missing environment variable for ${key}`);
        process.exit(1);
      }

      if (key === 'BOT_ACTIVITY_TYPE') {
        this[key] = BOT_ACTIVITY_TYPE_MAP[(value as string).toUpperCase() as keyof typeof BOT_ACTIVITY_TYPE_MAP];
        continue;
      }

      if (typeof value === 'number') {
        if (key === 'PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS'
          && (!Number.isInteger(value) || value < 1)) {
          throw new Error('Invalid numeric value for PLAYING_MESSAGE_UPDATE_INTERVAL_SECONDS: value must be a positive whole number');
        }

        if (!Number.isFinite(value)) {
          throw new Error(`Invalid numeric value for ${key}`);
        }

        if (key === 'CACHE_LIMIT_IN_BYTES' && value < 0) {
          throw new Error('Invalid numeric value for CACHE_LIMIT_IN_BYTES: value must be non-negative');
        }

        this[key as ConditionalKeys<typeof CONFIG_MAP, number>] = value;
      } else if (typeof value === 'string') {
        // eslint-disable-next-line @typescript-eslint/no-unsafe-member-access
        (this as any)[key] = value.trim();
      } else if (typeof value === 'boolean') {
        this[key as ConditionalKeys<typeof CONFIG_MAP, boolean>] = value;
      } else {
        throw new Error(`Unsupported type for ${key}`);
      }
    }
  }
}
