import {ChatInputCommandInteraction, VoiceChannel} from 'discord.js';
import {SlashCommandBuilder} from '@discordjs/builders';
import {inject, injectable} from 'inversify';
import {getVoiceConnection} from '@discordjs/voice';
import {getGuildSettings} from '../utils/get-guild-settings.js';
import {TYPES} from '../types.js';
import PlayerManager from '../managers/player.js';
import VoiceListener from '../services/voice-listener.js';
import Config from '../services/config.js';
import Command from './index.js';

@injectable()
export default class implements Command {
  public readonly slashCommand = new SlashCommandBuilder()
    .setName('listen')
    .setDescription('have the bot listen for the wake word in the voice channel')
    .addSubcommand(subcommand => subcommand
      .setName('start')
      .setDescription('start listening for the wake word'))
    .addSubcommand(subcommand => subcommand
      .setName('stop')
      .setDescription('stop listening'));

  public requiresVC = true;

  private readonly playerManager: PlayerManager;
  private readonly voiceListener: VoiceListener;
  private readonly config: Config;

  constructor(@inject(TYPES.Managers.Player) playerManager: PlayerManager,
    @inject(TYPES.Services.VoiceListener) voiceListener: VoiceListener,
    @inject(TYPES.Config) config: Config) {
    this.playerManager = playerManager;
    this.voiceListener = voiceListener;
    this.config = config;
  }

  public async execute(interaction: ChatInputCommandInteraction): Promise<void> {
    const guildId = interaction.guild!.id;
    const subcommand = interaction.options.getSubcommand(true);

    await interaction.deferReply({ephemeral: true});

    if (subcommand === 'stop') {
      if (!this.voiceListener.isActive(guildId)) {
        throw new Error('not currently listening');
      }

      await this.voiceListener.stop(guildId);
      this.playerManager.get(guildId).refreshVoiceActivityListener(await getGuildSettings(guildId));
      this.playerManager.get(guildId).disconnect();
      await interaction.editReply('Stopped listening and left the channel.');
      return;
    }

    if (!this.config.VOICE_ENABLED) {
      throw new Error('voice module is disabled (set VOICE_ENABLED=true)');
    }

    const player = this.playerManager.get(guildId);
    const connection = player.voiceConnection ?? getVoiceConnection(guildId);

    if (!connection && interaction.member instanceof Object && 'voice' in interaction.member) {
      const member = interaction.member as {voice: {channel: VoiceChannel | null}};
      if (member.voice.channel) {
        await player.connect(member.voice.channel);
      }
    }

    const active = player.voiceConnection ?? getVoiceConnection(guildId);
    if (!active) {
      throw new Error('not connected to a voice channel');
    }

    await this.voiceListener.start(guildId, active);
    this.playerManager.get(guildId).refreshVoiceActivityListener(await getGuildSettings(guildId));
    await interaction.editReply(`Listening in the voice channel. Say "${this.config.VOICE_WAKE_WORD}" followed by a command. I will stay connected until you use /listen stop.`);
  }
}
