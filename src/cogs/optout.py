import asyncio

import discord
import structlog
from discord import app_commands
from discord.ext import commands

from libs.embed import EmbedHelper
from libs.message_store import _deleted_message_ids, delete_messages_by_query

logger = structlog.get_logger(__name__)


OptoutTargetChannel = discord.TextChannel | discord.VoiceChannel | discord.ForumChannel


class Optout(commands.Cog):
    optout_group = app_commands.Group(
        name="optout",
        description="統計データからのオプトアウト設定",
    )

    def __init__(self, bot: commands.Bot):
        self.bot = bot

    async def _delete_messages_background(self, query: dict, scope: str):
        try:
            # 削除対象のメッセージIDを事前に取得し、on_message の保存処理との競合を防ぐ
            cursor = self.bot.db.messages.find(query, {"message_id": 1})
            message_ids = [doc["message_id"] for doc in cursor]
            _deleted_message_ids.update(message_ids)

            deleted_count = await asyncio.to_thread(
                delete_messages_by_query,
                self.bot.db,
                query,
            )
            logger.info(
                "optout_background_delete_completed", scope=scope, deleted=deleted_count
            )
        except Exception as e:  # noqa: BLE001
            logger.error(
                "optout_background_delete_failed", scope=scope, error=str(e)
            )

    @optout_group.command(name="user", description="ユーザー単位のオプトアウト")
    @app_commands.describe(
        optout="オプトアウトするかどうか",
        recursive="過去のメッセージまで遡ってオプトアウトするかどうか (オプトアウトする場合のみ有効。この変更は時間を要する可能性があります)",
    )
    @app_commands.choices(
        optout=[
            app_commands.Choice(name="はい", value="yes"),
            app_commands.Choice(name="いいえ", value="no"),
        ],
        recursive=[
            app_commands.Choice(name="はい", value="yes"),
            app_commands.Choice(name="いいえ", value="no"),
        ],
    )
    async def optout_user(
        self,
        interaction: discord.Interaction,
        optout: app_commands.Choice[str],
        recursive: app_commands.Choice[str] | None = None,
    ):
        embed_helper = EmbedHelper(function_name="Optout")
        user_id = str(interaction.user.id)
        opt_out_value = optout.value == "yes"
        recursive_value = (recursive.value if recursive else "no") == "yes"

        if recursive_value and not opt_out_value:
            embed = embed_helper.create_error_embed(
                title="入力エラー",
                description="`recursive` はオプトアウト時のみ指定できます。",
            )
            await interaction.response.send_message(embed=embed, ephemeral=True)
            return

        try:
            await asyncio.to_thread(
                self.bot.db.user_settings.update_one,
                {"user_id": user_id},
                {"$set": {"opt_out": opt_out_value}},
                upsert=True,
            )
        except Exception as e:  # noqa: BLE001
            logger.error("optout_command_failed", error=str(e))
            embed = embed_helper.create_error_embed(
                title="DBエラー",
                description="オプトアウトの設定中にエラーが発生しました。もう一度お試しください。",
            )
            await interaction.response.send_message(embed=embed, ephemeral=True)
            return

        if opt_out_value and recursive_value:
            asyncio.create_task(
                self._delete_messages_background(
                    {"user_id": user_id},
                    f"user_id={user_id}",
                )
            )

        embed = embed_helper.create_success_embed(
            title="オプトアウト設定",
            description=(
                f"{interaction.user.mention}さんは統計データから"
                f"{'オプトアウト' if opt_out_value else 'オプトイン'}されました。"
                + (
                    "\n過去メッセージの削除をバックグラウンドで開始しました。"
                    if opt_out_value and recursive_value
                    else ""
                )
            ),
        )
        await interaction.response.send_message(embed=embed)

    @optout_group.command(name="channel", description="チャンネル単位のオプトアウト")
    @app_commands.default_permissions(manage_channels=True)
    @app_commands.describe(
        optout="このチャンネルをオプトアウトするかどうか",
        channel="対象チャンネル (省略時は実行中のチャンネル)",
        recursive="過去のメッセージまで遡って削除するかどうか (オプトアウトする場合のみ有効)",
    )
    @app_commands.choices(
        optout=[
            app_commands.Choice(name="はい", value="yes"),
            app_commands.Choice(name="いいえ", value="no"),
        ],
        recursive=[
            app_commands.Choice(name="はい", value="yes"),
            app_commands.Choice(name="いいえ", value="no"),
        ],
    )
    async def optout_channel(
        self,
        interaction: discord.Interaction,
        optout: app_commands.Choice[str],
        channel: OptoutTargetChannel | None = None,
        recursive: app_commands.Choice[str] | None = None,
    ):
        embed_helper = EmbedHelper(function_name="Optout Channel")

        if interaction.guild is None:
            embed = embed_helper.create_guild_only_error()
            await interaction.response.send_message(embed=embed, ephemeral=True)
            return

        target_channel = channel
        if target_channel is None:
            if isinstance(
                interaction.channel,
                (discord.TextChannel, discord.VoiceChannel, discord.ForumChannel),
            ):
                target_channel = interaction.channel
            elif isinstance(interaction.channel, discord.Thread) and isinstance(
                interaction.channel.parent,
                discord.ForumChannel,
            ):
                target_channel = interaction.channel.parent
            else:
                embed = embed_helper.create_error_embed(
                    title="チャンネル指定エラー",
                    description="対象チャンネルを指定してください。テキスト・フォーラム投稿内でこのコマンドを実行するか、`channel` オプションでチャンネルを指定してください。",
                )
                await interaction.response.send_message(embed=embed, ephemeral=True)
                return

        guild_id = str(interaction.guild.id)
        channel_id = str(target_channel.id)
        opt_out_value = optout.value == "yes"
        recursive_value = (recursive.value if recursive else "no") == "yes"

        if recursive_value and not opt_out_value:
            embed = embed_helper.create_error_embed(
                title="入力エラー",
                description="`recursive` はオプトアウト時のみ指定できます。",
            )
            await interaction.response.send_message(embed=embed, ephemeral=True)
            return

        # チャンネルオプトアウトの部分的な修正
        try:
            if opt_out_value:
                # 配列に追加 (重複なし)
                await asyncio.to_thread(
                    self.bot.db.guild_settings.update_one,
                    {"guild_id": guild_id},
                    {"$addToSet": {"optout_channels": channel_id}},
                    upsert=True,
                )
            else:
                # 配列から削除
                await asyncio.to_thread(
                    self.bot.db.guild_settings.update_one,
                    {"guild_id": guild_id},
                    {"$pull": {"optout_channels": channel_id}},
                )
        except Exception as e:  # noqa: BLE001
            logger.error("optout_channel_command_failed", error=str(e))
            embed = embed_helper.create_error_embed(
                title="DBエラー",
                description="チャンネルオプトアウト設定中にエラーが発生しました。もう一度お試しください。",
            )
            await interaction.response.send_message(embed=embed, ephemeral=True)
            return

        delete_query = {"guild_id": guild_id, "channel_id": channel_id}
        if isinstance(target_channel, discord.ForumChannel):
            delete_query = {
                "guild_id": guild_id,
                "$or": [
                    {"channel_id": channel_id},
                    {"parent_channel_id": channel_id},
                ],
            }

        if opt_out_value and recursive_value:
            asyncio.create_task(
                self._delete_messages_background(
                    delete_query,
                    f"guild_id={guild_id},channel_id={channel_id}",
                )
            )

        embed = embed_helper.create_success_embed(
            title="チャンネルオプトアウト設定",
            description=(
                f"{target_channel.mention} を統計データから"
                f"{'オプトアウト' if opt_out_value else 'オプトイン'}しました。"
                + (
                    "\n過去メッセージの削除をバックグラウンドで開始しました。"
                    if opt_out_value and recursive_value
                    else ""
                )
            ),
        )
        await interaction.response.send_message(embed=embed)


async def setup(bot: commands.Bot):
    await bot.add_cog(Optout(bot))
