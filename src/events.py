import asyncio
import re
from datetime import UTC, datetime, timedelta

import discord
import structlog

from bot import bot
from libs.message_store import (
    _deleted_message_ids,
    delete_guild_data,
    delete_messages_by_ids,
    get_opt_out_flags,
)
from libs.text_processing import extract_tokens, normalize_text

logger = structlog.get_logger(__name__)

# 削除中のメッセージIDを追跡し、on_message の upsert による復活を防ぐ
_deleting_message_ids: set[str] = set()

# ギルド単位の保存無効化フラグ（脱退時などに設定）
_guild_save_disabled: set[str] = set()

# 共有 Tokenizer への呼び出しを直列化するロック
_tokenizer_lock = asyncio.Lock()


@bot.event
async def on_message(message: discord.Message):
    # Bot自身やDMは無視
    if message.author.bot or message.guild is None:
        return
    guild_id = str(message.guild.id)
    channel_id = str(message.channel.id)
    user_id = str(message.author.id)
    # スレッドの場合は親チャンネルIDを取得（Forum以外もカバー）
    parent_channel_id = None
    if isinstance(message.channel, discord.Thread):
        parent_channel_id = str(message.channel.parent_id)

    # 脱退済みギルドでは保存をスキップ
    if guild_id in _guild_save_disabled:
        logger.debug(
            "save_skipped_guild_disabled",
            message_id=str(message.id),
            guild_id=guild_id,
        )
        return

    # オプトアウト状況の確認
    # (内部で guild_settings.optout_channels を参照する前提)
    def collect_opt_out_flags() -> tuple[bool, bool]:
        return get_opt_out_flags(
            bot.db,
            guild_id,
            channel_id,
            user_id,
            parent_channel_id=parent_channel_id,
        )

    channel_opted_out, user_opted_out = await asyncio.to_thread(collect_opt_out_flags)
    # いずれかがオプトアウトなら処理終了
    if channel_opted_out or user_opted_out:
        return

    # プレミアム状況の確認 (同期 DB 呼び出しをスレッドで実行しイベントループをブロックしない)
    def _fetch_premium():
        return bot.db.guild_settings.find_one(
            {"guild_id": guild_id}, {"is_premium": True}
        )

    premium_data = await asyncio.to_thread(_fetch_premium)
    is_premium_status = bool(premium_data and premium_data.get("is_premium"))

    # メッセージデータの構築
    emoji_pattern = r"<a?:\w+:\d+>"
    emojis = re.findall(emoji_pattern, message.content)
    reply_to = str(message.reference.message_id) if message.reference else None

    # 有効期限を追加
    days = 365 if is_premium_status else 31
    expire_date = datetime.now(UTC) + timedelta(days=days)
    data = {
        "message_id": str(message.id),
        "guild_id": guild_id,
        "guild_name": message.guild.name,
        "user_id": user_id,
        "username": str(message.author),
        "channel_id": channel_id,
        "parent_channel_id": parent_channel_id,
        "channel_name": str(message.channel),
        "content": message.content,
        "timestamp": message.created_at,
        "role_ids": [str(role.id) for role in message.author.roles]
        if hasattr(message.author, "roles")
        else [],
        "reply_to": reply_to,
        "mentions": [str(user.id) for user in message.mentions],
        "attachments": [a.url for a in message.attachments],
        "length": len(message.content),
        "emoji_count": len(emojis),
        "url_count": len(re.findall(r"https?://\S+", message.content)),
        "is_premium": is_premium_status,
        "expires_at": expire_date,
    }

    # トークン化とDB保存
    async def _save_message(d: dict) -> None:
        message_id = d.get("message_id")
        # 削除中または削除済みのメッセージは upsert で復活させない
        if message_id in _deleting_message_ids or message_id in _deleted_message_ids:
            logger.debug(
                "save_skipped_deleting_message",
                message_id=message_id,
                guild_id=d.get("guild_id"),
            )
            _deleted_message_ids.discard(message_id)
            return

        try:
            content = d.get("content", "")
            if content:
                # 共有 Tokenizer への呼び出しを直列化し借用競合を防ぐ
                async with _tokenizer_lock:
                    d["tokens"] = await asyncio.to_thread(
                        lambda: list(extract_tokens(normalize_text(content)))
                    )

            # insert_one ではなく、念のため upsert (あれば更新、なければ挿入) にする
            # これにより DuplicateKeyError を回避できます
            await asyncio.to_thread(
                bot.db.messages.update_one,
                {"message_id": d["message_id"]},
                {"$set": d},
                upsert=True,
            )
        except Exception as e:  # noqa: BLE001
            logger.error(
                "db_save_error",
                error=str(e),
                message_id=d.get("message_id"),
                guild_id=d.get("guild_id"),
            )

    await _save_message(data)

    # コマンドの実行（プレフィックスコマンド用）
    await bot.process_commands(message)


@bot.event
async def on_guild_remove(guild):
    logger.info("guild_left", guild_name=guild.name, guild_id=guild.id)
    # ギルド単位の保存を無効化し、実行中の保存処理との順序を確定してから削除する
    _guild_save_disabled.add(str(guild.id))
    deleted = await asyncio.to_thread(delete_guild_data, bot.db, str(guild.id))
    # 削除完了後、保存無効化フラグを解除（先行する保存処理はすべてスキップ済み）
    _guild_save_disabled.discard(str(guild.id))
    logger.info(
        "guild_data_deleted",
        guild_name=guild.name,
        guild_id=guild.id,
        deleted_messages=deleted.get("messages", 0),
        deleted_guild_settings=deleted.get("guild_settings", 0),
        deleted_channel_settings=deleted.get("channel_settings", 0),
    )


@bot.event
async def on_raw_message_delete(payload):
    """
    メッセージが削除された際のイベントハンドラー
    """
    if payload.guild_id is None:
        return

    message_id = str(payload.message_id)
    _deleting_message_ids.add(message_id)
    _deleted_message_ids.add(message_id)
    try:
        deleted_count = await asyncio.to_thread(
            delete_messages_by_ids, bot.db, [message_id]
        )
    finally:
        _deleting_message_ids.discard(message_id)

    if deleted_count > 0:
        guild = bot.get_guild(payload.guild_id)
        channel = bot.get_channel(payload.channel_id)
        guild_name = guild.name if guild is not None else "Unknown Guild"
        channel_name = channel.name if channel is not None else "Unknown Channel"

        logger.info(
            "message_deleted",
            guild_id=payload.guild_id,
            channel_id=payload.channel_id,
            guild_name=guild_name,
            channel_name=channel_name,
            deleted_count=deleted_count,
        )


@bot.event
async def on_raw_bulk_message_delete(payload):
    """
    複数メッセージが一度に削除された際のイベントハンドラー
    """
    if payload.guild_id is None:
        return

    message_ids = [str(mid) for mid in payload.message_ids]
    _deleting_message_ids.update(message_ids)
    _deleted_message_ids.update(message_ids)
    try:
        deleted_count = await asyncio.to_thread(
            delete_messages_by_ids, bot.db, message_ids
        )
    finally:
        for mid in message_ids:
            _deleting_message_ids.discard(mid)

    if deleted_count > 0:
        guild = bot.get_guild(payload.guild_id)
        guild_name = guild.name if guild is not None else "Unknown Guild"

        logger.info(
            "bulk_messages_deleted",
            guild_id=payload.guild_id,
            guild_name=guild_name,
            deleted_count=deleted_count,
        )


@bot.event
async def on_guild_join(guild):
    logger.info("guild_joined", guild_name=guild.name, guild_id=guild.id)
    try:
        owner = guild.owner  # サーバーオーナー

        if owner is None:
            logger.warning(
                "owner_info_not_found", guild_name=guild.name, guild_id=guild.id
            )
            return

        message = """
# Analyze Botをご利用いただきありがとうございます :tada:
Analyze Botは、サーバー内のメッセージを分析して、様々な統計情報を提供するDiscord Botです。
以下のコマンドを使用して、サーバーの分析を開始できます。
- `/ping`: Botの応答速度を確認します。
- `/wordcloud`: サーバー内の頻出単語をワードクラウド形式で表示します。
- `/about`: Botのバージョンや開発者情報を表示します。
- `/optout`: 統計データからのオプトアウト設定を行います。
ご質問やフィードバックがある場合は、開発者までお気軽にお問い合わせください。

## :warning: 注意点とサーバーオーナーのみなさまへのお願い
Analyze Botは、Discordサーバー内のメッセージを分析するため、プライバシーに配慮した設計となっていますが、以下の点にご注意ください。
また、下記内容をDiscordサーバー内のメンバーに広く周知していただくことを推奨します。(@everyoneなどを利用して告知してください。)
1. **データ収集の範囲**: Analyze Botは、サーバー内のテキストチャンネルのメッセージを収集します。
2. **データの保存期間**: 収集されたメッセージデータは、31日間（プレミアムサーバーは365日間）保存され、その後自動的に削除されます。
3. **ユーザーのオプトアウト**: ユーザーは、`/optout` コマンドを使用して、統計データからオプトアウトすることができます。オプトアウトされたユーザーのメッセージは、分析の対象外となります。
4. **サーバーオーナーの責任**: サーバーオーナーは、Analyze Botの使用に関して、サーバー内のメンバーに適切な説明を行い、必要に応じて同意を得ることを推奨します。
Analyze Botは、ユーザーのプライバシーを尊重し、データの安全な取り扱いに努めていますが、サーバーオーナーの皆様には、Botの使用に関する透明性を保ち、メンバーの信頼を得るための適切な対応をお願い申し上げます。

### 周知用テンプレート
以下は、サーバー内での周知用テンプレートの例です。
メンバーの皆様にAnalyze Botの導入とプライバシーに関する注意点を周知する際にご活用ください。
```
## Analyze Bot導入のお知らせ :tada:
@everyone この度、当サーバーではAnalyze Botを導入しました！Analyze Botは、サーバー内のメッセージを分析して、様々な統計情報を提供するDiscord Botです。
### Analyze Botの主な機能
- サーバー内の頻出単語をワードクラウド形式で表示
- メッセージの送信頻度やアクティブな時間帯の分析
- ユーザーごとのメッセージ数やアクティブ度の分析
### プライバシーに関する注意点
Analyze Botは、サーバー内のテキストチャンネルのメッセージを収集しますが、収集されたデータは31日間（プレミアムサーバーは365日間）保存され、その後自動的に削除されます。
また、ユーザーは`/optout`コマンドを使用して、統計データからご自身のメッセージをオプトアウトすることができます。オプトアウトされたユーザーのメッセージは、分析の対象外となります。
詳しくは、[プライバシー・ポリシー](https://analyze-bot.uniproject.jp/privacy )および[利用規約](https://analyze-bot.uniproject.jp/legal/terms )をご覧ください。
```
"""
        await owner.send(message)
    except discord.Forbidden:
        logger.error(
            "welcome_message_forbidden",
            guild_name=guild.name,
            guild_id=guild.id,
            reason="Insufficient permissions",
        )
    except Exception as e:  # noqa: BLE001
        logger.error(
            "welcome_message_failed",
            guild_name=guild.name,
            guild_id=guild.id,
            error=str(e),
        )
