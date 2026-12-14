import asyncio
import logging
import os
import sys

import discord
import structlog
from discord.ext import commands, tasks

from db import client_db

# Add src directory to sys.path for imports (cogs/libs use flat imports)
sys.path.insert(0, os.path.dirname(__file__))

# --- structlog Configuration ---
logging.basicConfig(
    format="%(message)s",
    stream=sys.stdout,
    level=logging.INFO,
)

if os.getenv("DEVELOP") == "TRUE":
    structlog.configure(
        processors=[
            structlog.stdlib.add_log_level,
            structlog.stdlib.add_logger_name,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )
else:
    structlog.configure(
        processors=[
            structlog.stdlib.add_log_level,
            structlog.stdlib.add_logger_name,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.dev.ConsoleRenderer(),
        ],
        context_class=dict,
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

logger = structlog.get_logger()
# -------------------------------

TOKEN = os.getenv("DISCORD_TOKEN")

intents = discord.Intents.default()
intents.message_content = True
intents.guilds = True
intents.members = True


class AnalyzerBot(commands.Bot):
    def __init__(self):
        super().__init__(command_prefix="!", intents=intents)


bot = AnalyzerBot()

# イベントモジュールをロードし @bot.event デコレータを実行する
import events  # noqa: F401 -- モジュールレベルの @bot.event デコレータ実行のために必要

# MongoDB
bot.db = client_db["discord_analyzer"]

STATUS_ROTATION_SECONDS = 30
status_index = 0


def setup_db():
    # メッセージコレクションのインデックス設定
    bot.db.messages.create_index("user_id", name="user_id_idx")
    bot.db.messages.create_index("channel_id", name="channel_id_idx")
    bot.db.messages.create_index("parent_channel_id", name="parent_channel_id_idx")
    bot.db.messages.create_index("guild_id", name="guild_id_idx")
    bot.db.messages.create_index(
        "message_id",
        unique=True,
        partialFilterExpression={"message_id": {"$exists": True}},
        name="message_id_unique",
    )
    bot.db.messages.create_index("reply_to", name="reply_to_idx")

    # expires_atで消す
    bot.db.messages.create_index(
        "expires_at",
        expireAfterSeconds=0,
        name="expires_at_ttl",
    )

    # Guild設定: guild_idごとに1ドキュメント
    bot.db.guild_settings.create_index("guild_id", unique=True, name="guild_id_unique")
    bot.db.guild_settings.create_index("is_premium", name="is_premium_idk")

    # ユーザー設定
    bot.db.user_settings.create_index("user_id", unique=True, name="user_id_unique")

    # チャンネル設定コレクションのインデックス設定
    bot.db.channel_settings.create_index(
        [("guild_id", 1), ("channel_id", 1)],
        unique=True,
        name="channel_settings_unique",
    )
    bot.db.channel_settings.create_index("opt_out", name="opt_out_idx")


@bot.event
async def on_ready():
    if not rotate_status.is_running():
        rotate_status.start()
    await bot.tree.sync()
    logger.info("bot_logged_in", user=str(bot.user))


async def _get_status_messages():
    def collect_counts():
        messages_count = bot.db.messages.estimated_document_count()
        collected_user_count = len(bot.db.messages.distinct("user_id"))
        return messages_count, collected_user_count

    messages_count, collected_user_count = await asyncio.to_thread(collect_counts)
    guild_count = len(bot.guilds)

    return [
        f"{messages_count:,} 件のメッセージを分析中",
        f"{guild_count:,} サーバーに参加中",
        f"{collected_user_count:,} ユーザー分を分析中",
    ]


@tasks.loop(seconds=STATUS_ROTATION_SECONDS)
async def rotate_status():
    global status_index
    try:
        statuses = await _get_status_messages()
    except Exception as e:  # noqa: BLE001 -- 一時的な DB 障害でステータス更新ループを終了させない
        logger.error("rotate_status_failed", error=str(e))
        return
    if not statuses:
        return

    current_status = statuses[status_index % len(statuses)]
    status_index += 1
    await bot.change_presence(activity=discord.Game(name=current_status))


@rotate_status.before_loop
async def before_rotate_status():
    await bot.wait_until_ready()


async def main():
    logger.info("bot_starting")
    setup_db()

    await bot.load_extension("cogs.ping")
    await bot.load_extension("cogs.wordcloud")
    await bot.load_extension("cogs.about")
    await bot.load_extension("cogs.optout")
    await bot.load_extension("cogs.network")
    await bot.load_extension("cogs.admin")
    await bot.load_extension("cogs.utils")
    await bot.load_extension("cogs.statistics")

    async with bot:
        await bot.start(TOKEN)
