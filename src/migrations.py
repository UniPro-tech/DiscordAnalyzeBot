import discord
import structlog
from pymongo import MongoClient

from bot import bot

logger = structlog.get_logger(__name__)


def _require_dsn(migration: str):
    from db import DB_DSN

    if not DB_DSN:
        logger.error("migration_missing_dsn", migration=migration)
        return None
    return DB_DSN


def migrate_timestamps_to_date():
    """timestamp フィールドを文字列から Date 型に移行するマイグレーション。"""
    dsn = _require_dsn("timestamps_to_date")
    if dsn is None:
        return

    client_db = MongoClient(dsn)
    db = client_db["discord_analyzer"]

    logger.info("migration_started", migration="timestamps_to_date")

    # 対象: timestampフィールドが文字列(string)であるドキュメント
    filter_query = {"timestamp": {"$type": "string"}}

    # 更新内容: 文字列をDate型に変換する($toDate)
    update_pipeline = [{"$set": {"timestamp": {"$toDate": "$timestamp"}}}]

    try:
        # update_manyにパイプライン（リスト形式）を渡すことでサーバー側で一括変換
        result = db.messages.update_many(filter_query, update_pipeline)

        logger.info(
            "migration_completed",
            migration="timestamps_to_date",
            matched_count=result.matched_count,
            modified_count=result.modified_count,
        )

    except Exception as e:
        logger.error("migration_failed", migration="timestamps_to_date", error=str(e))
        raise
    finally:
        client_db.close()


def delete_all_index():
    """全コレクションのインデックスを削除するマイグレーション。"""
    dsn = _require_dsn("delete_all_index")
    if dsn is None:
        return

    client_db = MongoClient(dsn)
    db = client_db["discord_analyzer"]

    logger.info("migration_started", migration="delete_all_index")

    try:
        for collection_name in bot.db.list_collection_names():
            db[collection_name].drop_indexes()
        logger.info("migration_completed", migration="delete_all_index")

    except Exception as e:
        logger.error("migration_failed", migration="delete_all_index", error=str(e))
        raise
    finally:
        client_db.close()


def migrate_to_new_settings_structure():
    """channel_settings のオプトアウト情報を guild_settings に統合するマイグレーション。"""
    dsn = _require_dsn("new_settings_structure")
    if dsn is None:
        return

    client = MongoClient(dsn)
    db = client["discord_analyzer"]
    logger.info("migration_started", migration="new_settings_structure")

    # 1. channel_settings からオプトアウト済みのチャンネルを取得し、guild_settingsへ統合
    channels = db.channel_settings.find({"opt_out": True})
    for ch in channels:
        db.guild_settings.update_one(
            {"guild_id": ch["guild_id"], "frequency": {"$exists": False}},
            {"$addToSet": {"optout_channels": ch["channel_id"]}},
            upsert=True,
        )
    logger.info("migration_step_completed", step="migrated_channel_opt_outs")

    # 2. 既存の古い guild_settings レコードを 1 つの guild_id ドキュメントに集約
    # frequency フィールドを持つ古い形式のドキュメントを抽出
    cursor = db.guild_settings.find({"frequency": {"$exists": True}})

    # 処理済みの _id を追跡（削除用）
    processed_ids = []

    for doc in cursor:
        guild_id = doc.get("guild_id")
        if not guild_id:
            continue

        schedule_item = {
            "channel_id": doc.get("channel_id"),
            "frequency": doc.get("frequency"),
            "enabled": doc.get("enabled", True),
            "type": "wordcloud",
        }

        # 移行先: frequency を持たない正規レコードを優先する。
        # ステップ1で作成済みの optout_channels 付きレコードがある場合はそれを使い、
        # なければ新規作成する。移行元自身（frequency あり）を移行先にしないため、
        # _id で指定して更新する。
        target = db.guild_settings.find_one(
            {"guild_id": guild_id, "frequency": {"$exists": False}}
        )
        if target is None:
            db.guild_settings.update_one(
                {"guild_id": guild_id, "frequency": {"$exists": False}},
                {
                    "$setOnInsert": {
                        "optout_channels": [],
                        "updated_at": discord.utils.utcnow(),
                    }
                },
                upsert=True,
            )
            target = db.guild_settings.find_one(
                {"guild_id": guild_id, "frequency": {"$exists": False}}
            )

        db.guild_settings.update_one(
            {"_id": target["_id"]},
            {
                "$addToSet": {"schedules": schedule_item},
                "$set": {"updated_at": doc.get("timestamp") or discord.utils.utcnow()},
            },
        )
        processed_ids.append(doc["_id"])

    # 全てのデータを統合した後、古い「個別のレコード」だけを削除
    if processed_ids:
        db.guild_settings.delete_many(
            {"_id": {"$in": processed_ids}, "frequency": {"$exists": True}}
        )

    logger.info("migration_step_completed", step="migrated_guild_settings")

    # 3. インデックスの再設定
    db.guild_settings.drop_indexes()
    db.guild_settings.create_index("guild_id", unique=True, name="guild_id_unique")

    logger.info("migration_step_completed", step="recreated_indexes")
    logger.info("migration_completed", migration="new_settings_structure")
    client.close()


def migrate_add_expires_at():
    """
    expires_at フィールドがないドキュメントに対し、
    timestamp + 31日 を計算してセットするマイグレーション
    """
    dsn = _require_dsn("add_expires_at")
    if dsn is None:
        return

    client_db = MongoClient(dsn)
    db = client_db["discord_analyzer"]

    logger.info("migration_started", migration="add_expires_at")

    # 1. expires_at が存在しないドキュメントを対象にする
    try:
        # 集計パイプラインを使用して一括更新
        # 注意: MongoDB 4.2+ が必要です
        result = db.messages.update_many(
            {"expires_at": {"$exists": False}, "timestamp": {"$type": "date"}},
            [
                {
                    "$set": {
                        "expires_at": {"$add": ["$timestamp", 31 * 24 * 60 * 60 * 1000]}
                    }
                }
            ],
        )

        logger.info(
            "migration_completed",
            migration="add_expires_at",
            matched_count=result.matched_count,
            modified_count=result.modified_count,
        )

    except Exception as e:
        logger.error("migration_failed", migration="add_expires_at", error=str(e))
        raise
    finally:
        client_db.close()
