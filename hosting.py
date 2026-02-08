import asyncio
import base64
import binascii
import logging
import os
import secrets
import string
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, AsyncGenerator, Dict, Iterable, List, Optional, Tuple

from motor.motor_asyncio import AsyncIOMotorClient, AsyncIOMotorDatabase
from pyrogram import Client, enums, filters, idle, types
from pyrogram.errors import FloodWait, RPCError
from pyrogram.handlers import CallbackQueryHandler, MessageHandler
from pyrogram.types import (
    CallbackQuery,
    ChatJoinRequest,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    Message,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
LOGGER = logging.getLogger("hosting.bot")


def getenv(key: str, default: Optional[str] = None) -> str:
    value = os.getenv(key, default)
    if value is None:
        raise RuntimeError(f"Missing environment variable: {key}")
    return value


@dataclass(frozen=True)
class FeatureToggle:
    broadcast: bool = True
    force_subscribe: bool = True
    batch_mode: bool = True
    link_editor: bool = True
    statistics: bool = True
    backups: bool = True
    rate_limit: bool = True


@dataclass
class BotConfig:
    api_id: int = int(getenv("PYROGRAM_API_ID"))
    api_hash: str = getenv("PYROGRAM_API_HASH")
    bot_token: str = getenv("PYROGRAM_BOT_TOKEN")
    mongo_url: str = getenv("MONGODB_URL")
    mongo_db_name: str = getenv("MONGODB_DB", "file_store_bot")
    owner_ids: Tuple[int, ...] = field(
        default_factory=lambda: tuple(
            int(x) for x in getenv("BOT_OWNER_IDS", "").split() if x.strip()
        )
    )
    sudo_ids: Tuple[int, ...] = field(
        default_factory=lambda: tuple(
            int(x) for x in getenv("BOT_SUDO_IDS", "").split() if x.strip()
        )
    )
    force_channel_id: Optional[int] = (
        int(force_id) if (force_id := getenv("FORCE_CHANNEL_ID", None)) else None
    )
    cdn_channel_id: Optional[int] = (
        int(cdn_id) if (cdn_id := getenv("CDN_CHANNEL_ID", None)) else None
    )
    session_string: Optional[str] = getenv("PYROGRAM_SESSION", None)
    toggles: FeatureToggle = FeatureToggle()
    max_batch_files: int = int(getenv("MAX_BATCH_FILES", "25"))
    batch_expiry_hours: int = int(getenv("BATCH_EXPIRY_HOURS", "168"))
    link_secret: str = getenv("LINK_SECRET", secrets.token_urlsafe(32))
    rate_limit_per_minute: int = int(getenv("RATE_LIMIT_PER_MINUTE", "30"))
    broadcast_chunk: int = int(getenv("BROADCAST_CHUNK", "200"))
    admin_ui_font: str = getenv("ADMIN_UI_FONT", "Space Grotesk")
    user_ui_font: str = getenv("USER_UI_FONT", "Poppins")

    def is_admin(self, user_id: int) -> bool:
        return user_id in self.owner_ids or user_id in self.sudo_ids


CONFIG = BotConfig()


class MongoCollections:
    def __init__(self, database: AsyncIOMotorDatabase) -> None:
        self.database = database
        self.users = database.get_collection("users")
        self.files = database.get_collection("files")
        self.batches = database.get_collection("batches")
        self.links = database.get_collection("links")
        self.bans = database.get_collection("bans")
        self.broadcast_log = database.get_collection("broadcast_log")
        self.jobs = database.get_collection("jobs")
        self.stats = database.get_collection("stats")
        self.audit = database.get_collection("audit")
        self.cache = database.get_collection("cache")
        self.meta = database.get_collection("meta")


class Database:
    def __init__(self, config: BotConfig) -> None:
        self.config = config
        self.client: Optional[AsyncIOMotorClient] = None
        self.db: Optional[AsyncIOMotorDatabase] = None
        self.collections: Optional[MongoCollections] = None

    async def connect(self) -> None:
        LOGGER.info("Connecting to MongoDB cluster")
        self.client = AsyncIOMotorClient(self.config.mongo_url, tz_aware=True)
        self.db = self.client[self.config.mongo_db_name]
        self.collections = MongoCollections(self.db)
        await self._ensure_indexes()
        LOGGER.info("MongoDB connection established")

    async def _ensure_indexes(self) -> None:
        assert self.collections is not None
        await self.collections.users.create_index("user_id", unique=True)
        await self.collections.files.create_index("file_id", unique=True)
        await self.collections.files.create_index("link_id", sparse=True)
        await self.collections.links.create_index("link_id", unique=True)
        await self.collections.links.create_index("short_code", unique=True)
        await self.collections.batches.create_index("batch_id", unique=True)
        await self.collections.bans.create_index("user_id", unique=True)
        await self.collections.cache.create_index(
            [("key", 1), ("expires_at", 1)], expireAfterSeconds=0
        )
        await self.collections.meta.create_index("key", unique=True)
        await self.collections.stats.create_index(
            [("metric", 1), ("period", 1), ("timestamp", 1)], unique=True
        )
        await self.collections.broadcast_log.create_index(
            [("broadcast_id", 1), ("user_id", 1)], unique=True
        )

    async def disconnect(self) -> None:
        if self.client:
            LOGGER.info("Closing MongoDB connection")
            self.client.close()
            self.client = None
            self.db = None
            self.collections = None


DATABASE = Database(CONFIG)

