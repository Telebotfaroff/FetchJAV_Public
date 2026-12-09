from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path

from aiogram import Bot, Dispatcher
from aiogram.enums import ParseMode
from aiogram.client.default import DefaultBotProperties
from aiogram.filters import Command
from aiogram.types import BotCommand, Message

from bot.config import Settings, apply_private_config
from bot.store import GitHubStore
from bot.pipeline import FetchPipeline

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("fetchjav")


def is_allowed(message: Message, settings: Settings) -> bool:
    return not settings.allowed_users or (
        message.from_user is not None and message.from_user.id in settings.allowed_users
    )


async def main() -> None:
    store = GitHubStore()
    private_config = await store.load_config()
    apply_private_config(private_config)
    settings = Settings.from_env()
    worker_settings = await store.load_worker_settings()
    Path(settings.download_dir).mkdir(parents=True, exist_ok=True)
    pipeline = FetchPipeline(settings, worker_settings)

    bot = Bot(
        settings.bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher()

    @dp.message(Command("start"))
    async def start(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        await message.answer(
            "🎬 <b>FETCHJAV · PYTHON EDITION</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "🟢 Bot is online.\n"
            "Sources: JableTV / MissAV\n"
            "Delivery: " + str(worker_settings.get("upload_destination", "telegram")) + "\n\n"
            "The Python runtime foundation is active. Migration of the download and delivery "
            "handlers is being completed before this edition is used for production jobs."
        )

    @dp.message(Command("fetch"))
    async def fetch_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer("Usage: <code>/fetch https://jable.tv/…</code> or <code>/fetch https://missav.ws/…</code>")
            return
        url = parts[1].strip()
        from urllib.parse import urlparse
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if parsed.scheme not in ("http", "https") or not (host == "jable.tv" or host.endswith(".jable.tv") or host == "missav.ws"):
            await message.answer("Unsupported URL. Supported sources: JableTV and MissAV.")
            return
        status_message = await message.answer("⏳ <b>FETCHJAV</b>\\nAdding job to queue…")
        async def run_job() -> None:\n            try:\n                await pipeline.fetch_and_deliver(url=url, chat_id=message.chat.id, status_message=status_message)\n            except Exception:\n                log.exception("Background fetch job failed: %s", url)\n\n        asyncio.create_task(run_job())

    @dp.message(Command("help"))
    async def help_command(message: Message) -> None:
        if not is_allowed(message, settings):
            return
        await message.answer(
            "<b>FETCHJAV · PYTHON EDITION</b>\n"
            "/start — Open bot\n/help — Help\n/status — Runtime status\n"
            "/settings — Current saved settings"
        )

    @dp.message(Command("status"))
    async def status(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        await message.answer(
            "📊 <b>FETCHJAV · PYTHON RUNTIME</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"⬇️ Download workers: <b>{worker_settings['download_workers']}/3</b>\n"
            f"🧩 Assembly workers: <b>{worker_settings['assembly_workers']}/3</b>\n"
            f"⬆️ Upload workers: <b>{worker_settings['upload_workers']}/3</b>\n"
            f"🧵 Segments/video: <b>{worker_settings['segment_workers']}/16</b>\n"
            f"🎞 Quality: <b>{worker_settings['default_quality']}</b>\n"
            "Queue handlers will be enabled as the migration proceeds."
        )

    @dp.message(Command("settings"))
    async def settings_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        await message.answer(
            "⚙️ <b>FETCHJAV · SAVED SETTINGS</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            f"Delivery: <b>{worker_settings['upload_destination']}</b>\n"
            f"Dump channel: <code>{worker_settings['dump_channel'] or 'Not configured'}</code>\n"
            f"FileNext chat: <code>{worker_settings['filenext_chat'] or 'off'}</code>\n"
            f"Download / upload: <b>{worker_settings['download_workers']} / "
            f"{worker_settings['upload_workers']}</b>"
        )

    me = await bot.get_me()
    await bot.set_my_commands([
        BotCommand(command="start", description="Open FetchJAV"),
        BotCommand(command="fetch", description="Fetch a video from a supported URL"),
        BotCommand(command="help", description="Show help"),
        BotCommand(command="status", description="Show runtime status"),
        BotCommand(command="settings", description="Show saved settings"),
    ])
    log.info("Authenticated as @%s", me.username)
    log.info("Python runtime ready; storage=%s", settings.download_dir)
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        await pipeline.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
