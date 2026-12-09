from __future__ import annotations

import asyncio
import logging
import os
from pathlib import Path
from urllib.parse import urlparse

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.types import BotCommand, Message

from bot.config import Settings, apply_private_config
from bot.pipeline import FetchPipeline
from bot.store import GitHubStore

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("fetchjav")


def is_allowed(message: Message, settings: Settings) -> bool:
    return not settings.allowed_users or (
        message.from_user is not None and message.from_user.id in settings.allowed_users
    )


def supported_video_url(raw: str) -> bool:
    parsed = urlparse(raw.strip())
    host = (parsed.hostname or "").lower()
    return (
        parsed.scheme in ("http", "https")
        and (host == "jable.tv" or host.endswith(".jable.tv") or host in {"missav.ws", "missav.ai"})
    )


async def main() -> None:
    store = GitHubStore()
    private_config = await store.load_config()
    apply_private_config(private_config)
    settings = Settings.from_env()
    worker_settings = await store.load_worker_settings()
    Path(settings.download_dir).mkdir(parents=True, exist_ok=True)
    bot = Bot(
        settings.bot_token,
        default=DefaultBotProperties(parse_mode=ParseMode.HTML),
    )
    dp = Dispatcher()
    pipeline = FetchPipeline(settings, worker_settings, bot, store)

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
            "Use /fetch URL to add a video to the download queue."
        )

    @dp.message(Command("fetch"))
    async def fetch_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer(
                "Usage: <code>/fetch https://jable.tv/…</code> or "
                "<code>/fetch https://missav.ws/…</code>"
            )
            return
        url = parts[1].strip()
        if not supported_video_url(url):
            await message.answer("Unsupported URL. Supported sources: JableTV and MissAV.")
            return
        status_message = await message.answer(
            "⏳ <b>FETCHJAV</b>\nAdding job to queue…"
        )

        async def run_job() -> None:
            try:
                await pipeline.fetch_and_deliver(
                    url=url,
                    chat_id=message.chat.id,
                    status_message=status_message,
                )
            except Exception:
                log.exception("Background fetch job failed: %s", url)

        asyncio.create_task(run_job())

    @dp.message(Command("help"))
    async def help_command(message: Message) -> None:
        if not is_allowed(message, settings):
            return
        await message.answer(
            "<b>FETCHJAV · PYTHON EDITION</b>\n"
            "/start — Open bot\n"
            "/fetch URL — Download and deliver a video\n"
            "/status — Runtime status\n"
            "/settings — Saved delivery settings"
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
            f"⬆️ Upload workers: <b>{worker_settings['upload_workers']}/3</b>\n"
            f"🧵 Segments/video: <b>{worker_settings['segment_workers']}/16</b>\n"
            f"🎞 Quality: <b>{worker_settings['default_quality']}</b>\n"
            f"⚙️ Active jobs: <b>{pipeline.active_count}</b>"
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

    await bot.set_my_commands([
        BotCommand(command="start", description="Open FetchJAV"),
        BotCommand(command="fetch", description="Fetch a video from a supported URL"),
        BotCommand(command="help", description="Show help"),
        BotCommand(command="status", description="Show runtime status"),
        BotCommand(command="settings", description="Show saved settings"),
    ])
    me = await bot.get_me()
    log.info("Authenticated as @%s", me.username)
    log.info("Python runtime ready; storage=%s; FileNext=%s", settings.download_dir, "configured" if pipeline.file_next.configured else "not configured")
    try:
        await dp.start_polling(bot, allowed_updates=dp.resolve_used_update_types())
    finally:
        await pipeline.close()
        await bot.session.close()


if __name__ == "__main__":
    asyncio.run(main())
