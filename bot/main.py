from __future__ import annotations

import asyncio
import logging
import os
import random
import html
import uuid
import aiohttp
from pathlib import Path
from urllib.parse import urlparse, quote

from aiogram import Bot, Dispatcher
from aiogram.exceptions import TelegramBadRequest
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram import F
from aiogram.types import BotCommand, Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton, FSInputFile

from bot.config import Settings, apply_private_config
from bot.pipeline import FetchPipeline
from bot.store import GitHubStore

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
log = logging.getLogger("fetchjav")


def is_allowed_user(user_id: int | None, settings: Settings) -> bool:
    if user_id is None:
        return False
    if settings.allowed_users:
        return user_id in settings.allowed_users
    return os.getenv("ALLOW_PUBLIC_ACCESS", "").lower() == "true"


def is_allowed(message: Message, settings: Settings) -> bool:
    return is_allowed_user(message.from_user.id if message.from_user else None, settings)


async def safe_edit_text(message: Message, text: str, **kwargs) -> None:
    """Edit a status message without letting Telegram's no-op response mask the real error."""
    try:
        await message.edit_text(text, **kwargs)
    except TelegramBadRequest as exc:
        if "message is not modified" in str(exc).lower():
            log.debug("Skipped unchanged Telegram status edit (message_id=%s)", message.message_id)
            return
        raise


def supported_video_url(raw: str) -> bool:
    parsed = urlparse(raw.strip())
    host = (parsed.hostname or "").lower()
    return (
        parsed.scheme in ("http", "https")
        and (host == "jable.tv" or host.endswith(".jable.tv") or host in {"missav.ws", "missav.ai"})
    )


_translation_cache: dict[str, str] = {}


async def translate_listing_titles(entries: list[dict]) -> None:
    """Translate CJK search titles to English without changing scraper metadata."""
    pending = []
    for item in entries:
        original = str(item.get("title") or "")
        if not original or not any("\u3040" <= ch <= "\u30ff" or "\u3400" <= ch <= "\u9fff" for ch in original):
            continue
        item.setdefault("original_title", original)
        cached = _translation_cache.get(original)
        if cached:
            item["title"] = cached
        else:
            pending.append((item, original))

    if not pending:
        return

    timeout = aiohttp.ClientTimeout(total=8, connect=4)
    connector = aiohttp.TCPConnector(limit=4)
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        semaphore = asyncio.Semaphore(4)

        async def translate_one(item: dict, original: str) -> None:
            async with semaphore:
                try:
                    async with session.get(
                        "https://translate.googleapis.com/translate_a/single",
                        params={"client": "gtx", "sl": "auto", "tl": "en", "dt": "t", "q": original[:500]},
                    ) as response:
                        response.raise_for_status()
                        payload = await response.json(content_type=None)
                    translated = "".join(
                        str(segment[0]) for segment in (payload[0] or [])
                        if isinstance(segment, list) and segment and segment[0]
                    ).strip()
                    if translated:
                        item["title"] = translated
                        _translation_cache[original] = translated
                except Exception as exc:
                    log.warning("Could not translate search title: %s", exc)

        await asyncio.gather(*(translate_one(item, original) for item, original in pending))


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
    preview_sessions: dict[str, dict] = {}
    pending_file_next_keys: set[int] = set()
    menu_inputs: dict[int, str] = {}

    def main_menu_markup() -> InlineKeyboardMarkup:
        return InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="⬇️ Download", callback_data="menu:download"),
             InlineKeyboardButton(text="🔎 Search", callback_data="menu:search")],
            [InlineKeyboardButton(text="📄 Browse listings", callback_data="menu:browse"),
             InlineKeyboardButton(text="🤖 Autopilot", callback_data="menu:auto")],
            [InlineKeyboardButton(text="📊 Runtime status", callback_data="menu:status"),
             InlineKeyboardButton(text="⚙️ Settings", callback_data="menu:settings")],
            [InlineKeyboardButton(text="📡 Channels", callback_data="menu:channels"),
             InlineKeyboardButton(text="🛠 Jobs & controls", callback_data="menu:jobs")],
            [InlineKeyboardButton(text="ℹ️ Help", callback_data="menu:help")],
        ])

    def category_markup(category: str) -> InlineKeyboardMarkup:
        rows = []
        if category == "auto":
            rows = [
                [InlineKeyboardButton(text="▶️ Sequential · one at a time", callback_data="menu:auto_serial")],
                [InlineKeyboardButton(text="⚡ Parallel · concurrent", callback_data="menu:auto_parallel")],
                [InlineKeyboardButton(text="📊 Auto status", callback_data="menu:auto_status"),
                 InlineKeyboardButton(text="⏹ Stop Auto", callback_data="menu:auto_stop")],
            ]
        elif category == "channels":
            rows = [
                [InlineKeyboardButton(text="📨 Set Telegram dump channel", callback_data="menu:dumpchannel")],
                [InlineKeyboardButton(text="☁️ Set FileNext card channel", callback_data="menu:filenextchat")],
            ]
        elif category == "jobs":
            rows = [
                [InlineKeyboardButton(text="📊 Runtime status", callback_data="menu:status")],
                [InlineKeyboardButton(text="🛑 Cancel active jobs", callback_data="menu:cancel")],
                [InlineKeyboardButton(text="⏹ Stop Autopilot", callback_data="menu:auto_stop")],
            ]
        rows.append([InlineKeyboardButton(text="‹ Main menu", callback_data="menu:home")])
        return InlineKeyboardMarkup(inline_keyboard=rows)


    async def inspect_video(message: Message, url: str) -> None:
        status = await message.answer("🔎 <b>FETCHJAV</b>\nInspecting video page and available qualities…")
        try:
            info = await pipeline._worker("inspect", url, Path(settings.download_dir))
            code, source = pipeline._identity(url)
            previous = await store.find_existing(code, url)
            if previous:
                await safe_edit_text(
                    status,
                    "♻️ <b>Already in upload history</b>\n"
                    + html.escape(str(previous.get("title") or info.get("title") or code))
                    + "\n🆔 <code>" + html.escape(code) + "</code>"
                    + "\n📅 " + html.escape(str(previous.get("uploaded_at") or "Previously uploaded"))
                )
                return
            session_id = uuid.uuid4().hex[:10]
            options = info.get("quality_options") or [{"value": "highest", "label": "Best available"}]
            normalized = []
            for option in options:
                if isinstance(option, dict):
                    value = str(option.get("value") or "highest")
                    label = str(option.get("label") or value)
                    if value in {"highest", "1080", "720", "480", "360"}:
                        normalized.append((value, label))
            if not normalized:
                normalized = [("highest", "Best available")]
            default_quality = str(worker_settings.get("default_quality", "highest"))
            if default_quality not in {value for value, _ in normalized}:
                default_quality = "highest"
            preview_sessions[session_id] = {
                "user_id": message.from_user.id if message.from_user else 0,
                "chat_id": message.chat.id, "url": url, "info": info,
                "quality": default_quality, "options": normalized,
            }
            while len(preview_sessions) > 40:
                preview_sessions.pop(next(iter(preview_sessions)))
            title = html.escape(str(info.get("title") or "FetchJAV video")[:180])
            duration = int(info.get("duration") or 0)
            size = int(info.get("estimated_size") or 0)
            selected_label = next((label for value, label in normalized if value == default_quality), "Best available")
            caption = (
                "🎬 <b>" + title + "</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                "🆔 <code>" + html.escape(code or "Video") + "</code>\n"
                "🌐 " + html.escape(str(info.get("site") or source)) + "\n"
                "🎞 Quality: <b>" + html.escape(selected_label) + "</b>\n"
                + (f"⏱ Duration: <b>{duration // 60:02d}:{duration % 60:02d}</b>\n" if duration else "")
                + (f"📦 Estimated size: <b>{size / (1024 * 1024):.1f} MB</b>\n" if size else "")
                + "\n<i>Choose quality, then tap Download.</i>"
            )
            rows = []
            quality_row = []
            for value, label in normalized[:5]:
                prefix = "✓ " if value == default_quality else ""
                quality_row.append(InlineKeyboardButton(
                    text=prefix + label[:18], callback_data=f"pvq:{session_id}:{value}"
                ))
                if len(quality_row) == 3:
                    rows.append(quality_row)
                    quality_row = []
            if quality_row:
                rows.append(quality_row)
            rows.append([
                InlineKeyboardButton(text="⬇️ Download", callback_data=f"pvd:{session_id}"),
                InlineKeyboardButton(text="🌐 Open source", url=url),
            ])
            markup = InlineKeyboardMarkup(inline_keyboard=rows)
            thumb = str(info.get("thumbnail") or "")
            await status.delete()
            if thumb and Path(thumb).is_file():
                await message.answer_photo(FSInputFile(thumb), caption=caption,
                                           parse_mode="HTML", reply_markup=markup)
            else:
                await message.answer(caption, parse_mode="HTML", reply_markup=markup)
        except Exception as exc:
            log.exception("Video inspection failed: %s", url)
            await safe_edit_text(status, "❌ <b>Link inspection failed</b>\n<code>" + html.escape(str(exc)[:600]) + "</code>")

    @dp.message(F.text & ~F.text.startswith("/"))
    async def text_router(message: Message) -> None:
        if not is_allowed(message, settings):
            return
        raw = (message.text or "").strip()
        user_id = message.from_user.id if message.from_user else 0
        menu_action = menu_inputs.pop(user_id, None)
        if menu_action:
            if menu_action == "fetch":
                if supported_video_url(raw):
                    await inspect_video(message, raw)
                else:
                    await message.answer("Send a valid JableTV or MissAV video URL.")
                return
            if menu_action == "search":
                if not raw:
                    await message.answer("Send a video code or prefix.")
                    return
                status = await message.answer("🔎 Searching MissAV…")
                try:
                    from M3U8Sites.SiteMissAV import MissAVBrowser
                    result = await asyncio.to_thread(
                        MissAVBrowser.fetch_all_pages,
                        f"https://missav.ai/search/{quote(raw, safe='')}",
                        max_pages=30, delay=0.2, request_timeout=12,
                    )
                    await status.delete()
                    await open_listing(message, raw, result.get("videos", []))
                except Exception as exc:
                    await safe_edit_text(status, "❌ Search failed: " + html.escape(str(exc)[:400]))
                return
            if menu_action == "browse":
                parsed = urlparse(raw)
                if parsed.scheme not in ("http", "https") or (parsed.hostname or "").lower() not in {"missav.ai", "missav.ws"}:
                    await message.answer("Send a valid MissAV listing URL.")
                    return
                status = await message.answer("📄 Scanning MissAV listing…")
                try:
                    from M3U8Sites.SiteMissAV import MissAVBrowser
                    result = await asyncio.to_thread(
                        MissAVBrowser.fetch_all_pages, raw,
                        max_pages=50, delay=0.2, request_timeout=12,
                    )
                    await status.delete()
                    await open_listing(message, raw, result.get("videos", []))
                except Exception as exc:
                    await safe_edit_text(status, "❌ Listing scan failed: " + html.escape(str(exc)[:400]))
                return
            if menu_action in {"dumpchannel", "filenextchat"}:
                command = "setdumpchannel" if menu_action == "dumpchannel" else "setfilenextchat"
                if raw.lower() != "off" and not raw.lstrip("-").isdigit():
                    await message.answer("Send a numeric Telegram channel ID or <code>off</code>.", parse_mode="HTML")
                    return
                value = raw.lower() if raw.lower() == "off" else raw
                setting_key = "dump_channel" if menu_action == "dumpchannel" else "filenext_chat"
                try:
                    if value != "off":
                        target = await bot.get_chat(value)
                        member = await bot.get_chat_member(target.id, (await bot.get_me()).id)
                        if getattr(member.status, "value", str(member.status)) not in {"administrator", "creator"}:
                            await message.answer("❌ The bot must be an administrator in that channel.")
                            return
                        value = str(target.id)
                    await store.save_worker_settings({
                        setting_key: value,
                        "updated_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
                    })
                    worker_settings[setting_key] = value
                    await pipeline.update_worker_settings({setting_key: value})
                    await message.answer("✅ Channel setting saved: <code>" + html.escape(value) + "</code>", parse_mode="HTML")
                except Exception:
                    log.exception("Menu channel setting failed")
                    await message.answer("❌ Could not save channel setting.")
                return
        if message.from_user and message.from_user.id in pending_file_next_keys:
            pending_file_next_keys.discard(message.from_user.id)
            keys = [value.strip() for value in raw.replace(";", ",").replace("\n", ",").split(",") if value.strip()]
            if not keys or any(len(key) > 512 or any(ch.isspace() for ch in key) for key in keys):
                await message.answer("❌ Invalid API key format. Open /settings → FileNext and try again.")
                return
            try:
                count = await store.save_file_next_keys("\n".join(keys))
                pipeline.file_next.set_keys("\n".join(keys))
                os.environ["FILENEXT_API_KEYS"] = ",".join(keys)
                os.environ.pop("FILENEXT_API_KEY", None)
                try:
                    await message.delete()
                except Exception:
                    pass
                await message.answer(
                    f"✅ <b>FileNext API keys saved securely.</b>\n\n🔑 Active keys: <b>{count}</b>",
                    parse_mode="HTML"
                )
            except Exception:
                log.exception("Could not save FileNext API keys")
                await message.answer("❌ Could not save FileNext API keys. Check private database write permission.")
            return
        if supported_video_url(raw):
            await inspect_video(message, raw)

    @dp.message(Command("start"))
    async def start(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        await message.answer(
            "🎬 <b>FETCHJAV CONTROL CENTER</b>\n"
            "━━━━━━━━━━━━━━━━━━━━\n"
            "🟢 Bot is online · Sources: JableTV / MissAV\n\n"
            "Choose a category below to access bot features.",
            parse_mode="HTML",
            reply_markup=main_menu_markup(),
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
        await inspect_video(message, url)



    @dp.message(F.text & ~F.text.startswith("/"))
    async def direct_video_url(message: Message) -> None:
        if not is_allowed(message, settings):
            return
        url = (message.text or "").strip()
        if not supported_video_url(url):
            return
        await inspect_video(message, url)

    auto_runs: dict[int, dict] = {}
    auto_listings = [
        "https://missav.ws/dm265/en",
        "https://missav.ws/dm289/en/actresses/%E6%B3%A2%E5%A4%9A%E9%87%8E%E7%B5%90%E8%A1%A3",
        "https://missav.ws/dm96/en/genres/Hd",
        "https://missav.ws/dm825/en/makers/Moody%27s",
    ]

    class QuietAutoStatus:
        """Suppress per-job edits; Autopilot owns one shared dashboard message."""
        async def edit_text(self, *args, **kwargs):
            return None

    quiet_auto_status = QuietAutoStatus()

    def render_auto_status(chat_id: int, state: dict) -> str:
        active = [
            item for item in pipeline._active.values()
            if int(item.get("chat_id", 0)) == int(chat_id)
        ]
        downloading = [item for item in active if item.get("stage") == "downloading"]
        uploading = [
            item for item in active
            if str(item.get("stage", "")).startswith(("telegram_upload", "filenext_upload"))
        ]
        other = [item for item in active if item not in downloading and item not in uploading]

        def job_line(item: dict, fallback: str) -> str:
            title = html.escape(str(item.get("title") or fallback)[:48])
            detail = html.escape(str(item.get("progress_text") or item.get("stage") or "Working")[:90])
            return f"• <b>{title}</b> — {detail}"

        lines = [
            "🤖 <b>FETCHJAV AUTOPILOT</b>",
            "━━━━━━━━━━━━━━━━━━━━",
            f"{'🟢 Running' if state['running'] else '🛑 Stopping'} · Cycle <b>{state['cycles']}</b>",
            f"🔁 Mode: <b>{'Sequential' if state.get('mode') == 'serial' else 'Parallel'}</b>",
            f"📄 Scanned <b>{state['pages_scanned']}</b> pages · ♻️ Skipped <b>{state['duplicates']}</b> duplicates",
            f"📥 Queued <b>{state['queued']}</b> · ✅ Done <b>{state['completed']}</b> · ❌ Failed <b>{state['failed']}</b>",
            f"⚙️ Active <b>{len(active)}</b>/{pipeline.max_pending_jobs} · ⛔ Backpressure <b>{state['backpressure']}</b>",
            "",
            f"⬇️ <b>DOWNLOADING ({len(downloading)})</b>",
        ]
        lines.extend(job_line(item, "Video") for item in downloading[:3])
        if not downloading:
            lines.append("• Idle")
        lines.extend(["", f"⬆️ <b>UPLOADING ({len(uploading)})</b>"])
        lines.extend(job_line(item, "Video") for item in uploading[:3])
        if not uploading:
            lines.append("• Idle")
        if other:
            lines.extend(["", f"⏳ <b>PREPARING ({len(other)})</b>"])
            lines.extend(job_line(item, "Video") for item in other[:2])
        lines.extend(["", "<i>Auto-refresh: every 10 seconds · /auto status · /stopauto</i>"])
        return "\n".join(lines)

    async def auto_status_updater(chat_id: int, state: dict) -> None:
        while state["running"]:
            current = render_auto_status(chat_id, state)
            try:
                # Keep the single dashboard fresh on a fixed 10-second cadence.
                # safe_edit_text treats Telegram's "message is not modified" as a no-op.
                await safe_edit_text(state["status_message"], current, parse_mode="HTML")
            except Exception:
                log.debug("Autopilot dashboard update failed", exc_info=True)
            try:
                await asyncio.wait_for(state["stop_event"].wait(), timeout=10)
            except asyncio.TimeoutError:
                continue
            break

    async def run_auto(chat_id: int, state: dict) -> None:
        from M3U8Sites.SiteMissAV import MissAVBrowser
        try:
            while state["running"]:
                listing_url = random.choice(auto_listings)
                try:
                    result = await asyncio.to_thread(
                        MissAVBrowser.fetch_all_pages, listing_url,
                        max_pages=15, delay=0.2, request_timeout=12,
                    )
                    state["pages_scanned"] += int(result.get("pages_scanned") or 0)
                    queued_this_cycle = 0
                    for entry in result.get("videos", []):
                        if not state["running"] or queued_this_cycle >= 3:
                            break
                        url = str(entry.get("url") or "")
                        if not url or url in state["seen"]:
                            continue
                        state["seen"].add(url)
                        code, _source = pipeline._identity(url)
                        try:
                            if await store.find_existing(code, url):
                                state["duplicates"] += 1
                                continue
                        except Exception:
                            log.exception("Auto mode history lookup failed for %s", code)
                            continue
                        if pipeline.active_count >= pipeline.max_pending_jobs:
                            state["backpressure"] += 1
                            break

                        async def run_entry(video_url=url, video_title=str(entry.get("title") or code)[:120]):
                            try:
                                await pipeline.fetch_and_deliver(
                                    url=video_url, chat_id=chat_id,
                                    status_message=quiet_auto_status,
                                )
                                state["completed"] += 1
                            except Exception:
                                state["failed"] += 1
                                log.exception("Auto mode video failed: %s", video_url)

                        queued_this_cycle += 1
                        state["queued"] += 1
                        if state.get("mode") == "serial":
                            # Wait for download, assembly, and upload to finish
                            # before starting the next Autopilot video.
                            await run_entry()
                        else:
                            asyncio.create_task(run_entry())
                            await asyncio.sleep(0.12)
                    state["cycles"] += 1
                except Exception as exc:
                    log.exception("Auto mode listing scan failed")
                    state["last_error"] = str(exc)[:180]
                if not state["running"]:
                    break
                if len(state["seen"]) > 5000:
                    state["seen"].clear()
                try:
                    await asyncio.wait_for(
                        state["stop_event"].wait(),
                        timeout=max(15, int(os.getenv("AUTO_SCAN_INTERVAL_SECONDS", "60"))),
                    )
                except asyncio.TimeoutError:
                    pass
                if state["stop_event"].is_set():
                    break
        finally:
            state["running"] = False
            state["stop_event"].set()
            updater = state.get("status_task")
            if updater and updater is not asyncio.current_task():
                updater.cancel()
                try:
                    await updater
                except asyncio.CancelledError:
                    pass
            auto_runs.pop(chat_id, None)
            try:
                await safe_edit_text(
                    state["status_message"],
                    "🛑 <b>FETCHJAV AUTOPILOT STOPPED</b>\n"
                    f"📄 Pages: <b>{state['pages_scanned']}</b> · "
                    f"📥 Queued: <b>{state['queued']}</b> · "
                    f"✅ Done: <b>{state['completed']}</b> · ❌ Failed: <b>{state['failed']}</b>",
                    parse_mode="HTML",
                )
            except Exception:
                log.debug("Could not finalize Autopilot dashboard", exc_info=True)

    @dp.message(Command("auto"))
    async def auto_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        chat_id = message.chat.id
        args = (message.text or "").split(maxsplit=1)
        requested_mode = args[1].strip().lower() if len(args) > 1 else "parallel"
        if requested_mode not in {"status", "serial", "parallel"}:
            await message.answer(
                "Usage: <code>/auto</code> (parallel) · <code>/auto serial</code> · "
                "<code>/auto parallel</code> · <code>/auto status</code>",
                parse_mode="HTML",
            )
            return
        if requested_mode == "status":
            state = auto_runs.get(chat_id)
            if not state or not state["running"]:
                await message.answer("Autopilot is stopped. Use /auto to start it.")
                return
            await safe_edit_text(
                state["status_message"], render_auto_status(chat_id, state), parse_mode="HTML"
            )
            return
        if chat_id in auto_runs and auto_runs[chat_id]["running"]:
            await message.answer("Autopilot is already running. Use /auto status.")
            return
        status = await message.answer("🤖 <b>FETCHJAV AUTOPILOT</b>\nStarting MissAV listing scans…")
        state = {
            "running": True, "mode": requested_mode, "status_message": status, "cycles": 0, "pages_scanned": 0,
            "duplicates": 0, "queued": 0, "completed": 0, "failed": 0,
            "backpressure": 0, "seen": set(), "stop_event": asyncio.Event(),
            "last_error": "",
        }
        auto_runs[chat_id] = state
        state["status_task"] = asyncio.create_task(auto_status_updater(chat_id, state))
        await safe_edit_text(status, render_auto_status(chat_id, state), parse_mode="HTML")
        asyncio.create_task(run_auto(chat_id, state))

    @dp.message(Command("stopauto"))
    async def stop_auto_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        state = auto_runs.get(message.chat.id)
        if not state or not state["running"]:
            await message.answer("Autopilot is not running.")
            return
        state["running"] = False
        state["stop_event"].set()
        await message.answer("🛑 Autopilot will stop after the current video finishes. Already-started jobs will finish.")


    listing_batches: dict[str, dict] = {}

    def listing_markup(batch_id: str, batch: dict, page: int = 0) -> InlineKeyboardMarkup:
        size = 8
        start = page * size
        rows = []
        for index, entry in enumerate(batch["entries"][start:start + size], start=start):
            code = str(entry.get("code") or entry.get("title") or "Video")[:18]
            selected = index in batch["selected"]
            rows.append([
                InlineKeyboardButton(text="⬇️ " + code, callback_data=f"r:{batch_id}:{index}"),
                InlineKeyboardButton(text=("☑ " if selected else "＋ ") + "Select", callback_data=f"t:{batch_id}:{index}"),
            ])
        pages = max(1, (len(batch["entries"]) + size - 1) // size)
        nav = []
        if page > 0:
            nav.append(InlineKeyboardButton(text="‹ Previous", callback_data=f"p:{batch_id}:{page-1}"))
        nav.append(InlineKeyboardButton(text=f"{page+1}/{pages}", callback_data="noop"))
        if page + 1 < pages:
            nav.append(InlineKeyboardButton(text="Next ›", callback_data=f"p:{batch_id}:{page+1}"))
        if nav:
            rows.append(nav)
        if batch["selected"]:
            rows.append([InlineKeyboardButton(
                text=f"🚀 Queue selected ({len(batch['selected'])})",
                callback_data=f"s:{batch_id}"
            )])
        rows.append([InlineKeyboardButton(text=f"⚡ Queue all ({len(batch['entries'])})",
                                          callback_data=f"a:{batch_id}")])
        return InlineKeyboardMarkup(inline_keyboard=rows)

    def listing_text(batch: dict, page: int) -> str:
        total = len(batch["entries"])
        pages = max(1, (total + 7) // 8)
        start = page * 8
        lines = [
            "🔎 <b>FETCHJAV · MISSAV RESULTS</b>",
            "━━━━━━━━━━━━━━━━━━━━",
            f"🔍 Query: <code>{html.escape(batch['query'][:80])}</code>",
            f"🎞 Results: <b>{total}</b> · 📄 Page: <b>{page+1}/{pages}</b>",
            f"☑ Selected: <b>{len(batch['selected'])}</b>",
            "",
        ]
        for n, item in enumerate(batch["entries"][start:start+8], start=start+1):
            title = html.escape(str(item.get("title") or "Untitled")[:110])
            duration = html.escape(str(item.get("duration") or ""))
            lines.append(f"{n}. <b>{title}</b>" + (f" · {duration}" if duration else ""))
        lines.append("\nTap a video to queue it, or select multiple videos.")
        return "\n".join(lines)

    async def open_listing(message: Message, query: str, entries: list[dict]) -> None:
        if not entries:
            await message.answer("No videos found for that search/listing.")
            return
        await translate_listing_titles(entries)
        batch_id = uuid.uuid4().hex[:10]
        batch = {
            "query": query, "entries": entries, "selected": set(),
            "chat_id": message.chat.id, "user_id": message.from_user.id, "queued": set(),
        }
        listing_batches[batch_id] = batch
        # Keep the in-memory selector bounded for long-running bot processes.
        while len(listing_batches) > 30:
            listing_batches.pop(next(iter(listing_batches)))
        await message.answer(listing_text(batch, 0), parse_mode="HTML",
                              reply_markup=listing_markup(batch_id, batch, 0))

    async def queue_listing_entries(batch: dict, indices: list[int]) -> int:
        available = max(0, pipeline.max_pending_jobs - pipeline.active_count)
        chosen = []
        for index in indices:
            if len(chosen) >= available:
                break
            if index < 0 or index >= len(batch["entries"]) or index in batch["queued"]:
                continue
            entry = batch["entries"][index]
            url = str(entry.get("url") or "")
            if not supported_video_url(url):
                continue
            batch["queued"].add(index)
            chosen.append({"url": url, "title": str(entry.get("title") or "Video")[:100],
                           "stage": "queued", "status": "Waiting for a worker"})
        if not chosen:
            batch["selected"].clear()
            return 0

        dashboard = await bot.send_message(
            batch["chat_id"],
            "🚀 <b>FETCHJAV · BULK CONTROL</b>\nPreparing selected downloads…",
            parse_mode="HTML"
        )
        state = {"jobs": chosen, "last_edit": 0.0, "lock": asyncio.Lock()}

        async def refresh_dashboard(force: bool = False) -> None:
            async with state["lock"]:
                now = asyncio.get_running_loop().time()
                if not force and now - state["last_edit"] < 2.5:
                    return
                state["last_edit"] = now
                jobs = state["jobs"]
                counts = {key: sum(1 for job in jobs if job["stage"] == key)
                          for key in ("queued", "download", "assembly", "upload", "complete", "failed")}
                finished = counts["complete"] + counts["failed"]
                lines = []
                priority = {"upload": 0, "assembly": 1, "download": 2, "queued": 3}
                for job in sorted(jobs, key=lambda item: priority.get(item["stage"], 9))[:7]:
                    labels = {"queued": "⏳ Queued", "download": "⬇️ Downloading",
                              "assembly": "🧩 Assembling", "upload": "☁️ Uploading",
                              "complete": "✅ Complete", "failed": "❌ Failed"}
                    raw_status = str(job.get("status") or "")
                    import re
                    match = re.search(r"(\d{1,3}\.\d+|\d{1,3})%", raw_status)
                    progress = f" · {match.group(0)}" if match else ""
                    lines.append("• <b>" + html.escape(job["title"][:70]) + "</b>\n  "
                                 + labels.get(job["stage"], job["stage"]) + progress)
                body = (
                    "🚀 <b>FETCHJAV · BULK CONTROL</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                    f"📦 Jobs: <b>{len(jobs)}</b> · 📈 Finished: <b>{finished}/{len(jobs)}</b>\n"
                    f"✅ Done: <b>{counts['complete']}</b> · ❌ Failed: <b>{counts['failed']}</b>\n"
                    f"⬇️ Download: <b>{counts['download']}</b> · 🧩 Assembly: <b>{counts['assembly']}</b>\n"
                    f"☁️ Upload: <b>{counts['upload']}</b> · ⏳ Queued: <b>{counts['queued']}</b>\n"
                    "━━━━━━━━━━━━━━━━━━━━\n"
                    + ("\n".join(lines) if lines else "<i>All selected jobs finished.</i>")
                )
                try:
                    await safe_edit_text(dashboard, body)
                except Exception:
                    log.debug("Bulk dashboard refresh failed", exc_info=True)

        class DashboardStatus:
            def __init__(self, job):
                self.job = job

            async def edit_text(self, text: str, **kwargs) -> None:
                self.job["status"] = text
                lowered = text.lower()
                if "failed" in lowered or "❌" in text:
                    self.job["stage"] = "failed"
                elif "history saved" in lowered or "delivery complete" in lowered or "📨 telegram:" in lowered:
                    self.job["stage"] = "complete"
                elif "upload" in lowered or "filenext" in lowered or "telegram part" in lowered:
                    self.job["stage"] = "upload"
                elif "assembl" in lowered or "merging" in lowered:
                    self.job["stage"] = "assembly"
                elif "download" in lowered or "inspect" in lowered or "segment" in lowered:
                    self.job["stage"] = "download"
                await refresh_dashboard()

        async def run_entry(job):
            proxy = DashboardStatus(job)
            try:
                await pipeline.fetch_and_deliver(
                    url=job["url"], chat_id=batch["chat_id"], status_message=proxy
                )
                job["stage"] = "complete"
                job["status"] = "Delivery complete"
            except Exception as exc:
                job["stage"] = "failed"
                job["status"] = str(exc)[:250]
                log.exception("Queued listing download failed: %s", job["url"])
            finally:
                await refresh_dashboard(force=True)

        for job in chosen:
            asyncio.create_task(run_entry(job))
        batch["selected"].clear()
        await refresh_dashboard(force=True)
        return len(chosen)

    @dp.message(Command("search"))
    async def search_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip():
            await message.answer("Usage: <code>/search ABF-399</code> or <code>/search ABF</code>", parse_mode="HTML")
            return
        query = parts[1].strip()
        status = await message.answer("🔎 Searching MissAV and scanning result pages…")
        try:
            from M3U8Sites.SiteMissAV import MissAVBrowser
            search_url = f"https://missav.ai/search/{quote(query, safe='')}"
            result = await asyncio.to_thread(
                MissAVBrowser.fetch_all_pages, search_url,
                max_pages=30, delay=0.2, request_timeout=12
            )
            await status.delete()
            await open_listing(message, query, result.get("videos", []))
        except Exception as exc:
            await safe_edit_text(status, "❌ Search failed: " + html.escape(str(exc)[:400]))

    @dp.message(Command("browse"))
    async def browse_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2 or not parts[1].strip():
            await message.answer("Usage: <code>/browse https://missav.ai/dm…</code>", parse_mode="HTML")
            return
        url = parts[1].strip()
        parsed = urlparse(url)
        if parsed.scheme not in ("http", "https") or (parsed.hostname or "").lower() not in {"missav.ai", "missav.ws"}:
            await message.answer("Please provide a MissAV listing URL.")
            return
        status = await message.answer("📄 Scanning MissAV listing pages…")
        try:
            from M3U8Sites.SiteMissAV import MissAVBrowser
            result = await asyncio.to_thread(
                MissAVBrowser.fetch_all_pages, url,
                max_pages=50, delay=0.2, request_timeout=12
            )
            await status.delete()
            await open_listing(message, url, result.get("videos", []))
        except Exception as exc:
            await safe_edit_text(status, "❌ Listing scan failed: " + html.escape(str(exc)[:400]))

    @dp.callback_query()
    async def listing_callbacks(query: CallbackQuery) -> None:
        data = query.data or ""
        if data.startswith("menu:"):
            if not is_allowed_user(query.from_user.id if query.from_user else None, settings):
                await query.answer("Access denied.", show_alert=True)
                return
            action = data.split(":", 1)[1]
            user_id = query.from_user.id
            if action == "home":
                await query.answer()
                await query.message.edit_text(
                    "🎬 <b>FETCHJAV CONTROL CENTER</b>\n━━━━━━━━━━━━━━━━━━━━\nChoose a category:",
                    parse_mode="HTML", reply_markup=main_menu_markup(),
                )
                return
            if action in {"download", "search", "browse", "dumpchannel", "filenextchat"}:
                menu_inputs[user_id] = action
                prompts = {
                    "download": "Send the JableTV or MissAV video URL to inspect.",
                    "search": "Send a MissAV video code or prefix to search.",
                    "browse": "Send a MissAV listing URL to scan.",
                    "dumpchannel": "Send the Telegram dump channel ID, or <code>off</code>.",
                    "filenextchat": "Send the FileNext link-card channel ID, or <code>off</code>.",
                }
                await query.answer()
                await query.message.answer(prompts[action], parse_mode="HTML")
                return
            if action in {"auto"}:
                await query.answer()
                await query.message.edit_text(
                    "🤖 <b>AUTOPILOT</b>\nChoose how videos should be processed:",
                    parse_mode="HTML", reply_markup=category_markup("auto"),
                )
                return
            if action == "channels" or action == "jobs":
                await query.answer()
                await query.message.edit_text(
                    ("📡 <b>CHANNEL MANAGEMENT</b>" if action == "channels" else "🛠 <b>JOBS & CONTROLS</b>"),
                    parse_mode="HTML", reply_markup=category_markup(action),
                )
                return
            if action in {"auto_serial", "auto_parallel"}:
                chat_id = query.message.chat.id
                if chat_id in auto_runs and auto_runs[chat_id]["running"]:
                    await query.answer("Autopilot is already running.", show_alert=True)
                    return
                mode = "serial" if action == "auto_serial" else "parallel"
                status_message = await query.message.answer("🤖 <b>Starting Autopilot…</b>", parse_mode="HTML")
                state = {
                    "running": True, "mode": mode, "status_message": status_message,
                    "cycles": 0, "pages_scanned": 0, "duplicates": 0, "queued": 0,
                    "completed": 0, "failed": 0, "backpressure": 0, "seen": set(),
                    "stop_event": asyncio.Event(), "last_error": "",
                }
                auto_runs[chat_id] = state
                state["status_task"] = asyncio.create_task(auto_status_updater(chat_id, state))
                await safe_edit_text(status_message, render_auto_status(chat_id, state), parse_mode="HTML")
                asyncio.create_task(run_auto(chat_id, state))
                await query.answer("Autopilot started.")
                return
            if action == "auto_status":
                state = auto_runs.get(query.message.chat.id)
                if not state or not state.get("running"):
                    await query.answer("Autopilot is stopped.", show_alert=True)
                    return
                await query.answer()
                await safe_edit_text(state["status_message"], render_auto_status(query.message.chat.id, state), parse_mode="HTML")
                return
            if action == "auto_stop":
                state = auto_runs.get(query.message.chat.id)
                if not state or not state.get("running"):
                    await query.answer("Autopilot is not running.")
                    return
                state["running"] = False
                state["stop_event"].set()
                await query.answer("Will stop after the current scan/video.")
                return
            if action == "status":
                await query.answer()
                await query.message.answer(
                    "📊 <b>FETCHJAV RUNTIME</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                    f"⬇️ Download: <b>{worker_settings['download_workers']}/3</b>\n"
                    f"🧩 Assembly: <b>{worker_settings['assembly_workers']}/3</b>\n"
                    f"⬆️ Upload: <b>{worker_settings['upload_workers']}/3</b>\n"
                    f"🧵 Segments/video: <b>{worker_settings['segment_workers']}/16</b>\n"
                    f"🎞 Quality: <b>{worker_settings['default_quality']}</b>\n"
                    f"🤖 Autopilot: <b>{'Running' if auto_runs.get(query.message.chat.id, {}).get('running') else 'Stopped'}</b>\n"
                    f"⚙️ Active jobs: <b>{pipeline.active_count}/{pipeline.max_pending_jobs}</b>",
                    parse_mode="HTML", reply_markup=main_menu_markup(),
                )
                return
            if action == "settings":
                await query.answer()
                await query.message.edit_text(settings_text("home"), parse_mode="HTML", reply_markup=settings_markup("home"))
                return
            if action == "cancel":
                auto_state = auto_runs.get(query.message.chat.id)
                if auto_state:
                    auto_state["running"] = False
                    auto_state["stop_event"].set()
                cancelled = pipeline.cancel_for_chat(query.message.chat.id)
                await query.answer("Cancellation requested.")
                await query.message.answer(
                    f"🛑 Cancellation requested. Jobs cancelled: {cancelled}.",
                    reply_markup=main_menu_markup(),
                )
                return
            if action == "help":
                await query.answer()
                await query.message.edit_text(
                    "<b>FETCHJAV HELP</b>\n\n"
                    "⬇️ Download: send a video URL\n"
                    "🔎 Search: search by code or prefix\n"
                    "📄 Browse: scan a MissAV listing URL\n"
                    "🤖 Autopilot: sequential or parallel processing\n"
                    "📊 Status: runtime and job counters\n"
                    "⚙️ Settings: delivery, quality and worker limits\n"
                    "📡 Channels: configure Telegram and FileNext destinations\n"
                    "🛠 Jobs: cancel active work or stop Autopilot",
                    parse_mode="HTML", reply_markup=main_menu_markup(),
                )
                return
            await query.answer("Unknown menu option.", show_alert=True)
            return
        if data == "fkeys:set":
            if not is_allowed_user(query.from_user.id if query.from_user else None, settings):
                await query.answer("Access denied.", show_alert=True)
                return
            pending_file_next_keys.add(query.from_user.id)
            await query.answer()
            await query.message.answer(
                "🔐 <b>Set FileNext API keys</b>\n\n"
                "Send one API key, or multiple keys separated by commas or new lines.\n"
                "They will be saved to your private GitHub database and will not be displayed again.\n\n"
                "Send /cancel to abort. Your key message will be deleted after processing.",
                parse_mode="HTML"
            )
            return
        if data.startswith("pvq:") or data.startswith("pvd:"):
            if not is_allowed_user(query.from_user.id if query.from_user else None, settings):
                await query.answer("Access denied.", show_alert=True)
                return
            parts = data.split(":")
            session_id = parts[1] if len(parts) > 1 else ""
            session = preview_sessions.get(session_id)
            if not session or session["chat_id"] != query.message.chat.id or session["user_id"] != query.from_user.id:
                await query.answer("This preview expired. Send the URL again.", show_alert=True)
                return
            if parts[0] == "pvq":
                quality = parts[2] if len(parts) > 2 else ""
                if quality not in {value for value, _ in session["options"]}:
                    await query.answer("Quality is not available.", show_alert=True)
                    return
                session["quality"] = quality
                label = next((label for value, label in session["options"] if value == quality), quality)
                info = session["info"]
                title = html.escape(str(info.get("title") or "FetchJAV video")[:180])
                code, source = pipeline._identity(session["url"])
                duration = int(info.get("duration") or 0)
                size = int(info.get("estimated_size") or 0)
                caption = (
                    "🎬 <b>" + title + "</b>\n━━━━━━━━━━━━━━━━━━━━\n"
                    "🆔 <code>" + html.escape(code or "Video") + "</code>\n"
                    "🌐 " + html.escape(str(info.get("site") or source)) + "\n"
                    "🎞 Quality: <b>" + html.escape(label) + "</b>\n"
                    + (f"⏱ Duration: <b>{duration // 60:02d}:{duration % 60:02d}</b>\n" if duration else "")
                    + (f"📦 Estimated size: <b>{size / (1024 * 1024):.1f} MB</b>\n" if size else "")
                    + "\n<i>Choose quality, then tap Download.</i>"
                )
                rows = []
                qrow = []
                for value, text_label in session["options"]:
                    qrow.append(InlineKeyboardButton(
                        text=("✓ " if value == quality else "") + text_label[:18],
                        callback_data=f"pvq:{session_id}:{value}"
                    ))
                    if len(qrow) == 3:
                        rows.append(qrow)
                        qrow = []
                if qrow:
                    rows.append(qrow)
                rows.append([
                    InlineKeyboardButton(text="⬇️ Download", callback_data=f"pvd:{session_id}"),
                    InlineKeyboardButton(text="🌐 Open source", url=session["url"]),
                ])
                markup = InlineKeyboardMarkup(inline_keyboard=rows)
                await query.answer("Quality selected: " + label)
                if query.message.photo:
                    await query.message.edit_caption(caption=caption, parse_mode="HTML", reply_markup=markup)
                else:
                    await query.message.edit_text(caption, parse_mode="HTML", reply_markup=markup)
                return
            session_copy = dict(session)
            await query.answer("Adding download to queue…")
            status = await query.message.answer("⏳ <b>FETCHJAV</b>\nAdding selected quality to the download queue…")
            async def run_preview_download():
                try:
                    await pipeline.fetch_and_deliver(
                        url=session_copy["url"], chat_id=session_copy["chat_id"],
                        status_message=status, quality=session_copy["quality"]
                    )
                except Exception as exc:
                    log.exception("Preview download failed: %s", session_copy["url"])
                    await safe_edit_text(status, "❌ <b>FetchJAV failed</b>\n<code>" + html.escape(str(exc)[:500]) + "</code>")
            asyncio.create_task(run_preview_download())
            return
        data = query.data or ""
        if data == "noop":
            await query.answer()
            return

        if data.startswith("scat:"):
            if not is_allowed_user(query.from_user.id if query.from_user else None, settings):
                await query.answer("Access denied.", show_alert=True)
                return
            category = data.split(":", 1)[1]
            if category not in {"home", *SETTINGS_CATEGORIES.keys()}:
                await query.answer("Unknown settings category.", show_alert=True)
                return
            await query.answer()
            await query.message.edit_text(settings_text(category), parse_mode="HTML",
                                          reply_markup=settings_markup(category))
            return

        if data.startswith("cfg:"):
            if not is_allowed_user(query.from_user.id if query.from_user else None, settings):
                await query.answer("Access denied.", show_alert=True)
                return
            parts = data.split(":")
            if len(parts) != 3:
                await query.answer("Invalid setting.", show_alert=True)
                return
            key, raw_value = parts[1], parts[2]
            allowed_values = {
                "upload_destination": {"telegram", "filenext", "both"},
                "default_quality": {"highest", "1080", "720", "480", "360"},
            }
            limits = {
                "download_workers": 3, "assembly_workers": 3,
                "upload_workers": 3, "segment_workers": 16,
                "filenext_chunk_workers": 8,
            }
            if key in allowed_values:
                if raw_value not in allowed_values[key]:
                    await query.answer("Invalid setting value.", show_alert=True)
                    return
                value = raw_value
            elif key in limits:
                try:
                    value = int(raw_value)
                except ValueError:
                    value = 0
                if value < 1 or value > limits[key]:
                    await query.answer("Invalid worker count.", show_alert=True)
                    return
            else:
                await query.answer("Unknown setting.", show_alert=True)
                return
            changes = {key: value, "updated_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat()}
            try:
                await store.save_worker_settings(changes)
                changes.pop("updated_at", None)
                await pipeline.update_worker_settings(changes)
                worker_settings.update(changes)
                await query.answer("Saved and applied.")
                category = "delivery" if key == "upload_destination" else "quality" if key == "default_quality" else "workers"
                await query.message.edit_text(settings_text(category), parse_mode="HTML",
                                              reply_markup=settings_markup(category))
            except Exception as exc:
                log.exception("Could not save runtime setting %s", key)
                await query.answer("Could not save setting.", show_alert=True)
            return
        if not data or data[0] not in {"r", "t", "p", "s", "a"}:
            return
        if not is_allowed_user(query.from_user.id if query.from_user else None, settings):
            await query.answer("Access denied.", show_alert=True)
            return
        parts = data.split(":")
        if len(parts) < 2:
            await query.answer("Invalid action.", show_alert=True)
            return
        batch_id = parts[1]
        batch = listing_batches.get(batch_id)
        if not batch or batch["chat_id"] != query.message.chat.id or batch["user_id"] != query.from_user.id:
            await query.answer("This result list expired.", show_alert=True)
            return
        action = parts[0]
        if action == "p":
            page = max(0, min(int(parts[2]), max(0, (len(batch["entries"])-1)//8)))
            await query.answer()
            await query.message.edit_text(listing_text(batch, page), parse_mode="HTML",
                                          reply_markup=listing_markup(batch_id, batch, page))
            return
        if action == "t":
            index = int(parts[2])
            if index in batch["selected"]:
                batch["selected"].remove(index)
            else:
                batch["selected"].add(index)
            page = index // 8
            await query.answer("Selection updated.")
            await query.message.edit_text(listing_text(batch, page), parse_mode="HTML",
                                          reply_markup=listing_markup(batch_id, batch, page))
            return
        if action == "r":
            index = int(parts[2])
            if index < 0 or index >= len(batch["entries"]):
                await query.answer("Video not found.", show_alert=True)
                return
            url = str(batch["entries"][index].get("url") or "")
            await query.answer("Queued.")
            status = await query.message.answer("⏳ Starting selected video…")
            async def run_single():
                try:
                    await pipeline.fetch_and_deliver(url=url, chat_id=batch["chat_id"], status_message=status)
                except Exception as exc:
                    log.exception("Selected video failed: %s", url)
                    await safe_edit_text(status, "❌ <b>Selected download failed</b>\n<code>" + html.escape(str(exc)[:400]) + "</code>")
            asyncio.create_task(run_single())
            return
        indices = sorted(batch["selected"]) if action == "s" else list(range(len(batch["entries"])))
        if action == "s" and not indices:
            await query.answer("Select at least one video first.", show_alert=True)
            return
        await query.answer(f"Queueing {len(indices)} videos…")
        queued = await queue_listing_entries(batch, indices)
        remaining = max(0, len(indices) - queued)
        note = f" Queue capacity is full; retry {remaining} later." if remaining else ""
        await query.message.answer(f"✅ Queued {queued} video(s)." + note)
        await query.message.edit_reply_markup(reply_markup=listing_markup(batch_id, batch, 0))


    SETTINGS_CATEGORIES = {
        "delivery": "📤 Delivery",
        "quality": "🎞 Quality",
        "workers": "⚙️ Workers",
        "channels": "📡 Channels",
        "filenext": "☁️ FileNext",
    }

    def settings_text(category: str = "home") -> str:
        lines = ["⚙️ <b>FETCHJAV SETTINGS</b>", "━━━━━━━━━━━━━━━━━━━━"]
        if category == "home":
            lines.extend([
                "Choose a category to configure:",
                "",
                f"📤 Delivery: <b>{html.escape(str(worker_settings['upload_destination']).title())}</b>",
                f"🎞 Quality: <b>{html.escape(str(worker_settings['default_quality']).upper())}</b>",
                f"⚙️ Workers: <b>{worker_settings['download_workers']} download · {worker_settings['assembly_workers']} assembly · {worker_settings['upload_workers']} upload</b>",
                f"📡 Channels: <b>{'Configured' if worker_settings['dump_channel'] or worker_settings['filenext_chat'] else 'Not configured'}</b>",
            ])
        elif category == "delivery":
            lines.extend(["<b>📤 DELIVERY</b>", "", "Choose where completed videos are sent:",
                          f"Current: <b>{html.escape(str(worker_settings['upload_destination']).title())}</b>"])
        elif category == "quality":
            lines.extend(["<b>🎞 VIDEO QUALITY</b>", "", "Choose the default download quality:",
                          f"Current: <b>{html.escape(str(worker_settings['default_quality']).upper())}</b>"])
        elif category == "workers":
            lines.extend([
                "<b>⚙️ WORKER LIMITS</b>", "",
                f"⬇️ Download workers: <b>{worker_settings['download_workers']}/3</b>",
                f"🧩 Assembly workers: <b>{worker_settings['assembly_workers']}/3</b>",
                f"⬆️ Upload workers: <b>{worker_settings['upload_workers']}/3</b>",
                f"🧵 Segments per video: <b>{worker_settings['segment_workers']}/16</b>",
                f"📦 FileNext chunk workers: <b>{worker_settings['filenext_chunk_workers']}/8</b>",
                "", "Tap a number to change that worker limit.",
            ])
        elif category == "filenext":
            lines.extend([
                "<b>☁️ FILENEXT DELIVERY</b>", "",
                f"🔐 API keys configured: <b>{len(pipeline.file_next.keys)}</b>",
                f"⚡ Chunk workers: <b>{worker_settings['filenext_chunk_workers']}/8</b>",
                f"💬 Link-card chat: <code>{html.escape(str(worker_settings['filenext_chat'] or 'Requester'))}</code>",
                "", "API keys are stored in your private GitHub database and are never shown here.",
            ])
        elif category == "channels":
            dump = str(worker_settings["dump_channel"] or "Requester")
            card = str(worker_settings["filenext_chat"] or "Off")
            lines.extend([
                "<b>📡 DESTINATION CHANNELS</b>", "",
                f"📨 Telegram dump: <code>{html.escape(dump)}</code>",
                f"🗂 FileNext card: <code>{html.escape(card)}</code>",
                "", "Set these with /setdumpchannel and /setfilenextchat.",
                "Use the command with <code>off</code> to disable a destination.",
            ])
        lines.append("")
        lines.append("Changes are saved automatically.")
        return "\n".join(lines)

    def settings_markup(category: str = "home") -> InlineKeyboardMarkup:
        rows = []
        if category == "home":
            rows = [[InlineKeyboardButton(text=label, callback_data=f"scat:{key}")]
                    for key, label in SETTINGS_CATEGORIES.items()]
        elif category == "delivery":
            rows = [[InlineKeyboardButton(
                text=("✓ " if worker_settings["upload_destination"] == value else "") + label,
                callback_data=f"cfg:upload_destination:{value}"
            ) for value, label in (("telegram", "Telegram"), ("filenext", "FileNext"), ("both", "Both"))]]
        elif category == "filenext":
            rows = [[InlineKeyboardButton(text="🔑 Set / replace API keys", callback_data="fkeys:set")]]
        elif category == "quality":
            rows = [
                [InlineKeyboardButton(
                    text=("✓ " if str(worker_settings["default_quality"]) == value else "") + label,
                    callback_data=f"cfg:default_quality:{value}"
                ) for value, label in (("highest", "Best"), ("1080", "1080p"), ("720", "720p"))],
                [InlineKeyboardButton(
                    text=("✓ " if str(worker_settings["default_quality"]) == value else "") + label,
                    callback_data=f"cfg:default_quality:{value}"
                ) for value, label in (("480", "480p"), ("360", "360p"))],
            ]
        elif category == "workers":
            for key, emoji in (
                ("download_workers", "⬇️"),
                ("assembly_workers", "🧩"),
                ("upload_workers", "⬆️"),
            ):
                rows.append([InlineKeyboardButton(
                    text=f"{emoji} {value}" + (" ✓" if int(worker_settings[key]) == value else ""),
                    callback_data=f"cfg:{key}:{value}"
                ) for value in range(1, 4)])
            for key, emoji, values in (
                ("segment_workers", "🧵", (2, 4, 8, 12, 16)),
                ("filenext_chunk_workers", "📦", (1, 2, 4, 6, 8)),
            ):
                current = int(worker_settings[key])
                rows.append([InlineKeyboardButton(
                    text=f"{emoji} {value}" + (" ✓" if current == value else ""),
                    callback_data=f"cfg:{key}:{value}"
                ) for value in values])
        if category != "home":
            rows.append([InlineKeyboardButton(text="‹ Back to Settings", callback_data="scat:home")])
        return InlineKeyboardMarkup(inline_keyboard=rows)

    @dp.message(Command("help"))
    async def help_command(message: Message) -> None:
        if not is_allowed(message, settings):
            return
        await message.answer(
            "<b>FETCHJAV · PYTHON EDITION</b>\n"
            "/start — Open bot\n"
            "/fetch URL — Download and deliver a video\n"
            "/search CODE — Search MissAV by code or prefix\n"
            "/browse URL — Scan a MissAV listing\n"
            "/auto — Start MissAV autopilot (parallel)\n/auto serial — One video: download → assemble → upload → next\n/auto parallel — Process multiple videos concurrently\n/auto status — Show autopilot status\n/stopauto — Stop autopilot\n"
            "/status — Runtime status\n/cancel — Cancel active jobs\n"
            "/settings — Configure delivery and workers\n/setdumpchannel ID — Set Telegram dump channel\n/setfilenextchat ID — Set FileNext card channel"
        )



    @dp.message(Command("setdumpchannel"))
    async def set_dump_channel(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer(
                "Usage: <code>/setdumpchannel -1001234567890</code> or <code>/setdumpchannel off</code>",
                parse_mode="HTML",
            )
            return
        value = parts[1].strip()
        if value.lower() != "off" and not value.lstrip("-").isdigit():
            await message.answer("Send a numeric Telegram channel/chat ID, or <code>off</code>.", parse_mode="HTML")
            return
        value = value.lower() if value.lower() == "off" else value
        try:
            if value != "off":
                target_chat = await bot.get_chat(value)
                member = await bot.get_chat_member(target_chat.id, (await bot.get_me()).id)
                member_status = getattr(member.status, "value", str(member.status))
                if member_status not in {"administrator", "creator"}:
                    await message.answer("❌ The bot must be an administrator in that channel.")
                    return
                value = str(target_chat.id)
            await store.save_worker_settings({
                "dump_channel": value,
                "updated_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
            })
            worker_settings["dump_channel"] = value
            await pipeline.update_worker_settings({"dump_channel": value})
            await message.answer(
                "✅ Telegram dump destination saved: <code>" + html.escape(value) + "</code>",
                parse_mode="HTML",
            )
        except Exception:
            log.exception("Could not save Telegram dump destination")
            await message.answer("❌ Could not save the Telegram dump destination. Check GitHub database write access.")

    @dp.message(Command("setfilenextchat"))
    async def set_filenext_chat(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        parts = (message.text or "").split(maxsplit=1)
        if len(parts) < 2:
            await message.answer(
                "Usage: <code>/setfilenextchat -1001234567890</code> or <code>/setfilenextchat off</code>",
                parse_mode="HTML",
            )
            return
        value = parts[1].strip()
        if value.lower() != "off" and not value.lstrip("-").isdigit():
            await message.answer("Send a numeric Telegram channel/chat ID, or <code>off</code>.", parse_mode="HTML")
            return
        value = value.lower() if value.lower() == "off" else value
        try:
            if value != "off":
                target_chat = await bot.get_chat(value)
                member = await bot.get_chat_member(target_chat.id, (await bot.get_me()).id)
                member_status = getattr(member.status, "value", str(member.status))
                if member_status not in {"administrator", "creator"}:
                    await message.answer("❌ The bot must be an administrator in that channel.")
                    return
                value = str(target_chat.id)
            await store.save_worker_settings({
                "filenext_chat": value,
                "updated_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
            })
            worker_settings["filenext_chat"] = value
            await pipeline.update_worker_settings({"filenext_chat": value})
            await message.answer(
                "✅ FileNext card destination saved: <code>" + html.escape(value) + "</code>",
                parse_mode="HTML",
            )
        except Exception:
            log.exception("Could not save FileNext card destination")
            await message.answer("❌ Could not save the FileNext card destination. Check GitHub database write access.")

    @dp.message(Command("cancel"))
    async def cancel_command(message: Message) -> None:
        if message.from_user:
            pending_file_next_keys.discard(message.from_user.id)
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        auto_state = auto_runs.get(message.chat.id)
        if auto_state:
            auto_state["running"] = False
            auto_state["stop_event"].set()
        cancelled = pipeline.cancel_for_chat(message.chat.id)
        if cancelled or auto_state:
            auto_label = "stopping" if auto_state else "not running"
            await message.answer(f"🛑 Cancellation requested. Jobs cancelled: {cancelled}. Auto mode: {auto_label}.")
        else:
            await message.answer("No active or queued FetchJAV jobs in this chat.")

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
            f"🤖 Auto mode: <b>{'Running' if auto_runs.get(message.chat.id, {}).get('running') else 'Stopped'}</b>\n"
            f"⚙️ Active jobs: <b>{pipeline.active_count}/{pipeline.max_pending_jobs}</b>"
        )

    @dp.message(Command("settings"))
    async def settings_command(message: Message) -> None:
        if not is_allowed(message, settings):
            await message.answer("Access denied.")
            return
        await message.answer(settings_text("home"), parse_mode="HTML", reply_markup=settings_markup("home"))

    await bot.set_my_commands([
        BotCommand(command="start", description="Open FetchJAV"),
        BotCommand(command="fetch", description="Fetch a video from a supported URL"),
        BotCommand(command="search", description="Search MissAV by code or prefix"),
        BotCommand(command="browse", description="Browse a MissAV listing URL"),
        BotCommand(command="auto", description="Start MissAV autopilot"),
        BotCommand(command="stopauto", description="Stop MissAV autopilot"),
        BotCommand(command="help", description="Show help"),
        BotCommand(command="status", description="Show runtime status"),
        BotCommand(command="cancel", description="Cancel this chat’s active jobs"),
        BotCommand(command="settings", description="Configure delivery and workers"),
        BotCommand(command="setdumpchannel", description="Set Telegram dump channel"),
        BotCommand(command="setfilenextchat", description="Set FileNext card channel"),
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
