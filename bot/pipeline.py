from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import hashlib
import re
import shutil
import tempfile
import time
import subprocess
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import aiohttp

from wzgram import Client
from bot.filenext import FileNextClient

log = logging.getLogger("fetchjav.pipeline")
_title_translation_cache: dict[str, str] = {}


async def _english_title(value: str) -> str:
    """Translate CJK titles for user-facing messages while retaining source metadata."""
    title = str(value or "").strip()
    if not title or not any(
        "\u3040" <= ch <= "\u30ff" or "\u3400" <= ch <= "\u9fff"
        for ch in title
    ):
        return title
    cached = _title_translation_cache.get(title)
    if cached:
        return cached
    timeout = aiohttp.ClientTimeout(total=12, connect=5)
    params = {"client": "gtx", "sl": "auto", "tl": "en", "dt": "t", "q": title[:500]}
    last_error = None
    for attempt in range(3):
        try:
            async with aiohttp.ClientSession(
                timeout=timeout,
                headers={"User-Agent": "Mozilla/5.0 FetchJAV/2.0"}
            ) as session:
                async with session.get(
                    "https://translate.googleapis.com/translate_a/single",
                    params=params,
                ) as response:
                    response.raise_for_status()
                    payload = await response.json(content_type=None)
            translated = "".join(
                str(segment[0]) for segment in (payload[0] or [])
                if isinstance(segment, list) and segment and segment[0]
            ).strip()
            if translated and not any(
                "\u3040" <= ch <= "\u30ff" or "\u3400" <= ch <= "\u9fff"
                for ch in translated
            ):
                _title_translation_cache[title] = translated
                return translated
            last_error = "Translation response was empty or still contained CJK characters"
        except Exception as exc:
            last_error = f"{type(exc).__name__}: {exc}"
        if attempt < 2:
            await asyncio.sleep(0.6 * (attempt + 1))
    log.warning("English title translation unavailable after 3 attempts: %s", last_error)
    return title


class AdjustableSemaphore:
    """A resizable async concurrency gate for live bot settings."""

    def __init__(self, limit: int):
        self._limit = max(1, int(limit))
        self._active = 0
        self._condition = asyncio.Condition()

    async def __aenter__(self):
        async with self._condition:
            await self._condition.wait_for(lambda: self._active < self._limit)
            self._active += 1
        return self

    async def __aexit__(self, exc_type, exc, tb):
        async with self._condition:
            self._active = max(0, self._active - 1)
            self._condition.notify_all()

    async def resize(self, limit: int) -> None:
        async with self._condition:
            self._limit = max(1, int(limit))
            self._condition.notify_all()


class FetchPipeline:
    """Python-native inspect → download → assemble → Telegram/FileNext delivery."""

    def __init__(self, settings, worker_settings: dict[str, Any], bot, store=None):
        self.settings = settings
        self.worker_settings = worker_settings
        self.bot = bot
        self.store = store
        self.root = Path(__file__).resolve().parent.parent
        self.storage = Path(settings.download_dir).resolve()
        self.storage.mkdir(parents=True, exist_ok=True)
        self.download_slots = AdjustableSemaphore(worker_settings["download_workers"])
        # Bound the number of jobs allowed to hold segment files at once.
        # A job reserves this slot before downloading and releases it after assembly.
        self.processing_slots = AdjustableSemaphore(worker_settings["assembly_workers"])
        self.assembly_slots = AdjustableSemaphore(worker_settings["assembly_workers"])
        self.upload_slots = AdjustableSemaphore(worker_settings["upload_workers"])
        self._active: dict[str, dict[str, Any]] = {}
        self._identity_lock = asyncio.Lock()
        self._reserved_urls: set[str] = set()
        self.max_pending_jobs = max(1, min(50, int(os.getenv("MAX_PENDING_JOBS", "10"))))
        self._client: Client | None = None
        self._client_lock = asyncio.Lock()
        self.file_next = FileNextClient(worker_settings.get("filenext_chunk_workers"))

    @property
    def active_count(self) -> int:
        return len(self._reserved_urls)

    async def update_worker_settings(self, changes: dict[str, Any]) -> None:
        self.worker_settings.update(changes)
        await asyncio.gather(
            self.download_slots.resize(self.worker_settings["download_workers"]),
            self.processing_slots.resize(self.worker_settings["assembly_workers"]),
            self.assembly_slots.resize(self.worker_settings["assembly_workers"]),
            self.upload_slots.resize(self.worker_settings["upload_workers"]),
        )
        self.file_next.chunk_workers = max(
            1, min(8, int(self.worker_settings.get("filenext_chunk_workers", 4)))
        )

    def cancel_for_chat(self, chat_id: int) -> int:
        tasks = [
            item.get("task") for item in self._active.values()
            if item.get("chat_id") == chat_id and item.get("task") is not None
        ]
        for task in tasks:
            task.cancel()
        return len(tasks)

    @staticmethod
    def _identity(url: str, info: dict[str, Any] | None = None) -> tuple[str, str]:
        host = (urlparse(url).hostname or "").lower()
        source = "JABLE" if "jable.tv" in host else "MISSAV"
        slug = urlparse(url).path.rstrip("/").split("/")[-1]
        match = re.search(r"[A-Za-z]{2,10}-?\d{2,5}", slug)
        code = str((info or {}).get("code") or (match.group(0) if match else "")).upper()
        if not code:
            code = "URL-" + hashlib.sha256(url.split("?")[0].rstrip("/").encode()).hexdigest()[:16].upper()
        return code, source

    async def _save_history(self, *, code: str, source: str, url: str, title: str,
                            metadata: dict[str, Any], result: dict[str, Any],
                            destination: str) -> None:
        if self.store is None:
            return
        for attempt in range(3):
            try:
                await self.store.record_upload(
                    code=code, source=source, url=url, title=title,
                    metadata=metadata, result=result, upload_destination=destination,
                )
                result["history_saved"] = True
                result.pop("history_error", None)
                return
            except Exception as exc:
                if attempt == 2:
                    result["history_saved"] = False
                    result["history_error"] = str(exc)[:250]
                    log.exception("Upload succeeded but history sync failed for %s", code)
                else:
                    await asyncio.sleep(1.0 * (attempt + 1))

    async def _wzgram(self) -> Client:
        async with self._client_lock:
            if self._client is None:
                client = Client(
                    os.getenv("WZGRAM_SESSION_NAME", "fetchjav_python"),
                    api_id=self.settings.api_id,
                    api_hash=self.settings.api_hash,
                    bot_token=self.settings.bot_token,
                    no_updates=True,
                )
                await client.start()
                self._client = client
                log.info("WZGram MTProto client connected")
            return self._client

    async def _worker(self, mode: str, url: str, directory: Path,
                      extra_env: dict[str, str] | None = None,
                      progress_callback=None) -> dict[str, Any]:
        process = await asyncio.create_subprocess_exec(
            os.getenv("PYTHON", "python3"), "-u",
            str(self.root / "worker" / "fetchjav_task.py"),
            mode, url, str(directory),
            cwd=str(self.root),
            env={**os.environ, **(extra_env or {}), "PYTHONUNBUFFERED": "1"},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        result = None
        stderr_task = asyncio.create_task(self._drain_stderr(process.stderr))
        try:
            assert process.stdout is not None
            async for raw in process.stdout:
                line = raw.decode("utf-8", "replace").strip()
                if not line:
                    continue
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    log.warning("Worker emitted non-JSON output: %s", line[:300])
                    continue
                if event.get("event") == "error":
                    raise RuntimeError(event.get("message", "Fetch worker failed"))
                if event.get("event") in ("progress", "phase") and progress_callback is not None:
                    try:
                        await progress_callback(event)
                    except Exception:
                        log.debug("Progress notification update failed", exc_info=True)
                if event.get("event") == "result":
                    result = event
            code = await process.wait()
            if code:
                raise RuntimeError(f"Fetch worker exited with code {code}")
            if result is None:
                raise RuntimeError(f"Fetch worker returned no result ({mode})")
            return result
        except BaseException:
            if process.returncode is None:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=8)
                except asyncio.TimeoutError:
                    process.kill()
                    await process.wait()
            raise
        finally:
            await stderr_task

    async def _drain_stderr(self, stream) -> None:
        if stream is None:
            return
        while chunk := await stream.read(8192):
            for line in chunk.decode("utf-8", "replace").splitlines():
                log.info("[worker] %s", line)

    async def _prepare_telegram_parts(self, video_path: Path, metadata: dict[str, Any],
                                     workdir: Path) -> list[Path]:
        # Stay comfortably below Telegram's 2,000 MiB upload ceiling.
        max_bytes = 1900 * 1024 * 1024
        if video_path.stat().st_size <= max_bytes:
            return [video_path]

        duration = float(metadata.get("duration") or 0)
        if duration <= 0:
            raise RuntimeError("Video exceeds Telegram's 2,000 MiB limit, but its duration is unavailable for safe splitting.")

        try:
            import imageio_ffmpeg
            ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
        except Exception as exc:
            raise RuntimeError("Large video needs splitting, but the FFmpeg runtime is unavailable.") from exc

        parts_dir = workdir / "telegram_parts"
        parts_dir.mkdir(parents=True, exist_ok=True)

        def split_one(source: Path, source_duration: float, depth: int = 0) -> list[Path]:
            size = source.stat().st_size
            if size <= max_bytes:
                return [source]
            if depth >= 6 or source_duration < 2:
                raise RuntimeError("Could not split this video below Telegram's 2,000 MiB limit.")
            # Estimate duration from observed bitrate, with a 10% safety margin.
            segment_seconds = max(1.0, source_duration * (max_bytes / size) * 0.88)
            output_pattern = parts_dir / f"{source.stem}_d{depth}_%03d.mp4"
            command = [
                ffmpeg, "-hide_banner", "-loglevel", "error", "-y",
                "-i", str(source), "-map", "0", "-c", "copy",
                "-f", "segment", "-segment_time", f"{segment_seconds:.3f}",
                "-reset_timestamps", "1", "-segment_format", "mp4",
                str(output_pattern),
            ]
            proc = subprocess.run(command, capture_output=True, text=True, timeout=1800)
            if proc.returncode:
                raise RuntimeError("FFmpeg split failed: " + (proc.stderr or "unknown error")[-500:])
            generated = sorted(parts_dir.glob(f"{source.stem}_d{depth}_*.mp4"))
            generated = [p for p in generated if p.is_file() and p.stat().st_size > 0]
            if len(generated) < 2:
                raise RuntimeError("FFmpeg could not create multiple uploadable video parts.")
            result: list[Path] = []
            for part in generated:
                estimated_duration = source_duration * (part.stat().st_size / size)
                result.extend(split_one(part, estimated_duration, depth + 1))
            return result

        return await asyncio.to_thread(split_one, video_path, duration)

    @staticmethod
    def _progress_line(current: int, total: int, speed: float) -> str:
        def size(value: int) -> str:
            amount = float(max(0, value))
            for unit in ("B", "KB", "MB", "GB"):
                if amount < 1024 or unit == "GB":
                    return f"{amount:.1f} {unit}"
                amount /= 1024
            return f"{amount:.1f} GB"

        percent = (current / total * 100) if total > 0 else 0
        amount = f"{size(current)} / {size(total)}" if total > 0 else size(current)
        return f"{percent:.1f}% · {amount} · {size(int(speed))}/s"

    async def _prepare_telegram_thumbnail(self, video_path: Path,
                                           metadata: dict[str, Any],
                                           fallback_thumbnail: str = "") -> str | None:
        """Create a Telegram-sized JPEG, falling back to the site's poster."""
        started = time.monotonic()
        thumb_path = str(video_path.with_name(video_path.stem + "_telegram_thumb.jpg"))

        def prepare_from_video():
            import imageio_ffmpeg
            ffmpeg = imageio_ffmpeg.get_ffmpeg_exe()
            duration = max(0, int(float(metadata.get("duration") or 0)))
            seek = min(3, max(0, duration // 10))
            command = [
                ffmpeg, "-hide_banner", "-loglevel", "error", "-y",
                "-ss", str(seek), "-i", str(video_path),
                "-map", "0:v:0", "-frames:v", "1",
                "-vf", "scale=320:320:force_original_aspect_ratio=decrease",
                "-q:v", "4", thumb_path,
            ]
            proc = subprocess.run(command, capture_output=True, text=True, timeout=45)
            if proc.returncode or not Path(thumb_path).is_file() or Path(thumb_path).stat().st_size == 0:
                raise RuntimeError((proc.stderr or "FFmpeg could not extract a thumbnail")[-300:])

        def normalize_image(source_path: str):
            from PIL import Image
            with Image.open(source_path) as source:
                image = source.convert("RGB")
                image.thumbnail((320, 320))
                image.save(thumb_path, format="JPEG", quality=82)
            if Path(thumb_path).stat().st_size > 200 * 1024:
                from PIL import Image
                with Image.open(thumb_path) as source:
                    source.convert("RGB").save(thumb_path, format="JPEG", quality=65)
            if not Path(thumb_path).is_file() or Path(thumb_path).stat().st_size == 0 or Path(thumb_path).stat().st_size > 200 * 1024:
                raise RuntimeError("Telegram thumbnail is empty or exceeds 200 KB")

        try:
            try:
                await asyncio.to_thread(prepare_from_video)
                await asyncio.to_thread(normalize_image, thumb_path)
                log.info("Telegram video-frame thumbnail prepared in %.2fs", time.monotonic() - started)
                return thumb_path
            except Exception as frame_error:
                log.warning("Video-frame thumbnail failed; trying site poster: %s", frame_error)
                Path(thumb_path).unlink(missing_ok=True)

            if fallback_thumbnail and Path(fallback_thumbnail).is_file():
                await asyncio.to_thread(normalize_image, fallback_thumbnail)
                log.info("Telegram poster thumbnail prepared in %.2fs", time.monotonic() - started)
                return thumb_path

            raise RuntimeError("Neither video frame nor site poster could produce a Telegram thumbnail")
        except Exception:
            log.warning("Telegram thumbnail preparation failed", exc_info=True)
            Path(thumb_path).unlink(missing_ok=True)
            return None

    async def _send_telegram(self, video_path: Path, caption: str, thumbnail: str,
                             metadata: dict[str, Any], chat_id: int,
                             status_message=None, progress_label: str = "Telegram upload",
                             activity: dict[str, Any] | None = None,
                             thumb_task: asyncio.Task | None = None) -> int | None:
        handoff_started = time.monotonic()
        client = await self._wzgram()
        thumb_path = await thumb_task if thumb_task is not None else await self._prepare_telegram_thumbnail(video_path, metadata)
        thumb = thumb_path
        log.info("Telegram upload handoff prepared in %.2fs (MTProto ready, thumbnail %s)",
                 time.monotonic() - handoff_started, "ready" if thumb else "fallback")
        started_at = time.monotonic()
        last_update = 0.0
        last_bytes = 0
        last_sample_at = started_at

        async def upload_progress(current: int, total: int, *_args) -> None:
            nonlocal last_update, last_bytes, last_sample_at
            now = time.monotonic()
            elapsed = max(0.001, now - last_sample_at)
            speed = max(0.0, (current - last_bytes) / elapsed)
            complete = total > 0 and current >= total
            line = self._progress_line(current, total, speed)
            if activity is not None:
                activity["progress_text"] = line
            if status_message is not None and (complete or now - last_update >= 3):
                try:
                    await status_message.edit_text(
                        f"☁️ <b>{html.escape(progress_label[:150])}</b>\n"
                        f"Uploading · {line}"
                    )
                except Exception:
                    log.debug("Telegram upload progress edit failed", exc_info=True)
                last_update = now
                last_bytes = current
                last_sample_at = now

        try:
            sent = await client.send_video(
                chat_id=int(chat_id),
                video=str(video_path),
                caption=caption[:1024],
                supports_streaming=True,
                duration=int(metadata.get("duration") or 0),
                width=int(metadata.get("width") or 0),
                height=int(metadata.get("height") or 0),
                thumb=thumb,
                progress=upload_progress,
                progress_args=(),
            )
            return getattr(sent, "id", None)
        finally:
            if thumb_path:
                Path(thumb_path).unlink(missing_ok=True)

    async def fetch_and_deliver(self, *, url: str, chat_id: int, status_message,
                                caption: str = "", quality: str | None = None) -> dict[str, Any]:
        code, source = self._identity(url)
        canonical = self.store.canonical_url(url) if self.store is not None else url.split("?")[0].rstrip("/")
        async with self._identity_lock:
            if canonical in self._reserved_urls:
                await status_message.edit_text("⏳ This video is already queued in FetchJAV.")
                return {"duplicate": True, "queued": True, "code": code}
            if len(self._reserved_urls) >= self.max_pending_jobs:
                await status_message.edit_text(
                    f"⚠️ FetchJAV queue is full ({self.max_pending_jobs} jobs). Try again when a job finishes."
                )
                return {"rejected": True, "reason": "queue_full"}
            if self.store is not None:
                existing = await self.store.find_existing(code, url)
                if existing:
                    prior_title = html.escape(str(existing.get("title") or code))
                    await status_message.edit_text(
                        f"ℹ️ <b>Already in FetchJAV history</b>\n{prior_title}\n"
                        f"Code: <code>{html.escape(code)}</code>"
                    )
                    return {"duplicate": True, "code": code, "record": existing}
            self._reserved_urls.add(canonical)
        job_id = f"{chat_id}:{asyncio.get_running_loop().time():.6f}"
        job_dir = self.storage / job_id.replace(":", "_")
        self._active[job_id] = {
            "url": url, "stage": "queued", "title": code, "progress_text": "Waiting for a worker",
            "directory": str(job_dir), "chat_id": chat_id, "task": asyncio.current_task(),
        }
        video_path: Path | None = None
        keep_job_dir = False
        mtproto_warmup: asyncio.Task | None = None
        telegram_thumb_task: asyncio.Task | None = None
        try:
            job_dir.mkdir(parents=True, exist_ok=True)
            # Connect WZGram during the download/remux work so cold MTProto
            # startup does not delay the first byte of the Telegram upload.
            destination_hint = str(self.worker_settings.get("upload_destination", "telegram")).lower()
            if destination_hint in {"telegram", "both"}:
                mtproto_warmup = asyncio.create_task(self._wzgram(), name=f"wzgram-warmup-{job_id}")
            # Apply backpressure before creating segment files. With the default
            # assembly_workers=1, only one video can be downloading OR assembling;
            # the next Autopilot job waits until assembly finishes, avoiding a pile
            # of completed segment directories consuming disk space.
            self._active[job_id]["stage"] = "waiting_for_pipeline"
            self._active[job_id]["progress_text"] = "Waiting for previous video to finish assembly"
            async with self.processing_slots:
                async with self.download_slots:
                    self._active[job_id]["stage"] = "inspecting"
                    await status_message.edit_text("🔎 <b>FETCHJAV</b>\nInspecting video page…")
                    info = await self._worker("inspect", url, job_dir)
                    title = str(info.get("title") or "FetchJAV video")
                    display_title = await _english_title(title)
                    safe_title = html.escape(display_title or title)
                    self._active[job_id]["title"] = display_title or title
                    self._active[job_id]["progress_text"] = "Preparing download"
                    thumbnail = str(info.get("thumbnail") or "")
                    worker_env = {
                        "RESOLUTION": str(quality or self.worker_settings.get("default_quality", "highest")),
                        "MAX_WORKERS_PER_VIDEO": str(self.worker_settings.get("segment_workers", 4)),
                    }
    
                    self._active[job_id]["stage"] = "downloading"
                    await status_message.edit_text(f"⬇️ <b>{safe_title[:180]}</b>\nDownloading video segments…")
                    download_last_update = 0.0
    
                    async def download_progress(event: dict[str, Any]) -> None:
                        nonlocal download_last_update
                        now = time.monotonic()
                        current = int(event.get("current") or 0)
                        total = int(event.get("total") or 0)
                        speed = float(event.get("speed") or 0)
                        if total > 0:
                            percent_now = min(100.0, max(0.0, current / total * 100))
                            self._active[job_id]["progress_text"] = (
                                f"{percent_now:.1f}% · {current:,}/{total:,} segments · "
                                f"{max(0.0, speed) / (1024 * 1024):.1f} MB/s"
                            )
                        if total > 0 and (now - download_last_update >= 3 or current >= total):
                            percent = min(100.0, max(0.0, current / total * 100))
                            speed_mb = max(0.0, speed) / (1024 * 1024)
                            line = f"{percent:.1f}% · {current:,}/{total:,} segments · {speed_mb:.1f} MB/s"
                            try:
                                await status_message.edit_text(
                                    f"⬇️ <b>{safe_title[:160]}</b>\n"
                                    f"Downloading · {line}"
                                )
                            except Exception:
                                log.debug("Download progress edit failed", exc_info=True)
                            download_last_update = now
    
                    await self._worker("download", url, job_dir, worker_env,
                                       progress_callback=download_progress)
    
                async with self.assembly_slots:
                    self._active[job_id]["stage"] = "assembling"
                    self._active[job_id]["progress_text"] = "Combining video segments"
                    assembly_last_update = 0.0
    
                    async def assembly_progress(event: dict[str, Any]) -> None:
                        nonlocal assembly_last_update
                        now = time.monotonic()
                        phase = str(event.get("phase") or "merging")
                        current = int(event.get("current") or 0)
                        total = int(event.get("total") or 0)
                        if total <= 0:
                            return
                        if now - assembly_last_update < 3 and current < total:
                            return
                        percent = min(100.0, max(0.0, current / total * 100))
                        if phase == "merging":
                            detail = f"Combining segments · {percent:.1f}% · {current:,}/{total:,}"
                        elif phase == "remuxing":
                            # Output-file size is not a reliable remux percentage:
                            # FFmpeg's +faststart pass rewrites the MP4 after the
                            # media copy has nearly finished. Show bytes as a heartbeat
                            # instead of a misleading percentage that appears frozen.
                            written_mb = current / (1024 * 1024)
                            detail = f"Finalizing seekable MP4 · {written_mb:.0f} MB written"
                        else:
                            detail = f"Assembling MP4 · {percent:.1f}%"
                        try:
                            await status_message.edit_text(
                                f"🧩 <b>{safe_title[:160]}</b>\n{detail}"
                            )
                        except Exception:
                            log.debug("Assembly progress edit failed", exc_info=True)
                        assembly_last_update = now
    
                    await status_message.edit_text(f"🧩 <b>{safe_title[:180]}</b>\nAssembling MP4…")
                    assembled = await self._worker(
                        "assemble", url, job_dir, worker_env,
                        progress_callback=assembly_progress
                    )
                    video_path = Path(str(assembled.get("path", ""))).resolve()
                    if not video_path.is_file() or video_path.stat().st_size <= 0:
                        raise RuntimeError("Assembly did not produce a valid video file")
    
                    # The inspect worker and assemble worker each create a site instance.
                    # Prefer the final worker's thumbnail path, then fall back to inspect.
                    thumbnail = str(assembled.get("thumbnail") or thumbnail or "")
                    thumbnail_path = Path(thumbnail).expanduser() if thumbnail else None
                    if thumbnail_path is not None and not thumbnail_path.is_absolute():
                        thumbnail_path = (job_dir / thumbnail_path).resolve()
                    if thumbnail_path is None or not thumbnail_path.is_file():
                        thumbnail_path = None
                        # Some site adapters return a relative path or use a generated
                        # image filename. Find an actual image inside this job directory.
                        for candidate in sorted(job_dir.rglob("*")):
                            if (candidate.is_file() and candidate.suffix.lower() in
                                    {".jpg", ".jpeg", ".png", ".webp"}):
                                thumbnail_path = candidate
                                break
                    thumbnail = str(thumbnail_path) if thumbnail_path else ""

                    # Start frame extraction immediately after remux. It runs in
                    # parallel with waiting for an upload slot and Telegram setup.
                    if destination_hint in {"telegram", "both"}:
                        telegram_thumb_task = asyncio.create_task(
                            self._prepare_telegram_thumbnail(video_path, assembled, thumbnail),
                            name=f"telegram-thumb-{job_id}",
                        )

                result: dict[str, Any] = {"title": title, "path": str(video_path)}
            async with self.upload_slots:
                destination = str(self.worker_settings.get("upload_destination", "telegram")).lower()
                if destination not in {"telegram", "filenext", "both"}:
                    raise RuntimeError("Invalid upload_destination setting; choose telegram, filenext, or both")
                configured_dump = self.worker_settings.get("dump_channel")
                if str(configured_dump or "").lower() == "off":
                    dump_channel = chat_id
                else:
                    dump_channel = configured_dump or os.getenv("UPLOAD_CHAT_ID") or chat_id
                    dump_channel = int(dump_channel)
                delivery_errors: list[str] = []

                # Each selected destination is attempted independently. A failure at one
                # destination must not prevent delivery to the other destination.
                if destination in ("telegram", "both"):
                    message_ids: list[int] = []
                    result["telegram_message_ids"] = message_ids
                    try:
                        # Await the connection started during download/remux. _send_telegram
                        # will then reuse the already-connected MTProto client.
                        if mtproto_warmup is not None:
                            await mtproto_warmup
                        self._active[job_id]["stage"] = "telegram_upload"
                        await status_message.edit_text(f"☁️ <b>{safe_title[:180]}</b>\nPreparing Telegram upload…")
                        telegram_parts = await self._prepare_telegram_parts(video_path, assembled, job_dir)
                        total_parts = len(telegram_parts)
                        result["telegram_parts"] = total_parts
                        for part_number, part_path in enumerate(telegram_parts, start=1):
                            part_caption = caption or title
                            if total_parts > 1:
                                part_caption = f"{part_caption}\n📦 Part {part_number}/{total_parts}"
                            part_metadata = dict(assembled)
                            if total_parts > 1:
                                part_metadata["duration"] = max(
                                    1, int(float(assembled.get("duration") or 0) *
                                           (part_path.stat().st_size / video_path.stat().st_size))
                                )
                            self._active[job_id]["stage"] = f"telegram_upload_{part_number}_of_{total_parts}"
                            self._active[job_id]["progress_text"] = (
                                f"Preparing Telegram part {part_number}/{total_parts}"
                            )
                            upload_label = (
                                f"Part {part_number}/{total_parts}" if total_parts > 1
                                else "Telegram video upload"
                            )
                            initial_upload_text = (
                                f"Uploading Telegram part {part_number}/{total_parts}…"
                                if total_parts > 1 else "Uploading video to Telegram…"
                            )
                            await status_message.edit_text(
                                f"☁️ <b>{safe_title[:160]}</b>\\n{initial_upload_text}"
                            )
                            message_id = await self._send_telegram(
                                part_path, part_caption, thumbnail if part_number == 1 else "",
                                part_metadata, int(dump_channel), status_message,
                                f"{safe_title[:110]} · {upload_label}",
                                activity=self._active[job_id],
                                thumb_task=telegram_thumb_task if part_number == 1 else None,
                            )
                            if message_id is not None:
                                message_ids.append(message_id)
                                result["telegram_message_ids"] = list(message_ids)
                                result["telegram_message_id"] = message_ids[0]
                                result["telegram_parts"] = len(message_ids)
                        result["telegram_message_ids"] = list(message_ids)
                        result["telegram_message_id"] = message_ids[0] if message_ids else None
                        result["telegram_chat_id"] = int(dump_channel)
                        await self._save_history(
                            code=code, source=source, url=url, title=title,
                            metadata=assembled, result=result, destination=destination,
                        )
                    except Exception as exc:
                        log.exception("Telegram delivery failed for %s", code)
                        result["telegram_error"] = str(exc)[:500]
                        if message_ids:
                            await self._save_history(
                                code=code, source=source, url=url, title=title,
                                metadata=assembled, result=result, destination=destination,
                            )
                        delivery_errors.append("Telegram: " + str(exc)[:250])

                if destination in ("filenext", "both"):
                    try:
                        if not self.file_next.configured:
                            raise RuntimeError("FileNext selected but FILENEXT_API_KEY(S) is not configured")
                        configured_card_chat = self.worker_settings.get("filenext_chat")
                        card_chat = chat_id if not configured_card_chat or str(configured_card_chat).lower() == "off" else int(configured_card_chat)
                        self._active[job_id]["stage"] = "filenext_upload"
                        await status_message.edit_text(f"☁️ <b>{safe_title[:180]}</b>\nUploading original video to FileNext…")
                        filenext_started = time.monotonic()
                        filenext_last_update = 0.0
                        filenext_last_bytes = 0
                        filenext_last_sample = filenext_started

                        async def filenext_progress(current: int, total: int) -> None:
                            nonlocal filenext_last_update, filenext_last_bytes, filenext_last_sample
                            now = time.monotonic()
                            if now - filenext_last_update < 3 and current < total:
                                return
                            elapsed = max(0.001, now - filenext_last_sample)
                            speed = max(0.0, (current - filenext_last_bytes) / elapsed)
                            line = self._progress_line(current, total, speed)
                            self._active[job_id]["progress_text"] = line
                            try:
                                await status_message.edit_text(
                                    f"☁️ <b>{safe_title[:150]}</b>\nFileNext upload · {line}"
                                )
                            except Exception:
                                log.debug("FileNext progress edit failed", exc_info=True)
                            filenext_last_update = now
                            filenext_last_bytes = current
                            filenext_last_sample = now

                        uploaded = await self.file_next.upload(
                            str(video_path), progress_callback=filenext_progress
                        )
                        share_url = uploaded["share_url"]
                        result["filenext_url"] = share_url
                        result["filenext_file_id"] = uploaded.get("file_id")
                        result["filenext_chat_id"] = int(card_chat)
                        await self._save_history(
                            code=code, source=source, url=url, title=title,
                            metadata=assembled, result=result, destination=destination,
                        )
                        card = (
                            '☁️ <b><a href="https://t.me/lokidevx">DEVX</a> · FILENEXT VIDEO</b>\n'
                            "━━━━━━━━━━━━━━━━━━━━\n"
                            f"🎬 {safe_title[:600]}\n"
                            f"📦 {video_path.stat().st_size / (1024 * 1024):.1f} MB\n"
                            f"🔗 {html.escape(share_url)}"
                        )
                        from aiogram.types import FSInputFile, InlineKeyboardMarkup, InlineKeyboardButton
                        card_markup = InlineKeyboardMarkup(inline_keyboard=[[
                            InlineKeyboardButton(text="▶️ Watch on FileNext", url=share_url)
                        ]])
                        if thumbnail and Path(thumbnail).is_file():
                            try:
                                sent_card = await self.bot.send_photo(
                                    int(card_chat), FSInputFile(thumbnail), caption=card,
                                    parse_mode="HTML", reply_markup=card_markup
                                )
                            except Exception:
                                # A bad/unsupported image must not prevent the FileNext
                                # link card from being posted.
                                log.warning("FileNext thumbnail post failed; sending link card without photo", exc_info=True)
                                sent_card = await self.bot.send_message(
                                    int(card_chat), card, disable_web_page_preview=False,
                                    reply_markup=card_markup
                                )
                        else:
                            log.warning("No local thumbnail file found for FileNext card: %s", thumbnail or "(empty)")
                            sent_card = await self.bot.send_message(
                                int(card_chat), card, disable_web_page_preview=False,
                                reply_markup=card_markup
                            )
                        result["filenext_card_message_id"] = sent_card.message_id
                    except Exception as exc:
                        log.exception("FileNext delivery failed for %s", code)
                        result["filenext_error"] = str(exc)[:500]
                        delivery_errors.append("FileNext: " + str(exc)[:250])

                if delivery_errors:
                    keep_job_dir = True
                    raise RuntimeError(
                        "One or more selected destinations failed. "
                        + " | ".join(delivery_errors)
                    )

            await status_message.edit_text(
                f"✅ <b>{safe_title[:180]}</b>\n"
                f"📦 {video_path.stat().st_size / (1024 * 1024):.1f} MB\n"
                f"📨 Telegram: <code>{'not selected' if not result.get('telegram_parts') else '1 video' if int(result.get('telegram_parts')) == 1 else str(result.get('telegram_parts')) + ' split parts'}</code> · "
                f"IDs: <code>{', '.join(map(str, result.get('telegram_message_ids', []))) or 'not selected'}</code>\n"
                f"🔗 FileNext: {html.escape(result.get('filenext_url') or 'not selected')}\n"
                + ("⚠️ History sync needs retry." if result.get("history_saved") is False else "🗃 History saved.")
            )
            return result
        except asyncio.CancelledError:
            if video_path is not None and video_path.is_file():
                keep_job_dir = True
            try:
                suffix = f"\nOriginal retained at: <code>{html.escape(str(video_path))}</code>" if keep_job_dir and video_path else ""
                await status_message.edit_text("🛑 <b>FetchJAV job cancelled.</b>" + suffix)
            except Exception:
                pass
            raise
        except Exception as exc:
            if video_path is not None and video_path.is_file():
                keep_job_dir = True
            log.exception("Fetch/delivery failed for %s", url)
            suffix = (
                "\n\n🗂 Original and any Telegram parts retained for retry:\n<code>"
                + html.escape(str(job_dir)) + "</code>"
            ) if keep_job_dir else ""
            await status_message.edit_text(
                "❌ <b>FetchJAV failed</b>\n<code>" + html.escape(str(exc)[:700]) + "</code>" + suffix
            )
            raise
        finally:
            if telegram_thumb_task is not None:
                if not telegram_thumb_task.done():
                    telegram_thumb_task.cancel()
                try:
                    thumb_result = await telegram_thumb_task
                    if thumb_result:
                        Path(thumb_result).unlink(missing_ok=True)
                except asyncio.CancelledError:
                    pass
                except Exception:
                    log.debug("Telegram thumbnail preparation ended during cleanup", exc_info=True)
            if mtproto_warmup is not None:
                if not mtproto_warmup.done():
                    mtproto_warmup.cancel()
                try:
                    await mtproto_warmup
                except asyncio.CancelledError:
                    pass
                except Exception:
                    # A warm-up failure is surfaced by the Telegram delivery path;
                    # consume it here too when the job failed before reaching upload.
                    log.debug("WZGram warm-up ended during job cleanup", exc_info=True)
            self._active.pop(job_id, None)
            self._reserved_urls.discard(canonical)
            if keep_job_dir:
                log.warning("Preserving failed FetchJAV job files for retry: %s", job_dir)
            else:
                shutil.rmtree(job_dir, ignore_errors=True)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.stop()
            self._client = None
