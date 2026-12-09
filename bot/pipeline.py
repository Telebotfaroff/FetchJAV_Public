from __future__ import annotations

import asyncio
import json
import logging
import os
import shutil
import tempfile
from pathlib import Path
from typing import Any

from wzgram import Client

log = logging.getLogger("fetchjav.pipeline")


class FetchPipeline:
    """Python-native inspect → download → assemble → WZGram delivery pipeline."""

    def __init__(self, settings, worker_settings: dict[str, Any]):
        self.settings = settings
        self.worker_settings = worker_settings
        self.root = Path(__file__).resolve().parent.parent
        self.storage = Path(settings.download_dir).resolve()
        self.storage.mkdir(parents=True, exist_ok=True)
        self.download_slots = asyncio.Semaphore(worker_settings["download_workers"])
        self.upload_slots = asyncio.Semaphore(worker_settings["upload_workers"])
        self._active: dict[str, dict[str, Any]] = {}
        self._client: Client | None = None
        self._client_lock = asyncio.Lock()

    @property
    def active_count(self) -> int:
        return len(self._active)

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

    async def _worker(self, mode: str, url: str, directory: Path) -> dict[str, Any]:
        process = await asyncio.create_subprocess_exec(
            os.getenv("PYTHON", "python3"),
            "-u",
            str(self.root / "worker" / "fetchjav_task.py"),
            mode,
            url,
            str(directory),
            cwd=str(self.root),
            env={**os.environ, "PYTHONUNBUFFERED": "1"},
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        events: list[dict[str, Any]] = []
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
                events.append(event)
                if event.get("event") == "error":
                    raise RuntimeError(event.get("message", "Fetch worker failed"))
            code = await process.wait()
            if code:
                raise RuntimeError(f"Fetch worker exited with code {code}")
            result = next((e for e in reversed(events) if e.get("event") == "result"), None)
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

    async def fetch_and_deliver(self, *, url: str, chat_id: int, status_message, caption: str = "") -> dict[str, Any]:
        job_id = f"{chat_id}:{asyncio.get_running_loop().time():.6f}"
        job_dir = self.storage / job_id.replace(":", "_")
        job_dir.mkdir(parents=True, exist_ok=True)
        self._active[job_id] = {"url": url, "stage": "queued", "directory": str(job_dir)}
        try:
            async with self.download_slots:
                self._active[job_id]["stage"] = "inspecting"
                await status_message.edit_text("🔎 <b>FETCHJAV</b>\nInspecting video page…")
                info = await self._worker("inspect", url, job_dir)
                title = str(info.get("title") or "FetchJAV video")
                thumbnail = str(info.get("thumbnail") or "")
                quality = str(self.worker_settings.get("default_quality", "highest"))
                os.environ["RESOLUTION"] = quality
                os.environ["MAX_WORKERS_PER_VIDEO"] = str(self.worker_settings.get("segment_workers", 4))

                self._active[job_id]["stage"] = "downloading"
                await status_message.edit_text(
                    f"⬇️ <b>{title[:180]}</b>\nDownloading video segments…"
                )
                await self._worker("download", url, job_dir)

                self._active[job_id]["stage"] = "assembling"
                await status_message.edit_text(
                    f"🧩 <b>{title[:180]}</b>\nDownload complete. Assembling MP4…"
                )
                assembled = await self._worker("assemble", url, job_dir)
                video_path = Path(str(assembled.get("path", ""))).resolve()
                if not video_path.is_file() or video_path.stat().st_size <= 0:
                    raise RuntimeError("Assembly did not produce a valid video file")

            async with self.upload_slots:
                self._active[job_id]["stage"] = "uploading"
                await status_message.edit_text(
                    f"☁️ <b>{title[:180]}</b>\nUploading to Telegram…"
                )
                client = await self._wzgram()
                thumb_path = None
                thumb = None
                if thumbnail and Path(thumbnail).is_file():
                    try:
                        from PIL import Image
                        image = Image.open(thumbnail).convert("RGB")
                        image.thumbnail((320, 320))
                        handle = tempfile.NamedTemporaryFile(prefix="fetchjav-thumb-", suffix=".jpg", delete=False)
                        thumb_path = handle.name
                        handle.close()
                        image.save(thumb_path, "JPEG", quality=82, optimize=True)
                        thumb = thumb_path
                    except Exception:
                        log.exception("Thumbnail preparation failed; uploading without thumbnail")
                try:
                    sent = await client.send_video(
                    chat_id=int(self.worker_settings.get("dump_channel") or chat_id),
                    video=str(video_path),
                    caption=(caption or title)[:1024],
                    supports_streaming=True,
                    duration=int(assembled.get("duration") or 0),
                    width=int(assembled.get("width") or 0),
                    height=int(assembled.get("height") or 0),
                    thumb=thumb,
                    )
                finally:
                    if thumb_path:
                        Path(thumb_path).unlink(missing_ok=True)
                message_id = getattr(sent, "id", None)
                await status_message.edit_text(
                    f"✅ <b>{title[:180]}</b>\n"
                    f"📦 {video_path.stat().st_size / (1024 * 1024):.1f} MB\n"
                    f"📨 Telegram message: <code>{message_id or 'sent'}</code>"
                )
                return {"title": title, "path": str(video_path), "message_id": message_id}
        except Exception as exc:
            log.exception("Fetch/delivery failed for %s", url)
            await status_message.edit_text(
                "❌ <b>FetchJAV failed</b>\n<code>" + str(exc)[:700] + "</code>"
            )
            raise
        finally:
            self._active.pop(job_id, None)
            # Remove the per-job working directory after successful or failed delivery.
            shutil.rmtree(job_dir, ignore_errors=True)

    async def close(self) -> None:
        if self._client is not None:
            await self._client.stop()
            self._client = None
