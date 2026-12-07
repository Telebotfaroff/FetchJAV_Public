#!/usr/bin/env python3
"""Persistent WZGram MTProto upload worker using newline-delimited JSON."""
import asyncio
import json
import os
import sys
import tempfile
import traceback
import urllib.request
from pathlib import Path
from wzgram import Client


def log(message):
    print("[WZGram] " + str(message), file=sys.stderr, flush=True)


def emit(event, **values):
    print(json.dumps({"event": event, **values}, ensure_ascii=False), flush=True)


async def progress(current, total, job_id):
    emit("progress", job_id=job_id, current=current, total=total)


def prepare_thumbnail(path):
    if not path or not os.path.isfile(path):
        return None, None
    temp_path = None
    try:
        from PIL import Image
        image = Image.open(path).convert("RGB")
        image.thumbnail((320, 320))
        handle = tempfile.NamedTemporaryFile(prefix="fetchjav-thumb-", suffix=".jpg", delete=False)
        temp_path = handle.name
        handle.close()
        image.save(temp_path, "JPEG", quality=82, optimize=True)
        if os.path.getsize(temp_path) > 200 * 1024:
            image.save(temp_path, "JPEG", quality=65, optimize=True)
        return temp_path, temp_path
    except Exception as exc:
        log("Thumbnail preparation skipped: " + str(exc))
        if temp_path:
            try: os.unlink(temp_path)
            except OSError: pass
        return None, None


async def upload_job(app, job, semaphore):
    job_id = str(job["jobId"])
    thumb_path = None
    async with semaphore:
        try:
            thumb, thumb_path = prepare_thumbnail(job.get("thumbnail"))
            sent = await app.send_video(
                chat_id=int(job["chatId"]),
                video=job["path"],
                caption=job.get("caption", ""),
                supports_streaming=True,
                duration=int(job.get("duration") or 0),
                width=int(job.get("width") or 0),
                height=int(job.get("height") or 0),
                thumb=thumb,
                progress=progress,
                progress_args=(job_id,)
            )
            emit("success", job_id=job_id,
                 message_id=getattr(sent, "id", None))
        except Exception as exc:
            log("Upload failed for " + job_id + ": " + str(exc))
            emit("failure", job_id=job_id, error=str(exc))
        finally:
            if thumb_path:
                try: os.unlink(thumb_path)
                except OSError: pass


async def main():
    required = ["API_ID", "API_HASH", "BOT_TOKEN"]
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        raise RuntimeError("Missing environment variables: " + ", ".join(missing))
    os.environ.setdefault("WZGRAM_UPLOAD_POOL_BOT", "3")
    os.environ.setdefault("WZGRAM_UPLOAD_RATE_BOT", "12")
    app = Client(
        os.environ.get("WZGRAM_SESSION_NAME", "fetchjav_wzgram"),
        api_id=int(os.environ["API_ID"]),
        api_hash=os.environ["API_HASH"],
        bot_token=os.environ["BOT_TOKEN"],
        no_updates=True
    )
    log("Connecting WZGram MTProto client…")
    await app.start()
    emit("ready")

    # The Node queue controls the selected concurrency (1–3). Keep a hard
    # ceiling here as a second safety guard, and consume stdin asynchronously
    # so one long upload never blocks dispatch of the next upload job.
    semaphore = asyncio.Semaphore(3)
    tasks = set()
    try:
        while True:
            line = await asyncio.to_thread(sys.stdin.readline)
            if not line:
                break
            if not line.strip():
                continue
            try:
                job = json.loads(line)
                task = asyncio.create_task(upload_job(app, job, semaphore))
                tasks.add(task)
                task.add_done_callback(tasks.discard)
            except Exception as exc:
                log("Invalid upload job: " + str(exc))
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
    finally:
        await app.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:
        log("FATAL: " + str(exc))
        emit("fatal", error=str(exc),
             traceback=traceback.format_exc(limit=8))
        raise
