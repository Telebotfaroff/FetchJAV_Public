from __future__ import annotations

import asyncio
import mimetypes
import os
from pathlib import Path

import aiohttp


class FileNextError(RuntimeError):
    pass


class FileNextClient:
    """Async FileNext uploader supporting direct and signed multipart uploads."""

    def __init__(self, chunk_workers: int | None = None) -> None:
        self.base = os.getenv("FILENEXT_API_BASE", "https://openfile.one/api/v1").rstrip("/")
        raw = os.getenv("FILENEXT_API_KEYS") or os.getenv("FILENEXT_API_KEY", "")
        self.keys = list(dict.fromkeys(x.strip() for x in raw.replace(";", ",").split(",") if x.strip()))
        self.timeout = aiohttp.ClientTimeout(total=float(os.getenv("FILENEXT_TIMEOUT_SECONDS", "900")))
        self.chunk_workers = max(1, min(8, int(chunk_workers or os.getenv("FILENEXT_CHUNK_WORKERS", "4"))))

    def set_keys(self, raw_keys: str) -> None:
        self.keys = list(dict.fromkeys(
            value.strip()
            for value in str(raw_keys or "").replace(";", ",").replace("\n", ",").split(",")
            if value.strip()
        ))

    @property
    def configured(self) -> bool:
        return bool(self.keys)

    async def _json(self, session, path, key, *, method="POST", payload=None):
        async with session.request(method, self.base + path,
                                   headers={"Authorization": f"Bearer {key}"},
                                   json=payload, timeout=self.timeout) as response:
            try:
                data = await response.json(content_type=None)
            except Exception:
                data = {"message": (await response.text())[:500]}
            if not isinstance(data, dict):
                data = {"message": str(data)[:500]}
            if response.status < 200 or response.status >= 300:
                raise FileNextError(data.get("error") or data.get("message") or f"FileNext HTTP {response.status}")
            return data

    async def upload(self, file_path: str, progress_callback=None) -> dict:
        path = Path(file_path)
        size = path.stat().st_size
        if size <= 0:
            raise FileNextError("Upload file is empty")
        if not self.keys:
            raise FileNextError("FileNext API key is not configured")
        name = path.name[:255]
        mime = mimetypes.guess_type(name)[0] or "application/octet-stream"
        last_error = None
        for key in self.keys:
            try:
                async with aiohttp.ClientSession() as session:
                    if size <= 90 * 1024 * 1024:
                        form = aiohttp.FormData()
                        form.add_field("name", name)
                        with path.open("rb") as handle:
                            form.add_field("file", handle, filename=name, content_type=mime)
                            async with session.post(self.base + "/upload", data=form,
                                headers={"Authorization": f"Bearer {key}"}, timeout=self.timeout) as response:
                                try:
                                    data = await response.json(content_type=None)
                                except Exception:
                                    data = {"message": (await response.text())[:500]}
                                if not isinstance(data, dict):
                                    raise FileNextError("FileNext returned an invalid upload response")
                                if response.status < 200 or response.status >= 300:
                                    raise FileNextError(data.get("error") or data.get("message") or f"FileNext HTTP {response.status}")
                        if not data.get("file_id") or not data.get("share_url"):
                            raise FileNextError("FileNext did not return a file ID and share URL")
                        return data
                    return await self._chunked(session, path, key, name, mime, size, progress_callback)
            except FileNextError as exc:
                last_error = exc
                if any(code in str(exc).lower() for code in ("401", "403", "429")):
                    continue
                raise
        raise last_error or FileNextError("All FileNext API keys failed")

    async def _chunked(self, session, path, key, name, mime, size, progress_callback=None):
        started = await self._json(session, "/uploads", key,
                                   payload={"name": name, "size": size, "mime": mime})
        upload_id = started.get("upload_id")
        part_size = int(started.get("part_size") or 0)
        part_count = int(started.get("part_count") or 0)
        if not upload_id or part_size <= 0 or part_count <= 0:
            raise FileNextError("FileNext returned invalid multipart upload details")
        urls = {int(p["part_number"]): p["url"] for p in started.get("parts", []) if p.get("url")}
        url_lock = asyncio.Lock()
        sent = 0
        lock = asyncio.Lock()
        next_part = 1
        failure = None

        async def signed_url(number):
            async with url_lock:
                if number not in urls:
                    numbers = list(range(number, min(part_count, number + 99) + 1))
                    payload = await self._json(session, f"/uploads/{upload_id}/parts", key,
                                               payload={"part_numbers": numbers})
                    for part in payload.get("parts", []):
                        urls[int(part["part_number"])] = part["url"]
                if number not in urls:
                    raise FileNextError(f"Missing signed URL for part {number}")
                return urls[number]

        async def worker():
            nonlocal next_part, sent, failure
            while failure is None:
                async with lock:
                    number = next_part
                    next_part += 1
                if number > part_count:
                    return
                offset = (number - 1) * part_size
                length = min(part_size, size - offset)
                with path.open("rb") as handle:
                    handle.seek(offset)
                    chunk = handle.read(length)
                if len(chunk) != length:
                    failure = FileNextError(f"Could not read upload part {number}")
                    return
                last = None
                for attempt in range(6):
                    try:
                        async with session.put(await signed_url(number), data=chunk,
                            headers={"Content-Length": str(length)}, timeout=self.timeout) as response:
                            if response.status < 200 or response.status >= 300:
                                raise FileNextError(f"FileNext part {number}: HTTP {response.status}")
                            await response.read()
                        async with lock:
                            sent += length
                            sent_now = sent
                        if progress_callback is not None:
                            try:
                                update = progress_callback(sent_now, size)
                                if asyncio.iscoroutine(update):
                                    await update
                            except Exception:
                                pass
                        last = None
                        break
                    except Exception as exc:
                        last = exc
                        urls.pop(number, None)
                        if attempt < 5:
                            await asyncio.sleep(min(20, 1.5 * (2 ** attempt)))
                if last:
                    failure = last
                    return

        results = await asyncio.gather(
            *(worker() for _ in range(min(self.chunk_workers, part_count))),
            return_exceptions=True,
        )
        worker_error = failure or next((item for item in results if isinstance(item, Exception)), None)
        if worker_error:
            raise FileNextError(str(worker_error))
        completed = await self._json(session, f"/uploads/{upload_id}/complete", key)
        if not completed.get("file_id") or not completed.get("share_url"):
            raise FileNextError("FileNext completion did not return a file ID and share URL")
        return completed
