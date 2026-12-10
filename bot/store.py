from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote, urlsplit, urlunsplit

import aiohttp


class GitHubStore:
    """Async JSON store for the existing gitroff/Database layout."""

    def __init__(self) -> None:
        self.repo = os.getenv("GITHUB_DATA_REPO", "gitroff/Database").strip()
        self.branch = os.getenv("GITHUB_DATA_BRANCH", "main").strip()
        self.token = os.getenv("GITHUB_TOKEN", "").strip()
        self.settings_path = os.getenv("GITHUB_SETTINGS_PATH", "fetchjav/settings.json").strip("/")
        self.secrets_path = os.getenv("GITHUB_SECRETS_PATH", "config/secrets.json").strip("/")
        self.index_path = os.getenv("GITHUB_INDEX_PATH", "fetchjav/index.json").strip("/")
        self.records_dir = os.getenv("GITHUB_RECORDS_DIR", "fetchjav/records").strip("/")
        if not self.repo or "/" not in self.repo:
            raise RuntimeError("GITHUB_DATA_REPO must use owner/repository format.")
        self._write_lock = asyncio.Lock()

    def _headers(self) -> dict[str, str]:
        if not self.token:
            raise RuntimeError("GITHUB_TOKEN is required to access the private database.")
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    def _url(self, path: str) -> str:
        encoded = "/".join(quote(part, safe="") for part in path.strip("/").split("/"))
        return f"https://api.github.com/repos/{self.repo}/contents/{encoded}"

    async def _read_doc(self, session: aiohttp.ClientSession, path: str) -> tuple[Any, str | None]:
        async with session.get(self._url(path), params={"ref": self.branch}, timeout=30) as response:
            if response.status == 404:
                return None, None
            payload = await response.json(content_type=None)
            if response.status >= 400:
                raise RuntimeError(f"GitHub read failed ({response.status}) for {path}; check repository access.")
            try:
                raw = base64.b64decode(payload["content"]).decode("utf-8")
                return json.loads(raw), payload.get("sha")
            except (KeyError, ValueError, UnicodeDecodeError) as exc:
                raise RuntimeError(f"Invalid JSON file in private database: {path}") from exc

    async def read_json(self, path: str, fallback: Any = None) -> Any:
        async with aiohttp.ClientSession(headers=self._headers()) as session:
            data, _ = await self._read_doc(session, path)
            return fallback if data is None else data

    async def _put_json(self, session: aiohttp.ClientSession, path: str, value: Any,
                        message: str, sha: str | None) -> None:
        body = {
            "message": message,
            "branch": self.branch,
            "content": base64.b64encode(
                (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
            ).decode("ascii"),
        }
        if sha:
            body["sha"] = sha
        async with session.put(self._url(path), json=body, timeout=45) as response:
            if response.status not in (200, 201):
                detail = await response.text()
                raise RuntimeError(f"GitHub write failed ({response.status}) for {path}: {detail[:250]}")

    async def write_json(self, path: str, value: Any, message: str) -> None:
        async with self._write_lock:
            async with aiohttp.ClientSession(headers=self._headers()) as session:
                for attempt in range(4):
                    _, sha = await self._read_doc(session, path)
                    try:
                        await self._put_json(session, path, value, message, sha)
                        return
                    except RuntimeError as exc:
                        if "409" not in str(exc) and "422" not in str(exc):
                            raise
                        if attempt == 3:
                            raise
                        await asyncio.sleep(0.4 * (attempt + 1))

    async def load_config(self) -> dict:
        # config/bot.json belongs to another bot and is intentionally ignored.
        secrets = await self.read_json(self.secrets_path, {}) or {}
        return {"secrets": secrets, "bot": {}}

    async def save_file_next_keys(self, raw_keys: str) -> int:
        keys = list(dict.fromkeys(
            value.strip() for value in str(raw_keys or "").replace(";", ",").replace("\n", ",").split(",")
            if value.strip()
        ))
        if not keys or any(len(key) > 512 or any(ch.isspace() for ch in key) for key in keys):
            raise ValueError("Invalid FileNext API key format.")
        secrets = await self.read_json(self.secrets_path, {}) or {}
        if not isinstance(secrets, dict):
            raise RuntimeError("Private secrets document is not a JSON object.")
        secrets["FILENEXT_API_KEYS"] = keys
        for alias in ("FILENEXT_API_KEY", "FILENEXT_KEYS", "OPENFILE_API_KEY"):
            secrets.pop(alias, None)
        await self.write_json(
            self.secrets_path, secrets, "FetchJAV Python: update FileNext API credentials"
        )
        return len(keys)

    async def load_worker_settings(self) -> dict:
        data = await self.read_json(self.settings_path, {}) or {}
        quality = str(data.get("default_quality", "720")).lower()
        if quality not in {"highest", "1080", "720", "480", "360"}:
            quality = "highest"
        destination = str(data.get("upload_destination", "telegram")).lower()
        if destination not in {"telegram", "filenext", "both"}:
            destination = "telegram"
        return {
            "download_workers": max(1, min(3, int(data.get("download_workers", 1)))),
            "assembly_workers": max(1, min(3, int(data.get("assembly_workers", 1)))),
            "upload_workers": max(1, min(3, int(data.get("upload_workers", 1)))),
            "segment_workers": max(1, min(16, int(data.get("segment_workers", 8)))),
            "filenext_chunk_workers": max(1, min(8, int(data.get("filenext_chunk_workers", 6)))),
            "default_quality": quality,
            "dump_channel": data.get("dump_channel", ""),
            "upload_destination": destination,
            "filenext_chat": str(data.get("filenext_chat", "off")),
        }

    async def save_worker_settings(self, settings: dict) -> None:
        async with self._write_lock:
            async with aiohttp.ClientSession(headers=self._headers()) as session:
                current, sha = await self._read_doc(session, self.settings_path)
                current = current if isinstance(current, dict) else {}
                current.update(settings)
                await self._put_json(session, self.settings_path, current,
                                     "FetchJAV Python: update FetchJAV settings", sha)

    @staticmethod
    def canonical_url(url: str) -> str:
        parts = urlsplit(url.strip())
        return urlunsplit((parts.scheme.lower(), parts.netloc.lower(),
                           parts.path.rstrip("/"), "", ""))

    async def find_existing(self, code: str, url: str) -> dict | None:
        index = await self.read_json(self.index_path, {"schema_version": 1, "records": {}})
        records = index.get("records", {}) if isinstance(index, dict) else {}
        canonical = self.canonical_url(url)
        entry = records.get(code)
        if entry and self.canonical_url(str(entry.get("canonical_url", ""))) != canonical:
            entry = None
        if entry is None:
            entry = next((item for item in records.values()
                          if isinstance(item, dict) and self.canonical_url(str(item.get("canonical_url", ""))) == canonical), None)
        if not entry:
            return None
        path = entry.get("path")
        if not path:
            return entry
        record = await self.read_json(path, None)
        return record or entry

    async def record_upload(self, *, code: str, source: str, url: str,
                            title: str, metadata: dict, result: dict,
                            upload_destination: str) -> None:
        """Persist a record first, then publish its index entry; preserve old history."""
        canonical = self.canonical_url(url)
        safe_code = "".join(ch for ch in code.upper() if ch.isalnum() or ch == "-")[:80]
        if not safe_code:
            safe_code = "URL-" + hashlib.sha256(canonical.encode()).hexdigest()[:16].upper()
        source_key = source.lower()
        base_record_path = f"{self.records_dir}/{source_key}-{safe_code}.json"
        now = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

        async with self._write_lock:
            async with aiohttp.ClientSession(headers=self._headers()) as session:
                index = None
                index_sha = None
                for attempt in range(4):
                    index, index_sha = await self._read_doc(session, self.index_path)
                    if not isinstance(index, dict):
                        index = {"schema_version": 1, "records": {}}
                    index.setdefault("schema_version", 1)
                    index.setdefault("records", {})
                    record_path = base_record_path
                    existing, record_sha = await self._read_doc(session, record_path)
                    if isinstance(existing, dict) and self.canonical_url(str(existing.get("canonical_url", ""))) != canonical:
                        suffix = hashlib.sha256(canonical.encode()).hexdigest()[:10].upper()
                        record_path = f"{self.records_dir}/{source_key}-{safe_code}-{suffix}.json"
                        existing, record_sha = await self._read_doc(session, record_path)
                    record = existing if isinstance(existing, dict) else {}
                    index_key = safe_code
                    index_entry = index["records"].get(index_key)
                    if isinstance(index_entry, dict) and self.canonical_url(str(index_entry.get("canonical_url", ""))) not in ("", canonical):
                        index_key = f"{source.upper()}-{safe_code}"
                        collision = index["records"].get(index_key)
                        if isinstance(collision, dict) and self.canonical_url(str(collision.get("canonical_url", ""))) not in ("", canonical):
                            suffix = hashlib.sha256(canonical.encode()).hexdigest()[:10].upper()
                            index_key = f"{source.upper()}-{safe_code}-{suffix}"
                    telegram_ids = list(record.get("telegram_message_ids") or [])
                    incoming_ids = result.get("telegram_message_ids") or []
                    message_id = result.get("telegram_message_id")
                    if message_id:
                        incoming_ids = [*incoming_ids, message_id]
                    for item_id in incoming_ids:
                        if item_id and item_id not in telegram_ids:
                            telegram_ids.append(item_id)
                    filenext_urls = list(record.get("filenext_share_urls") or [])
                    if result.get("filenext_url") and result["filenext_url"] not in filenext_urls:
                        filenext_urls.append(result["filenext_url"])
                    filenext_ids = list(record.get("filenext_file_ids") or [])
                    if result.get("filenext_file_id") and result["filenext_file_id"] not in filenext_ids:
                        filenext_ids.append(result["filenext_file_id"])
                    record.update({
                        "schema_version": 1,
                        "source": source.upper(),
                        "code": safe_code,
                        "canonical_url": canonical,
                        "original_url": url,
                        "title": title,
                        "duration": int(metadata.get("duration") or 0),
                        "width": int(metadata.get("width") or 0),
                        "height": int(metadata.get("height") or 0),
                        "size_bytes": int(metadata.get("size") or metadata.get("size_bytes") or 0),
                        "upload_destination": upload_destination,
                        "telegram_part_count": max(1, len(telegram_ids)) if telegram_ids else 0,
                        "telegram_chat_id": result.get("telegram_chat_id") or record.get("telegram_chat_id"),
                        "telegram_message_id": message_id or record.get("telegram_message_id"),
                        "telegram_message_ids": telegram_ids,
                        "filenext_file_ids": filenext_ids,
                        "filenext_share_urls": filenext_urls,
                        "filenext_chat_id": result.get("filenext_chat_id") or record.get("filenext_chat_id"),
                        "uploaded_at": now,
                    })
                    try:
                        await self._put_json(session, record_path, record,
                                             "FetchJAV Python: save upload record", record_sha)
                        index["records"][index_key] = {
                            "path": record_path,
                            "source": source.upper(),
                            "canonical_url": canonical,
                            "telegram_message_id": record.get("telegram_message_id"),
                            "uploaded_at": now,
                        }
                        index["updated_at"] = now
                        await self._put_json(session, self.index_path, index,
                                             "FetchJAV Python: update upload index", index_sha)
                        return
                    except RuntimeError as exc:
                        if "409" not in str(exc) and "422" not in str(exc):
                            raise
                        if attempt == 3:
                            raise
                        await asyncio.sleep(0.5 * (attempt + 1))
