from __future__ import annotations

import asyncio
import base64
import json
import os
from typing import Any

import aiohttp


class GitHubStore:
    """Async JSON store compatible with the existing gitroff/Database layout."""

    def __init__(self) -> None:
        self.repo = os.getenv("GITHUB_DATA_REPO", "gitroff/Database")
        self.branch = os.getenv("GITHUB_DATA_BRANCH", "main")
        self.token = os.getenv("GITHUB_TOKEN", "")
        self._write_lock = asyncio.Lock()

    def _headers(self) -> dict[str, str]:
        if not self.token:
            raise RuntimeError("GITHUB_TOKEN is required for the private database.")
        return {
            "Authorization": f"Bearer {self.token}",
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        }

    async def read_json(self, path: str, fallback: Any = None) -> Any:
        url = f"https://api.github.com/repos/{self.repo}/contents/{path}"
        async with aiohttp.ClientSession(headers=self._headers()) as session:
            async with session.get(url, params={"ref": self.branch}, timeout=30) as response:
                if response.status == 404:
                    return fallback
                payload = await response.json(content_type=None)
                if response.status >= 400:
                    raise RuntimeError(f"GitHub read failed ({response.status}): {payload}")
                raw = base64.b64decode(payload["content"]).decode("utf-8")
                return json.loads(raw)

    async def write_json(self, path: str, value: Any, message: str) -> None:
        async with self._write_lock:
            url = f"https://api.github.com/repos/{self.repo}/contents/{path}"
            headers = self._headers()
            async with aiohttp.ClientSession(headers=headers) as session:
                async with session.get(url, params={"ref": self.branch}, timeout=30) as response:
                    current = await response.json(content_type=None) if response.status != 404 else {}
                    if response.status not in (200, 404):
                        raise RuntimeError(f"GitHub lookup failed ({response.status}): {current}")
                body = {
                    "message": message,
                    "branch": self.branch,
                    "content": base64.b64encode(
                        (json.dumps(value, ensure_ascii=False, indent=2) + "\n").encode()
                    ).decode(),
                }
                if current.get("sha"):
                    body["sha"] = current["sha"]
                async with session.put(url, json=body, timeout=30) as response:
                    result = await response.json(content_type=None)
                    if response.status >= 300:
                        raise RuntimeError(f"GitHub write failed ({response.status}): {result}")

    async def load_config(self) -> dict:
        secrets, bot = await asyncio.gather(
            self.read_json("config/secrets.json", {}),
            self.read_json("config/bot.json", {}),
        )
        return {"secrets": secrets or {}, "bot": bot or {}}

    async def load_worker_settings(self) -> dict:
        data = await self.read_json("fetchjav/settings.json", {}) or {}
        return {
            "download_workers": max(1, min(3, int(data.get("download_workers", 2)))),
            "assembly_workers": max(1, min(3, int(data.get("assembly_workers", 1)))),
            "upload_workers": max(1, min(3, int(data.get("upload_workers", 2)))),
            "segment_workers": max(1, min(16, int(data.get("segment_workers", 4)))),
            "filenext_chunk_workers": max(1, min(8, int(data.get("filenext_chunk_workers", 6)))),
            "default_quality": data.get("default_quality", "highest"),
            "dump_channel": data.get("dump_channel") or os.getenv("UPLOAD_CHAT_ID", ""),
            "upload_destination": data.get("upload_destination", "telegram"),
            "filenext_chat": data.get("filenext_chat", "off"),
        }

    async def save_worker_settings(self, settings: dict) -> None:
        current = await self.read_json("fetchjav/settings.json", {}) or {}
        current.update(settings)
        await self.write_json("fetchjav/settings.json", current, "FetchJAV Python: update worker settings")
