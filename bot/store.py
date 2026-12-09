from __future__ import annotations

import asyncio
import base64
import json
import os
from typing import Any
from urllib.parse import quote

import aiohttp


class GitHubStore:
    """Async JSON config/state store for the existing gitroff/Database layout."""

    def __init__(self) -> None:
        self.repo = os.getenv("GITHUB_DATA_REPO", "gitroff/Database").strip()
        self.branch = os.getenv("GITHUB_DATA_BRANCH", "main").strip()
        self.token = os.getenv("GITHUB_TOKEN", "").strip()
        self.settings_path = os.getenv("GITHUB_SETTINGS_PATH", "fetchjav/settings.json").strip("/")
        self.secrets_path = os.getenv("GITHUB_SECRETS_PATH", "config/secrets.json").strip("/")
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

    async def read_json(self, path: str, fallback: Any = None) -> Any:
        async with aiohttp.ClientSession(headers=self._headers()) as session:
            async with session.get(
                self._url(path), params={"ref": self.branch}, timeout=30
            ) as response:
                if response.status == 404:
                    return fallback
                payload = await response.json(content_type=None)
                if response.status >= 400:
                    raise RuntimeError(
                        f"GitHub read failed ({response.status}) for {path}; check repository access."
                    )
                try:
                    raw = base64.b64decode(payload["content"]).decode("utf-8")
                    return json.loads(raw)
                except (KeyError, ValueError, UnicodeDecodeError) as exc:
                    raise RuntimeError(f"Invalid JSON file in private config repo: {path}") from exc

    async def write_json(self, path: str, value: Any, message: str) -> None:
        async with self._write_lock:
            url = self._url(path)
            async with aiohttp.ClientSession(headers=self._headers()) as session:
                async with session.get(url, params={"ref": self.branch}, timeout=30) as response:
                    current = await response.json(content_type=None) if response.status != 404 else {}
                    if response.status not in (200, 404):
                        raise RuntimeError(f"GitHub lookup failed ({response.status}) for {path}.")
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
                    if response.status >= 300:
                        raise RuntimeError(
                            f"GitHub write failed ({response.status}); check token Contents permissions."
                        )

    async def load_config(self) -> dict:
        # The supplied Database repo stores credentials in config/secrets.json.
        # config/bot.json belongs to the TMJDLC worker and is deliberately not
        # interpreted as FetchJAV bot configuration.
        secrets = await self.read_json(self.secrets_path, {}) or {}
        return {"secrets": secrets, "bot": {}}

    async def load_worker_settings(self) -> dict:
        data = await self.read_json(self.settings_path, {}) or {}
        return {
            "download_workers": max(1, min(3, int(data.get("download_workers", 1)))),
            "assembly_workers": max(1, min(3, int(data.get("assembly_workers", 1)))),
            "upload_workers": max(1, min(3, int(data.get("upload_workers", 1)))),
            "segment_workers": max(1, min(16, int(data.get("segment_workers", 8)))),
            "filenext_chunk_workers": max(1, min(8, int(data.get("filenext_chunk_workers", 6)))),
            "default_quality": str(data.get("default_quality", "720")),
            "dump_channel": data.get("dump_channel", ""),
            "upload_destination": str(data.get("upload_destination", "telegram")),
            "filenext_chat": str(data.get("filenext_chat", "off")),
        }

    async def save_worker_settings(self, settings: dict) -> None:
        current = await self.read_json(self.settings_path, {}) or {}
        current.update(settings)
        await self.write_json(
            self.settings_path, current, "FetchJAV Python: update FetchJAV settings"
        )
