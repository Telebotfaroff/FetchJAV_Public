from __future__ import annotations

import os
from dataclasses import dataclass


def _flatten(mapping: dict, output: dict | None = None) -> dict:
    output = output or {}
    for key, value in (mapping or {}).items():
        if isinstance(value, dict):
            _flatten(value, output)
        else:
            output[str(key).upper()] = value
    return output


def apply_private_config(config: dict) -> None:
    values = {**_flatten(config.get("bot", {})), **_flatten(config.get("secrets", {}))}
    aliases = {
        "BOT_TOKEN": ("BOT_TOKEN", "TG_BOT_TOKEN", "TELEGRAM_BOT_TOKEN"),
        "API_ID": ("API_ID", "TG_API_ID", "TELEGRAM_API_ID"),
        "API_HASH": ("API_HASH", "TG_API_HASH", "TELEGRAM_API_HASH"),
        "ALLOWED_USERS": ("ALLOWED_USERS", "TG_ADMIN_IDS", "ADMIN_IDS", "OWNER_IDS"),
        "UPLOAD_CHAT_ID": ("UPLOAD_CHAT_ID", "TG_UPLOAD_CHAT_ID", "UPLOAD_CHANNEL_ID", "CHANNEL_ID"),
        "FILENEXT_API_KEY": ("FILENEXT_API_KEY", "OPENFILE_API_KEY"),
        "FILENEXT_API_KEYS": ("FILENEXT_API_KEYS", "FILENEXT_KEYS"),
        "FILENEXT_API_BASE": ("FILENEXT_API_BASE",),
    }
    for target, names in aliases.items():
        if os.getenv(target):
            continue
        for name in names:
            value = values.get(name)
            if value not in (None, ""):
                os.environ[target] = ",".join(map(str, value)) if isinstance(value, list) else str(value)
                break


@dataclass(frozen=True)
class Settings:
    bot_token: str
    api_id: int
    api_hash: str
    allowed_users: frozenset[int]
    download_dir: str
    github_data_repo: str
    github_data_branch: str

    @classmethod
    def from_env(cls) -> "Settings":
        missing = [key for key in ("BOT_TOKEN", "API_ID", "API_HASH") if not os.getenv(key)]
        if missing:
            raise RuntimeError("Missing configuration: " + ", ".join(missing))
        users = frozenset(
            int(value.strip()) for value in os.getenv("ALLOWED_USERS", "").split(",")
            if value.strip().isdigit()
        )
        return cls(
            bot_token=os.environ["BOT_TOKEN"],
            api_id=int(os.environ["API_ID"]),
            api_hash=os.environ["API_HASH"],
            allowed_users=users,
            download_dir=os.getenv("DOWNLOAD_DIR", "./downloads"),
            github_data_repo=os.getenv("GITHUB_DATA_REPO", "gitroff/Database"),
            github_data_branch=os.getenv("GITHUB_DATA_BRANCH", "main"),
        )
