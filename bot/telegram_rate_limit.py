from __future__ import annotations

import asyncio
import logging
import time
from collections import defaultdict

from aiogram.client.session.middlewares.base import BaseRequestMiddleware
from aiogram.exceptions import TelegramRetryAfter

log = logging.getLogger("fetchjav.telegram")


class TelegramRateLimitMiddleware(BaseRequestMiddleware):
    """Serialize chat-scoped Bot API calls and honor Telegram flood-control windows."""

    def __init__(self) -> None:
        self._locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)
        self._cooldowns: dict[int, float] = {}
        self._last_request: dict[int, float] = {}

    @staticmethod
    def _chat_id(method) -> int | None:
        value = getattr(method, "chat_id", None)
        if value is None:
            return None
        try:
            return int(value)
        except (TypeError, ValueError):
            return None

    async def __call__(self, make_request, bot, method):
        chat_id = self._chat_id(method)
        if chat_id is None:
            return await make_request(bot, method)

        async with self._locks[chat_id]:
            for attempt in range(4):
                now = time.monotonic()
                wait_until = self._cooldowns.get(chat_id, 0.0)
                if wait_until > now:
                    delay = wait_until - now
                    log.warning("Telegram chat %s is cooling down for %.1fs", chat_id, delay)
                    await asyncio.sleep(delay)

                # Conservative per-chat spacing prevents bursts of edits/messages from
                # concurrent download and Autopilot tasks.
                elapsed = time.monotonic() - self._last_request.get(chat_id, 0.0)
                if elapsed < 1.05:
                    await asyncio.sleep(1.05 - elapsed)

                try:
                    result = await make_request(bot, method)
                    self._last_request[chat_id] = time.monotonic()
                    self._cooldowns.pop(chat_id, None)
                    return result
                except TelegramRetryAfter as exc:
                    retry_after = max(1, int(exc.retry_after))
                    self._cooldowns[chat_id] = time.monotonic() + retry_after + 1
                    self._last_request[chat_id] = time.monotonic()
                    log.error(
                        "Telegram flood control for chat %s on %s; pausing this chat for %ss (attempt %s/4)",
                        chat_id, getattr(method, "__api_method__", type(method).__name__),
                        retry_after, attempt + 1,
                    )
                    if attempt == 3:
                        raise
                    await asyncio.sleep(retry_after + 1)

            raise RuntimeError("Telegram rate-limit retry loop exited unexpectedly")
