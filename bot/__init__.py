"""FetchJAV Python Telegram bot package.

Install a shared Bot API rate limiter on every aiogram Bot instance created by
this process. Keeping it here covers command handlers and pipeline notifications.
"""

from aiogram import Bot

from bot.telegram_rate_limit import TelegramRateLimitMiddleware

_original_bot_init = Bot.__init__


def _bot_init_with_rate_limit(self, *args, **kwargs):
    _original_bot_init(self, *args, **kwargs)
    # One middleware instance per Bot session; it coordinates every chat-scoped
    # send/edit call, including calls originating in background pipeline tasks.
    self.session.middleware(TelegramRateLimitMiddleware())


Bot.__init__ = _bot_init_with_rate_limit
