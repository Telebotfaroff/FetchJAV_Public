"""BotNext-friendly Python entry point for FetchJAV."""
import asyncio

from bot.main import main


if __name__ == "__main__":
    asyncio.run(main())
