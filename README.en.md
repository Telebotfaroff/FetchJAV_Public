# FetchJAV — Python Telegram Bot

This branch (`py`) is the Python-only BotNext deployment. The Node.js bot runtime has been removed from this branch; `main` remains unchanged.

See [README.md](README.md) for the complete BotNext deployment guide, private GitHub database setup, commands, channels, and runtime configuration.

Quick start:
- Python 3.12
- Install: `pip install -r requirements.txt`
- Start: `python bot.py`
- BotNext branch: `py`

The bot requires `ffmpeg` and `ffprobe` on PATH. Set `GITHUB_TOKEN` as a BotNext secret with Contents read/write access to the private `gitroff/Database` repository.
