# FetchJAV Python migration for BotNext

The `py` branch is an isolated Python deployment track. The existing `main` branch is unchanged.

## Current Python runtime

- Python 3.12 + aiogram 3 polling bot.
- Existing Python scraper modules and FetchJAV task adapter.
- WZGram MTProto delivery with streaming attributes, duration, dimensions and thumbnail.
- Async GitHub JSON configuration/settings store.
- Telegram, FileNext, or both delivery destinations.
- FileNext direct upload for files up to 90 MiB and signed multipart upload for larger files.
- Per-job worker environment is isolated so concurrent tasks cannot overwrite one another's quality/segment settings.

## BotNext launch settings

- Repository: `Telebotfaroff/FetchJAV_Public`
- Branch: `py`
- Runtime: Python 3.12
- Install command: `pip install -r requirements-bot.txt`
- Start command: `python bot.py`

Required environment variables:
- `BOT_TOKEN`
- `API_ID`
- `API_HASH`
- `GITHUB_TOKEN` — token with read/write access to the private JSON database repo.
- `GITHUB_DATA_REPO=gitroff/Database` (unless your database repo differs)
- `GITHUB_DATA_BRANCH=main`

Recommended variables:
- `DOWNLOAD_DIR=./downloads`
- `PYTHON=python3`
- `UPLOAD_CHAT_ID=-100...` — Telegram dump channel; bot/MTProto account must be able to post there.
- `ALLOWED_USERS=123456789` — comma-separated Telegram user IDs. Leave blank only if the bot should accept requests from everyone.
- `FILENEXT_API_KEYS=key1,key2` and `FILENEXT_API_BASE=https://openfile.one/api/v1` when FileNext is enabled.

The private database must contain `config/secrets.json`, `config/bot.json`, and/or `fetchjav/settings.json` as applicable. Worker settings support `download_workers` (1–3), `upload_workers` (1–3), `segment_workers` (1–16), `default_quality`, `dump_channel`, `upload_destination` (`telegram`, `filenext`, or `both`), and `filenext_chat`.

## Commands currently implemented

- `/start`, `/help`
- `/fetch URL` — direct JableTV or MissAV video page
- `/status`
- `/settings` — currently read-only

## Important deployment checks

1. BotNext must provide `ffmpeg` and `ffprobe` on PATH. The scraper needs them to assemble the downloaded segments into an MP4.
2. The GitHub token must be able to read and update the private database repository.
3. The Telegram bot token must be valid. The bot must be able to post to the dump channel and FileNext card channel.
4. Do not run the same `BOT_TOKEN` in Colab and BotNext at the same time. Stop the old polling process before starting the BotNext instance.
5. Test with one short video first. Confirm the Telegram video has a thumbnail, duration and dimensions, then test FileNext routing separately.

## Still not at full feature parity

The Python bot is a deployable foundation, not yet a complete replacement for every Node bot feature. Interactive settings keyboards, MissAV prefix/code search and bulk listing selector, persistent upload history/duplicate checks, cancellation controls, Auto mode, and the full live batch dashboard still need to be ported and integration-tested. Keep production on the current main/Colab setup until those are verified.

## CI

`.github/workflows/python-bot-check.yml` compiles the Python bot, worker and scraper modules on pushes to `py`. A syntax pass does not prove BotNext runtime, Telegram, WZGram or FileNext connectivity.
