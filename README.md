# FetchJAV — Python Telegram Bot

This is the Python-only BotNext deployment branch. The unused Node.js bot source and manifest have been removed from this branch; the existing `main` branch is unchanged. BotNext runs only the Python entry point.

## Features

- Telegram bot using aiogram 3 and long polling.
- JableTV and MissAV direct video-page downloads.
- MissAV code/prefix search with paginated results.
- MissAV listing scan with individual download and multi-select/bulk queue actions.
- FetchJAV's Python M3U8 downloader for inspect, segment download and MP4 assembly.
- WZGram MTProto Telegram video upload with thumbnail, duration, dimensions and streaming metadata.
- Telegram dump channel plus a separate FileNext share-card destination.
- FileNext direct upload for smaller files and signed multipart upload for larger files.
- Duplicate detection against the existing private GitHub upload index.
- Persistent upload records written to the existing database schema.
- Live controls for delivery destination, quality, download/assembly/upload workers, segment workers and FileNext chunk workers.
- Bounded pending queue and temporary-file cleanup.
- MissAV Auto mode with randomized listing scans, duplicate checks and queue backpressure.

## Commands

- `/start` — Start page.
- `/fetch URL` — Fetch one JableTV or MissAV video page.
- `/search CODE` — Search MissAV by a code or prefix (for example `ABF-399` or `ABF`).
- `/browse URL` — Scan a MissAV listing URL and choose videos to queue.
- `/status` — Runtime worker and active-job status.
- `/cancel` — Cancel this chat's active/queued jobs.
- `/auto` — Start randomized MissAV Auto mode; `/auto status` shows progress.
- `/stopauto` — Stop further scans while queued jobs finish.
- `/settings` — Change delivery, quality and worker limits.
- `/setdumpchannel -100…` — Set the Telegram video dump channel; use `off` to deliver to the requesting chat.
- `/setfilenextchat -100…` — Set the channel where FileNext link cards are posted. The bot must be an administrator there. Use `off` to post cards in the requesting chat.
- `/help` — Command help.

The Telegram dump destination is read from `dump_channel` in `fetchjav/settings.json` (or `UPLOAD_CHAT_ID`) and can be changed with `/setdumpchannel`. FileNext cards use `filenext_chat`; `off` means the requesting chat.

## Existing private database layout

The bot uses the supplied `gitroff/Database` repository without creating a new layout:

- `config/secrets.json` — Telegram and FileNext credentials/admin IDs.
- `fetchjav/settings.json` — FetchJAV worker and delivery settings.
- `fetchjav/index.json` — Existing code-to-record index.
- `fetchjav/records/*.json` — Individual upload records.

After each successful destination upload, the bot saves the matching record and index entry. For a Both delivery, it saves Telegram success before attempting FileNext so a later FileNext failure does not lose the Telegram history entry.

The root `config/bot.json` is not read because it belongs to another bot.

## BotNext deployment

- Repository: `Telebotfaroff/FetchJAV_Public`
- Branch: `py`
- Runtime: Python 3.11
- Install command: `pip install -r requirements.txt`
- Start command: `python bot.py`

The root `requirements.txt` installs `requirements-bot.txt`. FFmpeg and FFprobe must be available on PATH. The included Python Dockerfile installs them.

### Required BotNext secrets/environment

```env
GITHUB_TOKEN=
GITHUB_DATA_REPO=gitroff/Database
GITHUB_DATA_BRANCH=main
GITHUB_SECRETS_PATH=config/secrets.json
GITHUB_SETTINGS_PATH=fetchjav/settings.json
GITHUB_INDEX_PATH=fetchjav/index.json
GITHUB_RECORDS_DIR=fetchjav/records
```

Create a fine-grained GitHub token scoped only to `gitroff/Database` with **Contents: Read and write**. Keep the token in BotNext's secret settings; it must not be committed to either repository.

The bot loads these values from `config/secrets.json` (recognized aliases include `TG_BOT_TOKEN`, `TG_API_ID`, `TG_API_HASH`, `TG_ADMIN_IDS`, and `FILENEXT_API_KEYS`). Do not copy credential values into this public repository.

### Optional tuning

- `DOWNLOAD_DIR=./downloads`
- `MAX_PENDING_JOBS=10` (1–50)
- `AUTO_SCAN_INTERVAL_SECONDS=60`
- `FILENEXT_CHUNK_WORKERS=6`
- `FILENEXT_API_BASE=https://openfile.one/api/v1`
- `FILENEXT_TIMEOUT_SECONDS=900`
- `LOG_LEVEL=INFO`

Worker counts and quality are loaded from `fetchjav/settings.json` and can be changed in `/settings`.

## Important deployment notes

- Stop the Colab bot before starting BotNext with the same Telegram bot token; Telegram long polling must have one active consumer.
- Keep the bot restricted with `TG_ADMIN_IDS` / `ALLOWED_USERS`. If no allowed-user IDs are configured, access is denied by default. Set `ALLOW_PUBLIC_ACCESS=true` only if public access is intentional.
- The original live batch dashboard is not yet ported. Auto mode scans the built-in MissAV listings with a 15-page scan limit and queues up to three new videos per cycle.
- GitHub Actions checks install dependencies, import the bot/scraper runtime, compile Python modules, and run core regression tests.
- FileNext and WZGram still require a live end-to-end test with your actual BotNext secrets and Telegram channels. CI cannot validate external account credentials or upload permissions.
