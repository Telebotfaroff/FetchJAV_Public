# FetchJAV Python migration — BotNext

The Python deployment lives on branch `py`. The existing `main` branch is untouched.

## Uses your existing private Database repository

The supplied `gitroff/Database` archive already has the correct data files. No new `fetchjav/secrets.json` or `fetchjav/bot.json` is required.

The Python bot reads:
- `config/secrets.json` — shared credentials and Telegram admin IDs.
- `fetchjav/settings.json` — FetchJAV worker and delivery settings.
- `fetchjav/index.json` and `fetchjav/records/*` — existing FetchJAV upload index/history. The Python bot checks this index before download and writes successful delivery records after Telegram/FileNext uploads.

The root `config/bot.json` is the TMJDLC worker configuration, so FetchJAV deliberately does not treat it as its own bot settings file.

## BotNext environment

Set these values in BotNext's environment/secret settings:

```env
GITHUB_TOKEN=
GITHUB_DATA_REPO=gitroff/Database
GITHUB_DATA_BRANCH=main
GITHUB_SECRETS_PATH=config/secrets.json
GITHUB_SETTINGS_PATH=fetchjav/settings.json
```

Create a fine-grained GitHub token limited to the private `gitroff/Database` repository with **Contents: Read and write** permission. Read access loads configuration; write access is needed when FetchJAV saves settings. Keep this bootstrap token in BotNext, never in the public FetchJAV repository or in the private file it unlocks.

## Existing JSON keys recognized

From `config/secrets.json`:
- `TG_BOT_TOKEN` → Telegram bot token
- `TG_API_ID` → Telegram API ID
- `TG_API_HASH` → Telegram API hash
- `TG_ADMIN_IDS` → allowed Telegram user IDs
- `FILENEXT_API_KEYS` → FileNext API key pool

From `fetchjav/settings.json`:
- `download_workers`, `assembly_workers`, `upload_workers`
- `segment_workers`, `filenext_chunk_workers`
- `default_quality`, `dump_channel`, `upload_destination`, `filenext_chat`

The settings loader preserves the existing values and clamps worker counts to supported limits.

## Deploy

- Repository: `Telebotfaroff/FetchJAV_Public`
- Branch: `py`
- Runtime: Python 3.12
- Install: `pip install -r requirements-bot.txt`
- Start: `python bot.py`
- Default dependency file: `requirements.txt` (includes `requirements-bot.txt`)
- Worker process definition: `Procfile` (`worker: python bot.py`)

BotNext must have `ffmpeg` and `ffprobe` available on PATH for media assembly.

## Important

- Stop the Colab polling process before starting BotNext with the same Telegram token.
- Test with one short video first and verify the Telegram thumbnail, duration and streaming metadata.
- The Python branch now includes direct URL fetch, MissAV code/prefix search, paginated listing results, individual downloads, multi-select/bulk queueing, duplicate checks, persistent upload history, separate Telegram dump and FileNext card destinations, and configurable download/assembly/upload worker limits from the private settings file. The original live batch dashboard is not yet ported. Auto mode scans the built-in MissAV listings (up to 15 pages per cycle) and queues up to three new videos per cycle. `/cancel` cancels this chat's active/queued jobs and stops Auto mode. The Python settings panel can change delivery destination, quality, and worker limits live. Use `/setdumpchannel -100…` to set the Telegram video dump channel and `/setfilenextchat -100…` to set the separate FileNext card channel; `off` sends the card back to the requesting chat. FileNext and WZGram must still pass live end-to-end tests with your credentials before this can be called production-verified.
