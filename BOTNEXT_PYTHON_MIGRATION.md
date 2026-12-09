# FetchJAV Python migration for BotNext

The `py` branch is an isolated Python deployment track. The existing `main` branch is unchanged.

## Configuration from the private GitHub repository

BotNext does not need the Telegram bot token, Telegram API credentials, channel IDs, or FileNext API keys entered individually. The bot loads them at startup from the private `gitroff/Database` repository.

### 1. BotNext environment variables

Set only these required bootstrap values in BotNext:

- `GITHUB_TOKEN` — fine-grained GitHub token with **Contents: Read and write** access to `gitroff/Database`.
- `GITHUB_DATA_REPO=gitroff/Database`
- `GITHUB_DATA_BRANCH=main`
- `GITHUB_CONFIG_PATH=fetchjav`

The GitHub token is the bootstrap credential and must remain in BotNext's secret/environment settings. Do not commit it to either repository. The bot needs write access because settings/state persistence uses the GitHub Contents API.

Optional:
- `DOWNLOAD_DIR=./downloads`
- `PYTHON=python3`
- `LOG_LEVEL=INFO`

### 2. Private repository layout

Create these files in the private database repository:

```text
gitroff/Database/
└── fetchjav/
    ├── secrets.json
    ├── bot.json
    └── settings.json
```

Use the templates in `config-templates/` as a starting point. Copy the JSON content into the corresponding files in the private repository and replace the blank/example values.

**fetchjav/secrets.json** — credentials:
- `bot_token`
- `api_id`
- `api_hash`
- `filenext_api_key` or `filenext_api_keys`
- optional `filenext_api_base`

**fetchjav/bot.json** — bot access and routing:
- `allowed_users`: array of Telegram numeric user IDs.
- `upload_chat_id`: Telegram dump channel ID.

**fetchjav/settings.json** — runtime behavior:
- `download_workers` (1–3)
- `assembly_workers` (1–3)
- `upload_workers` (1–3)
- `segment_workers` (1–16)
- `default_quality`
- `dump_channel`
- `upload_destination`: `telegram`, `filenext`, or `both`
- `filenext_chat`: destination for the FileNext link card, or `off`

The loader also supports the earlier `config/secrets.json` and `config/bot.json` locations as a fallback. New deployments should use `fetchjav/`.

### 3. Deploy on BotNext

- Repository: `Telebotfaroff/FetchJAV_Public`
- Branch: `py`
- Runtime: Python 3.12
- Install command: `pip install -r requirements-bot.txt`
- Start command: `python bot.py`

BotNext must provide `ffmpeg` and `ffprobe` on PATH for video assembly.

### 4. Security and startup behavior

- Never put the GitHub token in the public FetchJAV repository.
- Keep the database repository private.
- The GitHub token must be scoped to the database repository only.
- Missing JSON files use defaults where possible; missing required Telegram credentials stop startup with a clear configuration error.
- Configuration is loaded on process startup. Restart the BotNext service after changing credentials or bot access settings.
- Settings writes are committed back to `fetchjav/settings.json`.

## Current Python runtime

- Python 3.12 + aiogram 3 polling bot.
- Existing Python scraper modules and FetchJAV task adapter.
- WZGram MTProto delivery with streaming attributes, duration, dimensions and thumbnail.
- Async GitHub JSON configuration/settings store.
- Telegram, FileNext, or both delivery destinations.
- Per-job worker environment is isolated so concurrent tasks cannot overwrite one another's quality/segment settings.

## Commands currently implemented

- `/start`, `/help`
- `/fetch URL` — direct JableTV or MissAV video page
- `/status`
- `/settings` — currently read-only

## Important deployment checks

1. Test with one short video first. Confirm the Telegram video has a thumbnail, duration and dimensions.
2. Test FileNext routing separately if enabled.
3. Do not run the same Telegram bot token in Colab and BotNext at the same time. Stop the old polling process before starting BotNext.

## Still not at full feature parity

The Python bot is a deployable foundation, not yet a complete replacement for every Node bot feature. Interactive settings keyboards, MissAV prefix/code search and bulk listing selector, persistent upload history/duplicate checks, cancellation controls, Auto mode, and the full live batch dashboard still need to be ported and integration-tested. Keep production on the current main/Colab setup until those are verified.

## CI

`.github/workflows/python-bot-check.yml` compiles the Python bot, worker and scraper modules on pushes to `py`. A syntax pass does not prove BotNext runtime, Telegram, WZGram or FileNext connectivity.
