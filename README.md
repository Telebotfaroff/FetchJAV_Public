# FetchJAV Public

FetchJAV downloader with a Telegram bot interface. The Telegram bot currently accepts tested JableTV and MissAV video-page URLs.

## Telegram bot

The bot uses:
- grammY (Telegram Bot API) for commands, inline buttons and long polling
- The existing FetchJAV Python downloader for extraction and downloading
- WZGram (MTProto) for large Telegram video uploads with streaming metadata and thumbnails
- Two concurrent download workers and two concurrent upload workers by default, with independent limits configurable up to three each

### Commands and flow

1. Send `/start` to the bot.
2. Send one JableTV or MissAV video-page URL.
3. The bot resolves the page and displays its title and thumbnail.
4. Press **Download**.
5. The bot downloads the MP4, then delivers it to the selected destination: Telegram, FileNext, or both.
6. FileNext deliveries send a share-link card with the video thumbnail and title to the configured FileNext chat, or back to the requesting chat when no separate chat is set.
7. The bot removes local files only after every selected destination succeeds. Failed deliveries retain the original for recovery.

Commands: `/start`, `/help`, `/status`, `/settings`, `/auto`, `/stopauto`, `/cancel`.

Use `/auto` to start MissAV autopilot. It randomly chooses a page from the built-in MissAV home, actress, genre and maker listing set, scans up to page 15, checks every candidate against the private GitHub upload history, and queues up to three new videos per scanned page. `/auto status` shows whether autopilot is running and the queue load; `/stopauto` stops further scanning while already queued downloads/uploads finish. Auto mode applies backpressure when the download or upload queues reach twice their configured worker count, so it does not create an unbounded backlog. JableTV is not included in auto mode.

Use `/settings` to independently increase or decrease download and upload workers from 1 to 3, configure the Telegram dump channel, and select **Telegram**, **FileNext**, or **Both** as the upload destination. FileNext share cards can be sent to a separate chat; choose **Set FileNext chat**, send its numeric chat ID, or send `off` to fall back to the requesting chat. Choose **Set dump channel**, send its numeric `-100…` ID, and ensure the bot is an administrator with posting permission. Send `off` to return to the requesting chat. Settings are saved in `fetchjav/settings.json` in the private GitHub database and restored after restart. Telegram deliveries split videos above 1.95 GB with FFmpeg stream-copy segmentation; FileNext always receives the untouched original video as one upload, including in Both mode. The WZGram process accepts concurrent upload jobs with a hard ceiling of three; the Node queue applies the selected limit.

### Configure

Copy `.env.example` to `.env` and set:

- `BOT_TOKEN`: Telegram bot token from BotFather
- `API_ID` and `API_HASH`: Telegram API credentials for MTProto
- `UPLOAD_CHAT_ID`: optional channel/group destination; leave empty to deliver to the requesting chat
- `ALLOWED_USERS`: optional comma-separated Telegram user IDs; empty allows anyone to use the bot

Optional tuning:
- `DOWNLOAD_WORKERS=2` (1–3; default 2)
- `UPLOAD_WORKERS=2` (1–3; default 2)
- `MAX_WORKERS_PER_VIDEO=4` (1–16)
- `RESOLUTION=highest` (highest, lowest, 1080, 720, 480, 360)
- `DOWNLOAD_DIR=./downloads`

For FileNext, add one or more API keys to the private GitHub database `config/secrets.json` using `FILENEXT_API_KEY` or comma-separated `FILENEXT_API_KEYS` (or set them in `.env`). Keys are never displayed in `/settings`. The client rotates across configured keys and tracks the documented 10 GB/day and 60 requests/minute per-key limits for the current runtime. FileNext uploads always send the complete original video in one request; FetchJAV does not impose a 2 GiB limit or split FileNext uploads. Telegram splitting is independent and applies only to Telegram delivery.\n\nThe bot account must be able to post in the Telegram dump channel and the FileNext notification chat when either is a channel/group.

### Run with Docker

Build and run the Telegram bot using the dedicated Dockerfile:

```bash
docker build -f Dockerfile.telegram -t fetchjav-telegram .
docker run -d --name fetchjav-telegram --restart unless-stopped \
  --env-file .env -v fetchjav-downloads:/app/downloads fetchjav-telegram
```

### Run locally

Install Node.js 22+, Python 3.10+, FFmpeg and the dependencies:

```bash
npm install
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-docker.txt
pip install -r requirements-wzgram.txt
npm start
```

## Google Colab · Telegram bot

[![Run Telegram Bot in Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Telebotfaroff/FetchJAV_Public/blob/telegram-bot/FetchJAV_Telegram_Colab.ipynb)

Open the [Telegram bot Colab notebook](https://colab.research.google.com/github/Telebotfaroff/FetchJAV_Public/blob/telegram-bot/FetchJAV_Telegram_Colab.ipynb). It installs Node.js 22, FFmpeg, the FetchJAV Python dependencies and WZGram, then securely prompts for the GitHub token used to access the private database. Existing Telegram credentials are loaded from the private database using their existing key names.

Keep the Colab runtime connected while the bot is running. Colab is suitable for testing, not guaranteed 24/7 hosting.

## Google Colab · Headless downloader

[![Open downloader in Google Colab](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/Telebotfaroff/FetchJAV_Public/blob/main/FetchJAV_Colab.ipynb)

The original headless downloader notebook remains on the `main` branch.

## Current verified sources

- JableTV: `https://jable.tv/videos/...`
- MissAV: `https://missav.ws/...`

These are the two sources tested successfully in the current Colab workflow. Other upstream adapters are not part of the Telegram bot's accepted URL list yet.
