# FetchJAV Python migration

The `py` branch is a Python-only deployment track. The existing `main` branch remains unchanged.

## Runtime target

- Python 3.12
- aiogram 3 for Telegram Bot API polling
- Existing FetchJAV Python scraper modules
- Existing WZGram MTProto uploader
- FFmpeg / ffprobe supplied by the host image
- Existing private GitHub JSON database (`gitroff/Database`)

## Current migration status

- [x] Create isolated `py` branch from `main`.
- [x] Add Python bot package and configuration bootstrap.
- [x] Add async GitHub JSON-store compatibility layer.
- [x] Add Python runtime entry point and basic health commands.
- [ ] Port interactive settings and callback keyboards.
- [ ] Port MissAV listing scan, prefix search, pagination and batch selection.
- [ ] Port JableTV / MissAV inspection and quality selection.
- [ ] Port download, assembly and cancellation queues.
- [ ] Integrate WZGram uploader directly into the Python process.
- [ ] Port FileNext single/chunked uploads, routing and link cards.
- [ ] Port upload history and duplicate detection.
- [ ] Port Auto mode and live dashboards.
- [ ] Add parity tests and BotNext deployment validation.

The Python edition now has a first end-to-end `/fetch URL` path for supported JableTV and MissAV video pages: inspect, download segments, assemble MP4, and deliver through WZGram with duration/dimensions. This is an early migration milestone, not feature parity. FileNext routing, MissAV listing/search, settings UI, history/deduplication, Auto mode, and production regression tests are still pending. Do not switch production traffic until those are completed and tested.


## Validation

- Python syntax workflow: `.github/workflows/python-bot-check.yml` compiles the bot, workers, and scraper package on every push to `py`.
- The initial workflow run passed. Re-run checks after each migration batch; syntax validation does not replace live Telegram, scraper, WZGram, or FileNext integration tests.
