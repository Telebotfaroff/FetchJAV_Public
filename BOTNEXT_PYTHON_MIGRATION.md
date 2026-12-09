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

The initial entry point intentionally reports that production download handlers are not yet migrated. Do not deploy this branch for production until the remaining items are complete.
