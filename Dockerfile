# FetchJAV Telegram bot — Python-only runtime
FROM python:3.11-slim

RUN apt-get update && apt-get install -y --no-install-recommends \
      ffmpeg ca-certificates git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY requirements.txt requirements-bot.txt ./
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
ENV PYTHONUNBUFFERED=1 \
    DOWNLOAD_DIR=/app/downloads \
    PYTHON=python
RUN mkdir -p /app/downloads

CMD ["python", "bot.py"]
