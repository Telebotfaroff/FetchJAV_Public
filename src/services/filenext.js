import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { Transform } from "node:stream";
import FormData from "form-data";
import { request } from "undici";

const DAILY_LIMIT_BYTES = 10 * 1024 ** 3;
const REQUESTS_PER_MINUTE = 60;
const STREAM_HIGH_WATER_MARK = 1024 * 1024;

function normalizeKeys(rawKeys) {
  return [...new Set(String(rawKeys || "").split(/[,;\r\n]+/).map(value => value.trim()).filter(Boolean))];
}

function getFormLength(form) {
  return new Promise((resolve, reject) => {
    form.getLength((error, length) => error ? reject(error) : resolve(length));
  });
}

export class FileNextError extends Error {
  constructor(message, { status = 0, code = null, retryAfter = null } = {}) {
    super(message);
    this.name = "FileNextError";
    this.status = status;
    this.code = code;
    this.retryAfter = retryAfter;
    this.retryable = status === 429 || status >= 500 || status === 0;
  }
}

export class FileNextClient {
  constructor(rawKeys = process.env.FILENEXT_API_KEYS || process.env.FILENEXT_API_KEY || "") {
    this.apiBase = (process.env.FILENEXT_API_BASE || "https://openfile.one/api/v1").replace(/\/+$/, "");
    this.keys = normalizeKeys(rawKeys);
    this.nextKey = 0;
    this.dailyUsage = new Map();
  }

  setKeys(rawKeys) {
    this.keys = normalizeKeys(rawKeys);
    this.nextKey = 0;
    this.dailyUsage.clear();
  }

  get isConfigured() { return this.keys.length > 0; }
  get keyCount() { return this.keys.length; }

  keyState(key) {
    const day = new Date().toISOString().slice(0, 10);
    const minute = Math.floor(Date.now() / 60000);
    const state = this.dailyUsage.get(key) || {
      day, bytes: 0, reservedBytes: 0, minute, requests: 0
    };
    if (state.day !== day) {
      state.day = day;
      state.bytes = 0;
      state.reservedBytes = 0;
    }
    if (state.minute !== minute) {
      state.minute = minute;
      state.requests = 0;
    }
    this.dailyUsage.set(key, state);
    return state;
  }

  reserveKey(size) {
    if (!this.keys.length) return null;
    for (let offset = 0; offset < this.keys.length; offset++) {
      const index = (this.nextKey + offset) % this.keys.length;
      const key = this.keys[index];
      const state = this.keyState(key);
      if (state.bytes + state.reservedBytes + size > DAILY_LIMIT_BYTES) continue;
      if (state.requests >= REQUESTS_PER_MINUTE) continue;

      // Advance synchronously before the network await. Concurrent uploads
      // therefore spread across keys instead of all selecting the same key.
      this.nextKey = (index + 1) % this.keys.length;
      state.requests++;
      state.reservedBytes += size;
      return { key, index, state };
    }
    return null;
  }

  releaseReservation(state, size) {
    state.reservedBytes = Math.max(0, state.reservedBytes - size);
  }

  async uploadFile(filePath, {
    fileName,
    mimeType = "application/octet-stream",
    onProgress = () => {}
  } = {}) {
    const info = await stat(filePath);
    if (!info.isFile() || info.size <= 0) {
      throw new Error("FileNext upload file is empty or unavailable.");
    }
    if (!this.keys.length) {
      throw new FileNextError("No FileNext API key configured. Add FileNext API keys in /settings.", { status: 401 });
    }

    const name = String(fileName || filePath.split(/[\\/]/).pop())
      .replace(/[\/\\\x00-\x1f\x7f]/g, "_").slice(0, 255);
    if (!name) throw new Error("Invalid FileNext filename.");

    let lastKeyError = null;
    for (let attempt = 0; attempt < this.keys.length; attempt++) {
      const reservation = this.reserveKey(info.size);
      if (!reservation) break;
      const { key, index, state } = reservation;
      const form = new FormData();
      const source = createReadStream(filePath, { highWaterMark: STREAM_HIGH_WATER_MARK });
      let sent = 0;
      let lastProgressAt = 0;
      let reservationReleased = false;
      const meter = new Transform({
        transform(chunk, encoding, callback) {
          sent += chunk.length;
          const now = Date.now();
          if (now - lastProgressAt >= 400 || sent >= info.size) {
            lastProgressAt = now;
            try { onProgress({ sent: Math.min(sent, info.size), total: info.size }); } catch {}
          }
          callback(null, chunk);
        }
      });
      source.on("error", error => meter.destroy(error));
      source.pipe(meter);
      form.append("file", meter, {
        filename: name,
        contentType: mimeType,
        knownLength: info.size
      });
      form.append("name", name);

      try {
        const contentLength = await getFormLength(form);
        const response = await request(this.apiBase + "/upload", {
          method: "POST",
          headers: {
            ...form.getHeaders(),
            "Content-Length": String(contentLength),
            Authorization: "Bearer " + key
          },
          body: form,
          headersTimeout: Number(process.env.FILENEXT_TIMEOUT_MS || 600000),
          bodyTimeout: Number(process.env.FILENEXT_TIMEOUT_MS || 600000)
        });

        const bodyText = await response.body.text();
        let payload;
        try { payload = JSON.parse(bodyText); } catch { payload = null; }

        if (response.statusCode >= 200 && response.statusCode < 300) {
          if (!payload?.file_id || !payload?.share_url) {
            throw new FileNextError(
              "FileNext returned an incomplete upload response.",
              { status: response.statusCode }
            );
          }
          this.releaseReservation(state, info.size);
          reservationReleased = true;
          state.bytes += info.size;
          onProgress({ sent: info.size, total: info.size });
          return {
            ...payload,
            size: Number(payload.size ?? info.size),
            key_index: index + 1
          };
        }

        const code = String(payload?.code || payload?.error_code || "").toLowerCase();
        const error = new FileNextError(
          payload?.error || payload?.message || payload?.code ||
            "FileNext returned HTTP " + response.statusCode,
          {
            status: response.statusCode,
            code: payload?.code || null,
            retryAfter: Number(response.headers["retry-after"]) || null
          }
        );

        // These responses reject the credential or its quota before accepting
        // the upload, so trying another configured key is safe.
        if ([401, 403, 429].includes(response.statusCode)) {
          lastKeyError = error;
          continue;
        }
        // Do not blindly replay 5xx or transport failures: the server may
        // have stored the file before the connection/response failed.
        throw error;
      } catch (error) {
        if (error instanceof FileNextError) throw error;
        const transportCode = error?.code || error?.cause?.code || null;
        const transportName = error?.name || "NetworkError";
        const detail = error?.message || String(error);
        throw new FileNextError(
          "FileNext transport failure" +
            (transportCode ? " [" + transportCode + "]" : " [" + transportName + "]") +
            ": " + detail,
          { status: 0, code: transportCode }
        );
      } finally {
        if (!reservationReleased) this.releaseReservation(state, info.size);
        if (!source.destroyed) source.destroy();
        if (!meter.destroyed) meter.destroy();
      }
    }

    throw lastKeyError || new FileNextError(
      "All FileNext API keys are at their daily quota or per-minute request limit.",
      { status: 429 }
    );
  }
}
