import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import FormData from "form-data";
import { request } from "undici";

const DAILY_LIMIT_BYTES = 10 * 1024 ** 3;

export class FileNextError extends Error {
  constructor(message, { status = 0, code = null, retryAfter = null } = {}) {
    super(message);
    this.name = "FileNextError";
    this.status = status;
    this.code = code;
    this.retryAfter = retryAfter;
    this.retryable = status === 429 || status === 503 || status >= 500 || status === 0;
  }
}

export class FileNextClient {
  constructor(rawKeys = process.env.FILENEXT_API_KEYS || process.env.FILENEXT_API_KEY || "") {
    this.apiBase = process.env.FILENEXT_API_BASE || "https://openfile.one/api/v1";
    this.keys = [...new Set(String(rawKeys).split(/[,;\r\n]+/).map(value => value.trim()).filter(Boolean))];
    this.nextKey = 0;
    this.dailyUsage = new Map();
  }

  setKeys(rawKeys) {
    this.keys = [...new Set(String(rawKeys || "").split(/[,;\\r\\n]+/).map(value => value.trim()).filter(Boolean))];
    this.nextKey = 0;
    this.dailyUsage.clear();
  }

  get isConfigured() { return this.keys.length > 0; }
  get keyCount() { return this.keys.length; }

  keyState(key) {
    const day = new Date().toISOString().slice(0, 10);
    const minute = Math.floor(Date.now() / 60000);
    const state = this.dailyUsage.get(key) || { day, bytes: 0, minute, requests: 0 };
    if (state.day !== day) { state.day = day; state.bytes = 0; }
    if (state.minute !== minute) { state.minute = minute; state.requests = 0; }
    this.dailyUsage.set(key, state);
    return state;
  }

  async uploadFile(filePath, { fileName, mimeType = "application/octet-stream", onProgress = () => {} } = {}) {
    const info = await stat(filePath);
    if (!info.isFile() || info.size <= 0) throw new Error("FileNext upload file is empty or unavailable.");
    if (info.size > 2 * 1024 ** 3) throw new FileNextError("File exceeds FileNext's 2 GiB standard API upload limit.", { status: 413 });
    if (!this.keys.length) throw new FileNextError("No FileNext API key configured. Add FILENEXT_API_KEY or FILENEXT_API_KEYS to the private database secrets.", { status: 401 });
    const name = String(fileName || filePath.split(/[\\/]/).pop()).replace(/[\/\\\x00-\x1f\x7f]/g, "_").slice(0, 255);
    if (!name) throw new Error("Invalid FileNext filename.");

    let lastError;
    for (let offset = 0; offset < this.keys.length; offset++) {
      const index = (this.nextKey + offset) % this.keys.length;
      const key = this.keys[index];
      const state = this.keyState(key);
      if (state.bytes + info.size > DAILY_LIMIT_BYTES) continue;
      if (state.requests >= 60) continue;
      const form = new FormData();
      form.append("file", createReadStream(filePath), { filename: name, contentType: mimeType, knownLength: info.size });
      form.append("name", name);
      state.requests++;
      let response;
      try {
        response = await request(this.apiBase + "/upload", {
          method: "POST",
          headers: { ...form.getHeaders(), Authorization: "Bearer " + key },
          body: form,
          headersTimeout: Number(process.env.FILENEXT_TIMEOUT_MS || 600000),
          bodyTimeout: Number(process.env.FILENEXT_TIMEOUT_MS || 600000)
        });
      } catch (error) {
        lastError = new FileNextError("FileNext connection failed: " + error.message, { status: 0 });
        continue;
      }
      const bodyText = await response.body.text();
      let payload;
      try { payload = JSON.parse(bodyText); } catch { payload = null; }
      if (response.status >= 200 && response.status < 300) {
        if (!payload?.file_id || !payload?.share_url)
          throw new FileNextError("FileNext returned an incomplete upload response.", { status: response.status });
        state.bytes += info.size;
        this.nextKey = (index + 1) % this.keys.length;
        onProgress({ sent: info.size, total: info.size });
        return { ...payload, size: Number(payload.size ?? info.size), key_index: index + 1 };
      }
      const code = String(payload?.code || payload?.error_code || "").toLowerCase();
      lastError = new FileNextError(payload?.error || payload?.message || payload?.code || "FileNext returned HTTP " + response.status, {
        status: response.status, code: payload?.code || null,
        retryAfter: Number(response.headers["retry-after"]) || null
      });
      if (response.status === 429 && !/daily|quota|limit/.test(code)) {
        if (lastError.retryAfter) await new Promise(resolve => setTimeout(resolve, Math.min(lastError.retryAfter, 60) * 1000));
        else continue;
      }
      if (response.status === 401 || response.status === 403 || response.status === 429 || response.status === 413) continue;
      throw lastError;
    }
    throw lastError || new FileNextError("All FileNext API keys have reached their daily or per-minute quota.", { status: 429 });
  }
}
