import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { request } from "undici";

const DAILY_LIMIT_BYTES = 10 * 1024 ** 3;
const REQUESTS_PER_MINUTE = 60;
const STREAM_HIGH_WATER_MARK = 1024 * 1024;
// Stay comfortably below FileNext's documented 100 MB single-request limit.
const SINGLE_REQUEST_MAX = 90 * 1024 * 1024;
const API_TIMEOUT_MS = Number(process.env.FILENEXT_TIMEOUT_MS || 600000);

function normalizeKeys(rawKeys) {
  return [...new Set(String(rawKeys || "").split(/[,;\r\n]+/).map(value => value.trim()).filter(Boolean))];
}

async function readJsonResponse(response, context) {
  const bodyText = await response.body.text();
  let payload;
  try { payload = JSON.parse(bodyText); } catch { payload = null; }
  if (response.statusCode < 200 || response.statusCode >= 300) {
    throw new FileNextError(
      payload?.error || payload?.message || payload?.code || context + " returned HTTP " + response.statusCode,
      {
        status: response.statusCode,
        code: payload?.code || null,
        retryAfter: Number(response.headers["retry-after"]) || null
      }
    );
  }
  if (!payload || typeof payload !== "object") {
    throw new FileNextError(context + " returned invalid JSON.", { status: response.statusCode });
  }
  return payload;
}

export class FileNextError extends Error {
  constructor(message, { status = 0, code = null, retryAfter = null, uploadId = null } = {}) {
    super(message);
    this.name = "FileNextError";
    this.status = status;
    this.code = code;
    this.retryAfter = retryAfter;
    this.uploadId = uploadId;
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

  async apiJson(path, key, { method = "POST", body, timeout = API_TIMEOUT_MS } = {}) {
    const headers = { Authorization: "Bearer " + key };
    if (body !== undefined) headers["Content-Type"] = "application/json";
    const response = await request(this.apiBase + path, {
      method,
      headers,
      body: body === undefined ? undefined : JSON.stringify(body),
      headersTimeout: timeout,
      bodyTimeout: timeout
    });
    return readJsonResponse(response, "FileNext " + path);
  }

  async getPartUrls(uploadId, key, partNumbers) {
    const payload = await this.apiJson("/uploads/" + encodeURIComponent(uploadId) + "/parts", key, {
      body: { part_numbers: partNumbers },
      timeout: 60000
    });
    if (!Array.isArray(payload.parts)) throw new FileNextError("FileNext did not return signed part URLs.");
    return new Map(payload.parts.map(part => [Number(part.part_number), part.url]));
  }

  async uploadChunked(filePath, { key, fileName, mimeType, size, onProgress }) {
    let uploadId = null;
    let sentBytes = 0;
    let lastProgressAt = 0;
    const report = force => {
      const now = Date.now();
      if (force || now - lastProgressAt >= 400 || sentBytes >= size) {
        lastProgressAt = now;
        try { onProgress({ sent: Math.min(sentBytes, size), total: size }); } catch {}
      }
    };

    try {
      const started = await this.apiJson("/uploads", key, {
        body: { name: fileName, size, mime: mimeType },
        timeout: 60000
      });
      uploadId = started.upload_id;
      const partSize = Number(started.part_size);
      const partCount = Number(started.part_count);
      if (!uploadId || !Number.isSafeInteger(partSize) || partSize <= 0 ||
          !Number.isSafeInteger(partCount) || partCount <= 0) {
        throw new FileNextError("FileNext returned invalid chunked-upload details.");
      }

      const urls = new Map((Array.isArray(started.parts) ? started.parts : [])
        .map(part => [Number(part.part_number), part.url]));
      // Stream each part from disk instead of allocating a part-sized Buffer.
      // Memory use stays near chunkWorkers × STREAM_HIGH_WATER_MARK.
      const configuredWorkers = Number(process.env.FILENEXT_CHUNK_WORKERS || 2);
      const chunkWorkers = Number.isFinite(configuredWorkers)
        ? Math.max(1, Math.min(4, Math.floor(configuredWorkers)))
        : 2;
      let nextPart = 1;
      let urlFetchQueue = Promise.resolve();
      let workerError = null;

      const ensurePartUrl = async partNumber => {
        if (urls.has(partNumber)) return urls.get(partNumber);
        const fetchTask = urlFetchQueue.then(async () => {
          if (urls.has(partNumber)) return;
          const wanted = [];
          for (let n = partNumber; n < partNumber + 100 && n <= partCount; n++) wanted.push(n);
          const refreshed = await this.getPartUrls(uploadId, key, wanted);
          for (const [number, url] of refreshed) urls.set(number, url);
        });
        // Serialize URL-batch requests so parallel workers do not request overlapping batches.
        urlFetchQueue = fetchTask.catch(() => {});
        await fetchTask;
        const signedUrl = urls.get(partNumber);
        if (!signedUrl) throw new Error("FileNext did not provide a URL for part " + partNumber + ".");
        return signedUrl;
      };

      const uploadWorker = async () => {
        try {
          while (!workerError) {
          const partNumber = nextPart++;
          if (partNumber > partCount) return;
          const offset = (partNumber - 1) * partSize;
          const length = Math.min(partSize, size - offset);
          let uploaded = false;
          for (let attempt = 0; attempt < 8; attempt++) {
            let bodyStream = null;
            try {
              if (workerError) throw workerError;
              const signedUrl = await ensurePartUrl(partNumber);
              bodyStream = createReadStream(filePath, {
                start: offset,
                end: offset + length - 1,
                highWaterMark: STREAM_HIGH_WATER_MARK
              });
              const response = await request(signedUrl, {
                method: "PUT",
                headers: { "Content-Length": String(length) },
                body: bodyStream,
                headersTimeout: 180000,
                bodyTimeout: 180000,
              });
              if (response.statusCode < 200 || response.statusCode >= 300) {
                const detail = (await response.body.text().catch(() => "")).slice(0, 300);
                const error = new Error("FileNext part " + partNumber + " returned HTTP " + response.statusCode +
                  (detail ? ": " + detail : ""));
                error.status = response.statusCode;
                throw error;
              }
              await response.body.dump();
              sentBytes += length;
              report(false);
              uploaded = true;
              break;
            } catch (error) {
              bodyStream?.destroy();
              urls.delete(partNumber);
              const status = Number(error?.status || error?.statusCode || 0);
              const retryableStatus = !status || status === 408 || status === 409 ||
                status === 425 || status === 429 || status >= 500 || status === 403 || status === 404;
              if (!retryableStatus || attempt === 7) {
                const causeCode = error?.cause?.code || error?.code;
                const detail = causeCode ? " [" + causeCode + "]" : "";
                error.message = "FileNext part " + partNumber + " failed after " + (attempt + 1) +
                  " attempt(s): " + (error?.message || String(error)) + detail;
                throw error;
              }
              const delay = Math.min(20000, 1500 * (2 ** attempt)) + Math.floor(Math.random() * 500);
              await new Promise(resolve => setTimeout(resolve, delay));
            }
          }
          if (!uploaded) throw new Error("FileNext part " + partNumber + " was not uploaded.");
          }
        } catch (error) {
          if (!workerError) workerError = error;
          throw error;
        }
      };

      const results = await Promise.allSettled(
        Array.from({ length: Math.min(chunkWorkers, partCount) }, () => uploadWorker())
      );
      const failed = results.find(result => result.status === "rejected");
      if (failed) throw failed.reason;

      const completed = await this.apiJson("/uploads/" + encodeURIComponent(uploadId) + "/complete", key, {
        body: undefined,
        timeout: 300000
      });
      if (!completed.file_id || !completed.share_url) {
        throw new FileNextError("FileNext completed the upload but returned an incomplete file response.", { uploadId });
      }
      report(true);
      return { ...completed, size: Number(completed.size ?? size), upload_id: uploadId };
    } catch (error) {
      if (error instanceof FileNextError) {
        if (!error.uploadId) error.uploadId = uploadId;
        throw error;
      }
      throw new FileNextError(
        "FileNext chunked upload failed" + (uploadId ? " (upload " + uploadId + ")" : "") +
          ": " + (error?.message || String(error)),
        { status: error?.status || 0, code: error?.code || null, uploadId }
      );
    }
  }

  async uploadSingle(filePath, { key, fileName, mimeType, size, onProgress }) {
    const { createReadStream } = await import("node:fs");
    const { Transform } = await import("node:stream");
    const FormData = (await import("form-data")).default;
    const form = new FormData();
    const source = createReadStream(filePath, { highWaterMark: STREAM_HIGH_WATER_MARK });
    let sent = 0;
    let lastProgressAt = 0;
    const meter = new Transform({
      transform(chunk, encoding, callback) {
        sent += chunk.length;
        const now = Date.now();
        if (now - lastProgressAt >= 400 || sent >= size) {
          lastProgressAt = now;
          try { onProgress({ sent: Math.min(sent, size), total: size }); } catch {}
        }
        callback(null, chunk);
      }
    });
    source.on("error", error => meter.destroy(error));
    source.pipe(meter);
    form.append("file", meter, { filename: fileName, contentType: mimeType, knownLength: size });
    form.append("name", fileName);
    try {
      const contentLength = await new Promise((resolve, reject) =>
        form.getLength((error, length) => error ? reject(error) : resolve(length)));
      const response = await request(this.apiBase + "/upload", {
        method: "POST",
        headers: { ...form.getHeaders(), "Content-Length": String(contentLength), Authorization: "Bearer " + key },
        body: form,
        headersTimeout: API_TIMEOUT_MS,
        bodyTimeout: API_TIMEOUT_MS
      });
      const payload = await readJsonResponse(response, "FileNext upload");
      if (!payload.file_id || !payload.share_url) {
        throw new FileNextError("FileNext returned an incomplete upload response.", { status: response.statusCode });
      }
      onProgress({ sent: size, total: size });
      return { ...payload, size: Number(payload.size ?? size) };
    } finally {
      if (!source.destroyed) source.destroy();
      if (!meter.destroyed) meter.destroy();
    }
  }

  async uploadFile(filePath, {
    fileName,
    mimeType = "application/octet-stream",
    onProgress = () => {}
  } = {}) {
    const info = await stat(filePath);
    if (!info.isFile() || info.size <= 0) throw new Error("FileNext upload file is empty or unavailable.");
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
      let reservationReleased = false;
      try {
        const uploadOptions = { key, fileName: name, mimeType, size: info.size, onProgress };
        const payload = info.size > SINGLE_REQUEST_MAX
          ? await this.uploadChunked(filePath, uploadOptions)
          : await this.uploadSingle(filePath, uploadOptions);
        this.releaseReservation(state, info.size);
        reservationReleased = true;
        state.bytes += info.size;
        return { ...payload, size: Number(payload.size ?? info.size), key_index: index + 1 };
      } catch (error) {
        if (error instanceof FileNextError && [401, 403, 429].includes(error.status)) {
          lastKeyError = error;
          continue;
        }
        throw error;
      } finally {
        if (!reservationReleased) this.releaseReservation(state, info.size);
      }
    }
    throw lastKeyError || new FileNextError(
      "All FileNext API keys are at their daily quota or per-minute request limit.",
      { status: 429 }
    );
  }
}
