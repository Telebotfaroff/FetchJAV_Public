import { createWriteStream } from "node:fs";
import { mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pipeline } from "node:stream/promises";
import { request } from "undici";
import { FileNextClient } from "../src/services/filenext.js";

const sourceUrl = process.env.TEST_DOWNLOAD_URL;
const apiKey = process.env.FILENEXT_API_KEY;
if (!sourceUrl || !apiKey) throw new Error("TEST_DOWNLOAD_URL and FILENEXT_API_KEY are required.");
const parsed = new URL(sourceUrl);
if (parsed.protocol !== "https:") throw new Error("Only HTTPS download URLs are accepted.");

const tempDir = await mkdtemp(join(tmpdir(), "filenext-e2e-"));
const filePath = join(tempDir, "filenext-upload-test.mp4");
const startedAt = Date.now();
let result;
let failure;
try {
  console.log("Downloading test file...");
  const response = await request(sourceUrl, {
    method: "GET",
    maxRedirections: 5,
    headersTimeout: 120000,
    bodyTimeout: 0
  });
  if (response.statusCode < 200 || response.statusCode >= 300) {
    const detail = (await response.body.text()).slice(0, 500);
    throw new Error(`Source download returned HTTP ${response.statusCode}: ${detail}`);
  }
  const contentLength = Number(response.headers["content-length"] || 0);
  if (contentLength > 0) console.log(`Source size: ${(contentLength / 1024 / 1024).toFixed(2)} MiB`);
  await pipeline(response.body, createWriteStream(filePath));
  const info = await stat(filePath);
  if (!info.size) throw new Error("Downloaded source file is empty.");
  console.log(`Downloaded ${(info.size / 1024 / 1024).toFixed(2)} MiB. Starting FileNext upload...`);

  const client = new FileNextClient(apiKey);
  result = await client.uploadFile(filePath, {
    fileName: "filenext-upload-test.mp4",
    mimeType: "video/mp4",
    onProgress: ({ sent, total }) => {
      const pct = total ? (sent / total * 100).toFixed(1) : "0.0";
      console.log(`Upload progress: ${pct}% (${(sent / 1024 / 1024).toFixed(1)} / ${(total / 1024 / 1024).toFixed(1)} MiB)`);
    }
  });
  console.log("FileNext upload completed.");
} catch (error) {
  failure = error;
} finally {
  await rm(tempDir, { recursive: true, force: true });
}

const elapsed = ((Date.now() - startedAt) / 1000).toFixed(1);
const summary = [
  "# FileNext live upload test",
  "",
  `- Result: **${failure ? "FAILED" : "SUCCESS"}**`,
  `- Elapsed: ${elapsed}s`,
  result ? `- Uploaded size: ${(Number(result.size || 0) / 1024 / 1024).toFixed(2)} MiB` : "",
  result ? `- File ID: ${result.file_id}` : "",
  result ? `- Share URL: ${result.share_url}` : "",
  failure ? `- Error: ${String(failure.message || failure).replace(/[\\r\\n]+/g, " ").slice(0, 1200)}` : ""
].filter(Boolean).join("\\n");
console.log(summary);
if (process.env.GITHUB_STEP_SUMMARY) {
  const { appendFile } = await import("node:fs/promises");
  await appendFile(process.env.GITHUB_STEP_SUMMARY, summary + "\\n");
}
if (failure) process.exitCode = 1;
