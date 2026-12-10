import { spawn } from "node:child_process";
import { mkdir, readdir, rm, stat } from "node:fs/promises";
import { join, resolve } from "node:path";
import { randomUUID } from "node:crypto";

// Set TELEGRAM_MAX_FILE_BYTES=4000000000 for a Premium MTProto uploader.
const TELEGRAM_MAX_FILE_BYTES = Math.max(
  100_000_000,
  Number(process.env.TELEGRAM_MAX_FILE_BYTES || 2_000_000_000)
);
export const TELEGRAM_SAFE_PART_BYTES = TELEGRAM_MAX_FILE_BYTES - 50_000_000;
function run(command, args) {
  return new Promise((resolveRun, rejectRun) => {
    const child = spawn(command, args, { stdio: ["ignore", "ignore", "pipe"] });
    let stderr = "";
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", chunk => { stderr = (stderr + chunk).slice(-5000); });
    child.once("error", rejectRun);
    child.once("close", code => code === 0 ? resolveRun() : rejectRun(new Error(command + " failed (" + code + "): " + stderr.slice(-1200))));
  });
}
async function probe(path) {
  const output = await new Promise((resolveProbe, rejectProbe) => {
    const proc = spawn("ffprobe", ["-v", "error", "-show_entries", "format=duration:stream=codec_type,width,height", "-of", "json", path], { stdio: ["ignore", "pipe", "pipe"] });
    let stdout = "", stderr = "";
    proc.stdout.setEncoding("utf8"); proc.stderr.setEncoding("utf8");
    proc.stdout.on("data", chunk => stdout += chunk);
    proc.stderr.on("data", chunk => stderr += chunk);
    proc.once("error", rejectProbe);
    proc.once("close", code => code === 0 ? resolveProbe(stdout) : rejectProbe(new Error(stderr)));
  });
  const data = JSON.parse(output || "{}");
  const video = (data.streams || []).find(stream => stream.codec_type === "video") || {};
  return { duration: Math.max(1, Math.round(Number(data.format?.duration || 0))), width: Number(video.width || 0), height: Number(video.height || 0) };
}
export async function splitForTelegram(inputPath, storageDir) {
  const originalSize = (await stat(inputPath)).size;
  if (originalSize <= TELEGRAM_SAFE_PART_BYTES) return { parts: [{ path: inputPath, size: originalSize }], cleanupDir: null };
  const source = resolve(inputPath);
  const info = await probe(source);
  if (!info.duration) throw new Error("Cannot split large video: ffprobe could not read its duration.");
  const cleanupDir = join(resolve(storageDir), ".fetchjav-split-" + randomUUID());
  await mkdir(cleanupDir, { recursive: true });
  let segmentTime = Math.max(1, info.duration * TELEGRAM_SAFE_PART_BYTES / originalSize * 0.88);
  try {
    for (let attempt = 0; attempt < 8; attempt++) {
      await rm(cleanupDir, { recursive: true, force: true });
      await mkdir(cleanupDir, { recursive: true });
      const pattern = join(cleanupDir, "part-%03d.mp4");
      await run("ffmpeg", ["-hide_banner", "-loglevel", "error", "-y", "-i", source,
        "-map", "0:v:0", "-map", "0:a?", "-sn", "-dn", "-c", "copy",
        "-f", "segment", "-segment_time", segmentTime.toFixed(3), "-reset_timestamps", "1",
        "-segment_format", "mp4", "-segment_format_options", "movflags=+faststart", pattern]);
      const names = (await readdir(cleanupDir)).filter(name => name.endsWith(".mp4")).sort();
      if (names.length < 2) throw new Error("FFmpeg did not create multiple playable parts.");
      const parts = await Promise.all(names.map(async name => {
        const path = join(cleanupDir, name);
        return { path, size: (await stat(path)).size, ...await probe(path) };
      }));
      if (parts.every(part => part.size <= TELEGRAM_SAFE_PART_BYTES)) return { parts, cleanupDir };
      const largest = Math.max(...parts.map(part => part.size));
      segmentTime *= Math.min(0.8, TELEGRAM_SAFE_PART_BYTES / largest * 0.9);
      if (segmentTime < 1) break;
    }
    throw new Error("Could not create Telegram-safe parts below " + (TELEGRAM_SAFE_PART_BYTES / 1_000_000_000).toFixed(2) + " GB. Original video has been retained.");
  } catch (error) {
    await rm(cleanupDir, { recursive: true, force: true }).catch(() => {});
    throw error;
  }
}
