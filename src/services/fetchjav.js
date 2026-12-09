import { spawn } from "node:child_process";
import { createWriteStream, mkdirSync } from "node:fs";
import { resolve } from "node:path";

export function runFetchJav(mode, url, outputDir, onEvent = () => {}, options = {}) {
  const python = process.env.PYTHON || "python3";
  const quality = String(options.quality || "highest").toLowerCase();
  const child = spawn(python, ["-u", "worker/fetchjav_task.py", mode, url, resolve(outputDir)], {
    cwd: process.cwd(),
    env: {
      ...process.env,
      RESOLUTION: quality,
      MAX_WORKERS_PER_VIDEO: String(options.workers ?? process.env.MAX_WORKERS_PER_VIDEO ?? 4),
      PYTHONUNBUFFERED: "1"
    },
    stdio: ["ignore", "pipe", "pipe"]
  });

  const logDir = resolve(process.env.LOG_DIR || "./logs");
  mkdirSync(logDir, { recursive: true });
  const workerLog = createWriteStream(resolve(logDir, "download-worker.log"), { flags: "a" });
  workerLog.on("error", error => process.stderr.write("[FetchJAV] Could not write download log: " + error.message + "\n"));
  workerLog.write("\n--- FetchJAV " + mode + " started " + new Date().toISOString() + " ---\n");

  let buffer = "";
  let settled = false;
  let stderr = "";
  const promise = new Promise((resolveTask, rejectTask) => {
    const fail = error => {
      if (settled) return;
      settled = true;
      rejectTask(error);
    };
    child.stdout.setEncoding("utf8");
    child.stdout.on("data", chunk => {
      buffer += chunk;
      const lines = buffer.split("\n");
      buffer = lines.pop() || "";
      for (const line of lines) {
        if (!line.trim()) continue;
        try {
          const event = JSON.parse(line);
          if (event.event === "progress" || event.event === "phase" ||
              event.event === "size" || event.event === "listing_progress" || event.event === "listing_page") onEvent(event);
          else if (event.event === "result") {
            settled = true;
            resolveTask(event);
          } else if (event.event === "error") {
            fail(new Error(event.message || "FetchJAV task failed"));
          }
        } catch (error) {
          if (error instanceof SyntaxError) {
            workerLog.write("[worker stdout] " + line + "\n");
          } else {
            fail(error);
          }
        }
      }
    });
    child.stderr.setEncoding("utf8");
    child.stderr.on("data", chunk => {
      stderr += chunk;
      if (stderr.length > 12000) stderr = stderr.slice(-12000);
      workerLog.write(chunk);
    });
    child.on("error", fail);
    child.on("close", code => {
      workerLog.write("\n--- FetchJAV worker exited with code " + code + " at " + new Date().toISOString() + " ---\n");
      workerLog.end();
      if (settled) return;
      if (code === 0) fail(new Error("FetchJAV worker exited without a result"));
      else fail(new Error("FetchJAV worker exited (" + code + "). " + stderr.slice(-1200)));
    });
  });

  return {
    promise,
    cancel: () => {
      if (!child.killed) child.kill("SIGTERM");
    }
  };
}
