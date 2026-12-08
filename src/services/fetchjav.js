import { spawn } from "node:child_process";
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
            console.error("[FetchJAV worker stdout]", line);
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
      process.stderr.write("[FetchJAV] " + chunk);
    });
    child.on("error", fail);
    child.on("close", code => {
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
