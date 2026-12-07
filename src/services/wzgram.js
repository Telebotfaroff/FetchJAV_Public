import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { resolve } from "node:path";

export class WzgramUploader {
  constructor() {
    this.process = null;
    this.pending = new Map();
    this.ready = false;
    this.startPromise = null;
  }

  start() {
    // Reuse only a live worker. A resolved startPromise must never keep
    // pointing at a worker process that exited after an earlier upload.
    const live = this.process &&
      this.process.exitCode === null &&
      !this.process.killed &&
      this.process.stdin?.writable;
    if (live && this.ready) return Promise.resolve();
    if (live && this.startPromise) return this.startPromise;
    this.startPromise = null;
    this.ready = false;

    this.startPromise = new Promise((resolveReady, rejectReady) => {
      const child = spawn(process.env.PYTHON || "python3", ["-u", "worker/wzgram_uploader.py"], {
        cwd: process.cwd(),
        env: process.env,
        stdio: ["pipe", "pipe", "pipe"]
      });
      this.process = child;
      let buffer = "";
      let readySettled = false;
      const timer = setTimeout(() => {
        if (!readySettled) rejectReady(new Error("WZGram did not become ready within 90 seconds"));
      }, 90000);

      const failStartup = error => {
        if (readySettled) return;
        readySettled = true;
        clearTimeout(timer);
        rejectReady(error);
      };

      child.stdout.setEncoding("utf8");
      child.stdout.on("data", chunk => {
        buffer += chunk;
        const lines = buffer.split("\n");
        buffer = lines.pop() || "";
        for (const line of lines) {
          if (!line.trim()) continue;
          let event;
          try { event = JSON.parse(line); }
          catch { console.error("[WZGram stdout]", line); continue; }

          if (event.event === "ready") {
            this.ready = true;
            readySettled = true;
            clearTimeout(timer);
            resolveReady();
            continue;
          }
          if (event.event === "fatal") {
            failStartup(new Error(event.error || "WZGram startup failed"));
            continue;
          }
          const task = this.pending.get(event.job_id);
          if (!task) continue;
          if (event.event === "progress") task.onProgress?.(event.current, event.total);
          if (event.event === "success") {
            this.pending.delete(event.job_id);
            task.resolve(event);
          }
          if (event.event === "failure") {
            this.pending.delete(event.job_id);
            task.reject(new Error(event.error || "Telegram upload failed"));
          }
        }
      });
      child.stderr.setEncoding("utf8");
      child.stderr.on("data", chunk => process.stderr.write(chunk));
      child.on("error", failStartup);
      child.on("exit", (code, signal) => {
        this.ready = false;
        const error = new Error("WZGram worker exited (" + code + (signal ? ", signal " + signal : "") + ")");
        failStartup(error);
        for (const task of this.pending.values()) task.reject(error);
        this.pending.clear();
        if (this.process === child) {
          this.process = null;
          this.startPromise = null;
        }
        console.error("[WZGram] Worker exited; it will be restarted for the next upload.");
      });
    });
    return this.startPromise;
  }

  async upload(job) {
    await this.start();

    // The worker can exit between queueing and writing. Verify the pipe again
    // immediately before dispatch and create a fresh MTProto worker if needed.
    if (!this.process || !this.ready || this.process.exitCode !== null ||
        this.process.killed || !this.process.stdin?.writable) {
      this.startPromise = null;
      this.ready = false;
      await this.start();
    }

    const jobId = randomUUID();
    const payload = { ...job, jobId, path: resolve(job.path) };
    console.log("[WZGram] Dispatching upload " + jobId + " (" + payload.path + ")");
    return new Promise((resolveTask, rejectTask) => {
      const child = this.process;
      this.pending.set(jobId, {
        resolve: value => {
          console.log("[WZGram] Upload completed " + jobId);
          resolveTask(value);
        },
        reject: error => {
          console.error("[WZGram] Upload failed " + jobId + ": " + error.message);
          rejectTask(error);
        },
        onProgress: job.onProgress
      });
      try {
        child.stdin.write(JSON.stringify(payload) + "\n", error => {
          if (error) {
            this.pending.delete(jobId);
            rejectTask(error);
            if (this.process === child) {
              this.ready = false;
              this.startPromise = null;
            }
          }
        });
      } catch (error) {
        this.pending.delete(jobId);
        rejectTask(error);
        if (this.process === child) {
          this.ready = false;
          this.startPromise = null;
        }
      }
    });
  }

  stop() {
    if (this.process && !this.process.killed) this.process.kill("SIGTERM");
  }
}
