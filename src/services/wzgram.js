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
    if (this.startPromise) return this.startPromise;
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
      child.on("exit", code => {
        this.ready = false;
        const error = new Error("WZGram worker exited (" + code + ")");
        failStartup(error);
        for (const task of this.pending.values()) task.reject(error);
        this.pending.clear();
        this.startPromise = null;
      });
    });
    return this.startPromise;
  }

  async upload(job) {
    await this.start();
    const jobId = randomUUID();
    return new Promise((resolveTask, rejectTask) => {
      this.pending.set(jobId, {
        resolve: resolveTask,
        reject: rejectTask,
        onProgress: job.onProgress
      });
      const payload = { ...job, jobId, path: resolve(job.path) };
      this.process.stdin.write(JSON.stringify(payload) + "\n", error => {
        if (error) {
          this.pending.delete(jobId);
          rejectTask(error);
        }
      });
    });
  }

  stop() {
    if (this.process && !this.process.killed) this.process.kill("SIGTERM");
  }
}
