import "dotenv/config";
import { Bot, InlineKeyboard, InputFile } from "grammy";
import PQueue from "p-queue";
import { mkdir, unlink, rm, appendFile } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { resolve } from "node:path";
import { runFetchJav } from "./services/fetchjav.js";
import { WzgramUploader } from "./services/wzgram.js";
import { GitHubStore, FileNextModeStore, identifyVideo } from "./services/github-store.js";
import { applyPrivateConfig } from "./services/config.js";
import { splitForTelegram, TELEGRAM_SAFE_PART_BYTES } from "./services/splitter.js";
import { FileNextClient } from "./services/filenext.js";

const store = new GitHubStore();
const fileNextModeStore = new FileNextModeStore();
const privateConfig = await store.loadConfig();
applyPrivateConfig(privateConfig);

for (const key of ["BOT_TOKEN", "API_ID", "API_HASH"]) {
  if (!process.env[key]) throw new Error("Missing configuration value: " + key);
}

const bot = new Bot(process.env.BOT_TOKEN);
const uploader = new WzgramUploader();
// Connect the persistent MTProto worker in the background during bot startup.
// This removes first-upload connection/setup latency from the download pipeline.
void uploader.start()
  .then(() => console.log("[WZGram] Upload client preconnected and ready."))
  .catch(error => console.error(
    "[WZGram] Background warm-up failed; upload will retry on demand:",
    error.message
  ));
const fileNext = new FileNextClient();
const storage = resolve(process.env.DOWNLOAD_DIR || "./downloads");
const savedWorkerSettings = await store.loadWorkerSettings();
const VALID_DEFAULT_QUALITIES = new Set(["highest", "1080", "720", "480", "360"]);
let defaultQuality = VALID_DEFAULT_QUALITIES.has(String(savedWorkerSettings.default_quality || "highest"))
  ? String(savedWorkerSettings.default_quality || "highest") : "highest";
const defaultQualityLabel = value => value === "highest" ? "Best available" : value + "p";
const downloadConcurrency = clamp(savedWorkerSettings.download_workers ?? process.env.DOWNLOAD_WORKERS, 1, 3, 3);
const uploadConcurrency = clamp(savedWorkerSettings.upload_workers ?? process.env.UPLOAD_WORKERS, 1, 3, 3);
const assemblyConcurrency = clamp(savedWorkerSettings.assembly_workers, 1, 2, 1);
let segmentWorkers = clamp(savedWorkerSettings.segment_workers ?? process.env.MAX_WORKERS_PER_VIDEO, 1, 16, 12);
let fileNextChunkWorkers = clamp(savedWorkerSettings.filenext_chunk_workers ?? process.env.FILENEXT_CHUNK_WORKERS, 1, 8, 4);
process.env.FILENEXT_CHUNK_WORKERS = String(fileNextChunkWorkers);
let dumpChannel = savedWorkerSettings.dump_channel ?? process.env.UPLOAD_CHAT_ID ?? "";
let uploadDestination = savedWorkerSettings.upload_destination ?? "telegram";
let fileNextChat = savedWorkerSettings.filenext_chat ?? "off";
const downloadQueue = new PQueue({ concurrency: downloadConcurrency });
const assemblyQueue = new PQueue({ concurrency: assemblyConcurrency });
const uploadQueue = new PQueue({ concurrency: uploadConcurrency });
const fnSettings = await fileNextModeStore.loadSettings();
const fileNextModeDownloadQueue = new PQueue({ concurrency: fnSettings.download_workers });
const fileNextModeAssemblyQueue = new PQueue({ concurrency: fnSettings.assembly_workers });
const fileNextModeUploadQueue = new PQueue({ concurrency: fnSettings.upload_workers });
let fileNextModeSegmentWorkers = fnSettings.segment_workers, fileNextModeQuality = fnSettings.default_quality;
const fileNextModeActiveCodes = new Set();
const allowedUsers = new Set((process.env.ALLOWED_USERS || "").split(",").map(x => x.trim()).filter(Boolean));
const sessions = new Map();
const listingBatches = new Map();
const pendingListingCounts = new Map();
const pendingMissavSearches = new Set();
const pendingFileNextMode = new Set();
const pendingFileNextSearches = new Set();
const pendingDumpChannels = new Set();
const pendingFileNextChats = new Set();
const pendingFileNextKeys = new Set();
const activeDownloads = new Map();
const activeCodes = new Set();
const autoRuns = new Map();
const AUTO_LISTINGS = [
  "https://missav.ws/dm265/en",
  "https://missav.ws/dm289/en/actresses/%E6%B3%A2%E5%A4%9A%E9%87%8E%E7%B5%90%E8%A1%A3",
  "https://missav.ws/dm96/en/genres/Hd",
  "https://missav.ws/dm825/en/makers/Moody%27s"
];
const AUTO_MAX_PER_PAGE = 3;
const AUTO_MAX_PAGE_NUMBER = 15;
function sleep(ms) { return new Promise(resolve => setTimeout(resolve, ms)); }
function shuffled(items) {
  const copy = [...items];
  for (let i = copy.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [copy[i], copy[j]] = [copy[j], copy[i]];
  }
  return copy;
}

function clamp(raw, min, max, fallback) {
  const n = Number.parseInt(raw, 10);
  return Number.isFinite(n) ? Math.max(min, Math.min(max, n)) : fallback;
}
function escapeHtml(value = "") {
  return String(value).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;").replaceAll('"', "&quot;");
}
function formatBytes(value = 0) {
  if (!value) return "0 B";
  const units = ["B", "KB", "MB", "GB", "TB"];
  let n = value, i = 0;
  while (n >= 1000 && i < units.length - 1) { n /= 1000; i++; }
  return n.toFixed(i > 1 ? 2 : 1) + " " + units[i];
}
function formatDuration(seconds = 0) {
  const s = Math.max(0, Math.round(seconds));
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), r = s % 60;
  return h ? h + "h " + m + "m" : m + "m " + r + "s";
}
function progressBar(current, total) {
  const pct = total > 0 ? Math.max(0, Math.min(100, Math.floor(current / total * 100))) : 0;
  const filled = Math.floor(pct / 10);
  return "▰".repeat(filled) + "▱".repeat(10 - filled) + " " + pct + "%";
}
function allowed(ctx) {
  return !allowedUsers.size || allowedUsers.has(String(ctx.from?.id || ""));
}
function supportedUrl(raw) {
  try {
    const u = new URL(raw.trim());
    const host = u.hostname.toLowerCase();
    const isJable = host === "jable.tv" || host.endsWith(".jable.tv");
    const isMissav = host === "missav.ws";
    return ["http:", "https:"].includes(u.protocol) && (isJable || isMissav);
  } catch { return false; }
}
function isMissAVListing(raw) {
  try {
    const u = new URL(raw.trim());
    if (u.hostname.toLowerCase() !== "missav.ws") return false;
    const parts = u.pathname.split("/").filter(Boolean);
    if (parts[0] && /^dm\d+$/i.test(parts[0])) parts.shift();
    if (parts[0] && /^(cn|en|ja|ko|ms|th|zh|tw|hk|vi|id|de|es|fr)$/i.test(parts[0])) parts.shift();
    return parts.length >= 2 && ["makers", "genres", "actresses"].includes(parts[0].toLowerCase());
  } catch { return false; }
}
async function safeEdit(ctx, messageId, text, extra = {}) {
  try {
    await ctx.api.editMessageText(ctx.chat.id, messageId, text, { parse_mode: "HTML", ...extra });
  } catch (error) {
    if (!String(error.message).includes("message is not modified")) {
      console.error("[Telegram] Status edit failed:", error.message);
    }
  }
}
const LISTING_PAGE_SIZE = 8;
function listingKeyboard(batchId, batch, page) {
  const keyboard = new InlineKeyboard();
  const start = page * LISTING_PAGE_SIZE;
  const visible = batch.entries.slice(start, start + LISTING_PAGE_SIZE);
  for (let i = 0; i < visible.length; i++) {
    const entry = visible[i];
    const selected = batch.selectedIds?.has(entry.id);
    const label = (selected ? "☑ " : "＋ ") + String(entry.code || "Video").slice(0, 15);
    keyboard.text("⬇️ " + String(entry.code || "Video").slice(0, 12), "listdownload:" + batchId + ":" + (start + i))
      .text(label, "lt:" + batchId + ":" + (start + i)).row();
  }
  const pages = Math.max(1, Math.ceil(batch.entries.length / LISTING_PAGE_SIZE));
  if (pages > 1) {
    if (page > 0) keyboard.text("‹ Previous", "listingpage:" + batchId + ":" + (page - 1));
    keyboard.text("Page " + (page + 1) + "/" + pages, "listingnoop");
    if (page + 1 < pages) keyboard.text("Next ›", "listingpage:" + batchId + ":" + (page + 1));
    keyboard.row();
  }
  const selectedCount = batch.selectedIds?.size || 0;
  keyboard.text("☑ Select page", "listselectpage:" + batchId + ":" + page)
    .text("Clear", "listclear:" + batchId).row();
  if (selectedCount) keyboard.text("🚀 Queue selected (" + selectedCount + ")", "listselected:" + batchId).row();
  if (batch.entries.length) {
    keyboard.text("⚡ Queue all new (" + batch.entries.length + ")", "listcount:" + batchId + ":" + batch.entries.length).row();
    keyboard.text("5", "listcount:" + batchId + ":5").text("10", "listcount:" + batchId + ":10")
      .text("20", "listcount:" + batchId + ":20").text("50", "listcount:" + batchId + ":50").row();
    keyboard.text("✍️ Custom quantity", "listcustom:" + batchId);
  } else {
    keyboard.text(batch.scanDone ? "No new videos found" : "🔄 Scanning more pages…", "listingnoop");
  }
  return keyboard;
}
function qualityKeyboard(sessionId, options = []) {
  const keyboard = new InlineKeyboard();
  const session = sessions.get(sessionId);
  const selectedDefault = session?.mode === "filenext" ? fileNextModeQuality : defaultQuality;
  const choices = Array.isArray(options) && options.length ? options : [{ value: "highest", label: "Best available" }];
  choices.forEach((option, index) => {
    const value = String(option.value || "highest");
    const label = String(option.label || (value === "highest" ? "Best available" : value + "p"));
    const isDefault = value === selectedDefault;
    keyboard.text((isDefault ? "✓ " : "🎞 ") + label + (isDefault ? " · default" : ""), "quality:" + sessionId + ":" + value);
    if (index % 2 === 1) keyboard.row();
  });
  if (choices.length % 2) keyboard.row();
  return keyboard;
}
async function prepareQualitySelection(ctx, taskId) {
  const session = sessions.get(taskId);
  if (!session || session.chatId !== ctx.chat.id || session.userId !== ctx.from.id)
    return ctx.reply("This download card expired. Send the video URL again.");
  if (session.result?.quality_options?.length) {
    return ctx.reply("🎞 <b>SELECT VIDEO QUALITY</b>\n\n📄 " + escapeHtml(session.result.title || "Video") +
      "\nChoose the resolution to start downloading.",
      { parse_mode: "HTML", reply_markup: qualityKeyboard(taskId, session.result.quality_options) });
  }
  const status = await ctx.reply("🎞 <b>FETCHJAV · CHECKING AVAILABLE QUALITIES</b>\n\nInspecting the video stream…", { parse_mode: "HTML" });
  try {
    const result = await runFetchJav("inspect", session.url, storage).promise;
    session.result = { ...session.result, ...result };
    const options = result.quality_options?.length ? result.quality_options : [{ value: "highest", label: "Best available" }];
    await safeEdit(ctx, status.message_id,
      "🎞 <b>SELECT VIDEO QUALITY</b>\n\n📄 " + escapeHtml(result.title || session.result.title || "Video") +
      "\n📦 Estimated size: <b>" + (result.estimated_size > 0 ? formatBytes(result.estimated_size) : "Unknown") + "</b>" +
      "\nChoose the resolution to start downloading.",
      { reply_markup: qualityKeyboard(taskId, options) });
  } catch (error) {
    await safeEdit(ctx, status.message_id,
      "⚠️ <b>QUALITY DETECTION FAILED</b>\n\n" + escapeHtml(String(error.message || error).slice(0, 500)) +
      "\n\nYou can still choose Best available.",
      { reply_markup: qualityKeyboard(taskId, [{ value: "highest", label: "Best available" }]) });
  }
}
function listingMessage(url, batch, page) {
  const pages = Math.max(1, Math.ceil(batch.entries.length / LISTING_PAGE_SIZE));
  const start = page * LISTING_PAGE_SIZE;
  const lines = batch.entries.slice(start, start + LISTING_PAGE_SIZE).map((entry, i) =>
    "<b>" + (start + i + 1) + ".</b> " + escapeHtml(entry.title).slice(0, 100) +
    "\n   <code>" + escapeHtml(entry.code || "VIDEO") + "</code>" +
    (batch.selectedIds?.has(entry.id) ? "  ☑ <b>Selected</b>" : ""));
  const selected = batch.selectedIds?.size || 0;
  const heading = batch.searchQuery ? "🔎 <b>MISSAV · SEARCH RESULTS</b>" : "🎬 <b>MISSAV · BULK SELECTOR</b>";
  return heading + "\n━━━━━━━━━━━━━━━━━━━━\n" +
    (batch.searchQuery ? "🔍 Query  ·  <b>" + escapeHtml(batch.searchQuery) + "</b> · " + escapeHtml(batch.searchType || "search") + "\n" : "") +
    "🌐 <code>" + escapeHtml(new URL(url).pathname) + "</code>\n" +
    "📄 Pages scanned  ·  <b>" + batch.pagesScanned + "</b>" + (batch.scanDone ? " / complete" : " / 300 · background") + "\n" +
    "📚 Posts found  ·  <b>" + (batch.entries.length + batch.duplicates) + "</b>\n" +
    "🆕 New videos  ·  <b>" + batch.entries.length + "</b>\n" +
    "♻️ Duplicates  ·  <b>" + batch.duplicates + "</b>\n" +
    "☑️ Selected  ·  <b>" + selected + "</b>\n" +
    "━━━━━━━━━━━━━━━━━━━━\n" +
    (lines.join("\n\n") || "<i>No videos on this page.</i>") +
    "\n\n<i>" + (batch.scanDone ? "Listing scan complete." : "Background scan continues; new videos will appear here automatically.") + " Tap a video row to select it, then queue your selection.</i>";
}
async function refreshBulkDashboard(state, force = false) {
  if (!state?.messageId || state.closed) return;
  const now = Date.now();
  const interval = 4000;
  if (!force && (state.editing || now - state.lastEditAt < interval)) {
    if (!state.timer) {
      state.timer = setTimeout(() => {
        state.timer = null;
        refreshBulkDashboard(state).catch(error =>
          console.error("[FetchJAV] Bulk dashboard edit failed:", error.message));
      }, Math.max(250, interval - (now - state.lastEditAt)));
    }
    return;
  }
  if (state.editing) return;
  state.editing = true;
  state.lastEditAt = now;
  const jobs = [...state.jobs.values()];
  const count = stage => jobs.filter(job => job.stage === stage).length;
  const completed = count("complete");
  const failed = count("failed");
  const skipped = count("skipped");
  const stagePriority = { upload: 0, assembly: 1, download: 2, queued: 3 };
  const active = jobs.filter(job => ["queued", "download", "assembly", "upload"].includes(job.stage))
    .sort((a, b) => stagePriority[a.stage] - stagePriority[b.stage]);
  const lines = active.slice(0, 7).map(job => {
    const label = ({ queued: "⏳ Queued", download: "⬇️ Downloading", assembly: "🧩 Assembling", upload: "⬆️ Uploading" })[job.stage] || job.stage;
    const match = String(job.status || "").match(/(?:Progress|Assembly).*?(\d{1,3})%|\b(\d{1,3})%/i);
    const pct = match ? " · " + (match[1] || match[2]) + "%" : "";
    return "• <b>" + escapeHtml(job.title).slice(0, 75) + "</b>\n  " + label + pct;
  });
  const total = jobs.length;
  const finished = completed + failed + skipped;
  const body = "🚀 <b>FETCHJAV · BULK CONTROL</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    "📦 Jobs: <b>" + total + "</b> · 📈 Finished: <b>" + finished + "/" + total + "</b>\n" +
    "🎉 Done: <b>" + completed + "</b> · ❌ Failed: <b>" + failed + "</b> · ♻️ Skipped: <b>" + skipped + "</b>\n" +
    "⬇️ Download: <b>" + count("download") + "</b> · 🧩 Assembly: <b>" + count("assembly") + "</b> · ⬆️ Upload: <b>" + count("upload") + "</b> · ⏳ Queued: <b>" + count("queued") + "</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    (lines.length ? lines.join("\n") : "<i>All selected jobs have finished.</i>") +
    (active.length > lines.length ? "\n…and " + (active.length - lines.length) + " more active/queued jobs" : "") +
    "\n\n<i>Completed uploads are counted above and cleared from this live list.</i>";
  try {
    await state.api.editMessageText(state.chatId, state.messageId, body, { parse_mode: "HTML" });
  } catch (error) {
    if (!String(error.message).includes("message is not modified"))
      console.error("[FetchJAV] Bulk dashboard edit failed:", error.message);
  } finally {
    state.editing = false;
    if (state.closed && state.timer) { clearTimeout(state.timer); state.timer = null; }
  }
}
async function queueListingEntries(ctx, batchId, requestedEntries) {
  const batch = listingBatches.get(batchId);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.reply("This listing selection expired. Send the listing URL again.");
  const selected = requestedEntries.filter(entry => sessions.has(entry.id));
  if (!selected.length) return ctx.reply("No unprocessed videos remain in this selection.");
  const mode = batch.mode || "main";
  const dashboard = await ctx.reply("🚀 <b>" + (mode === "filenext" ? "FILENEXT MODE" : "FETCHJAV") + " · BULK CONTROL</b>\n\nStarting " + selected.length +
    " selected videos…", { parse_mode: "HTML" });
  const bulkState = {
    chatId: ctx.chat.id, messageId: dashboard.message_id, api: ctx.api,
    jobs: new Map(), lastEditAt: 0, editing: false, timer: null, closed: false, mode
  };
  for (const entry of selected) {
    bulkState.jobs.set(entry.id, { title: entry.title, stage: "queued", status: "Queued" });
  }
  await refreshBulkDashboard(bulkState, true);
  // Initialize every selected job independently. A preflight/database error
  // for one entry must never prevent later entries from entering the pipeline.
  await Promise.allSettled(selected.map(async entry => {
    try {
      await downloadAndDeliver(ctx, entry.id, { acknowledge: false, bulkState, quality: mode === "filenext" ? fileNextModeQuality : defaultQuality });
    } catch (error) {
      const job = bulkState.jobs.get(entry.id);
      if (job) {
        job.stage = "failed";
        job.status = String(error?.message || error || "Queue initialization failed");
      }
      console.error("[FetchJAV] Bulk job initialization failed (" + entry.id + "):", error);
      await refreshBulkDashboard(bulkState);
    }
  }));
  bulkState.started = true;
  await refreshBulkDashboard(bulkState);
}
async function queueListingCount(ctx, batchId, requested) {
  const batch = listingBatches.get(batchId);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.reply("This listing selection expired. Send the listing URL again.");
  const count = Math.max(1, Math.min(batch.entries.length, Number.parseInt(requested, 10) || 0));
  const selected = batch.entries.slice(0, count).filter(entry => sessions.has(entry.id));
  return queueListingEntries(ctx, batchId, selected);
}
async function refreshListingBatch(batchId, batch, force = false) {
  if (!batch?.messageId || batch.refreshing) return;
  const now = Date.now();
  const interval = 4000;
  if (!force && now - (batch.lastEditAt || 0) < interval) {
    if (!batch.refreshTimer) {
      batch.refreshTimer = setTimeout(() => {
        batch.refreshTimer = null;
        refreshListingBatch(batchId, batch).catch(error =>
          console.error("[FetchJAV] Background listing refresh failed:", error.message));
      }, Math.max(250, interval - (now - (batch.lastEditAt || 0))));
    }
    return;
  }
  batch.refreshing = true;
  batch.lastEditAt = now;
  const page = Math.min(batch.currentPage || 0,
    Math.max(0, Math.ceil(batch.entries.length / LISTING_PAGE_SIZE) - 1));
  batch.currentPage = page;
  try {
    await batch.api.editMessageText(batch.chatId, batch.messageId,
      listingMessage(batch.url, batch, page), {
        parse_mode: "HTML",
        reply_markup: listingKeyboard(batchId, batch, page)
      });
  } catch (error) {
    if (!String(error.message).includes("message is not modified"))
      console.error("[FetchJAV] Background listing refresh failed:", error.message);
  } finally {
    batch.refreshing = false;
  }
}
async function inspectListing(ctx, url, search = null, mode = "main") {
  const status = await ctx.reply(
    search
      ? "🔎 <b>MISSAV · SEARCHING</b>\n\nSearching <b>" + escapeHtml(search.query) + "</b>. Fetching the first 2 pages; remaining pages will scan in the background…"
      : "🔎 <b>FETCHJAV · QUICK SCAN</b>\n\nFetching the first 2 pages now. The remaining pages will continue scanning in the background…",
    { parse_mode: "HTML" }
  );
  let resolveInitial;
  let rejectInitial;
  const initialReady = new Promise((resolve, reject) => {
    resolveInitial = resolve;
    rejectInitial = reject;
  });
  let initialSettled = false;
  let batchId = null;
  let batch = null;
  let pagesProcessed = 0;
  let checkedHistory = 0;
  let lastScanEdit = 0;
  let processing = Promise.resolve();
  const seenVideoUrls = new Set();

  const finishInitial = () => {
    if (!initialSettled) {
      initialSettled = true;
      resolveInitial();
    }
  };
  const createBatch = async () => {
    if (batch) return;
    batchId = randomUUID();
    batch = {
      chatId: ctx.chat.id, userId: ctx.from.id, entries: [],
      selectedIds: new Set(), pagesScanned: pagesProcessed, duplicates: 0,
      url, messageId: status.message_id, api: ctx.api, scanDone: false, mode,
      searchQuery: search?.query || "", searchType: search?.type || "",
      currentPage: 0, lastEditAt: 0, refreshing: false, refreshTimer: null
    };
    listingBatches.set(batchId, batch);
    await refreshListingBatch(batchId, batch, true);
  };
  const processPage = async event => {
    pagesProcessed = Math.max(pagesProcessed, Number(event.page) || 0);
    const videos = Array.isArray(event.videos) ? event.videos : [];
    for (const video of videos) {
      const videoUrl = video?.url;
      if (!videoUrl || seenVideoUrls.has(videoUrl)) continue;
      seenVideoUrls.add(videoUrl);
      const identity = identifyVideo(videoUrl);
      if (identity.code && (mode === "filenext" ? fileNextModeActiveCodes : activeCodes).has(identity.code)) {
        if (batch) batch.duplicates++;
        else pendingDuplicates++;
        continue;
      }
      let previous = null;
      try {
        previous = await (mode === "filenext" ? fileNextModeStore : store).isUploaded(identity.code, videoUrl);
      } catch (error) {
        console.error("[FetchJAV] Listing duplicate check failed:", error.message);
      }
      checkedHistory++;
      if (previous) {
        if (batch) batch.duplicates++;
        else pendingDuplicates++;
        continue;
      }
      const id = randomUUID();
      const title = video.title || identity.code || "MissAV video";
      sessions.set(id, {
        chatId: ctx.chat.id, userId: ctx.from.id, url: videoUrl,
        result: { title, thumbnail: video.thumbnail || "", site: "MissAV" },
        identity, mode
      });
      const entry = { id, title, code: identity.code || "Video" };
      if (batch) batch.entries.push(entry);
      else pendingEntries.push(entry);
    }
    if (!batch && (pagesProcessed >= 2 || videos.length === 0)) {
      await createBatch();
      batch.entries.push(...pendingEntries);
      batch.duplicates += pendingDuplicates;
      pendingEntries = [];
      pendingDuplicates = 0;
      await refreshListingBatch(batchId, batch, true);
      finishInitial();
    } else if (batch) {
      batch.pagesScanned = pagesProcessed;
      await refreshListingBatch(batchId, batch);
    }
    const now = Date.now();
    if (now - lastScanEdit >= 3500) {
      lastScanEdit = now;
      console.log("[FetchJAV][BULK] Background listing scan page " + pagesProcessed +
        " · new " + (batch?.entries.length || pendingEntries.length) +
        " · history checked " + checkedHistory);
    }
  };

  let pendingEntries = [];
  let pendingDuplicates = 0;
  const scanner = runFetchJav("list", url, storage, event => {
    if (event.event === "listing_progress") {
      const now = Date.now();
      if (event.stage === "page_start" && event.page <= 2 && now - lastScanEdit >= 3500 && !batch) {
        lastScanEdit = now;
        void safeEdit(ctx, status.message_id,
          "🔎 <b>FETCHJAV · QUICK SCAN</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
          "🌐 <code>" + escapeHtml(new URL(url).hostname) + "</code>\n" +
          "📄 Page <b>" + event.page + "</b> / 300\n" +
          "🎬 Videos discovered: <b>" + event.found + "</b>\n\n" +
          "<i>Preparing the first 2 pages…</i>");
      }
    } else if (event.event === "listing_page") {
      processing = processing.then(() => processPage(event)).catch(error => {
        console.error("[FetchJAV] Listing page processing failed:", error);
        if (!batch) {
          rejectInitial(error);
          initialSettled = true;
        }
      });
    }
  });

  scanner.promise.then(async result => {
    await processing;
    if (!batch) {
      await createBatch();
      batch.entries.push(...pendingEntries);
      batch.duplicates += pendingDuplicates;
      pendingEntries = [];
      pendingDuplicates = 0;
      await refreshListingBatch(batchId, batch, true);
      finishInitial();
    }
    batch.pagesScanned = Math.max(batch.pagesScanned, result.pages_scanned || pagesProcessed);
    batch.scanDone = true;
    batch.maxPagesReached = Boolean(result.max_pages_reached);
    await refreshListingBatch(batchId, batch, true);
    if (!batch.entries.length) {
      await batch.api.editMessageText(batch.chatId, batch.messageId,
        "♻️ <b>SCAN COMPLETE · NO NEW VIDEOS</b>\n\nChecked <b>" +
        batch.pagesScanned + "</b> listing pages. All discovered videos are already in your upload history.",
        { parse_mode: "HTML" }).catch(() => {});
    }
  }).catch(async error => {
    if (!batch) {
      try {
        await safeEdit(ctx, status.message_id,
          "❌ <b>MISSAV LISTING FAILED</b>\n\n<code>" +
          escapeHtml(String(error.message || error).slice(0, 600)) + "</code>");
      } catch {}
      if (!initialSettled) {
        initialSettled = true;
        rejectInitial(error);
      }
      return;
    }
    batch.scanDone = true;
    batch.scanError = String(error.message || error);
    await refreshListingBatch(batchId, batch, true);
  });

  await initialReady;
}
async function startMissavSearch(ctx, rawQuery, mode = "main") {
  const query = String(rawQuery || "").trim().toUpperCase();
  if (!/^[A-Z]{2,12}(?:-\d{2,10})?$/.test(query)) {
    return ctx.reply("❌ Invalid search format. Use a prefix like <code>ABF</code> or a video code like <code>ABF-389</code>.", { parse_mode: "HTML" });
  }
  const type = query.includes("-") ? "video-code" : "prefix";
  const url = "https://missav.ai/search/" + encodeURIComponent(query);
  return inspectListing(ctx, url, { query, type }, mode);
}
async function inspectUrl(ctx, url, mode = "main") {
  if (isMissAVListing(url)) return inspectListing(ctx, url, null, mode);
  const status = await ctx.reply("🔎 <b>FETCHJAV · CHECKING LINK</b>\n\nResolving the video page…", { parse_mode: "HTML" });
  try {
    const result = await runFetchJav("inspect", url, storage).promise;
    const identity = identifyVideo(url);
    const previous = await (mode === "filenext" ? fileNextModeStore : store).isUploaded(identity.code, url);
    if (previous) {
      await safeEdit(ctx, status.message_id,
        "♻️ <b>ALREADY UPLOADED</b>\n\n" +
        "🎬 " + escapeHtml(result.title) +
        "\n🆔 Code: <code>" + escapeHtml(identity.code || "Matched URL") + "</code>" +
        "\n📅 Previously uploaded: " + escapeHtml(previous.uploaded_at || "recorded") +
        "\n\nThis video is already in your Telegram upload history.");
      return;
    }
    const id = randomUUID();
    sessions.set(id, { chatId: ctx.chat.id, userId: ctx.from.id, url, result, identity, mode });
    const selectedQuality = defaultQualityLabel(mode === "filenext" ? fileNextModeQuality : defaultQuality);
    const identityCode = identity.code || "Video";
    const captionWithQuality = "🎬 <b>" + escapeHtml(result.title) + "</b>\n" +
      "━━━━━━━━━━━━━━━━━━━━\n" +
      "🆔 <code>" + escapeHtml(identityCode) + "</code>\n" +
      "🌐 " + escapeHtml(result.site || new URL(url).hostname) + "\n" +
      "🎞 Default quality  ·  <b>" + escapeHtml(selectedQuality) + "</b>\n" +
      (result.duration ? "⏱ " + formatDuration(result.duration) + "\n" : "") +
      (result.estimated_size > 0 ? "📦 " + formatBytes(result.estimated_size) + "\n" : "") +
      "\n<i>Ready to download</i>";
    const keyboard = new InlineKeyboard()
      .text("⬇️ Download · " + selectedQuality, "download:" + id)
      .text("🎞 Choose quality", "qualitypick:" + id).row()
      .url("🌐 Open source", url);
    if (result.thumbnail) {
      await ctx.api.deleteMessage(ctx.chat.id, status.message_id).catch(() => {});
      await ctx.replyWithPhoto(new InputFile(result.thumbnail), {
        caption: captionWithQuality, parse_mode: "HTML", reply_markup: keyboard
      });
    } else {
      await safeEdit(ctx, status.message_id, captionWithQuality, { reply_markup: keyboard });
    }
  } catch (error) {
    await safeEdit(ctx, status.message_id,
      "❌ <b>FETCHJAV · LINK FAILED</b>\n\n<code>" +
      escapeHtml(String(error.message).slice(0, 700)) + "</code>");
  }
}
async function downloadAndDeliver(ctx, taskId, { acknowledge = true, autoState = null, bulkState = null, quality = null } = {}) {
  // Acknowledge Telegram's callback immediately. GitHub duplicate checks can
  // take several seconds; delaying this acknowledgement makes the button look dead.
  if (acknowledge) await ctx.answerCallbackQuery({ text: "Checking upload history…" });
  const session = sessions.get(taskId);
  if (!session || session.chatId !== ctx.chat.id || session.userId !== ctx.from.id) {
    return ctx.reply("This download card expired. Send the video URL again.");
  }
  const filenextMode = session.mode === "filenext" || bulkState?.mode === "filenext";
  const jobStore = filenextMode ? fileNextModeStore : store;
  const jobDownloadQueue = filenextMode ? fileNextModeDownloadQueue : downloadQueue;
  const jobAssemblyQueue = filenextMode ? fileNextModeAssemblyQueue : assemblyQueue;
  const jobUploadQueue = filenextMode ? fileNextModeUploadQueue : uploadQueue;
  const jobActiveCodes = filenextMode ? fileNextModeActiveCodes : activeCodes;
  quality = quality || (filenextMode ? fileNextModeQuality : defaultQuality);
  const identity = session.identity || identifyVideo(session.url);
  if (identity.code && jobActiveCodes.has(identity.code)) {
    if (bulkState) {
      const job = bulkState.jobs.get(taskId);
      if (job) { job.stage = "skipped"; job.status = "Already processing"; }
      await refreshBulkDashboard(bulkState);
      return;
    }
    return ctx.reply("This video is already being processed.");
  }
  const previous = await jobStore.isUploaded(identity.code, session.url);
  if (previous) {
    sessions.delete(taskId);
    if (bulkState) {
      const job = bulkState.jobs.get(taskId);
      if (job) { job.stage = "skipped"; job.status = "Already uploaded"; }
      await refreshBulkDashboard(bulkState);
      return;
    }
    return ctx.reply("♻️ This video is already in your upload history.");
  }
  sessions.delete(taskId);
  if (identity.code) jobActiveCodes.add(identity.code);
  const autoJob = autoState ? { title: session.result.title || identity.code || "Video", status: "🟡 <b>QUEUED</b> · " + escapeHtml(identity.code || "Video") } : null;
  if (autoState) { autoState.jobs.set(taskId, autoJob); await refreshAutoDashboard(autoState); }
  const bulkJob = bulkState?.jobs.get(taskId);
  const status = autoState || bulkState ? { message_id: (autoState || bulkState).messageId } : await ctx.reply(
    "🟡 <b>FETCHJAV · QUEUED</b>\n\n🌐 " + escapeHtml(new URL(session.url).hostname) +
    "\n⏳ Waiting for a download worker…", { parse_mode: "HTML" }
  );
  const updateStatus = async message => {
    if (autoState) {
      autoJob.status = message;
      // Never let the dashboard's 4-second progress throttle hide a real
      // pipeline transition (especially READY -> UPLOAD / upload start).
      const stageChanged = /PREPARING DOWNLOAD|WAITING FOR ASSEMBLY|ASSEMBLING MP4|FINALIZING VIDEO|VIDEO READY|PREPARING DELIVERY|TELEGRAM UPLOAD|TELEGRAM TRANSFER|FILENEXT UPLOAD|FILENEXT TRANSFER|COMPLETED|DELIVERY FAILED|CANCELLED|FAILED/i.test(message);
      await refreshAutoDashboard(autoState, stageChanged);
    }
    else if (bulkState) {
      if (bulkJob) {
        bulkJob.status = message;
        if (message.includes("DELIVERY COMPLETE")) bulkJob.stage = "complete";
        else if (message.includes("FAILED")) bulkJob.stage = "failed";
        else if (message.includes("CANCELLED")) bulkJob.stage = "failed";
        else bulkJob.stage = state.stage;
      }
      await refreshBulkDashboard(bulkState);
    } else await safeEdit({ api: ctx.api, chat: ctx.chat }, status.message_id, message);
  };
  const state = { chatId: ctx.chat.id, cancelled: false, handle: null, stage: "queued" };
  activeDownloads.set(taskId, state);

  // Bound every stage's waiting room so bulk jobs cannot fill Colab storage
  // with completed segments or assembled files waiting for the next worker.
  while (!state.cancelled && (
    jobDownloadQueue.size + jobDownloadQueue.pending >= jobDownloadQueue.concurrency * 2 ||
    jobAssemblyQueue.size + jobAssemblyQueue.pending >= jobAssemblyQueue.concurrency * 2 ||
    jobUploadQueue.size + jobUploadQueue.pending >= jobUploadQueue.concurrency * 2
  )) await sleep(1000);
  if (state.cancelled) {
    activeDownloads.delete(taskId);
    if (identity.code) jobActiveCodes.delete(identity.code);
    await updateStatus("🛑 <b>FETCHJAV · CANCELLED</b>\n\nJob cancelled before entering the download queue.");
    return;
  }

  state.stage = "download";
  jobDownloadQueue.add(async () => {
    if (state.cancelled) throw new Error("Cancelled before download started");
    await updateStatus(
      "🔎 <b>FETCHJAV · PREPARING DOWNLOAD</b>\n\nResolving stream and preparing segments…");
    const startedAt = Date.now();
    // One Telegram progress edit at most every 4 seconds. Set the timestamp
    // before awaiting the API call so bursts cannot overlap into extra edits.
    let lastUpdate = Date.now();
    let lastPhaseUpdate = 0;
    let estimatedSize = Number(session.result.estimated_size || 0);
    let sizeConfidence = session.result.size_confidence || "unknown";
    const handle = runFetchJav("download", session.url, storage, async event => {
      const now = Date.now();
      const source = escapeHtml(new URL(session.url).hostname);
      const title = escapeHtml(session.result.title || "Video download");
      if (event.event === "size") {
        estimatedSize = Number(event.estimated_size || 0);
        sizeConfidence = event.confidence || "unknown";
        lastUpdate = now;
        await updateStatus(
          "🔎 <b>FETCHJAV · SIZE DETECTED</b>\n" +
          "━━━━━━━━━━━━━━━━━━━━\n" +
          "📄 <b>" + title + "</b>\n" +
          "📦 Estimated size: <b>" + (estimatedSize > 0 ? formatBytes(estimatedSize) : "Unknown") + "</b>\n" +
          "🎯 Confidence: <b>" + escapeHtml(sizeConfidence) + "</b>\n" +
          (estimatedSize > TELEGRAM_SAFE_PART_BYTES ? "✂️ Telegram splitting will likely be required\n" : "") +
          "━━━━━━━━━━━━━━━━━━━━\n<i>Preparing video segments…</i>");
        return;
      }
      if (event.event === "phase") {
        if (now - (lastPhaseUpdate || 0) < 2000) return;
        lastPhaseUpdate = now;
        if (event.phase === "merging") {
          const done = Number(event.current || 0), total = Number(event.total || 0);
          const percent = total > 0 ? Math.min(100, Math.floor(done / total * 100)) : 0;
          await updateStatus(
            "🧩 <b>FETCHJAV · ASSEMBLING MP4</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
            "🎬 <b>" + title + "</b>\n" +
            "📊 <b>" + percent + "%</b>  <code>" + progressBar(done, total) + "</code>\n" +
            "🧩 Segments: <code>" + done.toLocaleString("en-US") + " / " + total.toLocaleString("en-US") + "</code>\n" +
            "⚙️ Combining downloaded segments…\n" +
            "📦 Output: <code>One complete MP4 file</code>");
        } else if (event.phase === "remuxing") {
          const done = Number(event.current || 0), total = Number(event.total || 0);
          const percent = total > 0 ? Math.min(99, Math.floor(done / total * 100)) : 0;
          const speed = Number(event.speed || 0);
          await updateStatus(
            "🧩 <b>FETCHJAV · FFMPEG REMUXING</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
            "🎬 <b>" + title + "</b>\n" +
            "📊 <b>" + percent + "%</b>  <code>" + progressBar(done, total) + "</code>\n" +
            "📦 Processed: <code>" + formatBytes(done) + " / " + formatBytes(total) + "</code>\n" +
            "⚡ Speed: <code>" + (speed > 0 ? formatBytes(speed) + "/s" : "Calculating…") + "</code>\n" +
            "📤 Upload starts after MP4 validation.");
        } else {
          await updateStatus(
            "🧩 <b>FETCHJAV · FINALIZING VIDEO</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
            "🎬 <b>" + title + "</b>\n" +
            "⚙️ Validating and preparing the final MP4…\n" +
            "📤 Upload will start automatically when ready.");
        }
        return;
      }
      if (now - lastUpdate < 4000) return;
      lastUpdate = now;
      const percent = event.total > 0
        ? Math.max(0, Math.min(100, Math.floor(event.current / event.total * 100)))
        : 0;
      const speedBps = Math.max(0, Number(event.speed || 0));
      const speed = speedBps > 0 ? formatBytes(speedBps) + "/s" : "Calculating…";
      const eta = speedBps > 0 && estimatedSize > 0
        ? formatDuration((estimatedSize * (1 - percent / 100)) / speedBps) : "Calculating…";
      await updateStatus(
        "⬇️ <b>FETCHJAV · VIDEO DOWNLOAD</b>\n" +
        "━━━━━━━━━━━━━━━━━━━━\n" +
        "🎬 <b>" + title + "</b>\n" +
        "🌐 Source: <code>" + source + "</code>\n\n" +
        "📊 <b>" + percent + "%</b>  <code>" + progressBar(event.current, event.total) + "</code>\n" +
        "🧩 Segments: <code>" + event.current.toLocaleString("en-US") + " / " + event.total.toLocaleString("en-US") + "</code>\n" +
        "📦 Estimated file: <code>" + (estimatedSize > 0 ? formatBytes(estimatedSize) : "Unknown") + "</code>\n" +
        "⚡ Speed: <code>" + speed + "</code>\n" +
        "⏱ ETA: <code>" + eta + "</code>\n" +
        "━━━━━━━━━━━━━━━━━━━━\n" +
        "<i>Downloading source segments…</i>");
    }, { quality, workers: (filenextMode ? fileNextModeSegmentWorkers : segmentWorkers) });
    state.handle = handle;
    if (state.cancelled) handle.cancel();
    const file = await handle.promise;
    return { ...file, startedAt, downloadSeconds: (Date.now() - startedAt) / 1000 };
  }).then(async downloaded => {
    state.stage = "assembly";
    await updateStatus(
      "🧩 <b>FETCHJAV · WAITING FOR ASSEMBLY</b>\n\n📄 " + escapeHtml(session.result.title || "Video") +
      "\n📦 Segments downloaded successfully.\n\n⏳ Waiting for an assembly worker…");
    const file = await jobAssemblyQueue.add(async () => {
      if (state.cancelled) throw new Error("Cancelled before assembly started");
      await updateStatus(
        "🧩 <b>FETCHJAV · ASSEMBLING MP4</b>\n\n📄 " + escapeHtml(session.result.title || "Video") +
        "\n⚙️ Merging downloaded segments and preparing the final MP4…");
      const assemblyStartedAt = Date.now();
      let lastAssemblyUpdate = 0;
      const handle = runFetchJav("assemble", session.url, storage, async event => {
        const now = Date.now();
        if (event.event !== "phase" || now - lastAssemblyUpdate < 4000) return;
        lastAssemblyUpdate = now;
        const percent = event.total > 0
          ? Math.max(0, Math.min(100, Math.floor(event.current / event.total * 100))) : 0;
        await updateStatus(
          "🧩 <b>FETCHJAV · FINALIZING VIDEO</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
          "🎬 <b>" + escapeHtml(session.result.title || "Video") + "</b>\n" +
          "⚙️ FFmpeg is combining the downloaded segments.\n" +
          "📦 Output: <code>One complete MP4 file</code>\n\n" +
          "<i>Upload will begin automatically when validation finishes…</i>");
      }, { quality, workers: (filenextMode ? fileNextModeSegmentWorkers : segmentWorkers) });
      state.handle = handle;
      if (state.cancelled) handle.cancel();
      const assembled = await handle.promise;
      return { ...assembled, startedAt: downloaded.startedAt,
        downloadSeconds: downloaded.downloadSeconds,
        assemblySeconds: (Date.now() - assemblyStartedAt) / 1000 };
    });
    state.stage = "upload";
    await updateStatus(
      "✅ <b>FETCHJAV · VIDEO READY</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
      "🎬 <b>" + escapeHtml(file.title) + "</b>\n" +
      "📦 File size: <code>" + formatBytes(file.size) + "</code>\n" +
      "🎞 Resolution: <code>" + file.width + "×" + file.height + "</code>\n" +
      "⏱ Duration: <code>" + formatDuration(file.duration) + "</code>\n" +
      "⬇️ Download: <code>" + formatDuration(file.downloadSeconds || 0) + "</code> · " +
      "🧩 Assembly: <code>" + formatDuration(file.assemblySeconds || 0) + "</code>\n" +
      "━━━━━━━━━━━━━━━━━━━━\n⏳ Waiting for an upload worker…");
    console.log("[FetchJAV] Upload queued. Active: " + jobUploadQueue.pending + ", waiting: " + jobUploadQueue.size);
    await jobUploadQueue.add(async () => {
      console.log("[FetchJAV] Upload worker picked up: " + file.path);
      const doTelegram = !filenextMode && (uploadDestination === "telegram" || uploadDestination === "both");
      const doFileNext = filenextMode || uploadDestination === "filenext" || uploadDestination === "both";
      if (doFileNext && !fileNext.isConfigured)
        throw new Error("FileNext is selected but no API key is configured in the private database.");
      const telegramDestination = dumpChannel && dumpChannel !== "off" ? dumpChannel : String(ctx.chat.id);
      const linkDestination = fileNextChat && fileNextChat !== "off" ? fileNextChat : String(ctx.chat.id);
      const uploadStarted = Date.now();
      const sentMessages = [];
      const fileNextResults = [];
      const fileName = escapeHtml(String(file.path).split(/[\\/]/).pop() || "video.mp4");
      await updateStatus(
        "📤 <b>FETCHJAV</b>  <code>PREPARING DELIVERY</code>\n" +
        "━━━━━━━━━━━━━━━━━━━━\n" +
        "📁 <b>File</b>\n<code>" + fileName + "</code>\n" +
        "🎯 <b>Destination</b>: " + (doTelegram && doFileNext ? "Telegram + FileNext" : doTelegram ? "Telegram" : "FileNext") + "\n\n" +
        "⏳ Preparing upload…");
      // Establish MTProto before any optional Telegram splitting/probing work.
      // The worker is also warmed at bot startup, so this should normally be instant.
      if (doTelegram) {
        const connectionStartedAt = Date.now();
        await uploader.start();
        console.log("[FetchJAV] MTProto upload client ready in " +
          ((Date.now() - connectionStartedAt) / 1000).toFixed(2) + "s.");
      }
      let split = null;
      try {
        // Split only for Telegram. FileNext always gets the untouched original video.
        split = doTelegram
          ? await splitForTelegram(file.path, storage)
          : { parts: [], cleanupDir: null };
        const telegramParts = split.parts;

        if (doTelegram) {
          if (telegramParts.length > 1) {
            const destinationLabel = dumpChannel && dumpChannel !== "off"
              ? "configured dump channel" : "this chat";
            const splitNotice =
              "✂️ <b>FETCHJAV · TELEGRAM SPLIT REQUIRED</b>\n" +
              "━━━━━━━━━━━━━━━━━━━━\n" +
              "📄 <b>" + escapeHtml(file.title) + "</b>\n" +
              "📦 Original size: <b>" + formatBytes(file.size) + "</b>\n" +
              "🧩 Parts created: <b>" + telegramParts.length + "</b>\n" +
              "📏 Maximum part size: <b>" + formatBytes(TELEGRAM_SAFE_PART_BYTES) + "</b>\n" +
              "🎯 Destination: <b>" + destinationLabel + "</b>\n" +
              "━━━━━━━━━━━━━━━━━━━━\n<i>Uploading all parts in order…</i>";
            // A separate Telegram message makes the split event visible even
            // when the live progress message is edited repeatedly.
            if (!bulkState) await ctx.api.sendMessage(ctx.chat.id, splitNotice, { parse_mode: "HTML" });
            await updateStatus(splitNotice);
          }
          for (let partIndex = 0; partIndex < telegramParts.length; partIndex++) {
            const part = telegramParts[partIndex];
            const partLabel = telegramParts.length > 1 ? " · Part " + (partIndex + 1) + "/" + telegramParts.length : "";
            const partFileName = escapeHtml(String(part.path).split(/[\\/]/).pop() || "video.mp4");
            await updateStatus(
              "📤 <b>FETCHJAV · TELEGRAM UPLOAD</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
              "🎬 <b>" + escapeHtml(file.title) + "</b>\n" +
              "📁 Part: <code>" + (partIndex + 1) + "/" + telegramParts.length + "</code>\n" +
              "📦 Part size: <code>" + formatBytes(part.size) + "</code>\n" +
              "🎯 Destination: <code>" + escapeHtml(String(telegramDestination)) + "</code>\n" +
              "━━━━━━━━━━━━━━━━━━━━\n⏳ Connecting to MTProto…");
            let lastUpdate = Date.now(), lastBytes = 0, lastAt = lastUpdate;
            const sent = await uploader.upload({
              chatId: telegramDestination,
              path: part.path,
              caption: telegramParts.length > 1 ? file.title + " · Part " + (partIndex + 1) + "/" + telegramParts.length : file.title,
              duration: part.duration || file.duration,
              width: part.width || file.width,
              height: part.height || file.height,
              thumbnail: file.thumbnail,
              onProgress: async (current, total) => {
                const now = Date.now();
                if (now - lastUpdate < 4000) return;
                lastUpdate = now;
                const elapsed = Math.max(0.25, (now - lastAt) / 1000);
                const speed = Math.max(0, (current - lastBytes) / elapsed);
                const actualTotal = total || part.size;
                const percent = actualTotal > 0 ? Math.max(0, Math.min(100, Math.floor(current / actualTotal * 100))) : 0;
                const eta = speed > 0 ? formatDuration((actualTotal - current) / speed) : "Calculating…";
                await updateStatus(
                  "📤 <b>FETCHJAV · TELEGRAM TRANSFER</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
                  "🎬 <b>" + escapeHtml(file.title) + "</b>\n" +
                  "📁 Part: <code>" + (partIndex + 1) + "/" + telegramParts.length + "</code> · " +
                  "<code>" + escapeHtml(partFileName) + "</code>\n\n" +
                  "📊 <b>" + percent + "%</b>  <code>" + progressBar(current, actualTotal) + "</code>\n" +
                  "📦 Sent: <code>" + formatBytes(current) + " / " + formatBytes(actualTotal) + "</code>\n" +
                  "⚡ Speed: <code>" + formatBytes(speed) + "/s</code>\n" +
                  "⏱ ETA: <code>" + eta + "</code>\n" +
                  "🎯 To: <code>" + escapeHtml(String(telegramDestination)) + "</code>\n" +
                  "━━━━━━━━━━━━━━━━━━━━\n<i>WZGram · MTProto upload</i>");
                lastBytes = current; lastAt = now;
              }
            });
            sentMessages.push(sent.message_id ?? sent.id ?? null);
          }
        }


        if (doFileNext) {
            await updateStatus(
              "☁️ <b>FETCHJAV</b>  <code>FILENEXT UPLOAD</code>\n" +
              "━━━━━━━━━━━━━━━━━━━━\n" +
              "📄 <b>" + escapeHtml(file.title) + "</b>\n" +
              "📦 " + formatBytes(file.size) + " · Original file" + "\n\n" +
              "⏳ Uploading the complete video to FileNext…");
            let lastFileNextProgressAt = Date.now();
            let lastFileNextBytes = 0;
            let lastFileNextSampleAt = lastFileNextProgressAt;
            const fileNextStartedAt = Date.now();
            const result = await fileNext.uploadFile(file.path, {
              fileName: file.title + ".mp4",
              mimeType: "video/mp4",
              onProgress: ({ sent, total }) => {
                const now = Date.now();
                if (sent < total && now - lastFileNextProgressAt < 4000) return;
                lastFileNextProgressAt = now;
                if (sent >= total) return;
                const elapsed = Math.max(0.25, (now - lastFileNextSampleAt) / 1000);
                const speed = Math.max(0, (sent - lastFileNextBytes) / elapsed);
                const eta = speed > 0 ? (total - sent) / speed : 0;
                const percent = total > 0 ? Math.max(0, Math.min(100, Math.floor(sent / total * 100))) : 0;
                lastFileNextBytes = sent;
                lastFileNextSampleAt = now;
                void updateStatus(
                  "☁️ <b>FETCHJAV · FILENEXT TRANSFER</b>\n" +
                  "━━━━━━━━━━━━━━━━━━━━\n" +
                  "🎬 <b>" + escapeHtml(file.title) + "</b>\n" +
                  "📊 <b>" + percent + "%</b>  <code>" + progressBar(sent, total) + "</code>\n" +
                  "📦 Sent: <code>" + formatBytes(sent) + " / " + formatBytes(total) + "</code>\n" +
                  "⚡ Speed: <code>" + formatBytes(speed) + "/s</code>\n" +
                  "⏱ ETA: <code>" + formatDuration(eta) + "</code>\n" +
                  "🎯 Destination: <code>FileNext</code>\n" +
                  "━━━━━━━━━━━━━━━━━━━━\n<i>Uploading original MP4 in parallel chunks…</i>"
                ).catch(() => {});
              }
            });
            fileNextResults.push(result);
          const keyboard = new InlineKeyboard();
          for (let i = 0; i < fileNextResults.length; i++) {
            keyboard.url(fileNextResults.length > 1 ? "▶️ Part " + (i + 1) + "/" + fileNextResults.length : "▶️ Watch on FileNext", fileNextResults[i].share_url).row();
          }
          const linkCaption = fileNextResults.map((item, index) =>
            "🔗 " + escapeHtml(item.share_url)
          ).join("\n");
          const cardCaption = "🎬 <b>" + escapeHtml(file.title) + "</b>\n\n" +
            "☁️ <b>FileNext · Uploaded</b>\n" +
            "📦 " + formatBytes(file.size) + "\n" +
            "🎞 " + file.width + "×" + file.height + "\n\n" +
            linkCaption;
          if (file.thumbnail) {
            await ctx.api.sendPhoto(linkDestination, new InputFile(file.thumbnail), {
              caption: cardCaption, parse_mode: "HTML", reply_markup: keyboard
            });
          } else {
            await ctx.api.sendMessage(linkDestination, cardCaption, {
              parse_mode: "HTML", reply_markup: keyboard, link_preview_options: { is_disabled: false }
            });
          }
        }

        if (autoState) autoState.completed++;
        const historyRecord = {
          schema_version: 1,
          source: identity.source,
          code: identity.code || identity.canonical_url,
          canonical_url: identity.canonical_url,
          original_url: session.url,
          title: file.title,
          duration: file.duration,
          width: file.width,
          height: file.height,
          size_bytes: file.size,
          telegram_part_count: telegramParts.length,
          upload_destination: uploadDestination,
          telegram_chat_id: doTelegram ? String(telegramDestination) : null,
          telegram_message_id: sentMessages[0] ?? null,
          telegram_message_ids: sentMessages,
          filenext_file_ids: fileNextResults.map(item => item.file_id),
          filenext_share_urls: fileNextResults.map(item => item.share_url),
          filenext_chat_id: doFileNext ? String(linkDestination) : null,
          uploaded_at: new Date().toISOString()
        };
        if (filenextMode) { historyRecord.upload_destination = "filenext-mode"; historyRecord.telegram_chat_id = null; historyRecord.telegram_message_id = null; historyRecord.telegram_message_ids = []; historyRecord.filenext_share_url = fileNextResults[0]?.share_url || null; }
        await jobStore.saveUpload(historyRecord);
        if (split.cleanupDir) await rm(split.cleanupDir, { recursive: true, force: true }).catch(() => {});
        await unlink(file.path).catch(() => {});
        if (file.thumbnail) await unlink(file.thumbnail).catch(() => {});
        // Do not send a separate completion notification. Keep completion
        // counters accurate in Auto/Bulk dashboards; manual chats retain the
        // last live transfer status instead of receiving another message.
        if (autoState) {
          autoJob.status = "✅ <b>COMPLETED</b>";
          await refreshAutoDashboard(autoState);
        } else if (bulkState && bulkJob) {
          bulkJob.stage = "complete";
          bulkJob.status = "Completed";
          await refreshBulkDashboard(bulkState);
        }
      } catch (error) {
        console.error("[FetchJAV] Delivery failed:", error);
        const diagnosticDir = resolve(process.env.LOG_DIR || "./logs");
        const diagnostic = [
          "",
          "============================================================",
          "Time: " + new Date().toISOString(),
          "Title: " + String(file.title || "Unknown"),
          "Source: " + String(session.url || "Unknown"),
          "File: " + String(file.path || "Unknown"),
          "Size: " + String(file.size || "Unknown"),
          "Telegram destination: " + String(telegramDestination),
          "Telegram parts completed: " + sentMessages.length,
          "FileNext uploads completed: " + fileNextResults.length,
          "Error: " + String(error?.stack || error?.message || error)
        ].join("\n") + "\n";
        await mkdir(diagnosticDir, { recursive: true }).catch(() => {});
        await appendFile(resolve(diagnosticDir, "telegram-upload.log"), diagnostic).catch(logError =>
          console.error("[FetchJAV] Could not write upload diagnostic:", logError)
        );
        const partial = (doTelegram && sentMessages.length ? "Telegram completed for " + sentMessages.length + " part(s). " : "") +
          (doFileNext && fileNextResults.length ? "FileNext upload completed. " : "");
        await updateStatus(
          "❌ <b>FETCHJAV · DELIVERY FAILED</b>\n\n" +
          "📄 " + escapeHtml(file.title) + "\n" +
          escapeHtml(partial) + "💾 Original retained: <code>" + escapeHtml(file.path) + "</code>\n\n" +
          "<code>" + escapeHtml(String(error.message).slice(0, 600)) + "</code>");
      }
    });
  }).catch(async error => {
    await updateStatus(
      "❌ <b>FETCHJAV · " + escapeHtml(String(state.stage || "PIPELINE").toUpperCase()) + " FAILED</b>\n\n<code>" +
      escapeHtml(String(error.message).slice(0, 700)) + "</code>");
  }).finally(() => {
    activeDownloads.delete(taskId);
    if (identity.code) jobActiveCodes.delete(identity.code);
  });
}

function mainMenuText() {
  const destination = ({ telegram: "Telegram", filenext: "FileNext", both: "Telegram + FileNext" }[uploadDestination] || "Telegram");
  return "🎬 <b>FETCHJAV</b>  <code>MEDIA CONTROL</code>\n━━━━━━━━━━━━━━━━━━━━\n" +
    "🟢 <b>BOT ONLINE</b>\n🌐 Sources  ·  JableTV / MissAV\n🎯 Delivery  ·  " + destination + "\n\n" +
    "Send a supported video URL or MissAV listing URL to inspect it.\n\n" +
    "<i>Choose a control below to manage downloads and settings.</i>";
}
function mainMenuKeyboard() {
  return new InlineKeyboard()
    .text("☁️ FileNext Mode", "filenextmode:open").row()
    .text("🔎 Search MissAV", "searchprompt").row()
    .text("📊 Live status", "panel:status")
    .text("⚙️ Settings", "settings:home").row()
    .text("🤖 Auto mode", "panel:auto")
    .text("❔ Help", "panel:help");
}
bot.command("start", async ctx => {
  if (!allowed(ctx)) return ctx.reply("Access denied.");
  await ctx.reply(mainMenuText(), { parse_mode: "HTML", reply_markup: mainMenuKeyboard() });
});
bot.callbackQuery("searchprompt", async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  pendingMissavSearches.add(String(ctx.from.id));
  await ctx.answerCallbackQuery();
  await ctx.reply(
    "🔎 <b>MISSAV ADVANCED SEARCH</b>\n\n" +
    "Send a video code or prefix:\n" +
    "• <code>ABF-389</code> — search a specific video code\n" +
    "• <code>ABF</code> — search the complete code prefix and scan its pages",
    { parse_mode: "HTML" }
  );
});
bot.command("search", async ctx => {
  if (!allowed(ctx)) return ctx.reply("Access denied.");
  const query = String(ctx.match || "").trim();
  if (query) return startMissavSearch(ctx, query);
  pendingMissavSearches.add(String(ctx.from.id));
  await ctx.reply(
    "🔎 <b>MISSAV ADVANCED SEARCH</b>\n\n" +
    "Send a video code or prefix:\n" +
    "• <code>ABF-389</code> — search a specific video code\n" +
    "• <code>ABF</code> — search the complete code prefix and scan its pages\n\n" +
    "The results include individual download buttons, download all, and custom quantity.",
    { parse_mode: "HTML" }
  );
});
bot.command("help", async ctx => {
  if (!allowed(ctx)) return;
  await ctx.reply(
    "<b>FETCHJAV COMMANDS</b>\n/start — Open bot\n/search — Search MissAV by code or prefix\n/help — Help\n/status — Queue status\n/settings — Configure workers and upload destinations\n/auto — Start random MissAV autopilot\n/auto status — Autopilot status\n/stopauto — Stop autopilot\n/cancel — Cancel your active download\n\nSend a JableTV or MissAV video URL to begin.",
    { parse_mode: "HTML" }
  );
});
function fileNextModeText() {
  return `☁️ <b>FILENEXT MODE</b>
━━━━━━━━━━━━━━━━━━━━
⬇️ Downloads ${fileNextModeDownloadQueue.pending}/${fileNextModeDownloadQueue.concurrency} · ⬆️ Uploads ${fileNextModeUploadQueue.pending}/${fileNextModeUploadQueue.concurrency}

Separate upload history and duplicate tracking. Send video URLs or MissAV listing URLs for bulk selection.`;
}
function fileNextModeSettingsText() {
  return `☁️ <b>FILENEXT MODE WORKERS</b>
━━━━━━━━━━━━━━━━━━━━
⬇️ Download: <b>${fileNextModeDownloadQueue.concurrency}/5</b>
⬆️ Upload: <b>${fileNextModeUploadQueue.concurrency}/5</b>
🧩 Assembly: <b>${fileNextModeAssemblyQueue.concurrency}/5</b>
🧵 Segments/video: <b>${fileNextModeSegmentWorkers}/16</b>
🎞 Quality: <b>${escapeHtml(defaultQualityLabel(fileNextModeQuality))}</b>`;
}
function fileNextModeSettingsKeyboard() {
  return new InlineKeyboard()
    .text("⬇️ Download −", "fnworkers:download:" + Math.max(1, fileNextModeDownloadQueue.concurrency - 1))
    .text("＋", "fnworkers:download:" + Math.min(5, fileNextModeDownloadQueue.concurrency + 1)).row()
    .text("⬆️ Upload −", "fnworkers:upload:" + Math.max(1, fileNextModeUploadQueue.concurrency - 1))
    .text("＋", "fnworkers:upload:" + Math.min(5, fileNextModeUploadQueue.concurrency + 1)).row()
    .text("‹ Settings", "settings:home");
}
function qualitySettingsText() {
  return "🎞 <b>DEFAULT VIDEO QUALITY</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    "Current default  ·  <b>" + escapeHtml(defaultQualityLabel(defaultQuality)) + "</b>\n\n" +
    "<i>New downloads, including bulk and Auto mode, use this quality automatically. You can change it any time.</i>";
}
function qualitySettingsKeyboard() {
  const choices = [
    ["highest", "Best available"],
    ["1080", "1080p"],
    ["720", "720p"],
    ["480", "480p"],
    ["360", "360p"]
  ];
  const keyboard = new InlineKeyboard();
  for (const [value, label] of choices) {
    keyboard.text((defaultQuality === value ? "✓ " : "🎞 ") + label,
      "defaultquality:" + value);
    if (value === "highest" || value === "720" || value === "360") keyboard.row();
  }
  return keyboard.row().text("‹ Settings", "settings:home").text("⌂ Main", "panel:home");
}
function settingsHomeText() {
  const destination = { telegram: "Telegram only", filenext: "FileNext only", both: "Telegram + FileNext" }[uploadDestination] || "Telegram only";
  return "⚙️ <b>FETCHJAV CONTROL PANEL</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    "📡 <b>DELIVERY</b>  · " + destination + "\n" +
    "🎞 <b>QUALITY</b>  · " + escapeHtml(defaultQualityLabel(defaultQuality)) + "\n" +
    "⚡ <b>PIPELINE</b>\n" +
    "  ⬇️ Download  <b>" + downloadQueue.concurrency + "/3</b>\n" +
    "  🧩 Assembly  <b>" + assemblyQueue.concurrency + "/2</b>\n" +
    "  ⬆️ Upload  <b>" + uploadQueue.concurrency + "/3</b>\n" +
    "  🧵 Segments/video  <b>" + segmentWorkers + "/16</b>\n\n" +
    "Choose a panel to configure. Changes are saved to your private database.";
}
function settingsHomeKeyboard() {
  return new InlineKeyboard()
    .text("⚡ Performance", "settings:workers")
    .text("📤 Delivery", "settings:delivery").row()
    .text("🎞 Quality", "settings:quality")
    .text("☁️ FileNext", "settings:filenext")
    .text("☁️ Mode", "settings:filenextmode").row()
    .text("📊 Live status", "panel:status")
    .text("⌂ Main menu", "panel:home");
}
function workerSettingsText() {
  return "⚡ <b>PERFORMANCE & WORKERS</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    "⬇️ <b>Download pool</b>  · " + downloadQueue.concurrency + " / 3\n" +
    "🧩 <b>Assembly pool</b>  · " + assemblyQueue.concurrency + " / 2\n" +
    "⬆️ <b>Upload pool</b>  · " + uploadQueue.concurrency + " / 3\n" +
    "🧵 <b>Segments per video</b>  · " + segmentWorkers + " / 16\n\n" +
    "<i>Adjust each pipeline stage independently. More workers increase parallelism and resource usage.</i>";
}
function workerSettingsKeyboard() {
  return new InlineKeyboard()
    .text("⬇️ Download −", "workers:download:" + Math.max(1, downloadQueue.concurrency - 1))
    .text("＋", "workers:download:" + Math.min(3, downloadQueue.concurrency + 1)).row()
    .text("🧩 Assembly −", "workers:assembly:" + Math.max(1, assemblyQueue.concurrency - 1))
    .text("＋", "workers:assembly:" + Math.min(2, assemblyQueue.concurrency + 1)).row()
    .text("⬆️ Upload −", "workers:upload:" + Math.max(1, uploadQueue.concurrency - 1))
    .text("＋", "workers:upload:" + Math.min(3, uploadQueue.concurrency + 1)).row()
    .text("🧵 Segments −", "workers:segments:" + Math.max(1, segmentWorkers - 1))
    .text("＋", "workers:segments:" + Math.min(16, segmentWorkers + 1)).row()
    .text("‹ Settings", "settings:home").text("⌂ Main", "panel:home");
}
function deliverySettingsText() {
  return "📤 <b>DELIVERY ROUTING</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    "🎯 <b>Destination</b>\n" +
    "  " + ({ telegram: "📨 Telegram only", filenext: "☁️ FileNext only", both: "🔁 Telegram + FileNext" }[uploadDestination] || "Telegram only") + "\n\n" +
    "📡 <b>Telegram dump chat</b>\n<code>" + escapeHtml(dumpChannel && dumpChannel !== "off" ? dumpChannel : "Requesting chat (fallback)") + "</code>\n\n" +
    "<i>Choose one destination. The dump chat is used for Telegram video delivery.</i>";
}
function deliverySettingsKeyboard() {
  return new InlineKeyboard()
    .text(uploadDestination === "telegram" ? "✓ Telegram" : "Telegram", "destination:telegram")
    .text(uploadDestination === "filenext" ? "✓ FileNext" : "FileNext", "destination:filenext")
    .text(uploadDestination === "both" ? "✓ Both" : "Both", "destination:both").row()
    .text("📡 Configure dump channel", "dumpchannel:set").row()
    .text("‹ Settings", "settings:home").text("⌂ Main", "panel:home");
}
function fileNextSettingsText() {
  return "☁️ <b>FILENEXT DELIVERY</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    "🔐 <b>API keys configured</b>  · " + fileNext.keyCount + "\n" +
    "⚡ <b>Parallel chunk workers</b>  · " + fileNextChunkWorkers + " / 8\n" +
    "💬 <b>Link-card destination</b>\n<code>" + escapeHtml(fileNextChat && fileNextChat !== "off" ? fileNextChat : "Requesting chat (fallback)") + "</code>\n\n" +
    "<i>Chunk workers control parallel FileNext transfer parts. A higher value is not always faster.</i>";
}
function fileNextSettingsKeyboard() {
  return new InlineKeyboard()
    .text("🔑 Set API keys", "filenextkeys:set").row()
    .text("⚡ Chunk workers −", "filenextworkers:" + Math.max(1, fileNextChunkWorkers - 1))
    .text("＋", "filenextworkers:" + Math.min(8, fileNextChunkWorkers + 1)).row()
    .text("💬 Set link-card chat", "filenextchat:set").row()
    .text("‹ Settings", "settings:home").text("⌂ Main", "panel:home");
}
bot.callbackQuery(/^settings:(home|workers|delivery|filenext|filenextmode|quality)$/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const page = ctx.callbackQuery.data.split(":")[1];
  const views = {
    home: [settingsHomeText, settingsHomeKeyboard],
    filenextmode: [fileNextModeSettingsText, fileNextModeSettingsKeyboard],
    workers: [workerSettingsText, workerSettingsKeyboard],
    delivery: [deliverySettingsText, deliverySettingsKeyboard],
    filenext: [fileNextSettingsText, fileNextSettingsKeyboard],
    quality: [qualitySettingsText, qualitySettingsKeyboard]
  };
  const [render, keyboard] = views[page];
  await ctx.answerCallbackQuery();
  await safeEdit(ctx, ctx.callbackQuery.message.message_id, render(), { reply_markup: keyboard() });
});
bot.callbackQuery(/^filenextworkers:(\d+)$/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const value = Number(ctx.callbackQuery.data.split(":")[1]);
  if (!Number.isInteger(value) || value < 1 || value > 8)
    return ctx.answerCallbackQuery({ text: "Choose between 1 and 8 workers.", show_alert: true });
  const previous = fileNextChunkWorkers;
  fileNextChunkWorkers = value;
  process.env.FILENEXT_CHUNK_WORKERS = String(value);
  await ctx.answerCallbackQuery({ text: "Saving FileNext speed setting…" });
  try {
    await store.saveWorkerSettings({
      download_workers: downloadQueue.concurrency,
      assembly_workers: assemblyQueue.concurrency,
      upload_workers: uploadQueue.concurrency,
      segment_workers: segmentWorkers,
      filenext_chunk_workers: fileNextChunkWorkers,
      dump_channel: dumpChannel,
      upload_destination: uploadDestination,
      filenext_chat: fileNextChat,
      default_quality: defaultQuality,
      updated_at: new Date().toISOString()
    });
    await safeEdit(ctx, ctx.callbackQuery.message.message_id, fileNextSettingsText(), {
      reply_markup: fileNextSettingsKeyboard()
    });
    console.log("[FetchJAV] FileNext chunk workers saved: " + value);
  } catch (error) {
    fileNextChunkWorkers = previous;
    process.env.FILENEXT_CHUNK_WORKERS = String(previous);
    console.error("[FetchJAV] Could not persist FileNext chunk workers:", error);
    await ctx.reply("⚠️ Could not save FileNext chunk workers: " + String(error.message).slice(0, 300));
  }
});
bot.callbackQuery("dumpchannel:set", async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  pendingDumpChannels.add(String(ctx.from.id));
  await ctx.answerCallbackQuery();
  await ctx.reply("📡 Send the dump channel ID (for example, <code>-1001234567890</code>) or send <code>off</code> to use the requesting chat.\n\nThe bot must be an administrator with permission to post.", { parse_mode: "HTML" });
});
bot.callbackQuery(/^destination:(telegram|filenext|both)$/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const mode = ctx.callbackQuery.data.split(":")[1];
  if (mode !== "telegram" && !fileNext.isConfigured)
    return ctx.answerCallbackQuery({ text: "Add a FileNext API key to the private database first.", show_alert: true });
  uploadDestination = mode;
  await ctx.answerCallbackQuery({ text: "Saving upload destination…" });
  try {
    await store.saveWorkerSettings({
      download_workers: downloadQueue.concurrency,
      assembly_workers: assemblyQueue.concurrency,
      upload_workers: uploadQueue.concurrency,
      segment_workers: segmentWorkers,
      dump_channel: dumpChannel,
      upload_destination: uploadDestination,
      filenext_chat: fileNextChat,
      default_quality: defaultQuality,
      updated_at: new Date().toISOString()
    });
    await safeEdit(ctx, ctx.callbackQuery.message.message_id, deliverySettingsText(), { reply_markup: deliverySettingsKeyboard() });
  } catch (error) { await ctx.reply("Could not save upload destination: " + String(error.message).slice(0, 300)); }
});
bot.callbackQuery("filenextkeys:set", async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  pendingFileNextKeys.add(String(ctx.from.id));
  await ctx.answerCallbackQuery();
  await ctx.reply(
    "🔐 <b>Set FileNext API keys</b>\n\n" +
    "Send one API key, or multiple keys separated by commas or new lines.\n" +
    "They will be saved to your private GitHub database and will not be displayed again.\n\n" +
    "Send <code>/cancel</code> to abort. Delete your key message after it is processed.",
    { parse_mode: "HTML" }
  );
});
bot.callbackQuery("filenextchat:set", async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  pendingFileNextChats.add(String(ctx.from.id));
  await ctx.answerCallbackQuery();
  await ctx.reply("💬 Send the Telegram chat ID for FileNext link cards, or send <code>off</code> to use the chat where you requested the download. For a channel, the bot must be an administrator with posting permission.", { parse_mode: "HTML" });
});
bot.callbackQuery("filenextmode:open",async ctx=>{if(!allowed(ctx))return ctx.answerCallbackQuery({text:"Access denied."});await ctx.answerCallbackQuery();await ctx.reply(fileNextModeText(),{parse_mode:"HTML",reply_markup:new InlineKeyboard().text("▶️ Start","filenextmode:start").text("🔎 Search","filenextmode:search").row().text("⚙️ Settings","settings:filenextmode")});});
bot.callbackQuery("filenextmode:search",async ctx=>{if(!allowed(ctx))return ctx.answerCallbackQuery({text:"Access denied."});pendingFileNextSearches.add(String(ctx.from.id));await ctx.answerCallbackQuery();await ctx.reply("🔎 <b>FILENEXT MODE · MISSAV SEARCH</b>\n\nSend a video code (for example <code>ABF-389</code>) or a code prefix (for example <code>ABF</code>). Results will use FileNext Mode history and delivery.",{parse_mode:"HTML"});});
bot.callbackQuery("filenextmode:start",async ctx=>{if(!allowed(ctx))return ctx.answerCallbackQuery({text:"Access denied."});pendingFileNextMode.add(String(ctx.from.id));await ctx.answerCallbackQuery();await ctx.reply("☁️ <b>FileNext Mode</b>\nSend a video URL or MissAV listing URL. Listing results support bulk selection.",{parse_mode:"HTML"});});
bot.callbackQuery(/^fnworkers:(download|upload):(\d+)$/,async ctx=>{if(!allowed(ctx))return ctx.answerCallbackQuery({text:"Access denied."});const [,type,raw]=ctx.callbackQuery.data.match(/^fnworkers:(download|upload):(\d+)$/);const v=Number(raw);if(!Number.isInteger(v)||v<1||v>5)return ctx.answerCallbackQuery({text:"Choose 1–5.",show_alert:true});const q=type==="download"?fileNextModeDownloadQueue:fileNextModeUploadQueue,old=q.concurrency;q.concurrency=v;await ctx.answerCallbackQuery({text:"Saving…"});try{await fileNextModeStore.saveSettings({download_workers:fileNextModeDownloadQueue.concurrency,assembly_workers:fileNextModeAssemblyQueue.concurrency,upload_workers:fileNextModeUploadQueue.concurrency,segment_workers:fileNextModeSegmentWorkers,default_quality:fileNextModeQuality});await safeEdit(ctx,ctx.callbackQuery.message.message_id,fileNextModeSettingsText(),{reply_markup:fileNextModeSettingsKeyboard()});}catch(e){q.concurrency=old;await ctx.reply("Save failed: "+String(e.message).slice(0,250));}});
bot.command("fn",async ctx=>{if(!allowed(ctx))return ctx.reply("Access denied.");const url=String(ctx.match||"").trim();if(!url){pendingFileNextMode.add(String(ctx.from.id));return ctx.reply("Send a video URL or MissAV listing URL for FileNext Mode.");}if(!supportedUrl(url))return ctx.reply("Send a supported JableTV or MissAV URL.");return inspectUrl(ctx,url,"filenext");});
bot.command("fnsearch",async ctx=>{if(!allowed(ctx))return ctx.reply("Access denied.");const query=String(ctx.match||"").trim();if(query)return startMissavSearch(ctx,query,"filenext");pendingFileNextSearches.add(String(ctx.from.id));return ctx.reply("Send a MissAV video code (ABF-389) or prefix (ABF) to search in FileNext Mode.");});
bot.command("settings", async ctx => {
  if (!allowed(ctx)) return;
  await ctx.reply(settingsHomeText(), { parse_mode: "HTML", reply_markup: settingsHomeKeyboard() });
});
function liveStatusText() {
  const autoRunning = [...autoRuns.values()].some(run => run.running);
  return "📊 <b>FETCHJAV · SYSTEM STATUS</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
    (autoRunning ? "🤖 Auto mode  ·  🟢 Running" : "🤖 Auto mode  ·  ⚪ Stopped") + "\n" +
    "📥 Active jobs  ·  <b>" + activeDownloads.size + "</b>\n\n" +
    "⬇️ <b>Download</b>  ·  " + downloadQueue.pending + "/" + downloadQueue.concurrency + " active  ·  " + downloadQueue.size + " waiting\n" +
    "🧩 <b>Assembly</b>  ·  " + assemblyQueue.pending + "/" + assemblyQueue.concurrency + " active  ·  " + assemblyQueue.size + " waiting\n" +
    "⬆️ <b>Upload</b>  ·  " + uploadQueue.pending + "/" + uploadQueue.concurrency + " active  ·  " + uploadQueue.size + " waiting\n\n" +
    "🎞 Quality  ·  <b>" + escapeHtml(defaultQualityLabel(defaultQuality)) + "</b>\n" +
    "🎯 Delivery  ·  <b>" + escapeHtml(({ telegram: "Telegram", filenext: "FileNext", both: "Telegram + FileNext" }[uploadDestination] || "Telegram")) + "</b>";
}
function liveStatusKeyboard() {
  return new InlineKeyboard().text("↻ Refresh", "panel:status")
    .text("⚙️ Settings", "settings:home").row()
    .text("⌂ Main menu", "panel:home");
}
bot.callbackQuery(/^panel:(home|status|help|auto)$/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const page = ctx.callbackQuery.data.split(":")[1];
  await ctx.answerCallbackQuery();
  if (page === "auto") {
    const existing = autoRuns.get(String(ctx.chat.id));
    if (existing?.running) {
      await ctx.api.sendMessage(ctx.chat.id, "🤖 <b>Autopilot is already running.</b>\nUse /auto status or /stopauto.", { parse_mode: "HTML" });
      return;
    }
    const state = { running: true };
    autoRuns.set(String(ctx.chat.id), state);
    runAuto(ctx, state).catch(error => {
      console.error("[FetchJAV][AUTO] Fatal autopilot error:", error);
      state.running = false;
      autoRuns.delete(String(ctx.chat.id));
      ctx.api.sendMessage(ctx.chat.id, "❌ Autopilot stopped: " + escapeHtml(String(error.message || error).slice(0, 400)), { parse_mode: "HTML" }).catch(() => {});
    });
    return;
  }
  const view = page === "home" ? [mainMenuText(), mainMenuKeyboard()] :
    page === "status" ? [liveStatusText(), liveStatusKeyboard()] :
    ["❔ <b>FETCHJAV HELP</b>\n━━━━━━━━━━━━━━━━━━━━\n" +
      "• Send a JableTV or MissAV video URL to inspect it\n" +
      "• Send a MissAV listing URL to scan and bulk-select videos\n" +
      "• Use Auto mode to discover new MissAV videos automatically\n" +
      "• Configure pipeline workers and delivery in Settings\n\n" +
      "<b>Commands</b>\n/start · /status · /settings · /auto · /stopauto · /cancel",
      new InlineKeyboard().text("⚙️ Settings", "settings:home").text("⌂ Main menu", "panel:home")];
  await safeEdit(ctx, ctx.callbackQuery.message.message_id, view[0], { reply_markup: view[1] });
});
function autoDashboardText(state) {
  const jobs = [...state.jobs.values()];
  const queued = jobs.filter(job => job.status.includes("QUEUED")).length;
  const lines = ["🤖 <b>FETCHJAV AUTOPILOT</b>  🟢 <b>RUNNING</b>", "━━━━━━━━━━━━━━━━━━━━",
    "🌐 Source: <code>missav.ws</code>", "📄 Pages scanned: <b>" + (state.scanned || 0) + "</b> · ♻️ Duplicates: <b>" + (state.duplicates || 0) + "</b>",
    "⬇️ Downloads: <b>" + downloadQueue.pending + "/" + downloadQueue.concurrency + "</b> · 🧩 Assembly: <b>" + assemblyQueue.pending + "/" + assemblyQueue.concurrency + "</b> · ⬆️ Uploads: <b>" + uploadQueue.pending + "/" + uploadQueue.concurrency + "</b>",
    "🟡 Queued: <b>" + queued + "</b> · 🎉 Completed: <b>" + (state.completed || 0) + "</b>"];
  for (const job of jobs.slice(0, 4)) { lines.push("━━━━━━━━━━━━━━━━━━━━"); lines.push("📄 <b>" + escapeHtml(job.title).slice(0, 150) + "</b>"); lines.push(job.status.slice(0, 650)); }
  if (!jobs.length) lines.push("⏳ Waiting for the next available task…");
  lines.push("━━━━━━━━━━━━━━━━━━━━", "<i>/auto status · /stopauto</i>");
  return lines.join("\n");
}
async function refreshAutoDashboard(state, force = false) {
  if (!state?.messageId || !state.api) return;
  const now = Date.now(); if (!force && now - (state.lastDashboardEdit || 0) < 4000) return;
  state.lastDashboardEdit = now;
  try { await state.api.editMessageText(state.chatId, state.messageId, autoDashboardText(state), { parse_mode: "HTML" }); }
  catch (error) { if (!String(error.message).includes("message is not modified")) console.error("[FetchJAV][AUTO] Dashboard edit failed:", error.message); }
}
async function runAuto(ctx, state) {
  const chatKey = String(ctx.chat.id);
  let scanned = 0, queued = 0, duplicates = 0, empty = 0;
  const visited = new Set();
  const seenVideos = new Set();
  const dashboard = await ctx.reply(
    "🤖 <b>FETCHJAV AUTOPILOT STARTED</b>\n\nI'll randomly scan MissAV listing pages, skip upload-history duplicates, and feed new videos into your normal download/upload queues.\n\nUse /stopauto to stop.",
    { parse_mode: "HTML" }
  );
  Object.assign(state, { messageId: dashboard.message_id, chatId: ctx.chat.id, api: ctx.api, jobs: new Map(), completed: 0, lastDashboardEdit: 0, scanned: 0, duplicates: 0 });
  await refreshAutoDashboard(state, true);
  try {
    while (state.running) {
      while (state.running && (
        downloadQueue.size + downloadQueue.pending >= downloadQueue.concurrency * 2 ||
        uploadQueue.size + uploadQueue.pending >= uploadQueue.concurrency * 2 ||
        assemblyQueue.size + assemblyQueue.pending >= assemblyQueue.concurrency * 2
      )) await sleep(5000);
      if (!state.running) break;

      let listing, page, key;
      for (let attempt = 0; attempt < 30; attempt++) {
        listing = AUTO_LISTINGS[Math.floor(Math.random() * AUTO_LISTINGS.length)];
        page = 1 + Math.floor(Math.random() * AUTO_MAX_PAGE_NUMBER);
        key = listing + "?page=" + page;
        if (!visited.has(key)) break;
      }
      if (visited.has(key)) { visited.clear(); continue; }
      visited.add(key);
      scanned++;
      const pageUrl = page <= 1 ? listing : listing + (listing.includes("?") ? "&" : "?") + "page=" + page;
      console.log("[FetchJAV][AUTO] Scanning " + pageUrl);
      let result;
      try { result = await runFetchJav("list_page", pageUrl, storage).promise; }
      catch (error) {
        console.error("[FetchJAV][AUTO] Listing scan failed:", error.message);
        await sleep(2500);
        continue;
      }
      const videos = shuffled(result.videos || []);
      if (!videos.length) {
        empty++;
        console.log("[FetchJAV][AUTO] No video cards found on selected page.");
        await sleep(1500);
        continue;
      }

      let pageQueued = 0;
      for (const video of videos) {
        if (!state.running || pageQueued >= AUTO_MAX_PER_PAGE) break;
        if (!video.url || !supportedUrl(video.url)) continue;
        const identity = identifyVideo(video.url);
        const videoKey = identity.canonical_url || video.url;
        if (seenVideos.has(videoKey)) continue;
        seenVideos.add(videoKey);
        try {
          if (identity.code && activeCodes.has(identity.code)) {
            duplicates++; state.duplicates = duplicates; await refreshAutoDashboard(state); continue;
          }
          const previous = await store.isUploaded(identity.code, video.url);
          if (previous) {
            duplicates++; state.duplicates = duplicates; await refreshAutoDashboard(state); continue;
          }

          const taskId = randomUUID();
          sessions.set(taskId, {
            chatId: ctx.chat.id, userId: ctx.from.id, url: video.url,
            result: { title: video.title || identity.code || "MissAV video", thumbnail: video.thumbnail || "", site: "MissAV" },
            identity
          });
          await downloadAndDeliver(ctx, taskId, { acknowledge: false, autoState: state });
          pageQueued++;
          queued++;
        } catch (error) {
          console.error("[FetchJAV][AUTO] Video skipped after per-item error:", video.url, error.message);
          if (state.running) {
            state.lastError = String(error.message || error).slice(0, 180);
            await refreshAutoDashboard(state);
          }
        }
      }
      console.log("[FetchJAV][AUTO] Page scanned. queued=" + pageQueued +
        " total=" + queued + " duplicates=" + duplicates + " scanned_pages=" + scanned);
      await sleep(2500);
    }
  } finally {
    state.running = false;
    autoRuns.delete(chatKey);
    const summary = "🛑 <b>FETCHJAV AUTOPILOT STOPPED</b>\n━━━━━━━━━━━━━━━━━━━━\n📄 Pages scanned: <b>" + scanned +
      "</b>\n⬇️ Videos queued: <b>" + queued + "</b>\n♻️ Duplicates skipped: <b>" + duplicates +
      "</b>\n📭 Empty pages: <b>" + empty + "</b>\n🎉 Completed uploads: <b>" + state.completed + "</b>";
    if (state.messageId) await state.api.editMessageText(state.chatId, state.messageId, summary, { parse_mode: "HTML" }).catch(() => {});
  }
}

bot.command("auto", async ctx => {
  if (!allowed(ctx)) return;
  const key = String(ctx.chat.id);
  const existing = autoRuns.get(key);
  if ((ctx.match || "").trim().toLowerCase() === "status") {
    if (!existing?.running) return ctx.reply("Autopilot is currently stopped. Send /auto to start.");
    return ctx.reply(
      "🤖 <b>AUTOPILOT RUNNING</b>\n⬇️ Downloads: " + downloadQueue.pending +
      "/" + downloadQueue.concurrency + " active · " + downloadQueue.size + " waiting" +
      "\n🧩 Assembly: " + assemblyQueue.pending + "/" + assemblyQueue.concurrency + " active · " + assemblyQueue.size + " waiting" +
      "\n⬆️ Uploads: " + uploadQueue.pending + "/" + uploadQueue.concurrency +
      " active · " + uploadQueue.size + " waiting",
      { parse_mode: "HTML" }
    );
  }
  if (existing?.running) return ctx.reply("🤖 Autopilot is already running. Use /auto status or /stopauto.");
  const state = { running: true };
  autoRuns.set(key, state);
  runAuto(ctx, state).catch(error => {
    console.error("[FetchJAV][AUTO] Fatal autopilot error:", error);
    state.running = false;
    autoRuns.delete(key);
    ctx.reply("❌ Autopilot stopped: " + String(error.message || error).slice(0, 500)).catch(() => {});
  });
});
bot.command("stopauto", async ctx => {
  if (!allowed(ctx)) return;
  const state = autoRuns.get(String(ctx.chat.id));
  if (!state?.running) return ctx.reply("Autopilot is not running.");
  state.running = false;
  await ctx.reply("🛑 Stop requested. The current scan will finish, and queued downloads will continue.");
});

bot.command("status", async ctx => {
  if (!allowed(ctx)) return;
  await ctx.reply(liveStatusText(), { parse_mode: "HTML", reply_markup: liveStatusKeyboard() });
});

bot.callbackQuery(/^defaultquality:(highest|1080|720|480|360)$/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const value = ctx.callbackQuery.data.split(":")[1];
  const previous = defaultQuality;
  defaultQuality = value;
  await ctx.answerCallbackQuery({ text: "Saving default quality…" });
  try {
    await store.saveWorkerSettings({
      download_workers: downloadQueue.concurrency,
      assembly_workers: assemblyQueue.concurrency,
      upload_workers: uploadQueue.concurrency,
      segment_workers: segmentWorkers,
      dump_channel: dumpChannel,
      upload_destination: uploadDestination,
      filenext_chat: fileNextChat,
      default_quality: defaultQuality,
      updated_at: new Date().toISOString()
    });
    await safeEdit(ctx, ctx.callbackQuery.message.message_id, qualitySettingsText(), {
      reply_markup: qualitySettingsKeyboard()
    });
    console.log("[FetchJAV] Default quality saved: " + defaultQuality);
  } catch (error) {
    defaultQuality = previous;
    console.error("[FetchJAV] Could not persist default quality:", error);
    await ctx.reply("⚠️ Could not save default quality: " + String(error.message).slice(0, 300));
  }
});
bot.callbackQuery(/^workers:(download|assembly|upload|segments):(\d+)$/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const [, type, rawValue] = ctx.callbackQuery.data.match(/^workers:(download|assembly|upload|segments):(\d+)$/);
  const value = Number(rawValue);
  const max = type === "segments" ? 16 : type === "assembly" ? 2 : 3;
  if (!Number.isInteger(value) || value < 1 || value > max)
    return ctx.answerCallbackQuery({ text: "Invalid worker count.", show_alert: true });
  await ctx.answerCallbackQuery({ text: "Saving worker settings…" });
  if (type === "download") downloadQueue.concurrency = value;
  else if (type === "assembly") assemblyQueue.concurrency = value;
  else if (type === "upload") uploadQueue.concurrency = value;
  else segmentWorkers = value;
  try {
    await store.saveWorkerSettings({
      download_workers: downloadQueue.concurrency,
      assembly_workers: assemblyQueue.concurrency,
      upload_workers: uploadQueue.concurrency,
      segment_workers: segmentWorkers,
      dump_channel: dumpChannel,
      upload_destination: uploadDestination,
      filenext_chat: fileNextChat,
      default_quality: defaultQuality,
      updated_at: new Date().toISOString()
    });
    await safeEdit(ctx, ctx.callbackQuery.message.message_id, workerSettingsText(), {
      reply_markup: workerSettingsKeyboard()
    });
    console.log("[FetchJAV] Worker settings saved: downloads=" +
      downloadQueue.concurrency + ", assembly=" + assemblyQueue.concurrency + ", uploads=" + uploadQueue.concurrency +
      ", segments_per_video=" + segmentWorkers);
  } catch (error) {
    console.error("[FetchJAV] Could not persist worker settings:", error);
    await ctx.reply("⚠️ Worker limits changed for this session, but saving to the private database failed: " +
      String(error.message).slice(0, 400));
  }
});
bot.command("cancel", async ctx => {
  pendingFileNextMode.delete(String(ctx.from.id));
  pendingFileNextKeys.delete(String(ctx.from.id));
  pendingFileNextChats.delete(String(ctx.from.id));
  pendingDumpChannels.delete(String(ctx.from.id));
  if (!allowed(ctx)) return;
  const entry = [...activeDownloads.entries()].find(([, task]) => task.chatId === ctx.chat.id);
  if (!entry) return ctx.reply("No active download to cancel.");
  const [id, task] = entry;
  task.cancelled = true;
  task.handle?.cancel();
  await ctx.reply("🛑 Cancellation requested. Any completed segments are kept for retry.");
});
bot.callbackQuery(/^listdownload:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const match = ctx.callbackQuery.data.match(/^listdownload:([^:]+):(\d{1,4})$/);
  const batch = listingBatches.get(match?.[1]);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This search result expired." });
  const entry = batch.entries[Number(match[2])];
  if (!entry || !sessions.has(entry.id))
    return ctx.answerCallbackQuery({ text: "Video is no longer available." });
  await ctx.answerCallbackQuery({ text: "Opening quality options…" });
  await prepareQualitySelection(ctx, entry.id);
});
bot.callbackQuery(/^lt:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const match = ctx.callbackQuery.data.match(/^lt:([^:]+):(\d{1,4})$/);
  const batch = listingBatches.get(match?.[1]);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This selection expired." });
  const index = Number(match[2]);
  const entry = batch.entries[index];
  if (!entry) return ctx.answerCallbackQuery({ text: "Video not found." });
  const id = entry.id;
  if (!batch.selectedIds) batch.selectedIds = new Set();
  if (batch.selectedIds.has(id)) batch.selectedIds.delete(id);
  else batch.selectedIds.add(id);
  const page = Math.floor(index / LISTING_PAGE_SIZE);
  batch.currentPage = page;
  await ctx.answerCallbackQuery({ text: batch.selectedIds.has(id) ? "Added to selection" : "Removed from selection" });
  await safeEdit(ctx, ctx.callbackQuery.message.message_id, listingMessage(batch.url, batch, page), {
    reply_markup: listingKeyboard(match[1], batch, page)
  });
});
bot.callbackQuery(/^listselectpage:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const match = ctx.callbackQuery.data.match(/^listselectpage:([^:]+):(\d+)$/);
  const batch = listingBatches.get(match?.[1]);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This selection expired." });
  if (!batch.selectedIds) batch.selectedIds = new Set();
  const page = Number(match[2]), start = page * LISTING_PAGE_SIZE;
  for (const entry of batch.entries.slice(start, start + LISTING_PAGE_SIZE)) batch.selectedIds.add(entry.id);
  await ctx.answerCallbackQuery({ text: "Current page selected" });
  await safeEdit(ctx, ctx.callbackQuery.message.message_id, listingMessage(batch.url, batch, page), {
    reply_markup: listingKeyboard(match[1], batch, page)
  });
});
bot.callbackQuery(/^listclear:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const batchId = ctx.callbackQuery.data.slice("listclear:".length);
  const batch = listingBatches.get(batchId);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This selection expired." });
  batch.selectedIds?.clear();
  await ctx.answerCallbackQuery({ text: "Selection cleared" });
  await safeEdit(ctx, ctx.callbackQuery.message.message_id, listingMessage(batch.url, batch, 0), {
    reply_markup: listingKeyboard(batchId, batch, 0)
  });
});
bot.callbackQuery(/^listselected:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const batchId = ctx.callbackQuery.data.slice("listselected:".length);
  const batch = listingBatches.get(batchId);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This selection expired." });
  const selected = batch.entries.filter(entry => batch.selectedIds?.has(entry.id));
  await ctx.answerCallbackQuery({ text: "Queueing " + selected.length + " selected videos…" });
  await queueListingEntries(ctx, batchId, selected);
});
bot.callbackQuery(/^listingpage:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const match = ctx.callbackQuery.data.match(/^listingpage:([^:]+):(\d+)$/);
  const batchId = match[1], batch = listingBatches.get(match[1]);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This listing selection expired." });
  const page = Math.min(Number(match[2]), Math.max(0, Math.ceil(batch.entries.length / LISTING_PAGE_SIZE) - 1));
  batch.currentPage = page;
  await ctx.answerCallbackQuery();
  await safeEdit(ctx, ctx.callbackQuery.message.message_id, listingMessage(batch.url, batch, page), {
    reply_markup: listingKeyboard(batchId, batch, page)
  });
});
bot.callbackQuery("listingnoop", ctx => ctx.answerCallbackQuery());
bot.callbackQuery(/^listcount:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const match = ctx.callbackQuery.data.match(/^listcount:([^:]+):(\d+)$/);
  await ctx.answerCallbackQuery({ text: "Queueing selected quantity…" });
  await queueListingCount(ctx, match[1], match[2]);
});
bot.callbackQuery(/^listcustom:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const batchId = ctx.callbackQuery.data.slice("listcustom:".length);
  const batch = listingBatches.get(batchId);
  if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This listing selection expired." });
  pendingListingCounts.set(String(ctx.from.id), batchId);
  await ctx.answerCallbackQuery();
  await ctx.reply("✍️ Send how many videos to queue (1–" + batch.entries.length + ").");
});
bot.callbackQuery(/^download:/, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const taskId = ctx.callbackQuery.data.slice("download:".length);
  await downloadAndDeliver(ctx, taskId);
});
bot.callbackQuery(/^qualitypick:([0-9a-f-]{36})$/i, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const taskId = ctx.callbackQuery.data.slice("qualitypick:".length);
  await ctx.answerCallbackQuery({ text: "Loading quality options…" });
  await prepareQualitySelection(ctx, taskId);
});
bot.callbackQuery(/^quality:([0-9a-f-]{36}):(highest|1080|720|480|360)$/i, async ctx => {
  if (!allowed(ctx)) return ctx.answerCallbackQuery({ text: "Access denied." });
  const match = ctx.callbackQuery.data.match(/^quality:([0-9a-f-]{36}):(highest|1080|720|480|360)$/i);
  const taskId = match[1], quality = match[2];
  const session = sessions.get(taskId);
  if (!session || session.chatId !== ctx.chat.id || session.userId !== ctx.from.id)
    return ctx.answerCallbackQuery({ text: "This quality selection expired.", show_alert: true });
  const options = session.result?.quality_options || [];
  if (options.length && !options.some(option => String(option.value) === quality))
    return ctx.answerCallbackQuery({ text: "That quality is not available for this video.", show_alert: true });
  await ctx.answerCallbackQuery({ text: "Starting " + (quality === "highest" ? "best available" : quality + "p") + " download…" });
  await downloadAndDeliver(ctx, taskId, { acknowledge: false, quality });
});
bot.on("message:text", async ctx => {
  if (!allowed(ctx) || ctx.message.text.startsWith("/")) return;
  if(pendingFileNextMode.has(String(ctx.from.id))){pendingFileNextMode.delete(String(ctx.from.id));return inspectUrl(ctx,ctx.message.text.trim(),"filenext");}
  if (pendingFileNextSearches.has(String(ctx.from.id))) { pendingFileNextSearches.delete(String(ctx.from.id)); return startMissavSearch(ctx,ctx.message.text,"filenext"); }
  if (pendingMissavSearches.has(String(ctx.from.id))) {
    pendingMissavSearches.delete(String(ctx.from.id));
    return startMissavSearch(ctx, ctx.message.text);
  }
  if (pendingFileNextKeys.has(String(ctx.from.id))) {
    pendingFileNextKeys.delete(String(ctx.from.id));
    const rawKeys = ctx.message.text.trim();
    if (rawKeys.startsWith("/")) return;
    try { await ctx.deleteMessage(); } catch {}
    const keys = [...new Set(rawKeys.split(/[,;\r\n]+/).map(value => value.trim()).filter(Boolean))];
    if (!keys.length || keys.some(key => key.length > 512 || /\s/.test(key)))
      return ctx.reply("❌ Invalid API key format. Open /settings and try again.");
    try {
      const count = await store.saveFileNextKeys(keys.join("\n"));
      fileNext.setKeys(keys.join("\n"));
      process.env.FILENEXT_API_KEYS = keys.join(",");
      delete process.env.FILENEXT_API_KEY;
      await ctx.reply("✅ <b>FileNext API keys saved securely.</b>\n\n🔑 Active keys: <b>" + count + "</b>\n🎯 You can now select FileNext or Both in /settings.", { parse_mode: "HTML" });
    } catch (error) {
      console.error("[FetchJAV] Could not save FileNext credentials:", error.message);
      await ctx.reply("❌ Could not save FileNext API keys to the private database. Check the GitHub token's Contents write permission and try again.");
    }
    return;
  }
  if (pendingFileNextChats.has(String(ctx.from.id))) {
    pendingFileNextChats.delete(String(ctx.from.id));
    const rawChat = ctx.message.text.trim();
    if (/^off$/i.test(rawChat)) fileNextChat = "off";
    else {
      if (!/^-?\d{5,}$/.test(rawChat)) return ctx.reply("Send a numeric Telegram chat ID, or send off.");
      try {
        const chat = await bot.api.getChat(rawChat);
        if (chat.type === "channel" || chat.type === "supergroup") {
          const me = await bot.api.getMe();
          const member = await bot.api.getChatMember(chat.id, me.id);
          if (!["administrator", "creator"].includes(member.status) || (chat.type === "channel" && member.status === "administrator" && member.can_post_messages === false))
            return ctx.reply("The bot must be an administrator with permission to post in that chat.");
        }
        fileNextChat = String(chat.id);
      } catch (error) { return ctx.reply("Could not verify that chat. Add the bot to it first.\n" + String(error.message).slice(0, 300)); }
    }
    try {
      await store.saveWorkerSettings({ download_workers: downloadQueue.concurrency, assembly_workers: assemblyQueue.concurrency,
      upload_workers: uploadQueue.concurrency, segment_workers: segmentWorkers, dump_channel: dumpChannel, upload_destination: uploadDestination, filenext_chat: fileNextChat, default_quality: defaultQuality, updated_at: new Date().toISOString() });
      return ctx.reply(fileNextSettingsText(), { parse_mode: "HTML", reply_markup: fileNextSettingsKeyboard() });
    } catch (error) { return ctx.reply("Could not save FileNext chat: " + String(error.message).slice(0, 300)); }
  }
  if (pendingDumpChannels.has(String(ctx.from.id))) {
    pendingDumpChannels.delete(String(ctx.from.id));
    const rawChannel = ctx.message.text.trim();
    if (/^off$/i.test(rawChannel)) dumpChannel = "off";
    else {
      if (!/^-100\d{5,}$/.test(rawChannel)) return ctx.reply("Send a valid numeric channel ID beginning with -100, or send off.");
      try {
        const chat = await bot.api.getChat(rawChannel);
        if (chat.type !== "channel" && chat.type !== "supergroup") return ctx.reply("That ID is not a channel or supergroup.");
        const me = await bot.api.getMe();
        const member = await bot.api.getChatMember(chat.id, me.id);
        if (!["administrator", "creator"].includes(member.status) || (chat.type === "channel" && member.status === "administrator" && member.can_post_messages === false))
          return ctx.reply("The bot must be an administrator with permission to post in that channel.");
        dumpChannel = String(chat.id);
      } catch (error) { return ctx.reply("Could not verify that channel. Add the bot as an administrator first.\n" + String(error.message).slice(0, 300)); }
    }
    try {
      await store.saveWorkerSettings({ download_workers: downloadQueue.concurrency, assembly_workers: assemblyQueue.concurrency,
      assembly_workers: assemblyQueue.concurrency, upload_workers: uploadQueue.concurrency, segment_workers: segmentWorkers, dump_channel: dumpChannel, upload_destination: uploadDestination, filenext_chat: fileNextChat, default_quality: defaultQuality, updated_at: new Date().toISOString() });
      return ctx.reply(deliverySettingsText(), { parse_mode: "HTML", reply_markup: deliverySettingsKeyboard() });
    } catch (error) { return ctx.reply("Could not save dump channel: " + String(error.message).slice(0, 300)); }
  }
  const pendingBatchId = pendingListingCounts.get(String(ctx.from.id));
  if (pendingBatchId) {
    pendingListingCounts.delete(String(ctx.from.id));
    const batch = listingBatches.get(pendingBatchId);
    const raw = ctx.message.text.trim();
    if (!/^\d+$/.test(raw)) return ctx.reply("Please send a whole number, such as 20.");
    if (!batch || batch.chatId !== ctx.chat.id || batch.userId !== ctx.from.id)
      return ctx.reply("That listing selection expired. Send the listing URL again.");
    const count = Number(raw);
    if (count < 1 || count > batch.entries.length)
      return ctx.reply("Enter a number between 1 and " + batch.entries.length + ".");
    return queueListingCount(ctx, pendingBatchId, count);
  }
  const url = ctx.message.text.trim();
  if (!supportedUrl(url)) return ctx.reply("Send one supported JableTV or MissAV video-page URL.");
  await inspectUrl(ctx, url);
});
bot.catch(error => {
  // Never print the complete Grammy context: it contains the bot API token.
  const cause = error?.error;
  console.error("[Telegram] Update error:", cause?.stack || cause?.message || String(cause || error));
});

process.once("SIGINT", () => { uploader.stop(); bot.stop(); });
process.once("SIGTERM", () => { uploader.stop(); bot.stop(); });

await mkdir(storage, { recursive: true });
console.log("[FetchJAV] Node.js " + process.version);
console.log("[FetchJAV] Storage: " + storage);
console.log("[FetchJAV] Private database: " + (process.env.GITHUB_DATA_REPO || "gitroff/Database") + " (" + (process.env.GITHUB_DATA_BRANCH || "main") + ")");

console.log("[FetchJAV] Download workers: " + downloadQueue.concurrency + "/3");
console.log("[FetchJAV] Upload workers: " + uploadQueue.concurrency + "/3");
// Start Telegram first. A slow or unavailable MTProto session must never
// prevent the Bot API from answering /start, /help, and URL messages.
const me = await bot.api.getMe();
await bot.api.setMyCommands([
  { command: "start", description: "Open FetchJAV" },
  { command: "search", description: "Search MissAV by video code or prefix" },
  { command: "fn", description: "Start separate FileNext mode" },
  { command: "fnsearch", description: "Search MissAV for FileNext Mode" },
  { command: "help", description: "Show help" },
  { command: "status", description: "Queue status" },
  { command: "settings", description: "Configure workers and dump channel" },
  { command: "auto", description: "Start MissAV autopilot" },
  { command: "stopauto", description: "Stop MissAV autopilot" },
  { command: "cancel", description: "Cancel active download" }
]);
console.log("[FetchJAV] Authenticated as @" + me.username);
console.log("[FetchJAV] Starting Telegram long polling…");
bot.start({
  onStart: info => console.log("[FetchJAV] Polling active as @" + info.username),
  allowed_updates: ["message", "callback_query"]
}).catch(error => {
  console.error("[FetchJAV] Telegram polling stopped:", error);
});

// Initialize MTProto independently. Uploads will await uploader.start(),
// while the Bot API remains responsive even if this worker cannot connect.
console.log("[FetchJAV] Initializing WZGram MTProto uploader…");
uploader.start().then(() => {
  console.log("[FetchJAV] WZGram MTProto uploader ready.");
}).catch(error => {
  console.error("[FetchJAV] WZGram startup failed; bot remains available:", error);
});
