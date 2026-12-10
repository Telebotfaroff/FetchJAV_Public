import { createHash } from "node:crypto";

const API = "https://api.github.com";
const REPO = process.env.GITHUB_DATA_REPO || "gitroff/Database";
const BRANCH = process.env.GITHUB_DATA_BRANCH || "main";
const TOKEN = process.env.GITHUB_TOKEN;

function headers() {
  if (!TOKEN) throw new Error("Missing GITHUB_TOKEN. Add a GitHub token with Contents read/write access.");
  return {
    Authorization: "Bearer " + TOKEN,
    Accept: "application/vnd.github+json",
    "X-GitHub-Api-Version": "2022-11-28",
    "Content-Type": "application/json"
  };
}
async function request(path, options = {}) {
  const response = await fetch(API + "/repos/" + REPO + "/contents/" + path.split("/").map(encodeURIComponent).join("/") + "?ref=" + encodeURIComponent(BRANCH), {
    ...options, headers: { ...headers(), ...(options.headers || {}) }
  });
  if (response.status === 404 && options.method !== "PUT") return null;
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error("GitHub database request failed (" + response.status + "): " + (body.message || response.statusText));
  return body;
}
export class GitHubStore {
  constructor() { this.writeTail = Promise.resolve(); }
  async readJson(path, fallback = null) {
    const item = await request(path);
    if (!item) return fallback;
    return JSON.parse(Buffer.from(item.content.replace(/\n/g, ""), "base64").toString("utf8"));
  }
  async writeJson(path, value, message) {
    const run = async () => {
      const current = await request(path);
      const body = {
        message: message || "FetchJAV: update " + path,
        branch: BRANCH,
        content: Buffer.from(JSON.stringify(value, null, 2) + "\n").toString("base64")
      };
      if (current?.sha) body.sha = current.sha;
      const response = await fetch(API + "/repos/" + REPO + "/contents/" + path.split("/").map(encodeURIComponent).join("/"), {
        method: "PUT", headers: headers(), body: JSON.stringify(body)
      });
      const result = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error("GitHub database write failed (" + response.status + "): " + (result.message || response.statusText));
      return result;
    };
    const task = this.writeTail.then(run, run);
    this.writeTail = task.catch(() => {});
    return task;
  }
  async loadConfig() {
    const [secrets, bot] = await Promise.all([
      this.readJson("config/secrets.json", {}),
      this.readJson("config/bot.json", {})
    ]);
    return { secrets: secrets || {}, bot: bot || {} };
  }
  async saveFileNextKeys(rawKeys) {
    const keys = [...new Set(String(rawKeys || "").split(/[,;\r\n]+/).map(value => value.trim()).filter(Boolean))];
    if (!keys.length) throw new Error("At least one FileNext API key is required.");
    if (keys.some(key => key.length > 512 || /\s/.test(key))) throw new Error("One or more API keys have invalid formatting.");
    const secrets = await this.readJson("config/secrets.json", {});
    const updated = { ...(secrets || {}), FILENEXT_API_KEYS: keys };
    delete updated.FILENEXT_API_KEY;
    delete updated.FILENEXT_KEYS;
    delete updated.OPENFILE_API_KEY;
    await this.writeJson("config/secrets.json", updated, "FetchJAV: update FileNext API credentials");
    return keys.length;
  }
  async loadWorkerSettings() {
    const settings = await this.readJson("fetchjav/settings.json", {});
    return {
      download_workers: clampWorker(settings?.download_workers, 2),
      assembly_workers: clampAssemblyWorkers(settings?.assembly_workers, 1),
      upload_workers: clampWorker(settings?.upload_workers, 2),
      segment_workers: clampSegmentWorkers(settings?.segment_workers, 4),
      filenext_chunk_workers: clampFileNextWorkers(settings?.filenext_chunk_workers, 6),
      default_quality: ["highest", "1080", "720", "480", "360"].includes(String(settings?.default_quality || "highest"))
        ? String(settings?.default_quality || "highest") : "highest",
      dump_channel: settings?.dump_channel ?? null,
      upload_destination: settings?.upload_destination ?? "telegram",
      filenext_chat: settings?.filenext_chat ?? null
    };
  }
  async saveWorkerSettings(settings) {
    const existing = await this.readJson("fetchjav/settings.json", {});
    const merged = { ...(existing || {}), ...settings };
    const normalized = {
      schema_version: 1,
      download_workers: clampWorker(merged.download_workers, 2),
      assembly_workers: clampAssemblyWorkers(merged.assembly_workers, 1),
      upload_workers: clampWorker(merged.upload_workers, 2),
      segment_workers: clampSegmentWorkers(merged.segment_workers, 4),
      filenext_chunk_workers: clampFileNextWorkers(merged.filenext_chunk_workers, 6),
      default_quality: ["highest", "1080", "720", "480", "360"].includes(String(merged.default_quality || "highest"))
        ? String(merged.default_quality || "highest") : "highest",
      dump_channel: merged.dump_channel ?? null,
      upload_destination: ["telegram", "filenext", "both"].includes(merged.upload_destination) ? merged.upload_destination : "telegram",
      filenext_chat: merged.filenext_chat ?? null,
      updated_at: merged.updated_at || new Date().toISOString()
    };
    return this.writeJson("fetchjav/settings.json", normalized, "FetchJAV: update worker settings");
  }
  async isUploaded(code, url) {
    const index = await this.readJson("fetchjav/index.json", { schema_version: 1, records: {} });
    const key = String(code || "").toUpperCase();
    if (key && index.records?.[key]) return index.records[key];
    const normalized = canonicalUrl(url);
    return Object.values(index.records || {}).find(item => item.canonical_url === normalized) || null;
  }
  async saveUpload(record) {
    const code = String(record.code || "").toUpperCase();
    if (!code) throw new Error("Cannot save upload history without a normalized video code.");
    const indexPath = "fetchjav/index.json";
    const index = await this.readJson(indexPath, { schema_version: 1, updated_at: null, records: {} });
    const existing = index.records?.[code];
    if (existing) return { duplicate: true, record: existing };
    const file = "fetchjav/records/" + record.source.toLowerCase() + "-" + code + ".json";
    await this.writeJson(file, record, "FetchJAV: save successful upload " + code);
    index.records = { ...(index.records || {}), [code]: { path: file, source: record.source, canonical_url: record.canonical_url, telegram_message_id: record.telegram_message_id, uploaded_at: record.uploaded_at } };
    index.updated_at = new Date().toISOString();
    await this.writeJson(indexPath, index, "FetchJAV: update upload index");
    return { duplicate: false, record };
  }
}
export function canonicalUrl(raw) {
  try {
    const url = new URL(raw);
    url.hash = "";
    url.search = "";
    url.hostname = url.hostname.toLowerCase().replace(/^www\./, "");
    return url.toString().replace(/\/$/, "");
  } catch { return String(raw || "").trim(); }
}
export function identifyVideo(url) {
  const host = new URL(url).hostname.toLowerCase();
  const source = host.includes("jable") ? "JABLE" : "MISSAV";
  const path = new URL(url).pathname;
  const code = (path.match(/(?:videos\/)?([a-z]{2,8}[-_]?\d{2,6})/i) || [])[1];
  const canonical = canonicalUrl(url);
  const normalizedCode = code ? code.replace(/_/g, "-").toUpperCase() :
    "URL-" + createHash("sha256").update(canonical).digest("hex").slice(0, 16).toUpperCase();
  return { source, code: normalizedCode, canonical_url: canonical };
}

function clampWorker(value, fallback) {
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? Math.max(1, Math.min(3, n)) : fallback;
}
function clampSegmentWorkers(value, fallback) {
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? Math.max(1, Math.min(16, n)) : fallback;
}
function clampAssemblyWorkers(value, fallback = 1) {
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? Math.max(1, Math.min(3, n)) : fallback;
}
function clampFileNextWorkers(value, fallback) {
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? Math.max(1, Math.min(8, n)) : fallback;
}


export class FileNextModeStore extends GitHubStore {
  async loadSettings() {
    const v=await this.readJson("fetchjav/filenext-mode/settings.json",{});
    return {download_workers:modeWorkers(v.download_workers,5),assembly_workers:modeWorkers(v.assembly_workers,2),
      upload_workers:modeWorkers(v.upload_workers,5),segment_workers:clampSegmentWorkers(v.segment_workers,12),
      default_quality:["highest","1080","720","480","360"].includes(v.default_quality)?v.default_quality:"highest"};
  }
  async saveSettings(value) {
    const old=await this.readJson("fetchjav/filenext-mode/settings.json",{});
    const v={...old,...value,schema_version:1,updated_at:new Date().toISOString()};
    for(const k of ["download_workers","assembly_workers","upload_workers"])v[k]=modeWorkers(v[k],5);
    v.segment_workers=clampSegmentWorkers(v.segment_workers,12);
    if(!["highest","1080","720","480","360"].includes(v.default_quality))v.default_quality="highest";
    return this.writeJson("fetchjav/filenext-mode/settings.json",v,"FetchJAV: update FileNext mode settings");
  }
  async isUploaded(code,url) {
    const idx=await this.readJson("fetchjav/filenext-mode/index.json",{records:{}});
    const key=String(code||"").toUpperCase();
    if(key&&idx.records?.[key])return idx.records[key];
    const normalized=canonicalUrl(url);
    return Object.values(idx.records||{}).find(v=>v.canonical_url===normalized)||null;
  }
  async saveUpload(record) {
    const code=String(record.code||"").toUpperCase();
    if(!code)throw Error("Missing video code for FileNext mode history.");
    const path="fetchjav/filenext-mode/index.json",idx=await this.readJson(path,{schema_version:1,records:{}});
    if(idx.records?.[code])return {duplicate:true,record:idx.records[code]};
    const file="fetchjav/filenext-mode/records/"+record.source.toLowerCase()+"-"+code+".json";
    await this.writeJson(file,record,"FetchJAV: save FileNext mode upload "+code);
    idx.records={...(idx.records||{}),[code]:{path:file,source:record.source,canonical_url:record.canonical_url,filenext_share_url:record.filenext_share_url,uploaded_at:record.uploaded_at}};
    idx.updated_at=new Date().toISOString();
    await this.writeJson(path,idx,"FetchJAV: update FileNext mode index");
    return {duplicate:false,record};
  }
}
function modeWorkers(v,fallback){const n=Number.parseInt(v,10);return Number.isFinite(n)?Math.max(1,Math.min(5,n)):fallback;}
