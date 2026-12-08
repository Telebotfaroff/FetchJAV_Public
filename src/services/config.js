function flatten(value, out = {}) {
  if (!value || typeof value !== "object") return out;
  for (const [key, item] of Object.entries(value)) {
    const normalized = key.toUpperCase();
    if (item && typeof item === "object" && !Array.isArray(item)) flatten(item, out);
    else out[normalized] = item;
  }
  return out;
}
function first(values, names) {
  for (const name of names) {
    const value = values[name];
    if (value !== undefined && value !== null && String(value).trim() !== "") return value;
  }
  return undefined;
}
export function applyPrivateConfig({ secrets = {}, bot = {} }) {
  const values = { ...flatten(bot), ...flatten(secrets) };
  const aliases = {
    BOT_TOKEN: ["BOT_TOKEN", "TG_BOT_TOKEN", "TELEGRAM_BOT_TOKEN"],
    API_ID: ["API_ID", "TG_API_ID", "TELEGRAM_API_ID"],
    API_HASH: ["API_HASH", "TG_API_HASH", "TELEGRAM_API_HASH"],
    ALLOWED_USERS: ["ALLOWED_USERS", "TG_ADMIN_IDS", "ADMIN_IDS", "OWNER_IDS"],
    UPLOAD_CHAT_ID: ["UPLOAD_CHAT_ID", "TG_UPLOAD_CHAT_ID", "UPLOAD_CHANNEL_ID", "CHANNEL_ID"],
    DOWNLOAD_WORKERS: ["DOWNLOAD_WORKERS"],
    UPLOAD_WORKERS: ["UPLOAD_WORKERS"],
    MAX_WORKERS_PER_VIDEO: ["MAX_WORKERS_PER_VIDEO"],
    RESOLUTION: ["RESOLUTION"],
    DOWNLOAD_DIR: ["DOWNLOAD_DIR"],
    FILENEXT_API_KEY: ["FILENEXT_API_KEY", "OPENFILE_API_KEY"],
    FILENEXT_API_KEYS: ["FILENEXT_API_KEYS", "FILENEXT_KEYS"],
    FILENEXT_API_BASE: ["FILENEXT_API_BASE"],
    FILENEXT_TIMEOUT_MS: ["FILENEXT_TIMEOUT_MS"]
  };
  for (const [target, names] of Object.entries(aliases)) {
    if (process.env[target]) continue;
    const value = first(values, names);
    if (value !== undefined) process.env[target] = Array.isArray(value) ? value.join(",") : String(value);
  }
  for (const key of ["BOT_TOKEN", "API_ID", "API_HASH"]) {
    if (!process.env[key]) throw new Error("Private database config is missing " + key + " (or its legacy TG_* equivalent).");
  }
}
