import path from "node:path";

const envNumber = (name, fallback) => {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isInteger(value) || value < 0) {
    throw new Error(`${name} must be a non-negative integer.`);
  }
  return value;
};

export const config = {
  geminiApiKey: process.env.GEMINI_API_KEY,
  geminiModel: process.env.GEMINI_MODEL || "gemini-2.5-flash",
  mongoUri: process.env.MONGODB_URI,
  mongoDb: process.env.MONGODB_DB || "word_cooker",
  mongoCollection: process.env.MONGODB_COLLECTION || "words_v2",
  batchSize: envNumber("BATCH_SIZE", 5),
  requestDelayMs: envNumber("REQUEST_DELAY_MS", 8000),
  maxConcurrency: envNumber("MAX_CONCURRENCY", 1),
  maxRetries: envNumber("MAX_RETRIES", 4),
  requestTimeoutMs: envNumber("REQUEST_TIMEOUT_MS", 90000),
  dailyRequestLimit: envNumber("DAILY_REQUEST_LIMIT", 1000),
  dailyWordLimit: envNumber("DAILY_WORD_LIMIT", 20000),
  lockLeaseMs: envNumber("LOCK_LEASE_MS", 15 * 60 * 1000),
  lockHeartbeatMs: envNumber("LOCK_HEARTBEAT_MS", 60 * 1000),
  inputFile: path.resolve(process.env.INPUT_FILE || "data/words.json"),
  legacyInputFile: path.resolve("row-data/words.json"),
  logFile: path.resolve("logs/cooker.log"),
};

if (config.batchSize === 0) throw new Error("BATCH_SIZE must be greater than 0.");
if (config.batchSize > 50) {
  throw new Error("BATCH_SIZE must be 50 or fewer for safe Gemini requests.");
}
if (config.maxConcurrency !== 1) {
  throw new Error("MAX_CONCURRENCY must be 1; Gemini requests run sequentially.");
}
if (config.requestDelayMs < 6000) {
  throw new Error("REQUEST_DELAY_MS must be at least 6000 for safe pacing.");
}
if (config.requestTimeoutMs === 0) {
  throw new Error("REQUEST_TIMEOUT_MS must be greater than 0.");
}
if (config.lockLeaseMs === 0 || config.lockHeartbeatMs === 0) {
  throw new Error("MongoDB lock lease and heartbeat settings must be greater than 0.");
}
if (config.lockHeartbeatMs >= config.lockLeaseMs) {
  throw new Error("LOCK_HEARTBEAT_MS must be shorter than LOCK_LEASE_MS.");
}
