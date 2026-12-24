import fs from "node:fs/promises";
import path from "node:path";
import { config } from "./config.js";

async function ensureDir(filePath) {
  await fs.mkdir(path.dirname(filePath), { recursive: true });
}

export async function readJson(filePath, fallback) {
  try {
    const raw = await fs.readFile(filePath, "utf8");
    return JSON.parse(raw);
  } catch {
    return fallback;
  }
}

export async function writeJson(filePath, data) {
  await ensureDir(filePath);
  await fs.writeFile(filePath, JSON.stringify(data, null, 2), "utf8");
}

export async function appendLog(line) {
  await ensureDir(config.logFile);
  await fs.appendFile(
    config.logFile,
    `[${new Date().toISOString()}] ${line}\n`,
    "utf8"
  );
}
