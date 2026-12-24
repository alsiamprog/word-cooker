import "dotenv/config";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import { MongoClient } from "mongodb";
import { config } from "./src/config.js";
import { appendLog } from "./src/file-utils.js";
import {
  InvalidGeminiResponseError,
  QuotaExhaustedError,
  TransientGeminiError,
  callGeminiCompact,
  validateGeminiRows,
} from "./src/gemini.js";
import {
  acquireRunLock,
  ensureRunIndexes,
  getDailyUsage,
  getProcessedWords,
  getStoredWords,
  markStaleRuns,
  recordRunEvent,
  releaseRunLock,
  renewRunLock,
  reserveDailyRequest,
  reserveDailyWords,
  touchRun,
  upsertDocs,
} from "./src/mongo-store.js";
import { buildDoc, normalizeKey } from "./src/word-utils.js";

let activeRuntime = null;
let requestedShutdown = null;

function errorMessage(error) {
  return error instanceof Error ? error.message : String(error);
}

function retryDelay(attempt) {
  const exponential = Math.min(60_000, 2_000 * 2 ** attempt);
  return Math.round(exponential * (0.75 + Math.random() * 0.5));
}

function errorCode(error) {
  return error.status ?? error.code ?? error.kind ?? error.name ?? "UNKNOWN";
}

function sleep(milliseconds, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(signal.reason ?? new Error("Operation aborted."));
      return;
    }
    const cleanup = () => signal?.removeEventListener("abort", onAbort);
    const timer = setTimeout(() => {
      cleanup();
      resolve();
    }, milliseconds);
    const onAbort = () => {
      clearTimeout(timer);
      cleanup();
      reject(signal.reason ?? new Error("Operation aborted."));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
    if (signal?.aborted) onAbort();
  });
}

async function loadInputWords(settings) {
  let filePath = settings.inputFile;
  let raw;
  try {
    raw = await fs.readFile(filePath, "utf8");
  } catch (error) {
    if (error.code !== "ENOENT" || filePath === settings.legacyInputFile) {
      throw error;
    }
    filePath = settings.legacyInputFile;
    raw = await fs.readFile(filePath, "utf8");
  }

  const words = JSON.parse(raw);
  if (!Array.isArray(words) || words.some((word) => typeof word !== "string")) {
    throw new Error(`${filePath} must contain a JSON string array.`);
  }
  if (words.length === 0) throw new Error(`${filePath} is empty.`);
  return words;
}

async function logRun(runtime, status, details = {}) {
  const eventDetails = {
    date: runtime.date,
    ...details,
  };
  const line = `${status}: ${JSON.stringify(eventDetails)}`;
  const writes = [runtime.localLog(line)];
  if (runtime.runs && runtime.runId) {
    const ongoingStatuses = new Set([
      "started",
      "retry",
      "batch_split",
      "batch_saved",
      "word_failed",
      "word_deferred",
    ]);
    writes.push(
      recordRunEvent(
        runtime.runs,
        runtime.runId,
        ongoingStatuses.has(status) ? "running" : status,
        eventDetails,
        status
      )
    );
  }
  const results = await Promise.allSettled(writes);
  const failures = results
    .filter((result) => result.status === "rejected")
    .map((result) => result.reason);
  if (failures.length) {
    throw new AggregateError(failures, `Could not persist ${status} run log.`);
  }
}

function throwIfStopping(runtime) {
  if (!runtime.shutdown) return;
  const error = new Error(runtime.shutdown.message);
  error.name = "CookerShutdownError";
  throw error;
}

export function requestCookerShutdown(status, message, exitCode) {
  if (!activeRuntime) {
    requestedShutdown = { status, message, exitCode };
    return true;
  }
  if (!activeRuntime.shutdown) {
    activeRuntime.shutdown = { status, message, exitCode };
    activeRuntime.abortController?.abort(new Error(message));
  }
  return true;
}

function startLockHeartbeat(runtime, settings) {
  const heartbeat = setInterval(() => {
    renewRunLock(runtime.locks, runtime.runId, settings.lockLeaseMs)
      .then(async (renewed) => {
        if (!renewed) {
          requestCookerShutdown(
            "partial_error",
            "MongoDB run lock was lost."
          );
          return;
        }
        const runExists = await touchRun(runtime.runs, runtime.runId);
        if (!runExists) {
          requestCookerShutdown(
            "partial_error",
            "MongoDB run record was lost."
          );
        }
      })
      .catch((error) => {
        requestCookerShutdown(
          "partial_error",
          `MongoDB run lock heartbeat failed: ${errorMessage(error)}`
        );
      });
  }, settings.lockHeartbeatMs);
  heartbeat.unref();
  return heartbeat;
}

function countRemaining(pendingWords, processedWords) {
  let count = 0;
  for (const item of pendingWords) {
    if (!processedWords.has(item.key)) count += 1;
  }
  return count;
}

async function handleQuotaExhausted(runtime, details) {
  const usage = await getDailyUsage(runtime.usage, runtime.date);
  runtime.dailyRequests = usage.requests;
  runtime.dailyWords = usage.words;
  runtime.warnLog(
    `[DEFERRED] Quota stop (code: ${details.code ?? "DAILY_LIMIT"}; reason: ${details.reason}; lastKey: ${details.lastKey}; pendingRemaining: ${details.pendingRemaining}; retryAfter: ${details.retryAfter === null || details.retryAfter === undefined ? "n/a" : `${details.retryAfter}ms`}; at: ${new Date().toISOString()})`
  );
  await logRun(runtime, "quota_exhausted", {
    date: runtime.date,
    lastKey: details.lastKey,
    pendingRemaining: details.pendingRemaining,
    retryAfter: details.retryAfter ?? null,
    reason: details.reason,
    errorCode: details.code ?? null,
    dailyRequests: runtime.dailyRequests,
    dailyWords: runtime.dailyWords,
  });
}

async function requestWithRetries(batch, runtime, settings, dependencies) {
  for (let attempt = 0; attempt <= settings.maxRetries; attempt += 1) {
    throwIfStopping(runtime);

    if (runtime.lastRequestCompletedAt !== null) {
      const elapsed = Date.now() - runtime.lastRequestCompletedAt;
      const waitMs = Math.max(0, settings.requestDelayMs - elapsed);
      if (waitMs) {
        await dependencies.sleep(waitMs, runtime.abortController.signal);
      }
    }

    const reserved = await reserveDailyRequest(
      runtime.usage,
      runtime.date,
      settings.dailyRequestLimit
    );
    if (!reserved) {
      const error = new QuotaExhaustedError("Daily request cap reached.", {
        code: "DAILY_REQUEST_LIMIT",
      });
      error.lastKey = batch[0]?.key;
      throw error;
    }
    runtime.dailyRequests += 1;

    try {
      const rows = await dependencies.geminiCall(
        batch.map((item) => item.word),
        {
          signal: runtime.abortController.signal,
        }
      );
      runtime.lastRequestCompletedAt = Date.now();
      const validatedRows = validateGeminiRows(rows);
      const requestedWords = new Set(batch.map((item) => item.key));
      const returnedWords = new Set();
      for (const [word] of validatedRows) {
        const normalizedWord = normalizeKey(word);
        if (
          !requestedWords.has(normalizedWord) ||
          returnedWords.has(normalizedWord)
        ) {
          throw new InvalidGeminiResponseError(
            "Gemini returned an unknown or duplicate input word."
          );
        }
        returnedWords.add(normalizedWord);
      }
      return validatedRows;
    } catch (error) {
      runtime.lastRequestCompletedAt = Date.now();
      if (
        runtime.shutdown ||
        error.name === "AbortError" &&
          runtime.abortController.signal.aborted
      ) {
        throw error;
      }

      const retryable =
        (error instanceof QuotaExhaustedError &&
          error.code !== "DAILY_REQUEST_LIMIT") ||
        error instanceof InvalidGeminiResponseError ||
        error instanceof TransientGeminiError ||
        error.name === "TypeError";
      if (!retryable || attempt === settings.maxRetries) throw error;

      const waitMs = error.retryAfter ?? retryDelay(attempt);
      const code = errorCode(error);
      const reason = errorMessage(error);
      const pacingRemaining = Math.max(
        0,
        settings.requestDelayMs -
          (Date.now() - runtime.lastRequestCompletedAt)
      );
      const totalWaitMs = Math.max(waitMs, pacingRemaining);
      const retryLine =
        `[RETRY] Gemini attempt ${attempt + 1}/${settings.maxRetries} ` +
        `failed (code: ${code}; reason: ${reason}); retrying in ${totalWaitMs}ms ` +
        `at ${new Date().toISOString()}`;
      runtime.warnLog(retryLine);
      await logRun(runtime, "retry", {
        retryAttempt: attempt + 1,
        maxRetries: settings.maxRetries,
        batchSize: batch.length,
        errorCode: code,
        error: reason,
        backoffMs: waitMs,
        waitMs: totalWaitMs,
      });
      await dependencies.sleep(totalWaitMs, runtime.abortController.signal);
    }
  }
  throw new Error("Gemini retry loop ended unexpectedly.");
}

async function saveResponse(batch, rows, runtime) {
  const batchByNormalizedWord = new Map(
    batch.map((item) => [item.key, item])
  );
  const validByNormalizedWord = new Map();
  for (const row of rows) {
    if (!Array.isArray(row) || typeof row[0] !== "string") {
      throw new InvalidGeminiResponseError(
        "Gemini response contains a row with an invalid schema."
      );
    }
    const normalizedWord = normalizeKey(row[0]);
    if (!batchByNormalizedWord.has(normalizedWord)) {
      throw new InvalidGeminiResponseError(
        "Gemini returned a word that was not in the request."
      );
    }
    if (validByNormalizedWord.has(normalizedWord)) {
      throw new InvalidGeminiResponseError(
        "Gemini returned the same input word more than once."
      );
    }
    validByNormalizedWord.set(normalizedWord, row);
  }

  const docs = [...validByNormalizedWord.entries()].map(
    ([normalizedWord, row]) =>
      buildDoc(batchByNormalizedWord.get(normalizedWord).word, {
        pos: row[1],
        level: row[2],
        profanityScore: row[3],
      })
  );

  let counts;
  try {
    counts = await upsertDocs(runtime.words, docs);
  } catch (error) {
    try {
      const persistedWords = await getStoredWords(
        runtime.words,
        docs.map((doc) => doc.word)
      );
      for (const doc of docs) {
        if (persistedWords.has(normalizeKey(doc.word))) {
          logSavedWord(runtime, doc, error.writeCounts);
        }
      }
      error.failedBatch = docs
        .filter((doc) => !persistedWords.has(normalizeKey(doc.word)))
        .map((doc) =>
          batchByNormalizedWord.get(normalizeKey(doc.word))
        );
    } catch (readError) {
      error.reconciliationError = errorMessage(readError);
      error.failedBatch ??= [...batchByNormalizedWord.values()].filter(
        (item) => validByNormalizedWord.has(item.key)
      );
    }
    if (error.writeCounts) {
      await logRun(runtime, "partial_error", {
        errorCode: errorCode(error),
        error: errorMessage(error),
        reconciliationError: error.reconciliationError ?? null,
        batchSize: batch.length,
        ...error.writeCounts,
      });
    }
    throw error;
  }
  runtime.lastDbWriteSucceeded = true;

  for (const doc of docs) {
    logSavedWord(runtime, doc, counts);
  }
  const omittedCount = batch.length - docs.length;
  if (omittedCount > 0) {
    runtime.infoLog(
      `[SKIP] Gemini omitted ${omittedCount} invalid or non-English input word(s); nothing was stored for them.`
    );
  }
  await logRun(runtime, "batch_saved", {
    sent: batch.length,
    returned: docs.length,
    omitted: omittedCount,
    ...counts,
  });
}

function logSavedWord(runtime, doc, counts) {
  runtime.processedWords.add(normalizeKey(doc.word));
  runtime.infoLog(
    `[OK] Saved to MongoDB: ${JSON.stringify(doc.word)} ` +
      `(status: enriched; total: ${runtime.processedWords.size}; ` +
      `upserted: ${counts?.upsertedCount ?? "unknown"}; ` +
      `modified: ${counts?.modifiedCount ?? "unknown"}; ` +
      `matched: ${counts?.matchedCount ?? "unknown"}; ` +
      `at: ${new Date().toISOString()})`
  );
}

async function processBatch(batch, runtime, settings, dependencies) {
  let rows;
  try {
    rows = await requestWithRetries(batch, runtime, settings, dependencies);
  } catch (error) {
    if (error instanceof QuotaExhaustedError) {
      error.lastKey ??= batch[0]?.key;
      error.failedBatch ??= batch;
      throw error;
    }
    if (
      error instanceof InvalidGeminiResponseError &&
      batch.length > 10
    ) {
      const midpoint = Math.ceil(batch.length / 2);
      await logRun(runtime, "batch_split", {
        batchSize: batch.length,
        leftSize: midpoint,
        rightSize: batch.length - midpoint,
      });
      await processBatch(batch.slice(0, midpoint), runtime, settings, dependencies);
      await processBatch(batch.slice(midpoint), runtime, settings, dependencies);
      return;
    }
    error.failedBatch ??= batch;
    throw error;
  }
  try {
    await saveResponse(batch, rows, runtime);
  } catch (error) {
    if (!runtime.lastDbWriteSucceeded) error.failedBatch ??= batch;
    throw error;
  } finally {
    runtime.lastDbWriteSucceeded = false;
  }
}

async function reportWordIssues(runtime, batch, error, status) {
  const code = errorCode(error);
  const reason = errorMessage(error);
  const timestamp = new Date().toISOString();
  for (const item of batch) {
    const level = status === "word_deferred" ? "warnLog" : "errorLog";
    runtime[level](
      `[${status === "word_deferred" ? "DEFERRED" : "FAILED"}] Word ${JSON.stringify(item.word)} ` +
        `(code: ${code}; error: ${reason}; at: ${timestamp})`
    );
    await logRun(runtime, status, {
      word: item.word,
      errorCode: code,
      error: reason,
      timestamp,
      retryAfter: error.retryAfter ?? null,
    });
  }
}

function normalizedPending(words, processedKeys) {
  const pending = [];
  const seen = new Set();
  for (const rawWord of words) {
    const word = rawWord.trim();
    const key = normalizeKey(word);
    if (!key || seen.has(key)) continue;
    seen.add(key);
    if (!processedKeys.has(key)) pending.push({ word, key });
  }
  return pending;
}

export async function runCooker({
  settings = config,
  clientFactory = (uri) => new MongoClient(uri),
  geminiCall = callGeminiCompact,
  sleep: sleepFn = sleep,
  inputWords,
  currentDate = () => new Date(),
  localLog = appendLog,
  errorLog = (...values) => console.error(...values),
  infoLog = (...values) => console.log(...values),
  warnLog = (...values) => console.warn(...values),
} = {}) {
  if (!settings.geminiApiKey) throw new Error("GEMINI_API_KEY missing in .env");
  if (!settings.mongoUri) throw new Error("MONGODB_URI missing in .env");

  const words = inputWords ?? (await loadInputWords(settings));
  if (!Array.isArray(words) || words.some((word) => typeof word !== "string")) {
    throw new Error("Input words must be a string array.");
  }

  const client = clientFactory(settings.mongoUri);
  const runtime = {
    client,
    date: currentDate().toISOString().slice(0, 10),
    dailyRequests: 0,
    dailyWords: 0,
    lastRequestCompletedAt: null,
    runId: randomUUID(),
    shutdown: requestedShutdown,
    localLog,
    errorLog,
    infoLog,
    warnLog,
  };
  requestedShutdown = null;
  activeRuntime = runtime;

  let lockAcquired = false;
  let heartbeat;
  let finalStatus = "partial_error";

  try {
    await client.connect();
    const database = client.db(settings.mongoDb);
    runtime.words = database.collection(settings.mongoCollection);
    runtime.runs = database.collection("cooker_runs");
    runtime.usage = database.collection("cooker_daily_usage");
    runtime.locks = database.collection("cooker_locks");

    await ensureRunIndexes(runtime.runs);
    await markStaleRuns(runtime.runs, settings.lockLeaseMs);
    await runtime.runs.insertOne({
      _id: runtime.runId,
      date: runtime.date,
      status: "running",
      startedAt: new Date(),
      updatedAt: new Date(),
      events: [],
    });
    throwIfStopping(runtime);

    lockAcquired = await acquireRunLock(
      runtime.locks,
      runtime.runId,
      settings.lockLeaseMs
    );
    if (!lockAcquired) {
      const error = new Error("Another cooker run holds the MongoDB lock.");
      await logRun(runtime, "partial_error", {
        error: error.message,
        pendingRemaining: null,
      });
      finalStatus = "partial_error";
      return { status: finalStatus, exitCode: 1 };
    }
    heartbeat = startLockHeartbeat(runtime, settings);

    runtime.processedWords = await getProcessedWords(runtime.words);
    const pending = normalizedPending(words, runtime.processedWords);
    runtime.pending = pending;
    const usage = await getDailyUsage(runtime.usage, runtime.date);
    runtime.dailyRequests = usage.requests;
    runtime.dailyWords = usage.words;

    await logRun(runtime, "started", {
      totalInput: words.length,
      alreadyInMongo: runtime.processedWords.size,
      pending: pending.length,
      dailyRequests: runtime.dailyRequests,
      dailyWords: runtime.dailyWords,
    });

    let offset = 0;
    while (offset < pending.length) {
      throwIfStopping(runtime);
      const remaining = await getDailyUsage(runtime.usage, runtime.date);
      runtime.dailyRequests = remaining.requests;
      runtime.dailyWords = remaining.words;

      if (
        runtime.dailyRequests >= settings.dailyRequestLimit ||
        runtime.dailyWords >= settings.dailyWordLimit
      ) {
        await handleQuotaExhausted(runtime, {
          lastKey: pending[offset].key,
          pendingRemaining: countRemaining(pending, runtime.processedWords),
          retryAfter: null,
          code: "DAILY_LIMIT",
          reason:
            runtime.dailyRequests >= settings.dailyRequestLimit
              ? "DAILY_REQUEST_LIMIT_REACHED"
              : "DAILY_WORD_LIMIT_REACHED",
        });
        finalStatus = "quota_exhausted";
        return { status: finalStatus, exitCode: 0 };
      }

      const batchSize = Math.min(
        settings.batchSize,
        pending.length - offset,
        settings.dailyWordLimit - runtime.dailyWords
      );
      const batch = pending.slice(offset, offset + batchSize);
      const reservedWords = await reserveDailyWords(
        runtime.usage,
        runtime.date,
        batch.length,
        settings.dailyWordLimit
      );
      if (!reservedWords) {
        await handleQuotaExhausted(runtime, {
          lastKey: batch[0].key,
          pendingRemaining: countRemaining(pending, runtime.processedWords),
          retryAfter: null,
          code: "DAILY_WORD_LIMIT",
          reason: "DAILY_WORD_LIMIT_REACHED",
        });
        finalStatus = "quota_exhausted";
        return { status: finalStatus, exitCode: 0 };
      }
      throwIfStopping(runtime);
      runtime.dailyWords += batch.length;
      runtime.activeBatchOffset = offset;
      runtime.activeBatch = batch;
      runtime.abortController = new AbortController();

      try {
        await processBatch(batch, runtime, settings, {
          geminiCall,
          sleep: sleepFn,
        });
      } catch (error) {
        if (error instanceof QuotaExhaustedError) {
          await reportWordIssues(
            runtime,
            error.failedBatch ?? batch,
            error,
            "word_deferred"
          );
          await handleQuotaExhausted(runtime, {
            lastKey: error.lastKey || batch[0].key,
            pendingRemaining: countRemaining(pending, runtime.processedWords),
            retryAfter: error.retryAfter,
            code: errorCode(error),
            reason: error.message,
          });
          finalStatus = "quota_exhausted";
          return { status: finalStatus, exitCode: 0 };
        }
        throw error;
      } finally {
        runtime.abortController = null;
        runtime.activeBatch = null;
      }

      throwIfStopping(runtime);
      offset += batch.length;
    }

    finalStatus = "completed";
    await logRun(runtime, finalStatus, {
      pendingRemaining: countRemaining(pending, runtime.processedWords),
      dailyRequests: runtime.dailyRequests,
      dailyWords: runtime.dailyWords,
    });
    return { status: finalStatus, exitCode: 0 };
  } catch (error) {
    if (runtime.shutdown) {
      finalStatus = runtime.shutdown.status;
      const deferredWords =
        runtime.activeBatch?.filter(
          (item) => !runtime.processedWords?.has(item.key)
        ) ?? [];
      if (deferredWords.length) {
        await reportWordIssues(
          runtime,
          deferredWords,
          {
            code: "INTERRUPTED",
            message: runtime.shutdown.message,
          },
          "word_deferred"
        ).catch((logError) => {
          runtime.errorLog("Could not persist interrupted-word details:", logError);
        });
      }
      await logRun(runtime, finalStatus, {
        error: runtime.shutdown.message,
        lastKey: runtime.activeBatchOffset === undefined
          ? null
          : pendingKey(runtime, runtime.activeBatchOffset),
      }).catch((logError) => {
        runtime.errorLog("Could not persist shutdown status:", logError);
      });
      return {
        status: finalStatus,
        exitCode:
          runtime.shutdown.exitCode ??
          (finalStatus === "interrupted" ? 130 : 1),
      };
    }

    finalStatus = "partial_error";
    if (error.failedBatch?.length) {
      await reportWordIssues(
        runtime,
        error.failedBatch,
        error,
        "word_failed"
      ).catch((logError) => {
        runtime.errorLog("Could not persist failed-word details:", logError);
      });
    }
    await logRun(runtime, finalStatus, { error: errorMessage(error) }).catch(
      (logError) => {
        runtime.errorLog("Could not persist run failure:", logError);
      }
    );
    runtime.errorLog(error);
    return { status: finalStatus, exitCode: 1 };
  } finally {
    clearInterval(heartbeat);
    if (lockAcquired) {
      await releaseRunLock(runtime.locks, runtime.runId).catch((error) => {
        runtime.errorLog("Could not release MongoDB cooker lock:", error);
      });
    }
    await client.close().catch((error) => {
      runtime.errorLog("Could not close MongoDB client:", error);
    });
    activeRuntime = null;
  }
}

function pendingKey(runtime, offset) {
  return runtime.pending?.[offset]?.key ?? null;
}
