import { normalizeKey } from "./word-utils.js";

const LOCK_ID = "word-cooker";
const WORD_COLLATION = { locale: "en", strength: 2 };

export async function getProcessedWords(collection) {
  await collection.createIndex(
    { word: 1 },
    { unique: true, collation: WORD_COLLATION }
  );

  const words = new Set();
  const cursor = collection.find({}, { projection: { word: 1, _id: 0 } });
  for await (const document of cursor) {
    if (typeof document.word === "string") {
      words.add(normalizeKey(document.word));
    }
  }
  return words;
}

export async function getStoredWords(collection, words) {
  if (!words.length) return new Set();
  const documents = await collection
    .find(
      { word: { $in: words } },
      {
        projection: { word: 1, _id: 0 },
        collation: WORD_COLLATION,
      }
    )
    .toArray();
  return new Set(
    documents.map((document) => normalizeKey(document.word))
  );
}

function writeCounts(result = {}) {
  return {
    upsertedCount: result.upsertedCount ?? 0,
    modifiedCount: result.modifiedCount ?? 0,
    matchedCount: result.matchedCount ?? 0,
  };
}

export async function upsertDocs(collection, docs) {
  if (!docs.length) {
    return { upsertedCount: 0, modifiedCount: 0, matchedCount: 0 };
  }

  const now = new Date();
  const operations = docs.map((doc) => ({
    updateOne: {
      filter: { word: doc.word },
      collation: WORD_COLLATION,
      update: {
        $set: { metadata: doc.metadata, updatedAt: now },
        $setOnInsert: { word: doc.word, createdAt: now },
      },
      upsert: true,
    },
  }));

  let result;
  try {
    result = await collection.bulkWrite(operations, { ordered: false });
  } catch (error) {
    error.writeCounts = writeCounts(error.result);
    throw error;
  }

  const counts = writeCounts(result);
  const acknowledgedCount = counts.upsertedCount + counts.matchedCount;
  if (
    counts.modifiedCount > counts.matchedCount ||
    acknowledgedCount !== docs.length
  ) {
    const error = new Error(
      `MongoDB acknowledged ${acknowledgedCount} of ${docs.length} word upserts.`
    );
    error.writeCounts = counts;
    throw error;
  }
  return counts;
}

export async function ensureRunIndexes(runs) {
  await runs.createIndex({ date: 1, startedAt: -1 });
}

export async function markStaleRuns(runs, leaseMs, now = new Date()) {
  const cutoff = new Date(now.getTime() - leaseMs);
  await runs.updateMany(
    { status: "running", updatedAt: { $lt: cutoff } },
    {
      $set: {
        status: "partial_error",
        error: "Run lease expired; recovered by a later invocation.",
        updatedAt: now,
        finishedAt: now,
      },
      $push: {
        events: {
          status: "partial_error",
          message: "Run lease expired; recovered by a later invocation.",
          at: now,
        },
      },
    }
  );
}

export async function touchRun(runs, runId, now = new Date()) {
  const result = await runs.updateOne(
    { _id: runId, status: "running" },
    { $set: { updatedAt: now, heartbeatAt: now } }
  );
  return result.matchedCount === 1;
}

export async function recordRunEvent(
  runs,
  runId,
  status,
  details = {},
  eventStatus = status
) {
  const now = new Date();
  const event = { status: eventStatus, ...details, at: now };
  const updateFields = { status, updatedAt: now, ...details };
  if (["completed", "quota_exhausted", "partial_error", "interrupted"].includes(status)) {
    updateFields.finishedAt = now;
  }
  const result = await runs.updateOne(
    { _id: runId },
    {
      $set: updateFields,
      $push: { events: { $each: [event], $slice: -100 } },
    }
  );
  if (result.matchedCount !== 1) {
    throw new Error(`Could not update MongoDB run record ${runId}.`);
  }
}

export async function acquireRunLock(locks, runId, leaseMs, now = new Date()) {
  try {
    await locks.updateOne(
      { _id: LOCK_ID },
      { $setOnInsert: { expiresAt: new Date(0) } },
      { upsert: true }
    );
  } catch (error) {
    if (error.code !== 11000) throw error;
  }

  const result = await locks.updateOne(
    { _id: LOCK_ID, expiresAt: { $lte: now } },
    {
      $set: {
        runId,
        lockedAt: now,
        expiresAt: new Date(now.getTime() + leaseMs),
      },
    }
  );
  return result.modifiedCount === 1;
}

export async function renewRunLock(locks, runId, leaseMs, now = new Date()) {
  const result = await locks.updateOne(
    { _id: LOCK_ID, runId },
    { $set: { expiresAt: new Date(now.getTime() + leaseMs), heartbeatAt: now } }
  );
  return result.matchedCount === 1;
}

export async function releaseRunLock(locks, runId) {
  await locks.deleteOne({ _id: LOCK_ID, runId });
}

export async function getDailyUsage(usage, date) {
  await usage.updateOne(
    { _id: date },
    { $setOnInsert: { date, requests: 0, words: 0, updatedAt: new Date() } },
    { upsert: true }
  );
  const result = await usage.findOne({ _id: date });
  if (!result) throw new Error(`Could not load daily usage record for ${date}.`);
  return { requests: result.requests, words: result.words };
}

export async function reserveDailyRequest(usage, date, limit) {
  const result = await usage.updateOne(
    { _id: date, requests: { $lt: limit } },
    { $inc: { requests: 1 }, $set: { updatedAt: new Date() } }
  );
  return result.modifiedCount === 1;
}

export async function reserveDailyWords(usage, date, count, limit) {
  const result = await usage.updateOne(
    { _id: date, words: { $lte: limit - count } },
    { $inc: { words: count }, $set: { updatedAt: new Date() } }
  );
  return result.modifiedCount === 1;
}
