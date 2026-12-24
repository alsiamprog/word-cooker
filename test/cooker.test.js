import assert from "node:assert/strict";
import test from "node:test";
import { requestCookerShutdown, runCooker } from "../cooker.mjs";
import {
  InvalidGeminiResponseError,
  QuotaExhaustedError,
  TransientGeminiError,
} from "../src/gemini.js";
import { acquireRunLock } from "../src/mongo-store.js";
import { normalizeKey } from "../src/word-utils.js";

class FakeCollection {
  constructor() {
    this.documents = new Map();
  }

  async createIndex() {}

  async insertOne(document) {
    this.documents.set(document._id, structuredClone(document));
  }

  find(filter = {}) {
    let documents = [...this.documents.values()];
    const requestedWords = filter.word?.$in;
    if (requestedWords) {
      documents = documents.filter((document) =>
        requestedWords.some(
          (word) => normalizeKey(word) === normalizeKey(document.word)
        )
      );
    }
    return {
      async toArray() {
        return documents;
      },
      async *[Symbol.asyncIterator]() {
        yield* documents;
      },
    };
  }

  async findOne(filter) {
    return this.documents.get(filter._id) ?? null;
  }

  matches(document, filter) {
    return Object.entries(filter).every(([key, expected]) => {
      const actual = document[key];
      if (expected && typeof expected === "object" && !(expected instanceof Date)) {
        if ("$lt" in expected) return actual < expected.$lt;
        if ("$lte" in expected) return actual <= expected.$lte;
      }
      return actual === expected;
    });
  }

  async updateOne(filter, update, options = {}) {
    let document = [...this.documents.values()].find((item) =>
      this.matches(item, filter)
    );
    let inserted = false;
    if (!document && options.upsert) {
      document = { _id: filter._id };
      this.documents.set(document._id, document);
      inserted = true;
    }
    if (!document) return { matchedCount: 0, modifiedCount: 0 };

    if (inserted && update.$setOnInsert) Object.assign(document, update.$setOnInsert);
    if (update.$set) Object.assign(document, update.$set);
    if (update.$inc) {
      for (const [key, increment] of Object.entries(update.$inc)) {
        document[key] = (document[key] ?? 0) + increment;
      }
    }
    if (update.$push) {
      for (const [key, value] of Object.entries(update.$push)) {
        document[key] ??= [];
        document[key].push(...(value.$each ?? [value]));
        if (value.$slice) document[key] = document[key].slice(value.$slice);
      }
    }
    return { matchedCount: inserted ? 0 : 1, modifiedCount: 1 };
  }

  async updateMany() {
    return { matchedCount: 0, modifiedCount: 0 };
  }

  async deleteOne(filter) {
    const found = [...this.documents.entries()].find(([, item]) =>
      this.matches(item, filter)
    );
    if (found) this.documents.delete(found[0]);
    return { deletedCount: found ? 1 : 0 };
  }

  async bulkWrite(operations) {
    let upsertedCount = 0;
    let modifiedCount = 0;
    let matchedCount = 0;
    for (const operation of operations) {
      const { filter, update } = operation.updateOne;
      const key = normalizeKey(filter.word);
      const existing = [...this.documents.values()].find(
        (document) => normalizeKey(document.word) === key
      );
      if (existing) {
        Object.assign(existing, update.$set);
        modifiedCount += 1;
        matchedCount += 1;
      } else {
        this.documents.set(key, {
          _id: `generated-${this.documents.size + 1}`,
          ...update.$set,
          ...update.$setOnInsert,
        });
        upsertedCount += 1;
      }
    }
    return { upsertedCount, modifiedCount, matchedCount };
  }
}

class FakeMongoClient {
  constructor() {
    this.collections = new Map();
    this.closed = false;
  }

  async connect() {}

  db() {
    return {
      collection: (name) => {
        if (!this.collections.has(name)) {
          this.collections.set(name, new FakeCollection());
        }
        return this.collections.get(name);
      },
    };
  }

  async close() {
    this.closed = true;
  }
}

const settings = {
  geminiApiKey: "test-key",
  mongoUri: "mongodb://test",
  mongoDb: "test",
  mongoCollection: "words",
  batchSize: 5,
  requestDelayMs: 0,
  maxConcurrency: 1,
  maxRetries: 0,
  dailyRequestLimit: 20,
  dailyWordLimit: 100,
  lockLeaseMs: 900_000,
  lockHeartbeatMs: 600_000,
};

function dependencies(client, overrides = {}) {
  return {
    settings,
    clientFactory: () => client,
    localLog: async () => {},
    errorLog: () => {},
    infoLog: () => {},
    warnLog: () => {},
    sleep: async () => {},
    ...overrides,
  };
}

test("429 leaves words pending in MongoDB and a later day resumes them", async () => {
  const client = new FakeMongoClient();
  const words = client.db().collection("words");
  const deferredLines = [];
  words.documents.set("already-done", {
    _id: "already-done",
    word: "Already-done",
    metadata: { pos: ["noun"], level: 1, profanityScore: 0 },
  });

  const first = await runCooker(
    dependencies(client, {
      inputWords: ["Already-done", "alpha", "beta"],
      currentDate: () => new Date("2026-12-24T12:00:00Z"),
      geminiCall: async () => {
        throw new QuotaExhaustedError("RESOURCE_EXHAUSTED", {
          retryAfter: 5000,
          status: 429,
          code: 429,
        });
      },
      warnLog: (line) => deferredLines.push(line),
    })
  );
  assert.equal(first.status, "quota_exhausted");
  assert.deepEqual([...words.documents.keys()], ["already-done"]);

  const runLog = [...client.db().collection("cooker_runs").documents.values()][0];
  const quotaEvent = runLog.events.find(
    (event) => event.status === "quota_exhausted"
  );
  assert.equal(quotaEvent.date, "2026-12-24");
  assert.equal(quotaEvent.lastKey, "alpha");
  assert.equal(quotaEvent.pendingRemaining, 2);
  assert.equal(quotaEvent.retryAfter, 5000);
  assert.ok(deferredLines.some((line) => line.includes('Word "alpha"')));
  assert.ok(deferredLines.some((line) => line.includes("code: 429")));

  const requested = [];
  const savedLines = [];
  const second = await runCooker(
    dependencies(client, {
      inputWords: ["Already-done", "alpha", "beta"],
      currentDate: () => new Date("2026-12-25T12:00:00Z"),
      geminiCall: async (batch) => {
        requested.push(batch);
        return batch.map((word) => [word, ["noun"], 1, 0]);
      },
      infoLog: (line) => savedLines.push(line),
    })
  );
  assert.equal(second.status, "completed");
  assert.deepEqual(requested, [["alpha", "beta"]]);
  assert.equal(words.documents.size, 3);
  assert.equal(savedLines.length, 2);
  assert.ok(savedLines[0].includes("[OK] Saved to MongoDB:"));
  assert.ok(savedLines[0].includes("total: 2"));
  assert.equal(client.closed, true);
});

test("retries malformed JSON and bisects oversized batches", async () => {
  const client = new FakeMongoClient();
  const requestedSizes = [];
  const backoffs = [];
  const result = await runCooker(
    dependencies(client, {
      settings: { ...settings, batchSize: 12, maxRetries: 1 },
      inputWords: Array.from({ length: 12 }, (_, index) => `word-${index}`),
      sleep: async (milliseconds) => backoffs.push(milliseconds),
      geminiCall: async (batch) => {
        requestedSizes.push(batch.length);
        if (batch.length > 10) {
          throw new InvalidGeminiResponseError("truncated output");
        }
        return batch.map((word) => [word, ["noun"], 1, 0]);
      },
    })
  );

  assert.equal(result.status, "completed");
  assert.deepEqual(requestedSizes, [12, 12, 6, 6]);
  assert.equal(backoffs.length, 1);
  assert.ok(backoffs[0] > 0);
  assert.equal(client.db().collection("words").documents.size, 12);
});

test("503 retries with exponential jitter and logs every attempt", async () => {
  const client = new FakeMongoClient();
  const delays = [];
  const retryLines = [];
  const savedLines = [];
  let attempts = 0;
  const result = await runCooker(
    dependencies(client, {
      settings: {
        ...settings,
        batchSize: 1,
        requestDelayMs: 0,
        maxRetries: 4,
      },
      inputWords: ["overloaded"],
      sleep: async (milliseconds) => delays.push(milliseconds),
      warnLog: (line) => retryLines.push(line),
      infoLog: (line) => savedLines.push(line),
      geminiCall: async (batch) => {
        attempts += 1;
        if (attempts <= 4) {
          throw new TransientGeminiError("Gemini HTTP 503: overloaded", {
            status: 503,
            code: 503,
          });
        }
        return [[batch[0], ["noun"], 1, 0]];
      },
    })
  );

  assert.equal(result.status, "completed");
  assert.equal(attempts, 5);
  assert.equal(delays.length, 4);
  const expectedRanges = [
    [1500, 2500],
    [3000, 5000],
    [6000, 10000],
    [12000, 20000],
  ];
  delays.forEach((delay, index) => {
    assert.ok(delay >= expectedRanges[index][0]);
    assert.ok(delay <= expectedRanges[index][1]);
  });
  assert.equal(retryLines.length, 4);
  assert.ok(retryLines.every((line) => line.includes("code: 503")));
  assert.ok(retryLines[0].includes("attempt 1/4"));
  assert.equal(savedLines.length, 1);
});

test("sends one request at a time with a delay after request completion", async () => {
  const client = new FakeMongoClient();
  const sleeps = [];
  let activeRequests = 0;
  let peakRequests = 0;
  const result = await runCooker(
    dependencies(client, {
      settings: {
        ...settings,
        batchSize: 1,
        requestDelayMs: 1750,
      },
      inputWords: ["first", "second"],
      sleep: async (milliseconds) => sleeps.push(milliseconds),
      geminiCall: async ([word]) => {
        activeRequests += 1;
        peakRequests = Math.max(peakRequests, activeRequests);
        activeRequests -= 1;
        return [[word, ["noun"], 1, 0]];
      },
    })
  );

  assert.equal(result.status, "completed");
  assert.equal(peakRequests, 1);
  assert.equal(sleeps.length, 1);
  assert.ok(sleeps[0] >= 1700);
});

test("partial MongoDB writes log confirmed and failed words separately", async () => {
  const client = new FakeMongoClient();
  const words = client.db().collection("words");
  words.bulkWrite = async (operations) => {
    const first = operations[0].updateOne;
    words.documents.set(normalizeKey(first.filter.word), {
      _id: "generated-partial",
      ...first.update.$set,
      ...first.update.$setOnInsert,
    });
    const error = new Error("simulated write failure");
    error.code = 64;
    error.result = {
      upsertedCount: 1,
      modifiedCount: 0,
      matchedCount: 0,
    };
    throw error;
  };

  const savedLines = [];
  const failedLines = [];
  const result = await runCooker(
    dependencies(client, {
      inputWords: ["persisted", "not-persisted"],
      geminiCall: async (batch) =>
        batch.map((word) => [word, ["noun"], 1, 0]),
      infoLog: (line) => savedLines.push(line),
      errorLog: (...values) => failedLines.push(values.map(String).join(" ")),
    })
  );

  assert.equal(result.status, "partial_error");
  assert.equal(words.documents.size, 1);
  assert.equal(savedLines.length, 1);
  assert.ok(savedLines[0].includes('"persisted"'));
  assert.ok(failedLines.some((line) => line.includes('"not-persisted"')));
  assert.ok(failedLines.some((line) => line.includes("simulated write failure")));
});

test("failed small batch is not diffed into rejected MongoDB words", async () => {
  const client = new FakeMongoClient();
  const result = await runCooker(
    dependencies(client, {
      inputWords: ["unclassified"],
      geminiCall: async () => {
        throw new InvalidGeminiResponseError("bad response");
      },
    })
  );
  assert.equal(result.status, "partial_error");
  assert.equal(client.db().collection("words").documents.size, 0);
});

test("stores only returned words with the exact keyless schema and source spelling", async () => {
  const client = new FakeMongoClient();
  const result = await runCooker(
    dependencies(client, {
      inputWords: ["Apple", "not-a-word"],
      geminiCall: async () => [["apple", ["noun"], 1, 0.5]],
    })
  );

  const documents = [
    ...client.db().collection("words").documents.values(),
  ];
  assert.equal(result.status, "completed");
  assert.equal(documents.length, 1);
  assert.deepEqual(Object.keys(documents[0]).sort(), [
    "_id",
    "createdAt",
    "metadata",
    "updatedAt",
    "word",
  ]);
  assert.equal(documents[0].word, "Apple");
  assert.deepEqual(documents[0].metadata, {
    pos: ["noun"],
    level: 1,
    profanityScore: 0.5,
  });
  assert.ok(documents[0]._id);
  assert.ok(documents[0].createdAt);
  assert.ok(documents[0].updatedAt);
});

test("does not store any inputs omitted by a valid Gemini response", async () => {
  const client = new FakeMongoClient();
  const result = await runCooker(
    dependencies(client, {
      inputWords: ["not-a-word"],
      geminiCall: async () => [],
    })
  );

  assert.equal(result.status, "completed");
  assert.equal(client.db().collection("words").documents.size, 0);
});

test("retries 429 with backoff before saving a successful response", async () => {
  const client = new FakeMongoClient();
  const delays = [];
  let attempts = 0;
  const result = await runCooker(
    dependencies(client, {
      settings: { ...settings, batchSize: 1, maxRetries: 1 },
      inputWords: ["retry-me"],
      sleep: async (milliseconds) => delays.push(milliseconds),
      geminiCall: async ([word]) => {
        attempts += 1;
        if (attempts === 1) {
          throw new QuotaExhaustedError("RESOURCE_EXHAUSTED", {
            status: 429,
            code: 429,
          });
        }
        return [[word, ["noun"], 1, 0]];
      },
    })
  );

  assert.equal(result.status, "completed");
  assert.equal(attempts, 2);
  assert.equal(delays.length, 1);
  assert.ok(delays[0] >= 1500 && delays[0] <= 2500);
  assert.equal(client.db().collection("words").documents.size, 1);
});

test("signal shutdown flushes run status and closes MongoDB", async () => {
  const client = new FakeMongoClient();
  let markStarted;
  const started = new Promise((resolve) => {
    markStarted = resolve;
  });
  const running = runCooker(
    dependencies(client, {
      inputWords: ["waiting"],
      geminiCall: async (_batch, { signal }) => {
        markStarted();
        return new Promise((resolve, reject) => {
          signal.addEventListener(
            "abort",
            () => {
              const error = new Error("request aborted");
              error.name = "AbortError";
              reject(error);
            },
            { once: true }
          );
        });
      },
    })
  );

  await started;
  requestCookerShutdown("interrupted", "SIGTERM received.", 143);
  const result = await running;

  assert.equal(result.status, "interrupted");
  assert.equal(result.exitCode, 143);
  assert.equal(client.closed, true);
  const run = [...client.db().collection("cooker_runs").documents.values()][0];
  assert.equal(run.status, "interrupted");
});

test("expired MongoDB run locks can be acquired after a hard crash", async () => {
  const locks = new FakeCollection();
  locks.documents.set("word-cooker", {
    _id: "word-cooker",
    runId: "dead-process",
    expiresAt: new Date("2026-12-24T00:00:00Z"),
  });

  const acquired = await acquireRunLock(
    locks,
    "recovery-run",
    900_000,
    new Date("2026-12-24T00:15:01Z")
  );

  assert.equal(acquired, true);
  assert.equal(locks.documents.get("word-cooker").runId, "recovery-run");
});
