import assert from "node:assert/strict";
import test from "node:test";
import { requestCookerShutdown, runCooker } from "../cooker.mjs";
import {
  InvalidGeminiResponseError,
  QuotaExhaustedError,
} from "../src/gemini.js";
import { acquireRunLock } from "../src/mongo-store.js";

class FakeCollection {
  constructor() {
    this.documents = new Map();
  }

  async createIndex() {}

  async insertOne(document) {
    this.documents.set(document._id, structuredClone(document));
  }

  find() {
    const documents = [...this.documents.values()];
    return {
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
      const key = filter.key;
      const existing = this.documents.get(key);
      if (existing) {
        Object.assign(existing, update.$set);
        modifiedCount += 1;
        matchedCount += 1;
      } else {
        this.documents.set(key, {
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
  batchSize: 40,
  batchDelayMs: 0,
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
    sleep: async () => {},
    ...overrides,
  };
}

test("429 leaves words pending in MongoDB and a later day resumes them", async () => {
  const client = new FakeMongoClient();
  const words = client.db().collection("words");
  words.documents.set("already-done", {
    key: "already-done",
    word: { en: "Already-done" },
  });

  const first = await runCooker(
    dependencies(client, {
      inputWords: ["Already-done", "alpha", "beta"],
      currentDate: () => new Date("2026-12-24T12:00:00Z"),
      geminiCall: async () => {
        throw new QuotaExhaustedError("RESOURCE_EXHAUSTED", {
          retryAfter: 5000,
        });
      },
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

  const requested = [];
  const second = await runCooker(
    dependencies(client, {
      inputWords: ["Already-done", "alpha", "beta"],
      currentDate: () => new Date("2026-12-25T12:00:00Z"),
      geminiCall: async (batch) => {
        requested.push(batch);
        return batch.map((word) => [word, ["noun"], 1, 0]);
      },
    })
  );
  assert.equal(second.status, "completed");
  assert.deepEqual(requested, [["alpha", "beta"]]);
  assert.equal(words.documents.size, 3);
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
