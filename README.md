# Word Cooker

Word Cooker classifies source words with Gemini and stores valid results in MongoDB. MongoDB is the resume source: on startup the worker reads existing `word` values and sends only input words that are not already stored.

## Data model

Word documents in the configured collection contain only:

```javascript
{
  _id, // MongoDB-generated
  word: "apple", // original input spelling; never replaced with Gemini text
  metadata: {
    pos: ["noun"],
    level: 1,
    profanityScore: 0
  },
  createdAt: Date,
  updatedAt: Date
}
```

There is no persisted `key` field. A case-insensitive unique index on `word` prevents duplicates; normalized words are used in memory only. The default target collection is `words_v2`, leaving the legacy `words` collection untouched. If `MONGODB_COLLECTION` is explicitly set to an existing collection, the worker does not migrate or remove its old documents; use `words_v2` for isolated new-schema data.

The Gemini request's user content is only the JSON input array, such as `["apple","book"]`. Classification instructions are sent separately as the system instruction. The expected response is a JSON array of rows in this shape:

```json
[["apple", ["noun"], 1, 0]]
```

Each row must be `[word, string[] POS, integer level 0–5, number profanity score 0–5]`. Responses are validated before any database write. Words omitted by Gemini are not stored at all (there are no rejected/default documents) and will be offered again on a later run unless they are removed from the input. Gemini's spelling is used only to match the source input; the saved `word` always comes from the input file.

## Runtime and recovery

* Requests are sequential (`MAX_CONCURRENCY=1`), with a default batch of five words and an eight-second minimum interval between request starts.
* 429/`RESOURCE_EXHAUSTED`, transient network errors, 5xx responses, and invalid/truncated JSON are retried with exponential backoff and jitter. Persistently invalid responses for batches larger than 10 are bisected.
* Daily request and word safety caps are configurable; they are application limits, not claims about provider quotas. A quota stop records `quota_exhausted` and exits with code 0 without writing failed batch words.
* `cooker_runs` stores run statuses and recent events; `cooker_daily_usage` stores UTC-day usage; `cooker_locks` prevents overlapping workers and allows stale leases to expire. `logs/cooker.log` mirrors runtime events.
* `SIGINT`/`SIGTERM` attempt to persist shutdown status and close MongoDB. `SIGKILL` cannot be trapped; the next invocation reclaims an expired lock and resumes from words already confirmed in MongoDB.

The word records are the source of truth for resume. The local log and run events provide diagnostics, not a local progress offset.

## Requirements and configuration

* Node.js 20.19.0 or newer.
* A Gemini API key and a MongoDB URI with read/write/index permissions.
* `data/words.json` (a non-empty JSON string array). If missing, the worker falls back to `row-data/words.json`; `INPUT_FILE` can select another path.

Create `.env` in the project root:

```dotenv
GEMINI_API_KEY=replace_with_your_gemini_api_key
GEMINI_MODEL=Gemini 4 Hydrogen

MONGODB_URI=mongodb+srv://user:password@cluster.example.mongodb.net/?retryWrites=true&w=majority
MONGODB_DB=word_cooker
MONGODB_COLLECTION=words_v2

INPUT_FILE=data/words.json
BATCH_SIZE=5
REQUEST_DELAY_MS=8000
MAX_CONCURRENCY=1
MAX_RETRIES=4
REQUEST_TIMEOUT_MS=90000
DAILY_REQUEST_LIMIT=1000
DAILY_WORD_LIMIT=20000
LOCK_LEASE_MS=900000
LOCK_HEARTBEAT_MS=60000
```

| Variable | Default | Details |
| --- | --- | --- |
| `GEMINI_API_KEY` | Required | Secret used for Gemini requests. |
| `GEMINI_MODEL` | `Gemini 4 Hydrogen` | Gemini model identifier. |
| `MONGODB_URI` | Required | Secret MongoDB connection string. |
| `MONGODB_DB` | `word_cooker` | MongoDB database name. |
| `MONGODB_COLLECTION` | `words_v2` | Target word collection; legacy `words` is not migrated or deleted. |
| `INPUT_FILE` | `data/words.json` | Falls back to `row-data/words.json` if absent. |
| `BATCH_SIZE` | `5` | Input words per request; accepted range is 1–50. Use 1 for the slowest/smallest requests. |
| `REQUEST_DELAY_MS` | `8000` | Minimum delay between requests; must be at least 6000 ms. |
| `MAX_CONCURRENCY` | `1` | Must remain 1; requests run sequentially. |
| `MAX_RETRIES` | `4` | Retries after the initial request. Backoff grows exponentially with jitter; Gemini `Retry-After` is honored when present. |
| `REQUEST_TIMEOUT_MS` | `90000` | Timeout for one Gemini request. |
| `DAILY_REQUEST_LIMIT` | `1000` | Maximum API attempts per UTC day, including retries. |
| `DAILY_WORD_LIMIT` | `20000` | Maximum words reserved for requests per UTC day. |
| `LOCK_LEASE_MS` | `900000` | Lease duration before a stale worker lock can be reclaimed. |
| `LOCK_HEARTBEAT_MS` | `60000` | Lock heartbeat interval; must be shorter than the lease. |

Values already set in the process environment take precedence over `.env`. Avoid committing `.env` or printing its contents in logs.

## Install and run

```sh
npm install
npm start
```

Run tests without contacting Gemini or MongoDB:

```sh
npm test
```

## Runtime log examples

`logs/cooker.log` lines begin with an ISO timestamp. Example output:

```text
[2026-12-24T14:00:00.000Z] started: {"date":"2026-12-24","totalInput":1000,"alreadyInMongo":200,"pending":800,"dailyRequests":0,"dailyWords":0}
[RETRY] Gemini attempt 1/4 failed (code: 503; reason: Gemini HTTP 503: overloaded); retrying in 2000ms at 2026-12-24T14:00:02.500Z
[OK] Saved to MongoDB: "apple" (status: enriched; total: 201; upserted: 1; modified: 0; matched: 0; at: 2026-12-24T14:00:04.500Z)
[SKIP] Gemini omitted 1 invalid or non-English input word(s); nothing was stored for them.
[2026-12-24T14:30:00.000Z] quota_exhausted: {"date":"2026-12-24","lastKey":"example","pendingRemaining":120,"retryAfter":5000,"reason":"Gemini quota exhausted: RESOURCE_EXHAUSTED","dailyRequests":80,"dailyWords":3200}
```

After MongoDB acknowledges a write, one `[OK]` line is printed per saved word with write counts. Failures print `[FAILED]` with their code and reason; quota-limited words print `[DEFERRED]`. Inspect the rolling local log with:

```sh
tail -f logs/cooker.log
grep -E 'retry|word_failed|word_deferred|quota_exhausted|partial_error|interrupted|completed' logs/cooker.log
```

## MongoDB run inspection

The configured database uses these operational collections in addition to the word collection:

* `cooker_runs`: run status, timestamps, quota/retry/error events and write counts.
* `cooker_daily_usage`: per-UTC-day request and reserved-word counters.
* `cooker_locks`: the worker lease and heartbeat.

Example `mongosh` queries:

```javascript
db.cooker_runs
  .find(
    {},
    { status: 1, date: 1, startedAt: 1, finishedAt: 1, lastKey: 1, pendingRemaining: 1, retryAfter: 1 }
  )
  .sort({ startedAt: -1 })
  .limit(10);

db.cooker_daily_usage.find().sort({ _id: -1 }).limit(7);
db.cooker_locks.findOne({ _id: "word-cooker" });
db.words_v2.findOne();
```

## Verification checklist

* \[x\] **429 and next-day resume:** mocked tests confirm retry/clean quota stop, run-log details, no rejected word records, and that a later UTC-day run sends only words still absent from MongoDB.
* \[x\] **Bad JSON and bisect:** mocked tests retry malformed output, split an oversized batch, and confirm invalid small responses are not written.
* \[x\] **MongoDB schema and omission:** tests confirm returned words use source spelling, omitted words are not saved, and word documents contain no `key`.
* \[x\] **SIGTERM and stale lease:** mocked tests confirm shutdown status is flushed and expired locks can be acquired by a later invocation.
* \[ \] **Live SIGKILL recovery:** on a test database, kill a running worker with `kill -9 <pid>`, wait for `LOCK_LEASE_MS` (15 minutes by default), then restart it. Confirm the stale run becomes `partial_error`, the next run acquires the lock, and MongoDB-confirmed words are skipped.

The tests use mocked API/database behavior; they do not verify connectivity or permissions on a live Gemini key or MongoDB deployment.