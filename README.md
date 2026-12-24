# Word Cooker

Word Cooker classifies an input list of English words with Gemini and upserts
the results into MongoDB. MongoDB is the source of truth for progress: a
restarted run queries stored `key` values and sends only words that are still
missing.

## System report

| Area | Behavior |
| --- | --- |
| Input | JSON array of strings. Uses `data/words.json`; if that file is absent, falls back to this workspace's `row-data/words.json`. `INPUT_FILE` can select another path. |
| Word identity | `key` is the trimmed, lowercase English word. A unique MongoDB index prevents duplicate keys. |
| Word records | Each upsert stores `key`, translations (`en`, `bn`, `hi`, `zh`, `th`, `ne`, `ur`), classification metadata, `createdAt`, and `updatedAt`. |
| Gemini requests | Compact JSON-array responses are schema-checked. Requests have a timeout, configurable pacing, retries with exponential backoff and jitter, and batch bisection for repeatedly invalid responses. |
| Quotas | UTC-day request and input-word counters are reserved in `cooker_daily_usage`. A Gemini quota response or a configured cap records `quota_exhausted`; the failed/unprocessed words are not marked rejected. |
| Run reporting | `cooker_runs` stores each run's current status and its latest 100 events. `logs/cooker.log` mirrors run events locally. |
| Overlap/crash handling | A MongoDB lease lock prevents overlapping runs. Heartbeats renew it; an expired lease can be acquired by a later run. MongoDB records already saved remain the resume checkpoint. |
| Shutdown | `SIGINT` and `SIGTERM` attempt to log `interrupted`, abort the active request, release the lock, and close MongoDB. Fatal process errors attempt to record `partial_error`. `SIGKILL` cannot be trapped; lease expiry and MongoDB-driven resume provide recovery. |

Run statuses are `running`, `completed`, `quota_exhausted`, `partial_error`, and
`interrupted`. A quota stop exits with code `0`; partial errors exit with code
`1`; `SIGINT` and `SIGTERM` use codes `130` and `143`.

Daily counters use the UTC date. Requests include retries. Words are counted
when a batch is reserved, before its Gemini request, so failed attempts still
consume the configured word safety cap for that day.

## Requirements

- Node.js `20.19.0` or newer (required by the MongoDB Node.js driver).
- A Gemini API key.
- A MongoDB deployment and a URI with permission to create indexes, read/write
  the configured collections, and use the `cooker_runs`, `cooker_daily_usage`,
  and `cooker_locks` collections in the configured database.

## Configure

Create or update `.env` in the project root. Keep real credentials out of
source control; do not paste them into reports or logs.

```dotenv
GEMINI_API_KEY=replace_with_your_gemini_api_key
GEMINI_MODEL=gemini-2.5-flash

MONGODB_URI=mongodb+srv://user:password@cluster.example.mongodb.net/?retryWrites=true&w=majority
MONGODB_DB=word_cooker
MONGODB_COLLECTION=words

INPUT_FILE=data/words.json
BATCH_SIZE=40
BATCH_DELAY_MS=2000
MAX_RETRIES=3
REQUEST_TIMEOUT_MS=90000
DAILY_REQUEST_LIMIT=1000
DAILY_WORD_LIMIT=20000
LOCK_LEASE_MS=900000
LOCK_HEARTBEAT_MS=60000
```

The numeric settings are tunable. Defaults are shown above; `BATCH_SIZE` must
be between 1 and 299 (40 is the default). The daily caps are application safety
limits, not claims about a provider's quota. The heartbeat interval must be
shorter than the lock lease. `data/words.json` must contain a non-empty JSON
array of strings.

## Install and run

From the project directory:

```sh
npm install
npm start
```

The app loads `.env`, creates/validates the unique word-key index, obtains the
MongoDB run lock, and checks MongoDB for already processed words. It does not
use a local offset/progress file to decide what to resume.

Run the automated tests with:

```sh
npm test
```

## MongoDB collections and inspection

The configured database contains:

- The configured word collection (default `words`): classified word documents.
- `cooker_runs`: one run document per invocation, with status, timestamps, and
  recent event details such as quota stops, last key, remaining pending words,
  retry delay, write counts, and errors.
- `cooker_daily_usage`: per-UTC-day request and reserved-word counters.
- `cooker_locks`: the `word-cooker` lease and heartbeat.

With `mongosh`, select the configured database and inspect recent runs:

```javascript
db.cooker_runs
  .find(
    {},
    {
      status: 1,
      date: 1,
      startedAt: 1,
      finishedAt: 1,
      lastKey: 1,
      pendingRemaining: 1,
      retryAfter: 1,
      error: 1,
    }
  )
  .sort({ startedAt: -1 })
  .limit(10);

db.cooker_daily_usage.find().sort({ _id: -1 }).limit(7);
db.cooker_locks.findOne({ _id: "word-cooker" });
```

`MONGODB_DB` can differ from `word_cooker`; select that database before running
the inspection commands.

## Recovery and verification checklist

- [x] **Quota stop and later resume:** automated tests simulate HTTP 429 and
  `RESOURCE_EXHAUSTED`, confirm the quota event includes date, `lastKey`,
  `pendingRemaining`, and `retryAfter`, confirm no failed words are written as
  rejected, then run with a later date and verify only missing MongoDB keys are
  sent.
- [x] **Bad/truncated response:** automated tests retry invalid output, bisect a
  12-word batch into two smaller calls, and confirm a persistently invalid small
  batch creates no rejected word records.
- [x] **Graceful shutdown and stale lease:** automated tests confirm signal
  shutdown records `interrupted` and closes the client, and that an expired
  lock can be acquired by a later run.
- [ ] **Live `SIGKILL` check:** on a test database, start the worker, kill its
  process with `kill -9 <pid>`, wait for `LOCK_LEASE_MS` to expire (15 minutes
  by default), then start it again. Confirm the old `running` record becomes
  `partial_error`, the new run acquires the lock, and word records already
  saved before the kill are skipped. A hard kill cannot write its own final
  status; recovery happens on the next invocation.

The automated checks use mocked Gemini/MongoDB behavior. They do not prove
connectivity or permissions for a live Gemini key or MongoDB deployment.
