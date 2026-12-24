import assert from "node:assert/strict";
import test from "node:test";
import {
  InvalidGeminiResponseError,
  QuotaExhaustedError,
  TransientGeminiError,
  callGeminiCompact,
} from "../src/gemini.js";

async function withMockedFetch(mockFetch, callback) {
  const originalFetch = globalThis.fetch;
  globalThis.fetch = mockFetch;
  try {
    await callback();
  } finally {
    globalThis.fetch = originalFetch;
  }
}

test("classifies HTTP 429 and carries Retry-After", async () => {
  await withMockedFetch(
    async () =>
      new Response(JSON.stringify({ error: { status: "RESOURCE_EXHAUSTED" } }), {
        status: 429,
        headers: { "retry-after": "3" },
      }),
    async () => {
      await assert.rejects(callGeminiCompact(["word"]), (error) => {
        assert.ok(error instanceof QuotaExhaustedError);
        assert.equal(error.retryAfter, 3000);
        return true;
      });
    }
  );
});

test("classifies RESOURCE_EXHAUSTED even outside HTTP 429", async () => {
  await withMockedFetch(
    async () =>
      new Response(JSON.stringify({ error: { status: "RESOURCE_EXHAUSTED" } }), {
        status: 400,
        headers: { "retry-after": "3" },
      }),
    async () => {
      await assert.rejects(callGeminiCompact(["word"]), (error) => {
        assert.ok(error instanceof QuotaExhaustedError);
        assert.equal(error.retryAfter, 3000);
        return true;
      });
    }
  );
});

test("classifies MAX_TOKENS as an invalid response", async () => {
  await withMockedFetch(
    async () =>
      new Response(
        JSON.stringify({
          candidates: [
            {
              finishReason: "MAX_TOKENS",
              content: { parts: [{ text: '[["word"' }] },
            },
          ],
        }),
        { status: 200 }
      ),
    async () => {
      await assert.rejects(
        callGeminiCompact(["word"]),
        InvalidGeminiResponseError
      );
    }
  );
});

test("classifies gateway errors as transient", async () => {
  await withMockedFetch(
    async () => new Response("temporarily unavailable", { status: 503 }),
    async () => {
      await assert.rejects(callGeminiCompact(["word"]), TransientGeminiError);
    }
  );
});

test("rejects response rows with a schema mismatch", async () => {
  await withMockedFetch(
    async () =>
      new Response(
        JSON.stringify({
          candidates: [
            {
              finishReason: "STOP",
              content: { parts: [{ text: '[["word", "noun", 1, 0]]' }] },
            },
          ],
        }),
        { status: 200 }
      ),
    async () => {
      await assert.rejects(
        callGeminiCompact(["word"]),
        InvalidGeminiResponseError
      );
    }
  );
});

test("sends only the JSON words array as user content", async () => {
  let requestBody;
  await withMockedFetch(
    async (_url, options) => {
      requestBody = JSON.parse(options.body);
      return new Response(
        JSON.stringify({
          candidates: [
            {
              finishReason: "STOP",
              content: { parts: [{ text: '[["apple",["noun"],1,0]]' }] },
            },
          ],
        }),
        { status: 200 }
      );
    },
    async () => {
      await callGeminiCompact(["apple"]);
    }
  );

  assert.equal(
    requestBody.contents[0].parts[0].text,
    JSON.stringify(["apple"])
  );
  assert.ok(requestBody.systemInstruction);
  assert.equal(
    Object.keys(requestBody.contents[0].parts[0]).length,
    1
  );
});
