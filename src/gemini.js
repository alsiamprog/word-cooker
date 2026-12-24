import { config } from "./config.js";

class GeminiError extends Error {
  constructor(
    message,
    { kind, retryAfter = null, status = null, code = null } = {}
  ) {
    super(message);
    this.name = "GeminiError";
    this.kind = kind;
    this.retryAfter = retryAfter;
    this.status = status;
    this.code = code;
  }
}

export class QuotaExhaustedError extends GeminiError {
  constructor(message, options = {}) {
    super(message, { ...options, kind: "quota" });
    this.name = "QuotaExhaustedError";
  }
}

export class InvalidGeminiResponseError extends GeminiError {
  constructor(message) {
    super(message, { kind: "invalid_response", code: "INVALID_RESPONSE" });
    this.name = "InvalidGeminiResponseError";
  }
}

export class TransientGeminiError extends GeminiError {
  constructor(message, options = {}) {
    super(message, { ...options, kind: "transient" });
    this.name = "TransientGeminiError";
  }
}

function retryAfterFrom(response, payload) {
  const header = response.headers.get("retry-after");
  if (header) {
    const seconds = Number(header);
    if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
    const timestamp = Date.parse(header);
    if (Number.isFinite(timestamp)) return Math.max(0, timestamp - Date.now());
  }

  const details = payload?.error?.details;
  const retryInfo = Array.isArray(details)
    ? details.find((detail) => detail["@type"]?.endsWith("RetryInfo"))
    : null;
  const delay = retryInfo?.retryDelay;
  if (typeof delay === "string" && /^\d+(\.\d+)?s$/.test(delay)) {
    return Math.ceil(Number.parseFloat(delay) * 1000);
  }
  return null;
}

export function validateGeminiRows(rows) {
  if (!Array.isArray(rows)) {
    throw new InvalidGeminiResponseError("Gemini response is not a JSON array.");
  }

  for (const row of rows) {
    if (
      !Array.isArray(row) ||
      row.length !== 4 ||
      typeof row[0] !== "string" ||
      !row[0].trim() ||
      !Array.isArray(row[1]) ||
      !row[1].every((partOfSpeech) => typeof partOfSpeech === "string") ||
      typeof row[2] !== "number" ||
      !Number.isInteger(row[2]) ||
      row[2] < 0 ||
      row[2] > 5 ||
      typeof row[3] !== "number" ||
      !Number.isFinite(row[3]) ||
      row[3] < 0 ||
      row[3] > 5
    ) {
      throw new InvalidGeminiResponseError(
        "Gemini response contains a row with an invalid schema."
      );
    }
  }
  return rows;
}

export async function callGeminiCompact(words, { signal } = {}) {
  const url = `https://generativelanguage.googleapis.com/v1beta/models/${config.geminiModel}:generateContent?key=${config.geminiApiKey}`;
  const systemInstruction = [
    "Classify the supplied words.",
    "Return only one JSON array, with no markdown or explanation.",
    "Include only valid English words from the supplied array; omit invalid, non-English, or unrecognized words.",
    "Do not invent words or alter the spelling of a returned input word.",
    "Each item must be [word, posArray, difficultyInteger0to5, profanityNumber0to5].",
    "posArray contains only strings. Difficulty and profanity scores must be between 0 and 5.",
    "Use 0 for a clean word's profanity score.",
  ].join(" ");
  const controller = new AbortController();
  const abortFromCaller = () => controller.abort(signal.reason);
  const timeout = setTimeout(
    () => controller.abort(new Error("Gemini request timed out.")),
    config.requestTimeoutMs
  );
  signal?.addEventListener("abort", abortFromCaller, { once: true });

  try {
    if (signal?.aborted) abortFromCaller();
    const response = await fetch(url, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        systemInstruction: { parts: [{ text: systemInstruction }] },
        contents: [{ parts: [{ text: JSON.stringify(words) }] }],
        generationConfig: {
          temperature: 0,
          responseMimeType: "application/json",
        },
      }),
      signal: controller.signal,
    });

    const responseText = await response.text();
    let payload;
    try {
      payload = responseText ? JSON.parse(responseText) : {};
    } catch {
      if (response.ok) {
        throw new InvalidGeminiResponseError(
          "Gemini returned invalid or truncated response JSON."
        );
      }
      payload = {};
    }

    const errorText = `${responseText} ${JSON.stringify(payload?.error ?? payload)}`;
    if (
      response.status === 429 ||
      /RESOURCE_EXHAUSTED/i.test(errorText)
    ) {
      const reason =
        payload?.error?.message ||
        payload?.error?.status ||
        responseText.trim();
      throw new QuotaExhaustedError(
        reason ? `Gemini quota exhausted: ${reason}` : "Gemini quota exhausted.",
        {
          retryAfter: retryAfterFrom(response, payload),
          status: response.status,
          code: response.status || "RESOURCE_EXHAUSTED",
        }
      );
    }

    if ([500, 502, 503, 504].includes(response.status)) {
      const reason = payload?.error?.message || responseText || response.statusText;
      throw new TransientGeminiError(
        `Gemini HTTP ${response.status}: ${reason}`,
        { status: response.status, code: response.status }
      );
    }
    if (!response.ok) {
      const reason = payload?.error?.message || responseText || response.statusText;
      throw new GeminiError(
        `Gemini HTTP ${response.status}: ${reason}`,
        {
          kind: "permanent",
          status: response.status,
          code: response.status,
        }
      );
    }

    const candidate = payload?.candidates?.[0];
    if (candidate?.finishReason === "MAX_TOKENS") {
      throw new InvalidGeminiResponseError(
        "Gemini response was truncated (MAX_TOKENS)."
      );
    }
    const text = candidate?.content?.parts?.[0]?.text;
    if (typeof text !== "string") {
      throw new InvalidGeminiResponseError(
        "Gemini response did not contain candidate text."
      );
    }

    let rows;
    try {
      rows = JSON.parse(text);
    } catch {
      throw new InvalidGeminiResponseError(
        "Gemini returned invalid or truncated response JSON."
      );
    }
    return validateGeminiRows(rows);
  } catch (error) {
    if (
      error instanceof GeminiError ||
      (error.name === "AbortError" && signal?.aborted)
    ) {
      throw error;
    }
    const code = error.code ?? error.cause?.code;
    if (
      controller.signal.aborted ||
      error.name === "AbortError" ||
      error.name === "TypeError" ||
      [
        "ECONNRESET",
        "ETIMEDOUT",
        "EPIPE",
        "ENOTFOUND",
        "ECONNREFUSED",
        "UND_ERR_CONNECT_TIMEOUT",
        "UND_ERR_SOCKET",
      ].includes(code)
    ) {
      const failureCode = signal?.aborted
        ? code ?? "ABORTED"
        : controller.signal.aborted
          ? "REQUEST_TIMEOUT"
          : code ?? error.name;
      throw new TransientGeminiError(
        error.message || "Gemini network failure.",
        { code: failureCode }
      );
    }
    throw error;
  } finally {
    clearTimeout(timeout);
    signal?.removeEventListener("abort", abortFromCaller);
  }
}
