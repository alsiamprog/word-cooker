export function normalizeKey(word) {
  return String(word ?? "").trim().toLowerCase();
}

function clampScore(value, fallback = 0) {
  const number = Number(value);
  if (!Number.isFinite(number)) return fallback;
  return Math.max(0, Math.min(5, Math.round(number)));
}

export function buildDoc(word, { valid_en, pos, level, profanity_score }) {
  const cleanWord = String(word).trim();

  return {
    key: normalizeKey(cleanWord),
    word: {
      en: cleanWord,
      bn: "",
      hi: "",
      zh: "",
      th: "",
      ne: "",
      ur: "",
    },
    meta: {
      valid_en: Boolean(valid_en),
      pos: Array.isArray(pos) && pos.length ? pos.map(String) : ["unknown"],
      level: valid_en ? clampScore(level, 1) : 0,
      profanity_score: valid_en ? clampScore(profanity_score, 0) : 0,
    },
    updatedAt: new Date(),
  };
}
