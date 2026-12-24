export function normalizeKey(word) {
  return String(word ?? "").trim().toLowerCase();
}

function clampScore(value, integer) {
  const number = Number(value);
  if (!Number.isFinite(number)) return 0;
  const bounded = Math.max(0, Math.min(5, number));
  return integer ? Math.round(bounded) : bounded;
}

export function buildDoc(word, { pos, level, profanityScore }) {
  return {
    word: String(word).trim(),
    metadata: {
      pos: Array.isArray(pos) ? pos.map(String) : [],
      level: clampScore(level, true),
      profanityScore: clampScore(profanityScore, false),
    },
    updatedAt: new Date(),
  };
}
