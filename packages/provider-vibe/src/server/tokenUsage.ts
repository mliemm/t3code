/**
 * Reads the counts in Vibe's `session/statsUpdated` (`AgentStatsSnapshot` plus `contextWindow`).
 * A count that is missing, negative, fractional or not a number is no reading.
 */
const count = (value: unknown) =>
  typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : undefined;

/** The session's running spend; `input` includes `cached`. Subagents are not in it. */
export function vibeTokenTotals(input: unknown, output: unknown, cached: unknown) {
  const inputTokens = count(input);
  const outputTokens = count(output);
  return inputTokens === undefined || outputTokens === undefined
    ? undefined
    : { input: inputTokens, output: outputTokens, cached: count(cached) ?? 0 };
}

export type VibeTokenTotals = NonNullable<ReturnType<typeof vibeTokenTotals>>;

/** Vibe's `contextWindow` is its auto-compact threshold, which its own gauge measures against. */
export function vibeContextUsage(contextTokens: unknown, contextWindow: unknown) {
  const usedTokens = count(contextTokens);
  const maxTokens = count(contextWindow);
  return usedTokens === undefined ? undefined : { usedTokens, ...(maxTokens ? { maxTokens } : {}) };
}

/** What a turn added to the session's totals; undefined when it added nothing or they restarted. */
export function vibeTurnTokenUsage(
  baseline: VibeTokenTotals | undefined,
  totals: VibeTokenTotals | undefined,
  usageStatus: "partial" | "complete",
  hasSubagents: boolean,
) {
  if (!baseline || !totals) return undefined;
  const inputTokens = totals.input - baseline.input;
  const outputTokens = totals.output - baseline.output;
  if (inputTokens < 0 || outputTokens < 0 || inputTokens + outputTokens === 0) return undefined;
  return {
    usageScope: "main_agent" as const,
    usageStatus,
    hasSubagents,
    inputTokens,
    outputTokens,
    cachedInputTokens: Math.max(0, Math.min(inputTokens, totals.cached - baseline.cached)),
  };
}
