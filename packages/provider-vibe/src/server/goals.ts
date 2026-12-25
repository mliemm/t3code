import { OrchestrationV2ProviderGoal } from "@t3tools/contracts/orchestrationV2";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import { applyVibeHistoryPatch, asRecord, str } from "./appServerSupport.ts";

/** A `/goal` control turn has no Vibe turn behind it, so its native id is T3's own. */
export const GOAL_TURN_PREFIX = "t3-goal:";

const decodeGoal = Schema.decodeUnknownOption(OrchestrationV2ProviderGoal);

/** Vibe's `PublicGoal` as T3 shows it; both name the same statuses. */
export const vibeProviderGoal = (goal: unknown) => Option.getOrNull(decodeGoal(goal));

/** The goal after a `session/updated` patch, or null when the patch leaves it alone. */
export function patchVibeGoal(goal: unknown, patch: unknown): { readonly goal: unknown } | null {
  const operations = (Array.isArray(patch) ? patch : []).filter((operation) =>
    /^\/goal(\/|$)/u.test(str(asRecord(operation)?.["path"]) ?? ""),
  );
  if (operations.length === 0) return null;
  return { goal: applyVibeHistoryPatch({ goal }, operations)["goal"] };
}

/**
 * The goal continuation turns Vibe's transcript notices name. Their prompt is injected, so
 * they have no user message for `session/rewind` to anchor on.
 */
export function vibeGoalTurnIds(history: ReadonlyArray<Record<string, unknown>>) {
  return new Set(
    history.flatMap((entry) => {
      const detail = asRecord(entry["detail"]);
      const turnId = str(entry["turnId"]);
      return detail?.["kind"] === "goal" && detail["event"] === "continued" && turnId
        ? [turnId]
        : [];
    }),
  );
}

export const describeVibeGoal = (goal: OrchestrationV2ProviderGoal) =>
  `Goal ${goal.status.replace("_", " ")}: ${goal.objective}`;
