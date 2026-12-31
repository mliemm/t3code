import type { RunId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ProviderRetry,
  OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import {
  makeProviderFailure,
  makeProviderRetryTurnItem,
} from "@t3tools/provider-core/server/failure";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import { VIBE_PROVIDER, VibeSignInRequiredError } from "./appServerSupport.ts";
import type { VibeEmit } from "./events.ts";
import { MISTRAL_ISSUE_MESSAGES, mistralIssue } from "./mistralIssue.ts";
import { asRecord, nonEmpty } from "./record.ts";

export const FAILURE_ITEM_ORDINAL = 1;

export function vibeTurnFailure(error: unknown): ReturnType<typeof makeProviderFailure> {
  const nativeError = asRecord(error);
  const code = nativeError?.["code"];
  const details = asRecord(nativeError?.["details"]);
  const httpStatus = details?.["httpStatus"];
  const issue = mistralIssue(httpStatus, details?.["apiErrorCode"] ?? code);
  if (code === "invalid_api_key" || issue === "auth") {
    return makeProviderFailure({
      message: new VibeSignInRequiredError().message + " " + MISTRAL_ISSUE_MESSAGES.auth,
      class: "provider_error",
      code: "invalid_api_key",
    });
  }
  const exception = nonEmpty(details?.["exceptionType"]);
  if (
    (code === "backend_error" || code === "model_stream_failed") &&
    exception !== undefined &&
    ["ConnectError", "ConnectTimeout", "ReadError", "ReadTimeout", "RemoteProtocolError"].includes(
      exception,
    )
  ) {
    return makeProviderFailure({
      message: "Vibe lost its connection to the model. Check the connection and try again.",
      class: "transport_error",
      code,
    });
  }
  if (issue && issue !== "vibe" && issue !== "throttle") {
    return makeProviderFailure({
      class: "provider_error",
      code: "mistral_" + issue,
      message: MISTRAL_ISSUE_MESSAGES[issue],
    });
  }
  if (code === "usage_limit" || issue === "vibe" || code === "rate_limit" || issue === "throttle") {
    // A rate limit clears within minutes, so it is not shown as a used-up plan.
    const throttled = issue !== "vibe" && code !== "usage_limit";
    return makeProviderFailure({
      class: throttled ? "provider_error" : "usage_limit",
      code: throttled ? "vibe_rate_limit" : "vibe_usage_limit",
      message: MISTRAL_ISSUE_MESSAGES[throttled ? "throttle" : "vibe"],
    });
  }
  if (code === "compaction_replacement_too_large" || code === "compaction_request_too_large") {
    return makeProviderFailure({
      message:
        "Vibe couldn't shorten this conversation enough to continue. Raise Auto-compact after in the Vibe settings if you set it, or continue in a new thread.",
      class: "provider_error",
      code,
    });
  }
  const unavailable = typeof httpStatus === "number" && httpStatus >= 500;
  return makeProviderFailure({
    message: unavailable
      ? `Mistral's API is unavailable (HTTP ${httpStatus}). Try again later.`
      : "Vibe turn failed.",
    class: "provider_error",
    code: typeof code === "number" || typeof code === "string" ? String(code) : null,
  });
}

/** Vibe wraps the model's own error in the error of a failed `session/compact`. */
export function vibeCompactionError(cause: unknown): unknown {
  const data = asRecord(asRecord(asRecord(cause)?.["cause"])?.["data"]);
  return data?.["reason"] === undefined
    ? cause
    : { code: data["reason"], details: data["details"] };
}

/**
 * Vibe reports a hook's skip or reject, and an answer cut off by a limit, as a completed turn.
 * None of them is an answer, so the turn failed with the reason Vibe stated.
 */
export function vibeStatedReasonFailure(
  turn: Record<string, unknown>,
): ReturnType<typeof makeProviderFailure> | undefined {
  // Vibe sets the field even when the hook gave no text, so presence is the signal.
  const skipReason = turn["skipReason"];
  if (skipReason !== undefined && skipReason !== null)
    return makeProviderFailure({
      message: nonEmpty(skipReason) ?? "Vibe skipped this turn.",
      class: "provider_error",
      code: "skipped",
    });
  const rejectReason = turn["rejectReason"];
  if (rejectReason !== undefined && rejectReason !== null)
    return makeProviderFailure({
      message: nonEmpty(rejectReason) ?? "Vibe rejected this turn's output.",
      class: "provider_error",
      code: "rejected",
    });
  const stopReason = nonEmpty(turn["stopReason"]);
  if (stopReason === "length")
    return makeProviderFailure({
      message: "Vibe stopped at the output limit, so the reply is truncated.",
      class: "provider_error",
      code: "output_limit",
    });
  if (stopReason === "limit")
    return makeProviderFailure({
      message: "Vibe stopped at the iteration limit.",
      class: "provider_error",
      code: "iteration_limit",
    });
  return undefined;
}

export interface ProviderRetry {
  readonly failure: ReturnType<typeof makeProviderFailure>;
  readonly retry: OrchestrationV2ProviderRetry;
  readonly startedAt: DateTime.Utc;
  /** Vibe stopped retrying, which it also reports just before a stopped or failed turn ends. */
  cleared?: boolean;
}

const VIBE_RETRY_MESSAGES: Record<string, string> = {
  rate_limited: "The model is limiting requests",
  server_error: "The model's API is unavailable",
  timed_out: "The model did not answer in time",
  connection: "Vibe lost its connection to the model",
};

function vibeRetry(retrying: Record<string, unknown>, now: DateTime.Utc) {
  const { category, detail, retryAt, retryAttempt } = retrying;
  // Vibe's detail can hold raw server text, so show only a bare HTTP status.
  const status =
    typeof detail === "string" && /^HTTP \d{3}$/.test(detail.trim()) ? ` (${detail.trim()})` : "";
  const connection = category === "connection" || category === "timed_out";
  return {
    failure: makeProviderFailure({
      message: `${VIBE_RETRY_MESSAGES[String(category)] ?? "The model request failed"}${status}.`,
      class: connection ? "transport_error" : "provider_error",
      retryable: true,
    }),
    retry: {
      attempt: typeof retryAttempt === "number" ? Math.max(1, Math.trunc(retryAttempt)) : 1,
      maxAttempts: null,
      retryDelayMs:
        typeof retryAt === "number"
          ? Math.max(0, Math.trunc(retryAt - DateTime.toEpochMillis(now)))
          : null,
    },
  };
}

interface RetryingTurn {
  readonly nativeTurnId: string;
  readonly providerTurn: OrchestrationV2ProviderTurn;
  readonly run: { readonly runId: RunId } | undefined;
  providerRetry?: ProviderRetry;
}

/** Shows the model requests Vibe retries inside a turn as one retry row on that turn. */
export function makeVibeProviderRetries(options: {
  readonly threadId: ThreadId;
  readonly emit: VibeEmit;
}) {
  const publish = Effect.fnUntraced(function* (
    turn: RetryingTurn,
    status: "running" | "completed" | "interrupted" | "cancelled",
    updatedAt: DateTime.Utc,
  ) {
    if (!turn.providerRetry) return;
    yield* options.emit({
      type: "turn_item.updated",
      turnItem: makeProviderRetryTurnItem({
        ...turn.providerRetry,
        driver: VIBE_PROVIDER,
        threadId: options.threadId,
        runId: turn.run?.runId ?? null,
        nodeId: turn.providerTurn.nodeId,
        providerThreadId: turn.providerTurn.providerThreadId,
        providerTurnId: turn.providerTurn.id,
        itemOrdinal: FAILURE_ITEM_ORDINAL,
        status,
        updatedAt,
      }),
    });
    if (status !== "running") delete turn.providerRetry;
  });

  return {
    publish,
    /** Takes the `retrying` field of a session snapshot. */
    update: Effect.fnUntraced(function* (turn: RetryingTurn | undefined, retrying: unknown) {
      if (!turn || retrying === undefined) return;
      const reported = asRecord(retrying);
      if (!reported) {
        if (turn.providerRetry) turn.providerRetry.cleared = true;
        return;
      }
      if (reported["turnId"] !== turn.nativeTurnId) return;
      const now = yield* DateTime.now;
      const next = vibeRetry(reported, now);
      // Vibe repeats a pending retry in every snapshot.
      if (!turn.providerRetry?.cleared && turn.providerRetry?.retry.attempt === next.retry.attempt)
        return;
      turn.providerRetry = { ...next, startedAt: turn.providerRetry?.startedAt ?? now };
      yield* publish(turn, "running", now);
    }),
    /** New output from the turn after Vibe stopped retrying means the retry worked. */
    recover: Effect.fnUntraced(function* (
      turn: RetryingTurn | undefined,
      entry: Record<string, unknown>,
    ) {
      if (!turn?.providerRetry?.cleared) return;
      if (entry["turnId"] !== turn.nativeTurnId || entry["role"] === "user") return;
      yield* publish(turn, "completed", yield* DateTime.now);
    }),
  };
}
