import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type * as VibeAppServerError from "@t3tools/vibe-app-server/errors";

import {
  VIBE_PROVIDER,
  VibeModeUnavailableError,
  VibeRequestUnconfirmedError,
  VibeSignInRequiredError,
  vibeModelPickError,
  type vibePermissionProblem,
} from "./appServerSupport.ts";
import { asRecord } from "./record.ts";

export const adapterError = (detail: string, extra?: { readonly cause?: unknown }) =>
  new ProviderAdapter.ProviderAdapterProtocolError({ driver: VIBE_PROVIDER, detail, ...extra });

export const sessionStopped = () =>
  new ProviderAdapter.ProviderAdapterSessionStoppedError({ driver: VIBE_PROVIDER });

// Fixed detail only: raw server text stays in `cause` and must not reach the UI.
export const protocolError = (cause: unknown) =>
  adapterError("Vibe app-server request failed.", { cause });

/** The request may have reached Vibe, so it must not be sent again. */
export const unconfirmed = (detail: string, cause?: unknown) =>
  adapterError(detail, { cause: new VibeRequestUnconfirmedError({ cause }) });

export const unconfirmedStart = (cause?: VibeAppServerError.VibeAppServerError) =>
  unconfirmed("Vibe did not confirm the turn start", cause);

export const unconfirmedRequest = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag !== "VibeAppServerRequestError" || cause.code === "terminated";

export const isCallbackClosed = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag === "VibeAppServerRequestError" && cause.code === "callback_closed";

/** Vibe answers `conflict` or `stale_turn` when the turn has already ended. */
export const isTurnGone = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag === "VibeAppServerRequestError" &&
  (cause.code === "conflict" || cause.code === "stale_turn");

/** Fails a resume with the error that callers never answer by replacing the native session. */
export const keepsNativeThread = (
  ensureInput: ProviderAdapter.ProviderAdapterEnsureThreadInput,
  problem: NonNullable<ReturnType<typeof vibePermissionProblem>> | string,
) => {
  const cause =
    typeof problem === "string" ? new VibeModeUnavailableError({ detail: problem }) : problem;
  const providerThread = ensureInput.existingProviderThread;
  return providerThread?.nativeThreadRef?.nativeId == null || ensureInput.forceNewNativeThread
    ? protocolError(cause)
    : new ProviderAdapter.ProviderAdapterThreadInUseError({
        driver: VIBE_PROVIDER,
        providerThreadId: providerThread.id,
        detail: cause.message,
        cause,
      });
};

/** The detail a session open carries when Vibe never answered. */
export const SESSION_OPEN_TIMEOUT_DETAIL = "Timed out opening the Vibe session.";

/** Maps the failure of `session/start` or `session/resume`. */
export const sessionOpenError = (
  cause: VibeAppServerError.VibeAppServerError,
  open: {
    /** The T3 thread whose native session the open resumed, if it resumed one. */
    readonly resumedThread: ProviderAdapter.ProviderAdapterEnsureThreadInput["existingProviderThread"];
    readonly interactive: boolean;
    readonly model: string;
  },
) => {
  const signInRequired =
    cause._tag === "VibeAppServerRequestError" && cause.code === "unauthorized";
  const harnessCode =
    cause._tag === "VibeAppServerRequestError"
      ? asRecord(asRecord(cause.cause)?.["data"])?.["harnessCode"]
      : undefined;
  const sessionBusy = harnessCode === "session_busy";
  const newerVibeRequired =
    harnessCode === "store_requires_newer_writer" || harnessCode === "store_requires_newer_reader";
  // The user can recover the session in each case, so callers must not replace it.
  if (open.resumedThread !== undefined && (signInRequired || sessionBusy || newerVibeRequired)) {
    return new ProviderAdapter.ProviderAdapterThreadInUseError({
      driver: VIBE_PROVIDER,
      providerThreadId: open.resumedThread.id,
      detail: signInRequired
        ? new VibeSignInRequiredError().message
        : newerVibeRequired
          ? "This conversation was saved by a newer Mistral Vibe. Update Mistral Vibe and retry."
          : "This conversation is open in another Vibe process. Close it there and retry.",
      cause,
    });
  }
  if (open.resumedThread !== undefined && (open.interactive || unconfirmedRequest(cause))) {
    // A timeout is the one case the user can retry straight away.
    // A timeout is the one case the user can retry straight away.
    return unconfirmed(
      cause._tag === "VibeAppServerProtocolError" && cause.detail === SESSION_OPEN_TIMEOUT_DETAIL
        ? "Vibe stopped answering. Send the message again."
        : "Vibe did not confirm the session resume.",
      cause,
    );
  }
  return protocolError(
    signInRequired ? new VibeSignInRequiredError() : vibeModelPickError(open.model, cause),
  );
};
