import {
  NodeId,
  OrchestrationV2ProviderGoal,
  parseGoalCommand,
  ProviderInstanceId,
  RunId,
  RunAttemptId,
  RuntimeRequestId,
  type AgentFeedbackMode,
  type ChatAttachment,
  type ThreadId,
  type ProviderThreadId,
  type ProviderTurnId,
  type TurnItemId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2GoalCommand,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ProviderCapabilities,
  type OrchestrationV2ProviderFailure,
  type OrchestrationV2ProviderRetry,
  type OrchestrationV2ProviderSession,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2ProviderTurn,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import { refuseVibeCallback, vibeCallback, vibeQuestionResult } from "./callbacks.ts";
import { VibeSettings } from "../settings.ts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as PubSub from "effect/PubSub";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as VibeAppServer from "@t3tools/vibe-app-server/client";
import * as VibeAppServerError from "@t3tools/vibe-app-server/errors";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import {
  isProviderNativeImageAttachment,
  providerMessageTextWithAttachmentPaths,
} from "@t3tools/provider-core/server/attachmentPrompt";
import {
  ProviderAdapterDriverCreateError,
  type ProviderAdapterDriver,
  type ProviderAdapterDriverCreateInput,
} from "@t3tools/provider-core/server/adapterDriver";
import { mergeProviderInstanceEnvironment } from "@t3tools/provider-core/server/instanceEnvironment";
import {
  makeProviderFailure,
  makeProviderRetryTurnItem,
  redactProviderFailureText,
} from "@t3tools/provider-core/server/failure";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { withAgentDeviceEnvironment } from "@t3tools/provider-core/server/mcpSession";
import {
  t3OrchestrationContext,
  t3OrchestrationPrompt,
} from "@t3tools/provider-core/server/orchestrationInstructions";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import { makeSubagentConversationArtifacts } from "@t3tools/provider-core/server/subagentProjection";
import {
  MISTRAL_VIBE_RATE_LIMITED,
  VIBE_STORE_CAPACITY_CODE,
  applyVibeHistoryPatch,
  isVibeSessionBusy,
  stripT3PromptInstructions,
  vibeMcpServers,
  VIBE_PROVIDER,
  buildVibeSpawnInput,
  resolveVibeModelId,
  vibeAgentForRuntimeMode,
  vibeModelWriteError,
  vibeRefusesField,
} from "./appServerSupport.ts";
import { vibeProviderSkills, vibeSkillPrompt } from "./skills.ts";
import {
  GOAL_TURN_PREFIX,
  describeVibeGoal,
  patchVibeGoal,
  vibeGoalTurnIds,
  vibeProviderGoal,
} from "./goals.ts";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";
import { VIBE_T3_INSTRUCTIONS } from "./instructions.ts";

// A resume needs a visible native user entry as a rewind anchor. The display annotation lets
// T3 leave that synthetic entry out of its conversation.
const VIBE_RESUME_DISPLAY_CONTENT = {
  version: "1",
  host: "t3-code",
  content: [{ type: "resume" }],
};
import { vibeContextCompacted, vibeEffectSettled, vibeHistoryTurnItem } from "./historyItems.ts";
import { vibeUsageLimitResetAt } from "./usageLimits.ts";
import {
  isVibeSubagentActive,
  vibeSubagentEvents,
  vibeSubagentThreadIds,
  type VibeSubagent,
  type VibeSubagentRun,
} from "./subagents.ts";
import {
  vibeContextUsage,
  vibeTokenTotals,
  vibeTurnTokenUsage,
  type VibeTokenTotals,
} from "./tokenUsage.ts";

const VIBE_THREAD_IN_USE_MESSAGE =
  "This conversation is open in another Vibe process, such as the Vibe CLI or another app server. Close it there, then send your message again.";

const VIBE_BYPASS_REFUSAL = "its config bypasses tool permissions (bypass_tool_permissions)";

// Each snapshot repeats the accumulated text. Doubling bounds the total size of large snapshots.
const REASONING_SNAPSHOT_DOUBLING_START = 8 * 1024;

const VibeProviderCapabilitiesV2 = {
  sessions: {
    // A vibe-app-server connection streams events for only its last attached session.
    supportsMultipleProviderThreadsPerSession: false,
    supportsModelSwitchInSession: true,
    // A switch releases this session; the next session starts from the portable handoff.
    supportsProviderSwitchingViaHandoff: true,
    supportsRuntimeModeSwitchInSession: false,
    pendingRequestsSurviveRestart: false,
  },
  threads: {
    canCreateEmptyThread: true,
    canReadThreadSnapshot: true,
    canRollbackThread: true,
    // Vibe forks at a user message, so a fork keeps every turn before the one it forks from.
    canForkThread: true,
    canForkFromTurn: true,
    canForkFromSubagentThread: false,
    exposesNativeThreadId: true,
  },
  turns: {
    exposesNativeTurnId: true,
    emitsTurnStarted: true,
    emitsTurnCompleted: true,
    supportsInterrupt: true,
    supportsActiveSteering: true,
    supportsSteeringByInterruptRestart: true,
    supportsNativeResume: true,
    // T3 owns the waiting queue so model settings are applied only when a turn starts.
    supportsQueuedMessages: true,
    supportsNativeGoals: true,
    terminalStatusQuality: "strong",
  },
  streaming: {
    streamsAssistantText: true,
    streamsReasoning: true,
    streamsToolOutput: true,
    streamsPlanText: false,
    emitsMessageCompleted: true,
  },
  tools: {
    exposesToolItemIds: true,
    emitsToolStarted: true,
    emitsToolCompleted: true,
    emitsToolOutput: true,
    supportsMcpTools: true,
    supportsDynamicToolCallbacks: false,
  },
  approvals: {
    supportsCommandApproval: true,
    supportsFileReadApproval: true,
    supportsFileChangeApproval: true,
    supportsApplyPatchApproval: false,
    approvalsHaveNativeRequestIds: true,
    approvalCallbacksAreLiveOnly: true,
    approvalsCanOriginateFromSubagents: true,
  },
  planning: {
    emitsPlanUpdated: false,
    emitsTodoList: false,
    emitsProposedPlan: false,
    supportsStructuredQuestions: true,
    planDeltasHaveItemIds: false,
  },
  subagents: {
    supportsSubagents: true,
    exposesSubagentThreadIds: true,
    emitsSubagentLifecycle: true,
    canWaitForSubagents: false,
    canCloseSubagents: false,
    canForkSubagentThread: false,
  },
  context: {
    acceptsSystemContext: false,
    acceptsDeveloperContext: false,
    acceptsSyntheticUserContext: true,
    canGenerateSummaries: true,
    canConsumeHandoffSummaries: true,
    supportsDeltaHandoff: true,
    supportsFullThreadHandoff: true,
    maxRecommendedHandoffChars: null,
  },
  checkpointing: {
    appCanCheckpointFilesystem: true,
    supportsNestedCheckpointScopes: true,
    providerCanRollbackConversation: true,
    providerRollbackReturnsSnapshot: true,
    providerCanReadConversationSnapshot: true,
  },
  identity: {
    nativeThreadIds: "strong",
    nativeTurnIds: "strong",
    nativeItemIds: "weak",
    nativeRequestIds: "weak",
  },
  runtimePolicy: { enforcement: "native" },
} as const satisfies OrchestrationV2ProviderCapabilities;

export interface VibeAdapterV2Options {
  readonly instanceId: ProviderInstanceId;
  readonly settings: VibeSettings;
  readonly environment: NodeJS.ProcessEnv;
}

const isTurnStartError = Schema.is(ProviderAdapter.ProviderAdapterTurnStartError);
const decodeNativeSessionState = Schema.decodeUnknownOption(VibeAppServer.PublicSessionState);

type VibeClient = VibeAppServer.VibeAppServerClient["Service"];

interface VibePage<A> {
  readonly items: ReadonlyArray<A>;
  readonly nextCursor?: string | null | undefined;
}

const nativeRef = (nativeId: string) => ({
  driver: VIBE_PROVIDER,
  nativeId,
  strength: "strong" as const,
});

const utcFromMillis = (millis: number | null | undefined): DateTime.Utc | null =>
  millis === undefined || millis === null ? null : Option.getOrNull(DateTime.make(millis));

const asRecord = (value: unknown): Record<string, unknown> | undefined =>
  typeof value === "object" && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : undefined;

const str = (value: unknown): string | undefined =>
  typeof value === "string" && value.length > 0 ? value : undefined;

const entryTime = (
  entry: Record<string, unknown>,
  key: "createdAt" | "updatedAt" | "startedAt" | "completedAt",
) => {
  const millis = entry[key];
  return typeof millis === "number" ? utcFromMillis(millis) : null;
};

function entryText(entry: unknown): string {
  const record = asRecord(entry);
  const content = record?.["content"];
  if (!Array.isArray(content)) return "";
  return content
    .map((block) => {
      const b = asRecord(block);
      return b?.["type"] === "text" && typeof b["text"] === "string" ? b["text"] : "";
    })
    .join("");
}

/**
 * Vibe's turn errors for a spent quota. A 429 is `rate_limit` (`-31001` in Vibe's ACP codes).
 * A 402 is `usage_limit` to Vibe's clients, but its Harness codes the refused payment
 * `model_billing_denied`, which 3.1.5 passes through unmapped.
 */
const VIBE_BILLING_CODES: ReadonlySet<unknown> = new Set(["usage_limit", "model_billing_denied"]);

/**
 * A model server can stream HTTP 200 and then send an error event, which Vibe's SDK
 * cannot unmarshal: the turn ends as a `backend_error` carrying the validation dump,
 * and the upstream status inside it is the only readable detail. A 5xx is transient,
 * so the turn is worth retrying rather than reporting as a dead end.
 */
const VIBE_UNMARSHALLED_EVENT_ERROR =
  /^Response validation failed: \d+ validation errors? for Unmarshaller\b/u;
const VIBE_UNMARSHALLED_EVENT_STATUS = /'raw_status_code': (\d{1,3})/u;

/**
 * A model server can also answer the request itself with an HTTP error page (a Cloudflare
 * 520 and the like). Vibe reports it as an API error whose message carries the status, and
 * a 5xx or a 429 is transient, so the turn is worth retrying rather than reporting as a
 * dead end.
 */
const VIBE_API_ERROR_STATUS = /^API error occurred: Status (\d{3})\b/u;

/**
 * A connection the model server drops mid-response reaches Vibe as a transport error
 * (`ReadError`, `RemoteProtocolError`, a timeout) with no status. The request never
 * completed, so retrying it is safe.
 */
const VIBE_TRANSPORT_ERROR =
  /^The model request failed \(\w*(?:Read|Connect|Protocol|Timeout)\w*\)|^(?:peer closed connection without sending complete message body|Server disconnected without sending a response)/u;

/**
 * Vibe 3.2 reports the same mid-stream error event as a provider stream error, with the
 * provider's code and no status. The stream opened and broke, so the turn is worth
 * retrying.
 */
const VIBE_STREAM_INTERRUPTED =
  /^Mistral stream error \(\d+\): The model stream was interrupted before it completed\./u;

export function vibeTurnFailure(
  error: unknown,
  resetAt: string | null = null,
): ReturnType<typeof makeProviderFailure> {
  const record = asRecord(error);
  const code = record?.["code"];
  const billingRefused = VIBE_BILLING_CODES.has(code);
  const limited = billingRefused || code === MISTRAL_VIBE_RATE_LIMITED || code === "rate_limit";
  // Vibe caps a session's recovery journal at 64 MiB, and a turn that fills it fails here.
  const storeFull = code === VIBE_STORE_CAPACITY_CODE;
  // The app server names the cause ("recovery journal is at capacity"), and makeProviderFailure
  // bounds and redacts it, so keep it rather than a sentence that hides why the turn failed.
  const detail = str(record?.["message"]);
  const eventError = detail !== undefined && VIBE_UNMARSHALLED_EVENT_ERROR.test(detail);
  const eventStatus = eventError
    ? (VIBE_UNMARSHALLED_EVENT_STATUS.exec(detail)?.[1] ?? null)
    : null;
  // A missing status is still server-side: the stream opened and broke mid-response.
  const eventRetryable =
    eventError && !limited && (eventStatus === null || Number(eventStatus) >= 500);
  const httpStatus = asRecord(record?.["details"])?.["httpStatus"];
  const apiErrorStatus =
    typeof httpStatus === "number"
      ? String(httpStatus)
      : detail !== undefined
        ? (VIBE_API_ERROR_STATUS.exec(detail)?.[1] ?? null)
        : null;
  const apiRetryable =
    apiErrorStatus !== null &&
    !limited &&
    (Number(apiErrorStatus) >= 500 || Number(apiErrorStatus) === 429);
  const transportRetryable = !limited && detail !== undefined && VIBE_TRANSPORT_ERROR.test(detail);
  const streamRetryable = !limited && detail !== undefined && VIBE_STREAM_INTERRUPTED.test(detail);
  return makeProviderFailure({
    // A refused payment carries the provider's own account of why.
    message: limited
      ? billingRefused && detail !== undefined
        ? `Vibe usage limit reached: ${detail}`
        : "Vibe usage limit reached."
      : storeFull
        ? "Vibe's session store for this thread is full. Retry the turn, or start a new thread if it fails again."
        : eventError
          ? eventStatus === null
            ? "Vibe's model request was cut mid-response by a server error. Retry the turn, or try another model if it keeps failing."
            : `Vibe's model request was cut mid-response by an HTTP ${eventStatus} from the model server. Retry the turn, or try another model if it keeps failing.`
          : apiRetryable
            ? `Vibe's model request failed with an HTTP ${apiErrorStatus} from the model server. Retry the turn, or try another model if it keeps failing.`
            : detail === undefined
              ? "Vibe turn failed."
              : `Vibe turn failed: ${detail}`,
    class: limited ? "usage_limit" : "provider_error",
    code: typeof code === "number" || typeof code === "string" ? String(code) : null,
    retryable:
      eventRetryable || streamRetryable || apiRetryable || transportRetryable ? true : null,
    resetAt,
  });
}

interface RunIdentity extends VibeSubagentRun {
  readonly runAttemptId: RunAttemptId;
  readonly ordinal: number;
  readonly providerTurnOrdinal: number;
}

interface RetryRow {
  readonly retry: OrchestrationV2ProviderRetry;
  readonly failure: OrchestrationV2ProviderFailure;
  readonly startedAt: DateTime.Utc;
  /** Which side is retrying: Vibe's own model request, or the adapter restarting a turn. */
  readonly source: "vibe" | "adapter";
  /**
   * The row id an adapter restart keeps across the turns it spans, so the failure that
   * ends the run replaces the row wherever the run's retry chain stopped.
   */
  readonly itemId?: TurnItemId;
}

const runIdentity = (turnInput: ProviderAdapter.ProviderAdapterV2TurnInput): RunIdentity => ({
  runId: turnInput.runId,
  runAttemptId: turnInput.attemptId,
  rootNodeId: turnInput.rootNodeId,
  ordinal: turnInput.runOrdinal,
  providerTurnOrdinal: turnInput.providerTurnOrdinal,
  appThread: turnInput.appThread,
  modelSelection: turnInput.modelSelection,
});

/** A `/compact` turn has no Vibe turn behind it, so its native id is T3's own. */
const COMPACT_TURN_PREFIX = "t3-compact:";

/** A turn Vibe's history knows nothing about: `/compact` or `/goal`. */
const isLocalTurn = (turn: OrchestrationV2ProviderTurn) => {
  const nativeId = turn.nativeTurnRef?.nativeId;
  return (
    nativeId?.startsWith(COMPACT_TURN_PREFIX) === true ||
    nativeId?.startsWith(GOAL_TURN_PREFIX) === true
  );
};

/** `conflict` is Vibe's answer for a stale turn when no turn is running at all. */
const isVibeTurnGone = (cause: VibeAppServerError.VibeAppServerError) =>
  cause._tag === "VibeAppServerRequestError" && ["stale_turn", "conflict"].includes(cause.code);

/**
 * A transient model failure can end a Vibe turn outright, because an error event that
 * arrives mid-stream reaches the CLI as a response it cannot read. The adapter restarts
 * the turn with the same input, which Vibe binds to the same history entry, so the work
 * continues instead of the run dying on a provider hiccup.
 */
const VIBE_TURN_RETRY_DELAYS = [
  Duration.seconds(3),
  Duration.seconds(10),
  Duration.seconds(30),
  Duration.seconds(60),
  Duration.seconds(120),
] as const;
const VIBE_TURN_RETRIES = VIBE_TURN_RETRY_DELAYS.length;
/** The wait before a restart, growing so a longer outage is ridden out instead of hammered. */
const vibeTurnRetryDelay = (attempt: number) =>
  VIBE_TURN_RETRY_DELAYS[Math.min(Math.max(attempt, 1), VIBE_TURN_RETRIES) - 1]!;
/**
 * A restarted turn that ran this long made progress, so the model server's next break
 * starts a fresh budget. Only restarts that fail again straight away are consecutive,
 * and only those should end the run: a server that cuts a long turn every few minutes
 * would otherwise end a run that kept making progress.
 */
const VIBE_TURN_RETRY_RESET = Duration.minutes(1);

/** The input that restarts a turn Vibe ended on a transient model failure. */
interface AdapterTurnRetry {
  readonly clientUserMessageId: string;
  readonly userDisplayContent?: typeof VIBE_RESUME_DISPLAY_CONTENT;
  readonly message: ReadonlyArray<Record<string, unknown>>;
  /** The retry row's id, one slot per run across the restart's turns. */
  readonly itemId: TurnItemId;
  /** `waiting` while the restart sleeps, `sending` around the request, `started` after. */
  phase: "waiting" | "sending" | "started";
  /** Set when the user stops the run while the restart has not started its turn. */
  interrupted: boolean;
  /** Resolved once the restart either started its turn or gave up. */
  readonly settled?: Deferred.Deferred<void>;
}

/** How long a message waits for the goal turn it would steer. */
const VIBE_GOAL_STEER_WAIT = "30 seconds";
/**
 * Vibe usually starts a goal's next turn within a second, but a session's first one waits for
 * its integrations: 30 seconds, or the longest MCP `startup_timeout_sec` the user set.
 */
const VIBE_GOAL_CONTINUATION_GRACE = "3 minutes";

const sameGoal = Schema.toEquivalence(Schema.NullOr(OrchestrationV2ProviderGoal));

/** A run kept open for the goal's next turn. */
interface GoalHold {
  /** The ended turn, reported as ended once the next one starts or the run settles. */
  readonly completedTurn: OrchestrationV2ProviderTurn;
  readonly next: Deferred.Deferred<void>;
  /** While a `/goal` command is being applied the goal may not read as active yet. */
  pending: boolean;
  /** The failure that ended the turn, when a transient one resumes the goal. */
  readonly failure?: OrchestrationV2ProviderFailure | undefined;
}

const isTurnTerminalNotification = (method: string) =>
  method === "turn/completed" || method === "turn/interrupted" || method === "turn/failed";

/** Whether a provider turn belongs to the run the active turn is in. */
const isRunTurn = (
  turn: AdapterState["activeTurn"],
  providerTurnId: ProviderTurnId,
): turn is NonNullable<AdapterState["activeTurn"]> =>
  turn !== undefined &&
  (turn.providerTurn.id === providerTurnId ||
    turn.earlierTurnIds?.includes(providerTurnId) === true);

interface PendingCallback {
  readonly callbackId: string;
  readonly runtimeRequest: OrchestrationV2RuntimeRequest;
  readonly turnItem?: Extract<
    OrchestrationV2TurnItem,
    { type: "user_input_request" | "approval_request" }
  >;
  /** Set when a subagent asks: its session, and the history entry that closes the request. */
  readonly child?: { readonly sessionId: string; readonly entryId: string };
}

/** Where a history entry is shown: the thread's running turn, or a subagent's own thread. */
interface EntryTarget {
  readonly threadId: ThreadId;
  readonly runId: RunId | null;
  readonly providerThreadId: ProviderThreadId | null;
  readonly providerTurnId: ProviderTurnId | null;
  /** The node the items hang under; none while no run is known. */
  readonly rootNodeId: NodeId | undefined;
  readonly streaming: Set<string>;
  readonly subagent?: VibeSubagent;
}

interface AdoptionEvent {
  readonly replay: Effect.Effect<void>;
  readonly cancel?: Effect.Effect<boolean>;
  readonly recover?: (sessionId: string) => Effect.Effect<void>;
}

interface ThreadAdoption {
  readonly notifications: AdoptionEvent[];
  snapshot?: {
    readonly state: VibeAppServer.PublicSessionState;
    readonly watermark: number | undefined;
  };
}

interface AdapterState {
  session: OrchestrationV2ProviderSession;
  thread: OrchestrationV2ProviderThread | undefined;
  activeTurn:
    | {
        readonly providerTurn: OrchestrationV2ProviderTurn;
        readonly nativeTurnId: string;
        readonly run: RunIdentity | undefined;
        readonly runOrdinal: number;
        /** Session totals when the turn began; its usage is what they grew by since. */
        readonly baseline: VibeTokenTotals | undefined;
        /** The provider retry showing now. */
        readonly retry?: RetryRow | undefined;
        readonly recoveredRetries?: number;
        /** Set on a `/compact` turn: ends it as interrupted. */
        readonly interruptCompaction?: Effect.Effect<void>;
        /** The run's provider turns before this one, once Vibe continued its goal. */
        readonly earlierTurnIds?: ReadonlyArray<ProviderTurnId>;
        /** Set on a turn Vibe started for the goal, which has no input to replay. */
        readonly goalTurn?: boolean;
        /** Set once this turn ended and the run waits for the goal's next one. */
        readonly hold?: GoalHold | undefined;
        /** The input that restarts this turn when Vibe ends it on a transient model failure. */
        adapterRetry?: AdapterTurnRetry | undefined;
      }
    | undefined;
  /** Vibe's `PublicGoal`, kept whole so `session/updated` patches apply to it. */
  goal: unknown;
  /** T3 paused the goal itself, so a turn Vibe still starts for it belongs to no run. */
  goalStopped: boolean;
  /** Warnings wait for a run: Vibe sends some while no turn is running. */
  pendingNotices: Array<{ readonly message: string; readonly level: "info" | "warning" | "error" }>;
  shownIntegrationWarnings: Set<string>;
  tokenTotals: VibeTokenTotals | undefined;
  /** The newest ended turn, which a later context report still describes. */
  lastTurnId: string | undefined;
  /** A left turn this session stopped itself, which Vibe may still announce as running. */
  stoppedTurnId: string | undefined;
  turnOrdinals: Map<string, number>;
  observedTurns: Map<string, OrchestrationV2ProviderTurn>;
  startingRun: RunIdentity | undefined;
  adoptingThread: AdoptionEvent[] | undefined;
  historyWatermark:
    | { readonly eventId: number; readonly entryIds?: ReadonlySet<string> }
    | undefined;
  planMode: boolean;
  /** The approval policy the attached session was read back as running. */
  approvalPolicy: string | undefined;
  /** History entries by native id, so `history/entryUpdated` patches can be applied. */
  entries: Map<string, Record<string, unknown>>;
  /** Entries last projected as unfinished; finalized at turn end if Vibe never does. */
  streamingEntries: Set<string>;
  reasoningEmittedLength: Map<string, number>;
  /** T3 instructions ride on the prompt, so send each block once per app-server session. */
  instructionsDelivered: {
    orchestration: boolean;
    device: boolean;
    browser: boolean;
    runtime?: string;
  };
  /** Goal and resumed turns carry no feedback mode, so they reuse the last one sent. */
  runtimeContext: {
    readonly agentFeedback: AgentFeedbackMode;
    readonly runtimePolicy: ProviderAdapter.ProviderAdapterV2RuntimePolicy;
  };
  /** Compaction entries already answered by sending the instructions again. */
  compactions: Set<string>;
  /** Maps a T3 runtime-request id to the native callback id answered via `callback/result`. */
  callbackByRequest: Map<RuntimeRequestId, PendingCallback>;
  /** The Vibe subagents shown in T3, by session id. */
  subagents: Map<string, VibeSubagent>;
  /** Every subagent session Vibe has listed, with its name once it has one. */
  childNames: Map<string, string | undefined>;
  /** `agents.spawn` entries that got a row of their own, which later updates must reach. */
  shownSpawns: Set<string>;
}

export const makeVibeAdapterV2 = Effect.fn("makeVibeAdapterV2")(function* (
  options: VibeAdapterV2Options,
) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const host = yield* ProviderHost.ProviderHost;
  const random = yield* SecureRandom.SecureRandom;

  // Server text stays in `cause`, where `makeProviderFailure` redacts and bounds it.
  const protocolError = (cause: unknown) =>
    new ProviderAdapter.ProviderAdapterProtocolError({
      driver: VIBE_PROVIDER,
      detail: "Vibe app-server request failed.",
      cause,
    });

  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;

  const openSessionInner = Effect.fnUntraced(function* (
    input: ProviderAdapter.ProviderAdapterV2OpenSessionInput,
  ) {
    const cwd = input.runtimePolicy.cwd ?? host.paths.cwd;
    const spawn = buildVibeSpawnInput(
      options.settings,
      cwd,
      withAgentDeviceEnvironment(
        // Lets tools run from the agent's shell find their T3 thread, as Claude and Codex do.
        { ...(options.environment ?? process.env), T3CODE_THREAD_ID: input.threadId },
        yield* mcpSessions.read(input.threadId),
      ),
    );
    const sessionScope = yield* Scope.Scope;
    const termination = yield* Deferred.make<never, ProviderAdapter.ProviderAdapterProtocolError>();

    const spawnClient = Effect.fn("VibeAdapterV2.spawnClient")(function* () {
      const child = yield* spawner
        .spawn(
          ChildProcess.make(spawn.command, [...spawn.args], {
            forceKillAfter: "1 second",
            ...(spawn.cwd !== undefined ? { cwd: spawn.cwd } : {}),
            ...(spawn.env !== undefined ? { env: spawn.env } : {}),
          }),
        )
        .pipe(Effect.mapError(protocolError));
      const client: VibeClient = Context.get(
        yield* Layer.build(
          VibeAppServer.layerChildProcess(child, { redactStderr: redactProviderFailureText }),
        ),
        VibeAppServer.VibeAppServerClient,
      );
      yield* Effect.addFinalizer(() =>
        child.kill({ forceKillAfter: "1 second" }).pipe(Effect.ignore),
      );
      yield* Effect.mapError(
        client.initialize({
          clientName: "t3-code",
          clientVersion: "0.0.0",
          capabilities: {
            callbackKinds: ["approval", "user_input"],
            clientTools: ["filesystem/read", "filesystem/write"],
            // Without it Vibe never says that a subagent's open request was closed.
            childSessionEvents: true,
          },
        }),
        protocolError,
      );
      yield* Effect.mapError(client.initialized(), protocolError);

      return client;
    });

    const events = yield* PubSub.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
    const emit = (event: ProviderAdapter.ProviderAdapterV2Event) =>
      Effect.asVoid(PubSub.publish(events, event));

    /** Execution nodes group a run's items in the UI; each history item owns one. */
    const nodeKindForTurnItem = (
      type: OrchestrationV2TurnItem["type"],
    ): OrchestrationV2ExecutionNode["kind"] => {
      switch (type) {
        case "assistant_message":
        case "reasoning":
        case "todo_list":
        case "approval_request":
        case "user_input_request":
        case "subagent":
          return type;
        case "system_notice":
        case "compaction":
          return "system";
        default:
          return "tool_call";
      }
    };

    /** The thread's own timeline, tagged with the running turn. */
    const rootTarget = (threadId: ThreadId): EntryTarget => ({
      threadId,
      runId: state.activeTurn?.run?.runId ?? null,
      providerThreadId: state.thread?.id ?? null,
      providerTurnId: state.activeTurn?.providerTurn.id ?? null,
      rootNodeId: state.activeTurn?.run?.rootNodeId,
      streaming: state.streamingEntries,
    });

    /** A subagent's thread is outside the parent's runs and provider turns. */
    const subagentTarget = (subagent: VibeSubagent): EntryTarget => {
      const child = vibeSubagentThreadIds(
        idAllocator.derive,
        options.instanceId,
        subagent.sessionId,
      );
      return {
        threadId: child.threadId,
        runId: null,
        providerThreadId: null,
        providerTurnId: null,
        rootNodeId: child.rootNodeId,
        streaming: subagent.streaming,
        subagent,
      };
    };

    const emitItemNode = Effect.fnUntraced(function* (
      target: EntryTarget,
      node: {
        readonly nativeItemId: string;
        readonly kind: OrchestrationV2ExecutionNode["kind"];
        readonly status: OrchestrationV2ExecutionNode["status"];
        readonly startedAt: DateTime.Utc | null;
        readonly completedAt: DateTime.Utc | null;
      },
    ) {
      const { rootNodeId } = target;
      if (rootNodeId === undefined) return;
      yield* emit({
        type: "node.updated",
        driver: VIBE_PROVIDER,
        node: {
          id: idAllocator.derive.nodeFromProviderItem({
            driver: VIBE_PROVIDER,
            nativeItemId: node.nativeItemId,
          }),
          threadId: target.threadId,
          runId: target.runId,
          parentNodeId: rootNodeId,
          rootNodeId,
          kind: node.kind,
          status: node.status,
          countsForRun: false,
          providerThreadId: target.providerThreadId,
          providerTurnId: target.providerTurnId,
          nativeItemRef: nativeRef(node.nativeItemId),
          runtimeRequestId: null,
          checkpointScopeId: null,
          startedAt: node.startedAt,
          completedAt: node.completedAt,
        },
      });
    });

    const publishSubagent = Effect.fnUntraced(function* (subagent: VibeSubagent) {
      const signature = [
        subagent.run.runId,
        subagent.status,
        subagent.name,
        subagent.prompt,
        subagent.result,
      ].join("\0");
      if (signature === subagent.published) return;
      subagent.published = signature;
      for (const event of vibeSubagentEvents({
        subagent,
        derive: idAllocator.derive,
        providerInstanceId: options.instanceId,
        now: yield* DateTime.now,
      }))
        yield* emit(event);
      subagent.titledName = subagent.name;
    });

    /**
     * The `agents.spawn` call that started a subagent. Its subagent row stands for a spawn
     * that worked, so the call itself shows only when it waits on the user or failed.
     */
    const claimSpawnEntry = Effect.fnUntraced(function* (
      entry: Record<string, unknown>,
      detail: Record<string, unknown>,
      entryId: string,
    ) {
      const sessionId = str(detail["childSessionId"]);
      const subagent = sessionId === undefined ? undefined : state.subagents.get(sessionId);
      if (subagent) {
        subagent.name = str(detail["agentName"]) ?? subagent.name;
        subagent.prompt ||= str(asRecord(detail["input"])?.["task"]) ?? "";
        yield* publishSubagent(subagent);
      }
      const status = asRecord(entry["state"])?.["status"];
      if (
        !state.shownSpawns.has(entryId) &&
        (subagent !== undefined || status === "pending" || status === "running")
      )
        return true;
      state.shownSpawns.add(entryId);
      return false;
    });

    const shouldEmitReasoning = (
      nativeItemId: string,
      turnItem: Extract<OrchestrationV2TurnItem, { type: "reasoning" }>,
    ): boolean => {
      if (!turnItem.streaming) {
        state.reasoningEmittedLength.delete(nativeItemId);
        return true;
      }
      const length = turnItem.text.length;
      const emitted = state.reasoningEmittedLength.get(nativeItemId);
      if (emitted !== undefined && length < 2 * emitted) return false;
      if (length >= REASONING_SNAPSHOT_DOUBLING_START)
        state.reasoningEmittedLength.set(nativeItemId, length);
      return true;
    };

    /** Projects a stored history entry to message + turn-item events. */
    const projectHistoryEntry = Effect.fn("VibeAdapterV2.projectHistoryEntry")(function* (
      entry: Record<string, unknown>,
      entryId: string,
      target: EntryTarget,
    ) {
      if (!state.thread) return;
      const { subagent, threadId, runId, providerThreadId, providerTurnId } = target;
      // Parent and subagent sessions can give entries the same id.
      const nativeItemId = subagent ? `child:${subagent.sessionId}:${entryId}` : entryId;
      const detail = asRecord(entry["detail"]);
      if (
        !subagent &&
        entry["type"] === "effect" &&
        detail?.["kind"] === "subagent" &&
        (yield* claimSpawnEntry(entry, detail, entryId))
      )
        return;
      const streaming = entry["generationStatus"] === "in_progress";
      const nodeId = idAllocator.derive.nodeFromProviderItem({
        driver: VIBE_PROVIDER,
        nativeItemId,
      });
      if (
        entry["type"] === "message" ||
        entry["type"] === "reasoning" ||
        entry["type"] === "checkpoint"
      ) {
        if (streaming) target.streaming.add(entryId);
        else target.streaming.delete(entryId);
      }
      if (entry["type"] !== "message") {
        const timestamp = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
        const turnItem = vibeHistoryTurnItem(
          {
            id: idAllocator.derive.turnItemFromProviderItem({
              driver: VIBE_PROVIDER,
              nativeItemId,
            }),
            threadId,
            runId,
            nodeId,
            providerThreadId,
            providerTurnId,
            nativeItemRef: nativeRef(nativeItemId),
            parentItemId: null,
            ordinal: 0,
            startedAt: null,
            completedAt:
              (entry["type"] === "reasoning" && !streaming) || vibeEffectSettled(entry)
                ? timestamp
                : null,
            updatedAt: timestamp,
          },
          entry,
        );
        if (!turnItem) return;
        yield* emitItemNode(target, {
          nativeItemId,
          kind: nodeKindForTurnItem(turnItem.type),
          status: turnItem.status,
          startedAt: turnItem.startedAt,
          completedAt: turnItem.completedAt,
        });
        if (turnItem.type === "reasoning" && !shouldEmitReasoning(nativeItemId, turnItem)) return;
        yield* emit({ type: "turn_item.updated", driver: VIBE_PROVIDER, turnItem });
        return;
      }
      const role = str(entry["role"]);
      const text = entryText(entry);
      if (!text) return;
      const messageId = idAllocator.derive.messageFromProviderItem({
        driver: VIBE_PROVIDER,
        nativeItemId,
      });
      const turnItemId = idAllocator.derive.turnItemFromProviderItem({
        driver: VIBE_PROVIDER,
        nativeItemId,
      });
      const timestamp = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
      // In a subagent's thread the user messages are the tasks its parent gave it.
      if (subagent && role === "user" && target.rootNodeId !== undefined) {
        const artifacts = makeSubagentConversationArtifacts({
          messageId,
          senderThreadId: subagent.run.appThread.id,
          turnItemId,
          threadId,
          rootNodeId: target.rootNodeId,
          providerThreadId,
          providerTurnId,
          nativeItemRef: nativeRef(nativeItemId),
          role,
          text,
          ordinal: 0,
          now: entryTime(entry, "createdAt") ?? timestamp,
        });
        yield* emit({ type: "message.updated", driver: VIBE_PROVIDER, message: artifacts.message });
        yield* emit({
          type: "turn_item.updated",
          driver: VIBE_PROVIDER,
          turnItem: artifacts.turnItem,
        });
        return;
      }
      // User input is echoed back as a history entry and the app already owns it; system
      // entries are not conversation. Only assistant entries become messages.
      if (role !== "assistant") return;
      if (subagent) subagent.reply = text;
      const message: OrchestrationV2ConversationMessage = {
        createdBy: "agent",
        creationSource: "provider",
        id: messageId,
        threadId,
        runId,
        nodeId,
        role: "assistant",
        text,
        attachments: [],
        streaming,
        createdAt: entryTime(entry, "createdAt") ?? timestamp,
        updatedAt: timestamp,
      };
      const item = {
        id: turnItemId,
        threadId,
        runId,
        nodeId,
        providerThreadId,
        providerTurnId,
        nativeItemRef: nativeRef(nativeItemId),
        parentItemId: null,
        ordinal: 0,
        status: streaming ? ("running" as const) : ("completed" as const),
        title: null,
        startedAt: null,
        completedAt: streaming ? null : timestamp,
        updatedAt: timestamp,
        type: "assistant_message" as const,
        messageId,
        text,
        textOmitted: true as const,
        streaming,
      };
      yield* emitItemNode(target, {
        nativeItemId,
        kind: "assistant_message",
        status: streaming ? "running" : "completed",
        startedAt: null,
        completedAt: streaming ? null : timestamp,
      });
      yield* emit({ type: "message.updated", driver: VIBE_PROVIDER, message });
      yield* emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: item as OrchestrationV2TurnItem,
      });
    });

    /** Turn mode hides streaming text until a final snapshot, so never end a turn without one. */
    const finishStreaming = Effect.fnUntraced(function* (
      target: EntryTarget,
      entries: ReadonlyMap<string, Record<string, unknown>>,
      nativeTurnId: string | undefined,
      completedAt: DateTime.Utc,
    ) {
      for (const entryId of target.streaming) {
        const entry = entries.get(entryId);
        // Vibe can leave an interrupted compaction open for good, so only its own turn closes it.
        const compaction = entry?.["type"] === "checkpoint";
        if (entry && (!compaction || entry["turnId"] === nativeTurnId))
          yield* projectHistoryEntry(
            {
              ...entry,
              ...(compaction ? { details: { error: { code: "unfinished" } } } : {}),
              generationStatus: "completed",
              updatedAt: DateTime.toEpochMillis(completedAt),
            },
            entryId,
            target,
          );
      }
      target.streaming.clear();
    });

    const now = yield* DateTime.now;
    const providerSessionId = input.providerSessionId;
    const state: AdapterState = {
      session: {
        id: providerSessionId,
        driver: VIBE_PROVIDER,
        providerInstanceId: options.instanceId,
        status: "ready",
        cwd,
        model: input.modelSelection.model || null,
        capabilities: VibeProviderCapabilitiesV2,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
      thread: undefined,
      activeTurn: undefined,
      goal: undefined,
      goalStopped: false,
      tokenTotals: undefined,
      lastTurnId: undefined,
      stoppedTurnId: undefined,
      turnOrdinals: new Map(),
      observedTurns: new Map(),
      startingRun: undefined,
      adoptingThread: undefined,
      historyWatermark: undefined,
      planMode: input.runtimePolicy.interactionMode === "plan",
      approvalPolicy: undefined,
      entries: new Map(),
      streamingEntries: new Set(),
      reasoningEmittedLength: new Map(),
      callbackByRequest: new Map(),
      subagents: new Map(),
      childNames: new Map(),
      shownSpawns: new Set(),
      instructionsDelivered: { orchestration: false, device: false, browser: false },
      runtimeContext: { agentFeedback: "off", runtimePolicy: input.runtimePolicy },
      compactions: new Set(),
      pendingNotices: [],
      shownIntegrationWarnings: new Set(),
    };

    const sessionIdOf = () => state.thread?.nativeThreadRef?.nativeId ?? undefined;

    // Compaction summarizes T3's instructions away with the messages that carried them.
    const noteCompaction = (entryId: string, entry: Record<string, unknown>) => {
      if (!vibeContextCompacted(entry) || state.compactions.has(entryId)) return;
      state.compactions.add(entryId);
      state.instructionsDelivered = { orchestration: false, device: false, browser: false };
    };

    const updateThread = Effect.fnUntraced(function* (
      patch: Partial<OrchestrationV2ProviderThread>,
    ) {
      if (!state.thread) return;
      state.thread = { ...state.thread, ...patch, updatedAt: yield* DateTime.now };
      yield* emit({
        type: "provider_thread.updated",
        driver: VIBE_PROVIDER,
        providerThread: state.thread,
      });
    });

    const goalActive = () => vibeProviderGoal(state.goal)?.status === "active";

    const settleGoalHold = (hold: GoalHold, status: "completed" | "interrupted") =>
      Effect.suspend(() => {
        const active = state.activeTurn;
        if (active?.hold !== hold || !state.thread) return Effect.void;
        state.activeTurn = undefined;
        const providerThreadId = state.thread.id;
        return Effect.gen(function* () {
          yield* emit({
            type: "provider_turn.updated",
            driver: VIBE_PROVIDER,
            providerTurn: hold.completedTurn,
          });
          yield* updateThread({ status: "idle" });
          yield* emit({
            type: "turn.terminal",
            driver: VIBE_PROVIDER,
            providerThreadId,
            providerTurnId: hold.completedTurn.id,
            runOrdinal: active.runOrdinal,
            ...(hold.failure === undefined
              ? { status, failure: null }
              : { status: "failed" as const, failure: hold.failure, failureItemOrdinal: 1 }),
            threadDisposition: "reusable",
          });
          yield* Deferred.succeed(hold.next, undefined);
        });
      });

    const applyGoal = Effect.fnUntraced(function* (goal: unknown) {
      state.goal = goal;
      const next = vibeProviderGoal(goal);
      if (!sameGoal(state.thread?.goal ?? null, next)) yield* updateThread({ goal: next });
      const hold = state.activeTurn?.hold;
      // A stop settles the run itself, as interrupted.
      if (hold && !hold.pending && !state.goalStopped && next?.status !== "active")
        yield* settleGoalHold(hold, "completed");
    });

    /** Pauses the goal, so Vibe starts no further turn for it. */
    const pauseGoal = Effect.fnUntraced(function* (): Effect.fn.Return<void> {
      state.goalStopped = true;
      const sessionId = sessionIdOf();
      if (!sessionId) return;
      yield* connection.client.goalSet({ sessionId, status: "paused" }).pipe(
        Effect.timeout("10 seconds"),
        Effect.flatMap(({ goal }) => applyGoal(goal)),
        Effect.catch((cause) => Effect.logWarning("Vibe could not pause the goal", { cause })),
      );
    });

    /** A goal must not read as active once nothing waits for its next turn. */
    const expireGoalHold = Effect.fnUntraced(function* (hold: GoalHold): Effect.fn.Return<void> {
      do {
        yield* Effect.sleep(VIBE_GOAL_CONTINUATION_GRACE);
        if (state.activeTurn?.hold !== hold) return;
        // Vibe continues no goal while something waits for the user's answer.
      } while (state.callbackByRequest.size > 0);
      yield* Effect.logWarning("Vibe did not continue its goal");
      yield* pauseGoal();
      state.pendingNotices.push({
        message:
          "T3 Code paused the goal because Vibe did not start its next turn. Send /goal resume to continue.",
        level: "warning",
      });
      yield* flushNotices();
      yield* settleGoalHold(hold, "completed");
    });

    const awaitGoalTurn = (hold: GoalHold) =>
      expireGoalHold(hold).pipe(Effect.forkIn(sessionScope, { startImmediately: true }));

    /** The T3 instructions this app-server session has not had yet, and how to mark them had. */
    const t3Instructions = Effect.fnUntraced(function* (
      threadId: ThreadId,
      turn?: ProviderAdapter.ProviderAdapterV2TurnInput,
    ) {
      const runtimeContext =
        turn === undefined
          ? state.runtimeContext
          : {
              agentFeedback: turn.agentFeedback ?? state.runtimeContext.agentFeedback,
              runtimePolicy: turn.runtimePolicy,
            };
      // Leave out the model, which can change between turns.
      const providerInstructions = `${VIBE_T3_INSTRUCTIONS}\n\n${buildRuntimeInstructions({
        harness: "Mistral Vibe",
        ...runtimeContext,
      })}`;
      const mcpSession = yield* mcpSessions.read(threadId);
      const hasT3Mcp = !state.planMode && mcpSession !== undefined;
      const hasDeviceTools = !state.planMode && mcpSession?.capabilities?.has("device") === true;
      const hasBrowserTools = !state.planMode && mcpSession?.capabilities?.has("preview") === true;
      return {
        owed: {
          hasT3Mcp,
          hasDeviceTools,
          hasBrowserTools,
          orchestrationDelivered: state.instructionsDelivered.orchestration,
          deviceInstructionsDelivered: state.instructionsDelivered.device,
          browserInstructionsDelivered: state.instructionsDelivered.browser,
          providerInstructions,
          providerInstructionsDelivered:
            state.instructionsDelivered.runtime === providerInstructions,
        },
        delivered: Effect.sync(() => {
          if (!hasT3Mcp) return;
          state.runtimeContext = runtimeContext;
          state.instructionsDelivered = {
            orchestration: true,
            device: state.instructionsDelivered.device || hasDeviceTools,
            browser: state.instructionsDelivered.browser || hasBrowserTools,
            runtime: providerInstructions,
          };
        }),
      };
    });

    /**
     * Vibe writes a goal turn's prompt itself, so T3's instructions go into the context
     * ahead of it. Vibe refuses that while a turn runs; the goal's next turn end retries.
     */
    const deliverGoalInstructions = Effect.fnUntraced(function* (
      sessionId: string,
    ): Effect.fn.Return<void> {
      const instructions = yield* t3Instructions(input.threadId);
      const context = t3OrchestrationContext(instructions.owed);
      if (context === undefined) return;
      yield* connection.client
        .sessionContextInject({ sessionId, input: [{ type: "text", text: context }] })
        .pipe(
          Effect.timeout("10 seconds"),
          Effect.andThen(instructions.delivered),
          Effect.catch((cause) =>
            Effect.logWarning("Vibe did not take T3's instructions for a goal", { cause }),
          ),
        );
    });

    const turnUsedSubagents = (nativeTurnId: string) =>
      [...state.entries.values()].some(
        (entry) =>
          entry["turnId"] === nativeTurnId && asRecord(entry["detail"])?.["kind"] === "subagent",
      );

    type ActiveTurn = NonNullable<AdapterState["activeTurn"]>;

    // Each retry episode after a recovery gets its own row. The first shares its id with
    // the turn's failure row, so a turn that fails while retrying replaces it.
    const retryItemId = (turn: ActiveTurn) =>
      idAllocator.derive.turnItemFromProviderItem({
        driver: VIBE_PROVIDER,
        nativeItemId: `terminal-failure:${turn.providerTurn.id}${
          turn.recoveredRetries ? `:${turn.recoveredRetries}` : ""
        }`,
      });

    const emitRetry = Effect.fnUntraced(function* (
      turn: ActiveTurn,
      row: RetryRow,
      status: Parameters<typeof makeProviderRetryTurnItem>[0]["status"],
    ) {
      yield* emit({
        type: "turn_item.updated",
        driver: VIBE_PROVIDER,
        turnItem: makeProviderRetryTurnItem({
          ...row,
          id: row.itemId ?? retryItemId(turn),
          driver: VIBE_PROVIDER,
          threadId: input.threadId,
          runId: turn.run?.runId ?? null,
          nodeId: turn.run?.rootNodeId ?? turn.providerTurn.nodeId,
          providerThreadId: turn.providerTurn.providerThreadId,
          providerTurnId: turn.providerTurn.id,
          itemOrdinal: 0,
          status,
          updatedAt: yield* DateTime.now,
        }),
      });
    });

    /** Takes `PublicRetryState` from a snapshot, or the thinner `turn/retrying` params. */
    const showRetry = Effect.fnUntraced(function* (retrying: Record<string, unknown>) {
      const turn = state.activeTurn;
      if (!turn) return;
      // A turn the adapter restarted reports its own retry, and Vibe's inside it are
      // part of that same episode, so the restart's row keeps the slot that ends it.
      if (turn.retry?.source === "adapter") return;
      const category = str(retrying["category"]) ?? "unknown";
      const detail = str(retrying["detail"]);
      const attempt = retrying["retryAttempt"];
      const retryAt = retrying["retryAt"];
      const now = yield* DateTime.now;
      const row: RetryRow = {
        retry: {
          attempt:
            typeof attempt === "number" && Number.isSafeInteger(attempt) && attempt > 0
              ? attempt
              : 1,
          maxAttempts: null,
          retryDelayMs:
            typeof retryAt === "number" && Number.isSafeInteger(retryAt)
              ? Math.max(0, retryAt - DateTime.toEpochMillis(now))
              : null,
        },
        failure: makeProviderFailure({
          message: detail ? `Vibe is retrying: ${detail}` : "Vibe is retrying the model request.",
          code: category,
          class:
            category === "connection" || category === "timed_out"
              ? "transport_error"
              : "provider_error",
          retryable: true,
        }),
        startedAt: turn.retry?.startedAt ?? now,
        source: "vibe",
      };
      // Later snapshots repeat a retry that has not moved on.
      if (
        turn.retry?.retry.attempt === row.retry.attempt &&
        turn.retry.failure.message === row.failure.message
      )
        return;
      state.activeTurn = { ...turn, retry: row };
      yield* emitRetry(turn, row, "running");
    });

    const settleRetry = Effect.fnUntraced(function* (
      status: "completed" | "interrupted" | "cancelled",
      only?: "vibe" | "adapter",
    ) {
      const turn = state.activeTurn;
      if (!turn?.retry || (only !== undefined && turn.retry.source !== only)) return;
      state.activeTurn = {
        ...turn,
        retry: undefined,
        recoveredRetries: (turn.recoveredRetries ?? 0) + 1,
      };
      yield* emitRetry(turn, turn.retry, status);
    });

    const flushNotices = Effect.fnUntraced(function* () {
      if (!state.thread || state.activeTurn?.run === undefined) return;
      for (const { message, level } of state.pendingNotices.splice(0)) {
        const nativeItemId = `notice:${yield* random.uuidV4()}`;
        const now = yield* DateTime.now;
        yield* emitItemNode(rootTarget(input.threadId), {
          nativeItemId,
          kind: "system",
          status: "completed",
          startedAt: now,
          completedAt: now,
        });
        yield* emit({
          type: "turn_item.updated",
          driver: VIBE_PROVIDER,
          turnItem: {
            id: idAllocator.derive.turnItemFromProviderItem({
              driver: VIBE_PROVIDER,
              nativeItemId,
            }),
            threadId: input.threadId,
            runId: state.activeTurn?.run?.runId ?? null,
            nodeId: idAllocator.derive.nodeFromProviderItem({
              driver: VIBE_PROVIDER,
              nativeItemId,
            }),
            providerThreadId: state.thread.id,
            providerTurnId: state.activeTurn?.providerTurn.id ?? null,
            nativeItemRef: nativeRef(nativeItemId),
            parentItemId: null,
            ordinal: 0,
            status: "completed",
            title: message,
            startedAt: now,
            completedAt: now,
            updatedAt: now,
            type: "system_notice",
            message,
            level,
          },
        });
      }
    });

    /**
     * A subagent's request belongs to no run, so the turn ending does not close it and
     * nothing else writes its rows.
     */
    const emitRequest = Effect.fnUntraced(function* (pending: PendingCallback) {
      const { runtimeRequest, turnItem } = pending;
      if (turnItem) yield* emit({ type: "turn_item.updated", driver: VIBE_PROVIDER, turnItem });
      if (pending.child && state.thread) {
        yield* emit({
          type: "node.updated",
          driver: VIBE_PROVIDER,
          node: {
            id: runtimeRequest.nodeId,
            threadId: input.threadId,
            runId: null,
            parentNodeId: null,
            rootNodeId: runtimeRequest.nodeId,
            kind: runtimeRequest.kind === "user_input" ? "user_input_request" : "approval_request",
            status:
              runtimeRequest.status === "pending"
                ? "waiting"
                : runtimeRequest.status === "resolved"
                  ? "completed"
                  : "cancelled",
            countsForRun: false,
            providerThreadId: state.thread.id,
            providerTurnId: null,
            nativeItemRef: runtimeRequest.nativeRequestRef,
            runtimeRequestId: runtimeRequest.id,
            checkpointScopeId: null,
            startedAt: runtimeRequest.createdAt,
            completedAt: runtimeRequest.resolvedAt,
          },
        });
      }
      yield* emit({
        type: "runtime_request.updated",
        driver: VIBE_PROVIDER,
        threadId: input.threadId,
        runtimeRequest,
      });
    });

    const cancelChildRequests = Effect.fnUntraced(function* (
      closed: (child: NonNullable<PendingCallback["child"]>) => boolean,
    ) {
      for (const [requestId, pending] of state.callbackByRequest) {
        if (!pending.child || !closed(pending.child)) continue;
        state.callbackByRequest.delete(requestId);
        const resolvedAt = yield* DateTime.now;
        yield* emitRequest({
          ...pending,
          runtimeRequest: { ...pending.runtimeRequest, status: "cancelled", resolvedAt },
          ...(pending.turnItem
            ? {
                turnItem: {
                  ...pending.turnItem,
                  status: "cancelled",
                  completedAt: resolvedAt,
                  updatedAt: resolvedAt,
                },
              }
            : {}),
        });
      }
    });

    /**
     * The subagent's row for work it is doing now, shown by the running turn. Undefined for
     * a session Vibe has not listed as a subagent, or when no turn can show it.
     */
    const runSubagent = Effect.fnUntraced(function* (
      sessionId: string,
      status: "running" | "waiting",
    ) {
      const turn = state.activeTurn;
      let subagent = state.subagents.get(sessionId);
      if (!subagent) {
        if (!state.thread || !turn?.run || !state.childNames.has(sessionId)) return undefined;
        subagent = {
          sessionId,
          ordinal: state.subagents.size + 1,
          run: turn.run,
          providerThreadId: state.thread.id,
          providerTurnId: turn.providerTurn.id,
          status,
          name: state.childNames.get(sessionId),
          prompt: "",
          reply: null,
          result: null,
          startedAt: yield* DateTime.now,
          completedAt: null,
          titledName: null,
          published: undefined,
          entries: new Map(),
          streaming: new Set(),
        };
        state.subagents.set(sessionId, subagent);
      } else if (!isVibeSubagentActive(subagent)) {
        // A new task for a finished subagent.
        if (state.thread && turn?.run) {
          subagent.run = turn.run;
          subagent.providerThreadId = state.thread.id;
          subagent.providerTurnId = turn.providerTurn.id;
        }
        subagent.prompt = "";
        subagent.reply = null;
        subagent.result = null;
        subagent.startedAt = yield* DateTime.now;
        subagent.completedAt = null;
      }
      subagent.status = status;
      return subagent;
    });

    const endSubagent = Effect.fnUntraced(function* (
      subagent: VibeSubagent,
      status: "completed" | "failed" | "interrupted",
      end: { readonly result?: string; readonly turnId?: string } = {},
    ) {
      const completedAt = yield* DateTime.now;
      yield* finishStreaming(subagentTarget(subagent), subagent.entries, end.turnId, completedAt);
      subagent.status = status;
      subagent.result = end.result ?? subagent.reply;
      subagent.completedAt = completedAt;
      yield* publishSubagent(subagent);
      yield* cancelChildRequests((child) => child.sessionId === subagent.sessionId);
    });

    const endActiveSubagents = Effect.fnUntraced(function* () {
      for (const subagent of state.subagents.values()) {
        if (isVibeSubagentActive(subagent)) yield* endSubagent(subagent, "interrupted");
      }
    });

    const hasActiveSubagents = () => [...state.subagents.values()].some(isVibeSubagentActive);

    /** Vibe's own interrupt leaves subagents running; only this call stops them. */
    const interruptSubagents = (client: VibeClient, sessionId: string) =>
      client
        .sessionSubagentsInterrupt({ sessionId, reason: "Interrupted by the user in T3 Code" })
        .pipe(
          Effect.tap((response) => {
            const results = asRecord(response)?.["results"];
            const failed = Array.isArray(results)
              ? results.filter((result) => asRecord(result)?.["outcome"] === "failed")
              : [];
            return failed.length === 0
              ? Effect.void
              : Effect.logWarning("Vibe could not interrupt a subagent", { failed });
          }),
        );

    /** `PublicChildSession`, as `session/childSessionUpdated` and a session's state list it. */
    const noteChildName = (summary: Record<string, unknown>, sessionId: string) => {
      // `name` is a placeholder cut from the session id until the spawn has named the child.
      const name = str(summary["agentPath"]) === undefined ? undefined : str(summary["name"]);
      state.childNames.set(sessionId, name ?? state.childNames.get(sessionId));
    };

    const onChildSummary = Effect.fnUntraced(function* (summary: Record<string, unknown>) {
      const sessionId = str(summary["id"]);
      if (!sessionId) return;
      noteChildName(summary, sessionId);
      const status = asRecord(summary["status"]);
      const type = status?.["type"];
      const subagent =
        type === "running" || type === "blocked"
          ? yield* runSubagent(sessionId, type === "blocked" ? "waiting" : "running")
          : state.subagents.get(sessionId);
      if (!subagent) return;
      subagent.name = state.childNames.get(sessionId) ?? subagent.name;
      if (isVibeSubagentActive(subagent) && type === "failed") {
        const message = str(status?.["message"]);
        yield* endSubagent(subagent, "failed", message ? { result: message } : {});
      } else if (isVibeSubagentActive(subagent) && (type === "idle" || type === "archived")) {
        // A turn's own terminal normally arrives first and says how it ended.
        yield* endSubagent(subagent, type === "idle" ? "completed" : "interrupted");
      } else yield* publishSubagent(subagent);
    });

    /** Notifications of the session's subagents, which carry their own session id. */
    const onChildNotification = Effect.fnUntraced(function* (
      childSessionId: string,
      method: string,
      record: Record<string, unknown>,
    ) {
      if (method === "turn/started") {
        const subagent = yield* runSubagent(childSessionId, "running");
        if (subagent) yield* publishSubagent(subagent);
        return;
      }
      if (isTurnTerminalNotification(method)) {
        yield* cancelChildRequests((child) => child.sessionId === childSessionId);
        const subagent = state.subagents.get(childSessionId);
        if (!subagent || !isVibeSubagentActive(subagent)) return;
        const turn = asRecord(record["turn"]);
        const status = str(turn?.["status"]) ?? method.replace("turn/", "");
        const turnId = str(turn?.["id"]);
        yield* endSubagent(
          subagent,
          status === "failed"
            ? "failed"
            : status === "interrupted" || status === "cancelled"
              ? "interrupted"
              : "completed",
          {
            ...(status === "failed" ? { result: vibeTurnFailure(turn?.["error"]).message } : {}),
            ...(turnId ? { turnId } : {}),
          },
        );
        return;
      }
      if (method === "history/entryAdded") {
        const entry = asRecord(record["entry"]);
        const entryId = str(entry?.["id"]);
        if (!entry || !entryId) return;
        const task = entry["type"] === "message" && entry["role"] === "user";
        const known = state.subagents.get(childSessionId);
        const subagent = known && !task ? known : yield* runSubagent(childSessionId, "running");
        if (!subagent) return;
        if (task) subagent.prompt ||= entryText(entry);
        yield* publishSubagent(subagent);
        subagent.entries.set(entryId, entry);
        yield* projectHistoryEntry(entry, entryId, subagentTarget(subagent));
        return;
      }
      if (method !== "history/entryUpdated") return;
      const entryId = str(record["entryId"]);
      const patch = Array.isArray(record["patch"]) ? record["patch"] : [];
      if (
        patch.some((operation) => {
          const change = asRecord(operation);
          return change?.["path"] === "/generationStatus" && change["value"] === "completed";
        })
      ) {
        yield* cancelChildRequests(
          (child) => child.sessionId === childSessionId && child.entryId === entryId,
        );
      }
      const subagent = state.subagents.get(childSessionId);
      const stored = entryId === undefined ? undefined : subagent?.entries.get(entryId);
      if (!subagent || !entryId || !stored) return;
      const patched = applyVibeHistoryPatch(stored, patch);
      subagent.entries.set(entryId, patched);
      yield* projectHistoryEntry(patched, entryId, subagentTarget(subagent));
    });

    // Translate app-server notifications into V2 projection events.
    const onNotification = Effect.fn("VibeAdapterV2.onNotification")(function* (
      method: string,
      params: unknown,
    ): Effect.fn.Return<void> {
      // Annotated: the body reaches `connection`, which is built from this handler.
      const record = asRecord(params) ?? {};
      const notificationSessionId = str(record["sessionId"]);
      const currentSessionId = sessionIdOf();
      if (
        notificationSessionId !== undefined &&
        currentSessionId !== undefined &&
        notificationSessionId !== currentSessionId
      ) {
        // A subagent numbers its events on its own sequence, so no watermark applies.
        yield* onChildNotification(notificationSessionId, method, record);
        return;
      }
      const eventId = record["eventId"];
      if (
        typeof eventId === "number" &&
        state.historyWatermark &&
        eventId <= state.historyWatermark.eventId
      ) {
        const historyEntryId =
          method === "history/entryAdded"
            ? str(asRecord(record["entry"])?.["id"])
            : method === "history/entryUpdated"
              ? str(record["entryId"])
              : undefined;
        if (historyEntryId && state.historyWatermark.entryIds?.has(historyEntryId) !== false)
          return;
      }
      if (method === "runtime/updated") {
        // Forked: this handler runs on the loop that reads the replies.
        yield* recheckRuntime().pipe(Effect.forkIn(sessionScope));
        return;
      }
      if (method === "session/childSessionUpdated") {
        const summary = asRecord(record["childSession"]);
        if (summary) yield* onChildSummary(summary);
        return;
      }
      if (method === "turn/started") {
        const turn = asRecord(record["turn"]);
        const nativeTurnId = str(turn?.["id"]);
        if (!nativeTurnId || !state.thread) return;
        const providerTurnId = idAllocator.derive.providerTurn({
          driver: VIBE_PROVIDER,
          nativeTurnId,
        });
        if (state.observedTurns.has(nativeTurnId) || state.stoppedTurnId === nativeTurnId) return;
        const active = state.activeTurn;
        // Vibe starts a goal's next turn on its own: it joins the run that was held for it.
        const held = !state.goalStopped && active?.hold ? { ...active, hold: active.hold } : null;
        const run = held ? held.run : state.startingRun;
        if (!held) state.startingRun = undefined;
        const sessionId = sessionIdOf();
        // No run owns this goal turn, so nothing would show it or answer what it asks.
        if (run === undefined && (state.goalStopped || goalActive()) && sessionId !== undefined) {
          state.stoppedTurnId = nativeTurnId;
          // Forked: this handler runs on the loop that reads both replies.
          yield* pauseGoal().pipe(
            Effect.andThen(
              Effect.suspend(() =>
                connection.client.turnInterrupt({ sessionId, expectedTurnId: nativeTurnId }),
              ),
            ),
            Effect.ignoreCause({ log: true }),
            Effect.forkIn(sessionScope),
          );
          return;
        }
        let ordinal = held
          ? held.providerTurn.ordinal + 1
          : (run?.providerTurnOrdinal ?? state.turnOrdinals.get(nativeTurnId));
        if (ordinal === undefined) {
          ordinal = 1;
          for (const assigned of state.turnOrdinals.values())
            ordinal = Math.max(ordinal, assigned + 1);
        }
        state.turnOrdinals.set(nativeTurnId, ordinal);
        const providerTurn: OrchestrationV2ProviderTurn = {
          id: providerTurnId,
          providerThreadId: state.thread.id,
          nodeId:
            run?.rootNodeId ?? state.thread.ownerNodeId ?? NodeId.make(`vibe-root-${nativeTurnId}`),
          runAttemptId: run?.runAttemptId ?? null,
          nativeTurnRef: nativeRef(nativeTurnId),
          ordinal,
          status: "running",
          startedAt: entryTime(turn ?? {}, "startedAt") ?? (yield* DateTime.now),
          completedAt: null,
        };
        state.activeTurn = {
          providerTurn,
          nativeTurnId,
          run,
          runOrdinal: run?.ordinal ?? state.thread.lastRunOrdinal ?? 1,
          baseline: state.tokenTotals,
          ...(held
            ? {
                earlierTurnIds: [...(held.earlierTurnIds ?? []), held.hold.completedTurn.id],
                goalTurn: true,
              }
            : {}),
        };
        state.observedTurns.set(nativeTurnId, providerTurn);
        if (held) {
          yield* emit({
            type: "provider_turn.updated",
            driver: VIBE_PROVIDER,
            providerTurn: held.hold.completedTurn,
          });
          yield* Deferred.succeed(held.hold.next, undefined);
        }
        yield* updateThread({ status: "active" });
        yield* emit({
          type: "provider_turn.updated",
          driver: VIBE_PROVIDER,
          providerTurn,
        });
        yield* flushNotices();
        return;
      }
      // Neither names a session or ends a turn: a turn's own terminal reports its failure.
      if (method === "warning" || method === "error") {
        const notice = asRecord(record[method]);
        const code = str(notice?.["code"]);
        const message = redactProviderFailureText(str(notice?.["message"]) ?? "").slice(0, 2_000);
        if (!message) return;
        // Vibe asks its clients to show a failed integration once.
        if (code === "integrations_unavailable") {
          if (state.shownIntegrationWarnings.has(message)) return;
          state.shownIntegrationWarnings.add(message);
        }
        state.pendingNotices.push({
          message,
          // Vibe codes a notice by its level when it has no code of its own.
          level:
            method === "error" || code === "error"
              ? "error"
              : code === "info" || code === "hook_message"
                ? "info"
                : "warning",
        });
        if (state.pendingNotices.length > 20) state.pendingNotices.shift();
        yield* flushNotices();
        return;
      }
      // The open response already holds what an older goal change did.
      const beforeOpen = (id: unknown) =>
        typeof id === "number" &&
        state.historyWatermark !== undefined &&
        id <= state.historyWatermark.eventId;
      if (method === "session/updated") {
        const patched = beforeOpen(eventId) ? null : patchVibeGoal(state.goal, record["patch"]);
        if (patched) yield* applyGoal(patched.goal);
        return;
      }
      // Vibe sends the retry's attempt and delay in a snapshot, then `turn/retrying`.
      if (method === "session/snapshot") {
        const snapshot = asRecord(record["state"]);
        const session = asRecord(snapshot?.["session"]);
        if (session && !beforeOpen(eventId ?? snapshot?.["eventId"]))
          yield* applyGoal(session["goal"]);
        const retrying = asRecord(snapshot?.["retrying"]);
        // An adapter restart's row outlives the snapshot's retry state, which speaks
        // only for Vibe's own model requests.
        yield* retrying ? showRetry(retrying) : settleRetry("completed", "vibe");
        return;
      }
      if (method === "turn/retrying") {
        if (!state.activeTurn?.retry) yield* showRetry(record);
        return;
      }
      if (isTurnTerminalNotification(method)) {
        const turn = asRecord(record["turn"]);
        const nativeTurnId = str(turn?.["id"]);
        if (!nativeTurnId || !state.activeTurn || !state.thread) return;
        if (state.activeTurn.nativeTurnId !== nativeTurnId) return;
        const { providerTurn, runOrdinal } = state.activeTurn;
        const providerTurnId = providerTurn.id;
        const completedAt = entryTime(turn ?? {}, "completedAt") ?? (yield* DateTime.now);
        yield* finishStreaming(
          rootTarget(input.threadId),
          state.entries,
          nativeTurnId,
          completedAt,
        );
        const status = str(turn?.["status"]) ?? method.replace("turn/", "");
        // A user-cancelled turn is its own terminal status, not a failure.
        const terminalStatus =
          status === "failed"
            ? "failed"
            : status === "cancelled"
              ? "cancelled"
              : status === "interrupted"
                ? "interrupted"
                : "completed";
        const turnTokenUsage = vibeTurnTokenUsage(
          state.activeTurn.baseline,
          state.tokenTotals,
          terminalStatus === "completed" ? "complete" : "partial",
          turnUsedSubagents(nativeTurnId),
        );
        // A failed turn keeps its retry for the failure row to replace.
        if (terminalStatus !== "failed") yield* settleRetry(terminalStatus);
        const endedTurn = state.activeTurn;
        const completedTurn = {
          ...providerTurn,
          status: terminalStatus,
          completedAt,
          ...(turnTokenUsage ? { turnTokenUsage } : {}),
        } satisfies OrchestrationV2ProviderTurn;
        state.observedTurns.set(nativeTurnId, completedTurn);
        state.lastTurnId = nativeTurnId;
        // Vibe settles the goal before it reports the turn, so an active one has a turn to come.
        const goalContinues =
          terminalStatus === "completed" &&
          endedTurn.run !== undefined &&
          !isLocalTurn(providerTurn) &&
          goalActive();
        if (!goalContinues)
          yield* emit({
            type: "provider_turn.updated",
            driver: VIBE_PROVIDER,
            providerTurn: completedTurn,
          });
        for (const [requestId, { runtimeRequest }] of state.callbackByRequest) {
          if (runtimeRequest.providerTurnId !== providerTurnId) continue;
          state.callbackByRequest.delete(requestId);
          // The ingestor cancels questions and their timeline cards together.
          if (runtimeRequest.kind === "user_input") continue;
          yield* emit({
            type: "runtime_request.updated",
            driver: VIBE_PROVIDER,
            threadId: input.threadId,
            runtimeRequest: {
              ...runtimeRequest,
              status: "cancelled",
              resolvedAt: yield* DateTime.now,
            },
          });
        }
        if (goalContinues) {
          const hold = { completedTurn, next: yield* Deferred.make<void>(), pending: false };
          state.activeTurn = { ...endedTurn, hold };
          yield* awaitGoalTurn(hold);
          // A compaction in the turn took T3's instructions with it. Forked: this handler
          // runs on the loop that reads the reply.
          const goalSessionId = sessionIdOf();
          if (goalSessionId !== undefined)
            yield* deliverGoalInstructions(goalSessionId).pipe(Effect.forkIn(sessionScope));
          return;
        }
        // A goal turn Vibe started has no input to replay, so a transient failure
        // resumes the goal instead: Vibe starts its next continuation, which joins
        // this run. The hold reports the failure if that turn never comes.
        if (terminalStatus === "failed" && endedTurn.goalTurn && !state.goalStopped) {
          const transientFailure = vibeTurnFailure(turn?.["error"]);
          if (transientFailure.retryable === true) {
            const hold: GoalHold = {
              completedTurn,
              next: yield* Deferred.make<void>(),
              pending: true,
              failure: transientFailure,
            };
            state.activeTurn = { ...endedTurn, hold };
            const goalSessionId = sessionIdOf();
            if (goalSessionId !== undefined) {
              // Forked: the loop delivering this notification also reads the reply. The
              // hold stays pending until the resume lands, so the blocked goal Vibe
              // reports for the failed turn does not settle it.
              yield* connection.client.goalSet({ sessionId: goalSessionId, status: "active" }).pipe(
                Effect.timeout("10 seconds"),
                Effect.flatMap(({ goal }) => applyGoal(goal)),
                Effect.catch((cause) =>
                  Effect.logWarning("Vibe could not resume the goal", { cause }),
                ),
                Effect.ensuring(
                  Effect.sync(() => {
                    hold.pending = false;
                  }),
                ),
                Effect.forkIn(sessionScope),
              );
            } else {
              hold.pending = false;
            }
            yield* awaitGoalTurn(hold);
            return;
          }
        }
        // A transient model failure restarts the turn, so the run stays open.
        if (terminalStatus === "failed") {
          const transientFailure = vibeTurnFailure(turn?.["error"]);
          // Only the adapter's own restarts spend the budget. A row Vibe shows for its
          // own in-turn retries is not one of them, and a restarted turn that ran for a
          // while made progress, so its failure starts the budget again.
          const previous =
            endedTurn.retry?.source === "adapter" ? endedTurn.retry.retry.attempt : 0;
          const startedAt = endedTurn.providerTurn.startedAt;
          const ranFor =
            startedAt === null
              ? 0
              : DateTime.toEpochMillis(yield* DateTime.now) - DateTime.toEpochMillis(startedAt);
          const attempt = ranFor >= Duration.toMillis(VIBE_TURN_RETRY_RESET) ? 1 : previous + 1;
          if (
            transientFailure.retryable === true &&
            endedTurn.adapterRetry !== undefined &&
            endedTurn.run !== undefined &&
            attempt <= VIBE_TURN_RETRIES
          ) {
            yield* restartFailedTurn(endedTurn, transientFailure, attempt);
            return;
          }
        }
        state.activeTurn = undefined;
        yield* updateThread({ status: "idle" });
        const providerThreadId = state.thread.id;
        const nativeSessionId = sessionIdOf();
        // T3 ends a stopped turn's subagents, so stop them in Vibe too. Forked: this
        // handler runs on the loop that reads the reply.
        if (
          (terminalStatus === "interrupted" || terminalStatus === "cancelled") &&
          !isLocalTurn(providerTurn) &&
          nativeSessionId !== undefined &&
          (hasActiveSubagents() || turnUsedSubagents(nativeTurnId))
        ) {
          yield* interruptSubagents(connection.client, nativeSessionId).pipe(
            Effect.ignoreCause({ log: true }),
            Effect.forkIn(sessionScope),
          );
        }
        if (terminalStatus !== "failed") {
          yield* emit({
            type: "turn.terminal",
            driver: VIBE_PROVIDER,
            providerThreadId,
            providerTurnId,
            runOrdinal,
            status: terminalStatus,
            failure: null,
            threadDisposition: "reusable",
          });
          return;
        }
        const error = turn?.["error"];
        const failure = vibeTurnFailure(error);
        const emitFailure = (resetAt: string | null) =>
          emit({
            type: "turn.terminal",
            driver: VIBE_PROVIDER,
            providerThreadId,
            providerTurnId,
            runOrdinal,
            failureItemOrdinal: 1,
            ...(endedTurn.retry || endedTurn.recoveredRetries
              ? { failureItemId: endedTurn.retry?.itemId ?? retryItemId(endedTurn) }
              : {}),
            ...(endedTurn.retry
              ? { retry: endedTurn.retry.retry, retryStartedAt: endedTurn.retry.startedAt }
              : {}),
            status: "failed",
            failure: resetAt === null ? failure : vibeTurnFailure(error, resetAt),
            threadDisposition: "reusable",
            // Vibe's subagents keep running when the turn that spawned them fails.
            ...(hasActiveSubagents() ? { childTurnsContinue: true as const } : {}),
          });
        const sessionId = sessionIdOf();
        if (failure.class !== "usage_limit" || sessionId === undefined) {
          yield* emitFailure(null);
          return;
        }
        // Forked: the loop delivering this notification also reads the `account/read` response.
        yield* connection.client.accountRead(sessionId).pipe(
          Effect.timeoutOption("5 seconds"),
          Effect.map((account) =>
            Option.isSome(account)
              ? vibeUsageLimitResetAt(account.value, asRecord(error)?.["code"])
              : null,
          ),
          Effect.orElseSucceed(() => null),
          Effect.flatMap(emitFailure),
          Effect.forkIn(sessionScope),
        );
        return;
      }
      // `session/updated` patches the same session counts but carries no context window.
      if (method === "session/statsUpdated") {
        const stats = asRecord(record["stats"]);
        if (!stats || !state.thread) return;
        const totals = vibeTokenTotals(
          stats["sessionPromptTokens"],
          stats["sessionCompletionTokens"],
          stats["sessionCachedTokens"],
        );
        if (totals) state.tokenTotals = totals;
        const reading = vibeContextUsage(stats["contextTokens"], record["contextWindow"]);
        const previous = state.thread.contextUsage;
        // Vibe reports 0 both for an unmeasured context and for a just compacted one, so a
        // 0 only counts once this thread has had a reading.
        const context =
          reading && (reading.usedTokens > 0 || previous)
            ? {
                ...(previous?.maxTokens === undefined ? {} : { maxTokens: previous.maxTokens }),
                ...reading,
              }
            : undefined;
        if (context) yield* updateThread({ contextUsage: context });
        const active = state.activeTurn;
        // A rewound turn has left `observedTurns`, so it is not reported on again.
        const nativeTurnId = active?.nativeTurnId ?? state.lastTurnId;
        const turn = nativeTurnId ? state.observedTurns.get(nativeTurnId) : undefined;
        const turnTokenUsage =
          active &&
          vibeTurnTokenUsage(
            active.baseline,
            totals,
            "partial",
            turnUsedSubagents(active.nativeTurnId),
          );
        if (!nativeTurnId || !turn || (!context && !turnTokenUsage)) return;
        const updated: OrchestrationV2ProviderTurn = {
          ...turn,
          ...(context
            ? { tokenUsage: { ...context, updatedAt: DateTime.formatIso(yield* DateTime.now) } }
            : {}),
          ...(turnTokenUsage ? { turnTokenUsage } : {}),
        };
        if (active) state.activeTurn = { ...active, providerTurn: updated };
        state.observedTurns.set(nativeTurnId, updated);
        yield* emit({
          type: "provider_turn.updated",
          driver: VIBE_PROVIDER,
          providerTurn: updated,
        });
        return;
      }
      if (method === "history/entryAdded") {
        const entry = asRecord(record["entry"]);
        if (!entry || !state.thread) return;
        const nativeItemId = str(entry["id"]) ?? `${method}:${yield* random.uuidV4()}`;
        state.entries.set(nativeItemId, entry);
        noteCompaction(nativeItemId, entry);
        yield* projectHistoryEntry(entry, nativeItemId, rootTarget(input.threadId));
        return;
      }
      if (method === "history/entryUpdated") {
        // Updates carry `entryId` + a JSON patch, not the full entry: apply the patch to the stored entry.
        const entryId = str(record["entryId"]);
        const stored = entryId !== undefined ? state.entries.get(entryId) : undefined;
        if (!entryId || !stored || !state.thread) return;
        const patch = Array.isArray(record["patch"]) ? record["patch"] : [];
        const patched = applyVibeHistoryPatch(stored, patch);
        state.entries.set(entryId, patched);
        noteCompaction(entryId, patched);
        yield* projectHistoryEntry(patched, entryId, rootTarget(input.threadId));
        return;
      }
    });
    const recoverNotification = Effect.fn("VibeAdapterV2.recoverNotification")(function* (
      sessionId: string,
      method: string,
      params: unknown,
    ) {
      const record = asRecord(params);
      const activeTurn = state.activeTurn;
      const childSessionId = str(record?.["sessionId"]);
      if (record && childSessionId !== undefined && childSessionId !== sessionId) {
        return yield* onChildNotification(childSessionId, method, record);
      }
      if (record?.["sessionId"] !== sessionId) return;
      // With or without a turn: its subagents run on under whatever Vibe reloaded.
      if (method === "runtime/updated") return yield* onNotification(method, params);
      if (!activeTurn) return;
      if (isTurnTerminalNotification(method)) return yield* onNotification(method, params);
      if (method === "history/entryAdded") {
        if (asRecord(record["entry"])?.["turnId"] === activeTurn.nativeTurnId) {
          yield* onNotification(method, params);
        }
      } else if (method === "history/entryUpdated") {
        const entryId = str(record["entryId"]);
        if (entryId && state.entries.get(entryId)?.["turnId"] === activeTurn.nativeTurnId) {
          yield* onNotification(method, params);
        }
      }
    });

    const receiveNotification = (method: string, params: unknown) =>
      Effect.suspend(() => {
        const projection = onNotification(method, params);
        if (!state.adoptingThread) return projection;
        state.adoptingThread.push({
          replay: projection,
          recover: (sessionId) => recoverNotification(sessionId, method, params),
        });
        return Effect.void;
      });

    // Approvals and structured questions arrive as the `callback/call` server request:
    // surface them as a live runtime request, ack the call, and answer later via `callback/result`.
    const fileSystem = yield* FileSystem.FileSystem;
    const projectCallback = Effect.fn("VibeAdapterV2.projectCallback")(function* (
      callback: NonNullable<ReturnType<typeof vibeCallback>>,
    ) {
      const { callbackId, entryId, kind, prompt, questions, sessionId, turnId } = callback;
      // Vibe also sends what its subagents ask. A subagent can outlive the turn that
      // spawned it, so its request belongs to the thread and to no turn.
      const child =
        sessionId !== undefined && sessionId !== sessionIdOf() ? { sessionId, entryId } : undefined;
      const turn = child ? undefined : state.activeTurn;
      const childName = child && state.childNames.get(child.sessionId);
      const asked = childName && prompt ? `${childName}: ${prompt}` : prompt;
      if (
        (!child && turnId !== undefined && turnId !== turn?.nativeTurnId) ||
        [...state.callbackByRequest.values()].some((request) => request.callbackId === callbackId)
      )
        return;
      const requestId = yield* idAllocator.allocate
        .runtimeRequest({
          driver: VIBE_PROVIDER,
          ...(turn !== undefined ? { providerTurnId: turn.providerTurn.id } : {}),
          nativeRequestId: callbackId,
        })
        .pipe(Effect.orElseSucceed(() => undefined));
      if (requestId === undefined) return;
      const createdAt = yield* DateTime.now;
      const nodeId = child
        ? idAllocator.derive.approvalNode({ requestId })
        : (turn?.providerTurn.nodeId ?? NodeId.make(`vibe-request-${requestId}`));
      const itemBase = {
        id: idAllocator.derive.turnItemFromProviderItem({
          driver: VIBE_PROVIDER,
          nativeItemId: callbackId,
        }),
        threadId: input.threadId,
        runId: turn?.run?.runId ?? null,
        nodeId: child ? nodeId : (turn?.providerTurn.nodeId ?? null),
        providerThreadId: state.thread?.id ?? null,
        providerTurnId: turn?.providerTurn.id ?? null,
        nativeItemRef: nativeRef(callbackId),
        parentItemId: null,
        ordinal: 0,
        status: "waiting" as const,
        title: null,
        startedAt: createdAt,
        completedAt: null,
        updatedAt: createdAt,
        requestId,
      };
      // A subagent's tool call is not in the parent timeline, so say what it asks for.
      const turnItem: PendingCallback["turnItem"] =
        kind === "user_input"
          ? { ...itemBase, type: "user_input_request", questions }
          : child
            ? {
                ...itemBase,
                type: "approval_request",
                requestKind: kind,
                ...(asked === undefined ? {} : { prompt: asked }),
              }
            : undefined;
      const pending: PendingCallback = {
        callbackId,
        runtimeRequest: {
          id: requestId,
          nodeId,
          providerTurnId: turn?.providerTurn.id ?? null,
          nativeRequestRef: nativeRef(callbackId),
          kind,
          status: "pending",
          responseCapability: { type: "live", providerSessionId },
          createdAt,
          resolvedAt: null,
        },
        ...(turnItem ? { turnItem } : {}),
        ...(child ? { child } : {}),
      };
      state.callbackByRequest.set(requestId, pending);
      yield* emitRequest(pending);
    });

    const onServerRequest = Effect.fn("VibeAdapterV2.onServerRequest")(function* (
      client: VibeClient,
      method: string,
      params: unknown,
    ) {
      // Advertised client tools get matching handlers: serve file read/write from the session checkout.
      if (method === "clientTool/readTextFile" || method === "clientTool/writeTextFile") {
        if (state.planMode && method === "clientTool/writeTextFile") {
          return yield* new VibeAppServerError.VibeAppServerRequestError({
            method,
            code: "permission_denied",
            detail: "Vibe Plan mode cannot write files.",
          });
        }
        const record = asRecord(params) ?? {};
        const filePath = str(record["path"]);
        if (!filePath) {
          return yield* new VibeAppServerError.VibeAppServerRequestError({
            method,
            code: "invalid_params",
            detail: "path is required",
          });
        }
        // Confine reads/writes to the session checkout: resolve and reject paths outside it.
        const outsideWorkspace = () =>
          new VibeAppServerError.VibeAppServerRequestError({
            method,
            code: "invalid_params",
            detail: "path is outside the workspace",
          });
        const root = yield* fileSystem
          .realPath(cwd)
          .pipe(Effect.orElseSucceed(() => path.resolve(cwd)));
        const absolute = path.resolve(root, filePath);
        const isInside = (candidate: string) => {
          const relative = path.relative(root, candidate);
          return !relative.startsWith("..") && !path.isAbsolute(relative);
        };
        if (!isInside(absolute)) {
          return yield* outsideWorkspace();
        }
        // Canonicalize the parent directory so a symlinked ancestor cannot redirect the I/O
        // outside the checkout, then contain-check the canonical target. The canonical path is
        // what gets read/written, so the check and the I/O cannot diverge.
        const parent = yield* fileSystem
          .realPath(path.dirname(absolute))
          .pipe(Effect.orElseSucceed(() => path.dirname(absolute)));
        const candidate = path.join(parent, path.basename(absolute));
        const resolvedOption = yield* Effect.option(fileSystem.realPath(candidate));
        const resolved = Option.getOrElse(resolvedOption, () => candidate);
        // A dangling symlink at the final component resolves nowhere: reject it explicitly.
        const linkOption = yield* Effect.option(fileSystem.readLink(candidate));
        if (Option.isSome(linkOption) && Option.isNone(resolvedOption)) {
          return yield* new VibeAppServerError.VibeAppServerRequestError({
            method,
            code: "invalid_params",
            detail: "path is a dangling symlink",
          });
        }
        if (!isInside(resolved)) {
          return yield* outsideWorkspace();
        }
        // A FIFO or device would block the protocol reader.
        const target = yield* Effect.option(fileSystem.stat(resolved));
        if (Option.isSome(target) && target.value.type !== "File") {
          return yield* new VibeAppServerError.VibeAppServerRequestError({
            method,
            code: "invalid_params",
            detail: "path is not a regular file",
          });
        }
        if (method === "clientTool/readTextFile") {
          const content = yield* fileSystem.readFileString(resolved).pipe(
            Effect.mapError(
              (cause) =>
                new VibeAppServerError.VibeAppServerRequestError({
                  method,
                  code: "internal_error",
                  detail: "read failed",
                  data: cause,
                }),
            ),
          );
          return { content };
        }
        const content = record["content"];
        if (typeof content !== "string") {
          return yield* new VibeAppServerError.VibeAppServerRequestError({
            method,
            code: "invalid_params",
            detail: "content is required",
          });
        }
        yield* fileSystem.writeFileString(resolved, content).pipe(
          Effect.mapError(
            (cause) =>
              new VibeAppServerError.VibeAppServerRequestError({
                method,
                code: "internal_error",
                detail: "write failed",
                data: cause,
              }),
          ),
        );
        return {};
      }
      if (method !== "callback/call") {
        return yield* new VibeAppServerError.VibeAppServerRequestError({
          method,
          code: "method_not_found",
          detail: `Unsupported vibe-app-server request: ${method}`,
        });
      }
      const callback = vibeCallback(params);
      if (!callback) return refuseVibeCallback(params);
      const projection = projectCallback(callback);
      const callbackSessionId = callback.sessionId ?? sessionIdOf();
      if (state.adoptingThread) {
        if (!callbackSessionId) return refuseVibeCallback(params);
        state.adoptingThread.push({
          replay: projection,
          cancel: client
            .callbackResult({
              sessionId: callbackSessionId,
              callbackId: callback.callbackId,
              result:
                callback.kind === "user_input"
                  ? vibeQuestionResult([], {}, true)
                  : { type: "approval", decision: { type: "cancel_turn" } },
            })
            .pipe(
              Effect.timeoutOption("2 seconds"),
              Effect.map(Option.isSome),
              Effect.orElseSucceed(() => false),
              Effect.interruptible,
            ),
        });
      } else yield* projection;
      return { callbackId: callback.callbackId, accepted: true };
    });

    const openConnection = Effect.fn("VibeAdapterV2.openConnection")(function* () {
      const scope = yield* Scope.fork(sessionScope);
      const client = yield* spawnClient().pipe(
        Effect.provideService(Scope.Scope, scope),
        Effect.onError(() => Scope.close(scope, Exit.void)),
      );
      const connection = {
        client,
        scope,
        closing: false,
        attachedSessionId: undefined as string | undefined,
        unreconciledSessionId: undefined as string | undefined,
        planMode: undefined as boolean | undefined,
        /** Has served a `session/start` or `session/resume`, whatever the outcome. */
        opened: false,
      };
      const acceptsEvents = () =>
        !connection.closing &&
        (connection.attachedSessionId !== undefined || state.adoptingThread !== undefined);
      yield* client.handleUnknownServerNotification((method, params) =>
        Effect.suspend(() => {
          if (acceptsEvents()) return receiveNotification(method, params);
          if (!connection.closing && connection.unreconciledSessionId !== undefined) {
            return recoverNotification(connection.unreconciledSessionId, method, params);
          }
          return Effect.void;
        }),
      );
      yield* client.handleUnknownServerRequest((method, params) =>
        Effect.suspend(() =>
          acceptsEvents()
            ? onServerRequest(client, method, params)
            : Effect.succeed<unknown>(refuseVibeCallback(params)),
        ),
      );
      yield* client.awaitTermination.pipe(
        Effect.catch((cause) =>
          connection.closing ? Effect.void : Deferred.fail(termination, protocolError(cause)),
        ),
        Effect.forkIn(scope),
      );
      return connection;
    });
    let connection = yield* openConnection().pipe(
      Effect.mapError(
        (cause) =>
          new ProviderAdapter.ProviderAdapterOpenSessionError({
            driver: VIBE_PROVIDER,
            providerSessionId: input.providerSessionId,
            cause,
          }),
      ),
    );

    const replaceConnection = Effect.fn("VibeAdapterV2.replaceConnection")(function* () {
      const old = connection;
      const next = yield* openConnection();
      old.closing = true;
      connection = next;
      // Subagents live in the old process, with no one left to answer.
      yield* cancelChildRequests(() => true);
      const nativeSessionId = old.attachedSessionId;
      if (nativeSessionId) {
        yield* old.client
          .sessionStop({ sessionId: nativeSessionId })
          .pipe(Effect.timeoutOption("2 seconds"), Effect.ignore);
      }
      yield* Scope.close(old.scope, Exit.void);
    });

    // Vibe pages newest-first and `nextCursor` points at older items, so reverse the pages.
    const readAllPages = Effect.fn("VibeAdapterV2.readAllPages")(function* <A>(
      readPage: (
        cursor: string | null,
      ) => Effect.Effect<VibePage<A>, VibeAppServerError.VibeAppServerError>,
    ) {
      const pages: Array<ReadonlyArray<A>> = [];
      const seen = new Set<string>();
      let cursor: string | null = null;
      do {
        const page: VibePage<A> = yield* Effect.mapError(readPage(cursor), protocolError);
        pages.push(page.items);
        cursor = page.nextCursor ?? null;
        if (cursor !== null) {
          if (seen.has(cursor))
            return yield* protocolError("Vibe history pagination repeated a cursor.");
          seen.add(cursor);
        }
      } while (cursor !== null);
      return pages.reverse().flat();
    });

    const readAllHistoryEntries = Effect.fn("VibeAdapterV2.readAllHistoryEntries")(function* (
      nativeSessionId: string,
    ) {
      const items = yield* readAllPages((cursor) =>
        connection.client.sessionHistoryList({ sessionId: nativeSessionId, limit: 500, cursor }),
      );
      return items.flatMap((item) => {
        const entry = asRecord(item);
        return entry ? [entry] : [];
      });
    });

    /**
     * Settles what an opened session no longer runs. A subagent Vibe still has gets the
     * history it wrote meanwhile; one it cannot list or read is reported as lost.
     */
    const restoreSubagents = Effect.fnUntraced(function* (children: ReadonlyArray<unknown>) {
      const listed = new Map<string, Record<string, unknown>>();
      for (const child of children) {
        const summary = asRecord(child);
        const sessionId = str(summary?.["id"]);
        if (!summary || !sessionId) continue;
        listed.set(sessionId, summary);
        noteChildName(summary, sessionId);
      }
      for (const subagent of state.subagents.values()) {
        if (!isVibeSubagentActive(subagent)) continue;
        const status = asRecord(listed.get(subagent.sessionId)?.["status"]);
        const type = status?.["type"];
        if (type === "running" || type === "blocked") continue;
        const history = listed.has(subagent.sessionId)
          ? yield* Effect.option(readAllHistoryEntries(subagent.sessionId))
          : Option.none();
        if (Option.isNone(history)) {
          yield* endSubagent(subagent, "failed", {
            result: "Vibe could not restore this subagent.",
          });
          continue;
        }
        for (const entry of history.value) {
          const entryId = str(entry["id"]);
          if (!entryId) continue;
          subagent.entries.set(entryId, entry);
          yield* projectHistoryEntry(entry, entryId, subagentTarget(subagent));
        }
        const message = type === "failed" ? str(status?.["message"]) : undefined;
        // Vibe no longer runs it and its turn's end never arrived.
        yield* endSubagent(
          subagent,
          type === "failed" ? "failed" : "interrupted",
          message ? { result: message } : {},
        );
      }
    });

    const retainedTurnIds = (
      history: ReadonlyArray<Record<string, unknown>>,
      turns: ReadonlyArray<VibeAppServer.PublicTurn>,
    ) => {
      const ids = new Set<string>();
      for (const entry of history) {
        const id = str(entry["turnId"]);
        if (id) ids.add(id);
      }
      for (const turn of turns) ids.add(turn.id);
      return [...ids];
    };

    const trackedTerminalTurn = (turns: ReadonlyArray<VibeAppServer.PublicTurn>) =>
      turns.find(
        (turn) =>
          turn.id === state.activeTurn?.nativeTurnId &&
          (turn.status === "completed" ||
            turn.status === "failed" ||
            turn.status === "interrupted" ||
            turn.status === "cancelled"),
      );

    const recoverFailedAdoption = Effect.fn("VibeAdapterV2.recoverFailedAdoption")(function* (
      sessionId: string,
      adoption: ThreadAdoption,
    ) {
      const activeTurn = state.activeTurn;
      const snapshot = adoption.snapshot;
      if (activeTurn && snapshot?.watermark !== undefined) {
        const entryIds = new Set<string>();
        state.historyWatermark = { eventId: snapshot.watermark, entryIds };
        for (const item of snapshot.state.history ?? []) {
          const entry = asRecord(item);
          const entryId = str(entry?.["id"]);
          if (!entryId || entry?.["turnId"] !== activeTurn.nativeTurnId) continue;
          entryIds.add(entryId);
          state.entries.set(entryId, entry);
          yield* projectHistoryEntry(entry, entryId, rootTarget(input.threadId));
        }
      }
      for (const event of adoption.notifications) yield* event.recover?.(sessionId) ?? Effect.void;
      const settled = trackedTerminalTurn(snapshot?.state.turns ?? []);
      // Still listened to afterwards: Vibe holds it, and its subagents may be running.
      if (settled) yield* onNotification("turn/completed", { sessionId, turn: settled });
      state.adoptingThread = undefined;
    });

    /** Ends a session Vibe cannot run as the thread asks, a turn it carried on included. */
    const closeRefused = Effect.fnUntraced(function* (
      nativeThreadId: string,
      providerThreadId: ProviderThreadId,
      refusal: string,
    ) {
      const detail = `Vibe could not apply this thread's permission mode or folder, so T3 Code closed the session instead of running it: ${refusal}`;
      // Nothing may keep running under what Vibe holds.
      const failed = connection;
      failed.closing = true;
      failed.attachedSessionId = undefined;
      failed.unreconciledSessionId = undefined;
      yield* cancelChildRequests(() => true);
      yield* failed.client
        .sessionStop({ sessionId: nativeThreadId })
        .pipe(Effect.timeoutOption("2 seconds"), Effect.ignore);
      yield* Scope.close(failed.scope, Exit.void);
      yield* endActiveSubagents();
      if (state.activeTurn) {
        yield* onNotification("turn/failed", {
          turn: {
            id: state.activeTurn.nativeTurnId,
            status: "failed",
            error: { message: detail },
          },
        });
      }
      // "In use" keeps orchestration from falling back to a fresh native session.
      return yield* new ProviderAdapter.ProviderAdapterThreadInUseError({
        driver: VIBE_PROVIDER,
        providerThreadId,
        detail,
        cause: refusal,
      });
    });

    /** For an app server too old to end a left turn while resuming. */
    const stopTurnLeftRunning = (sessionId: string, turnId: string) =>
      connection.client
        .turnInterrupt({ sessionId, expectedTurnId: turnId })
        .pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Vibe could not stop the turn a restart left running", { cause }),
          ),
        );

    /** Why the session may not run a thread that asks for `agent`, if it may not. */
    const runtimeRefusal = Effect.fnUntraced(function* (
      sessionId: string,
      runtime: typeof VibeAppServer.AgentUpdateResult.Type.runtime,
      agent: { readonly agent: string; readonly enabledTools?: ReadonlyArray<string> },
    ) {
      const running = (runtime.activeApprovalPolicy ?? runtime.activeAgent).name;
      if (running !== agent.agent) return `it kept the "${running}" approval policy`;
      // `bypass_tool_permissions` in config.toml applies under every policy.
      if (agent.agent !== "auto-approve" && runtime.bypassToolPermissions) {
        return VIBE_BYPASS_REFUSAL;
      }
      // Only Plan mode names its tools.
      if (agent.enabledTools) {
        const { config } = yield* connection.client.configEffectiveRead(sessionId);
        const tools = config.enabled_tools;
        // An agent's own list replaces T3's, and an empty one allows every tool.
        if (tools.length === 0 || tools.some((tool) => !agent.enabledTools?.includes(tool))) {
          return "its agent or organization config replaces the tools Plan mode allows (enabled_tools)";
        }
      }
      return undefined;
    });

    const refusalDetail = (cause: VibeAppServerError.VibeAppServerError) =>
      Effect.succeed(cause._tag === "VibeAppServerRequestError" ? cause.detail : cause.message);

    const ensureNativeThread = Effect.fn("VibeAdapterV2.ensureThread")(function* (
      ensureInput: ProviderAdapter.ProviderAdapterV2EnsureThreadInput,
      adoption: ThreadAdoption,
    ) {
      const planMode = ensureInput.runtimePolicy.interactionMode === "plan";
      if (
        connection.closing ||
        (connection.planMode !== undefined && planMode !== connection.planMode)
      ) {
        if (connection.attachedSessionId !== undefined && (state.activeTurn || state.startingRun)) {
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: VIBE_PROVIDER,
            detail: "Let the active Vibe turn finish before switching interaction mode.",
            reason: "previous_turn_active",
          });
        }
        // The new server would end the subagents' turns; a closing one has already lost them.
        // "In use" keeps orchestration from falling back to a fresh native session.
        if (
          !connection.closing &&
          connection.attachedSessionId !== undefined &&
          state.thread &&
          hasActiveSubagents()
        ) {
          return yield* new ProviderAdapter.ProviderAdapterThreadInUseError({
            driver: VIBE_PROVIDER,
            providerThreadId: state.thread.id,
            detail:
              "Vibe subagents are still running. Wait for them to finish, or stop them, before switching to or from Plan mode.",
            cause: "Vibe cannot change interaction mode without a new app server.",
          });
        }
        yield* replaceConnection();
      }
      const agent = vibeAgentForRuntimeMode(
        ensureInput.runtimePolicy.runtimeMode,
        ensureInput.runtimePolicy.interactionMode,
      );
      const threadCwd = ensureInput.runtimePolicy.cwd ?? cwd;
      const nativeId = ensureInput.existingProviderThread?.nativeThreadRef?.nativeId ?? undefined;
      const mcpSession = yield* mcpSessions.read(ensureInput.threadId);
      // No `worktree`: T3 already owns the checkout, so Vibe runs in place at `cwd`. Vibe
      // rejects `worktree` on resume, and `existing` fails outside linked worktrees.
      const agentConfig = {
        mcpServers: planMode ? [] : vibeMcpServers(mcpSession),
        cwd: threadCwd,
        // Goals need a session that is not headless, which also lets Vibe start scheduled
        // prompts. No T3 run would own those, so the model gets no tool to schedule one.
        disabledTools: ["cron"],
        // Trust only gates Vibe's own persisted workspace list; turns run tools either way,
        // and T3 owns the approval flow, so never write the user's trust file.
        trustWorkspace: false,
        ...agent,
        // Vibe's session-wide bypass would outlast a switch to a policy that asks.
        autoApprove: false,
      };
      // A resume keeps the folder the session saved, so a thread that changed worktrees has
      // to move it first. Resolved, as Vibe saves it.
      const wantedCwd = yield* fileSystem
        .realPath(threadCwd)
        .pipe(Effect.orElseSucceed(() => threadCwd));
      const isElsewhere = (saved: string | null | undefined) =>
        Boolean(saved) && saved !== threadCwd && saved !== wantedCwd;
      let savedCwd: string | null | undefined;
      // A session can carry prompts scheduled elsewhere (`/loop` in the Vibe CLI). It opens
      // headless so they do not fire, which also leaves it without goals.
      const hasScheduledPrompts = Effect.fn("VibeAdapterV2.hasScheduledPrompts")(
        function* (client: VibeClient, sessionId: string) {
          const { state } = yield* client.sessionRead({ sessionId, history: null, turns: null });
          savedCwd = state.session.cwd;
          if ((state.session.loops?.length ?? 0) > 0) return true;
          // A subagent keeps its own, which fire too once its root opens. Only the listing
          // of a parent's sessions names them.
          const children = yield* readAllPages((cursor) =>
            client.sessionList({
              parentSessionId: sessionId,
              includeArchived: true,
              limit: 500,
              cursor,
            }),
          );
          return children.some((child) => (child.loops?.length ?? 0) > 0);
        },
        // Unknown counts as scheduled.
        Effect.catch((cause) =>
          Effect.as(Effect.logWarning("Vibe scheduled prompts could not be read", { cause }), true),
        ),
      );
      // A turn this session is not following was left by a stopped process, and orchestration
      // has already closed its run: carried on, it would refuse every later message.
      const interruptLeftTurn =
        nativeId !== undefined && !(state.activeTurn && nativeId === sessionIdOf());
      const reused = connection.opened;
      /** The app server is too old to end a left turn on resume, so it is stopped after. */
      let stopLeftTurn = false;
      const resume = (
        sessionId: string,
        target: typeof connection,
        headless: boolean,
        interrupt: boolean,
      ) => {
        // A move can have replaced the process `open` marked.
        target.opened = true;
        target.planMode = planMode;
        return target.client.sessionResume({
          sessionId,
          agentConfig: { ...agentConfig, headless },
          historyLimit: 500,
          ...(interrupt ? { interruptLeftTurn: true } : {}),
        });
      };
      const moveSavedSession = Effect.fnUntraced(function* (sessionId: string) {
        const move = () => connection.client.sessionRelocate({ sessionId, cwd: wantedCwd });
        // Vibe will not move a closed session still holding a turn a stopped process left.
        yield* move().pipe(
          Effect.catchIf(
            (cause) =>
              interruptLeftTurn &&
              connection.attachedSessionId !== sessionId &&
              // A process that served an open can hold the session unattached, its
              // subagents still running.
              !(reused && hasActiveSubagents()) &&
              isVibeSessionBusy(cause),
            () =>
              Effect.gen(function* () {
                // Headless, so the resume that ends the turn starts nothing.
                yield* resume(sessionId, connection, true, true).pipe(
                  Effect.catchIf(
                    (cause) => vibeRefusesField(cause, "interruptLeftTurn"),
                    () =>
                      resume(sessionId, connection, true, false).pipe(
                        Effect.flatMap((opened) => {
                          const left = opened.state.turns?.find(
                            (turn) => turn.status === "in_progress",
                          );
                          return left ? stopTurnLeftRunning(sessionId, left.id) : Effect.void;
                        }),
                      ),
                  ),
                );
                const moved = yield* Effect.exit(move());
                // Moving an open session drops the resume's tools and MCP, so the thread
                // resumes it on a new process.
                const settled = connection;
                settled.closing = true;
                yield* settled.client
                  .sessionStop({ sessionId })
                  .pipe(Effect.timeoutOption("2 seconds"), Effect.ignore);
                yield* replaceConnection();
                adoption.notifications.length = 0;
                return yield* moved;
              }),
          ),
        );
      });
      const open = Effect.suspend(() => {
        const target = connection;
        target.opened = true;
        target.planMode = planMode;
        const request = nativeId
          ? hasScheduledPrompts(target.client, nativeId).pipe(
              // Before the resume: moving an open session drops the resume's tools and MCP.
              Effect.tap(() => (isElsewhere(savedCwd) ? moveSavedSession(nativeId) : Effect.void)),
              // `connection`, not `target`: the move can have replaced the process.
              Effect.flatMap((headless) =>
                resume(nativeId, connection, headless, interruptLeftTurn).pipe(
                  Effect.catchIf(
                    (cause) => vibeRefusesField(cause, "interruptLeftTurn"),
                    () => {
                      stopLeftTurn = true;
                      return resume(nativeId, connection, headless, false);
                    },
                  ),
                ),
              ),
            )
          : target.client.sessionStart({
              agentConfig: { ...agentConfig, headless: false },
              ...(ensureInput.title ? { title: ensureInput.title } : {}),
              ...(ensureInput.modelSelection.model
                ? {
                    model: resolveVibeModelId(ensureInput.modelSelection.model),
                    sessionOnly: true,
                  }
                : {}),
              ...(getModelSelectionStringOptionValue(ensureInput.modelSelection, "thinking") !==
              undefined
                ? {
                    reasoningEffort: getModelSelectionStringOptionValue(
                      ensureInput.modelSelection,
                      "thinking",
                    ),
                  }
                : {}),
            });
        return request.pipe(
          Effect.tapError((cause) =>
            Effect.sync(() => {
              if (cause._tag !== "VibeAppServerRequestError" || cause.code === "terminated") {
                const previousSessionId = target.attachedSessionId ?? target.unreconciledSessionId;
                target.attachedSessionId = undefined;
                target.unreconciledSessionId =
                  cause._tag === "VibeAppServerProtocolError" && nativeId === previousSessionId
                    ? previousSessionId
                    : undefined;
              }
            }),
          ),
        );
      });
      const started = yield* open.pipe(
        // A server can outlive its binary on disk and then refuse every open, so give a
        // reused one a single fresh process. Only an answered refusal is replayed: it
        // created nothing. A tracked turn lives in the old process and keeps it.
        Effect.catchIf(
          (cause): cause is VibeAppServerError.VibeAppServerRequestError =>
            reused &&
            state.activeTurn === undefined &&
            cause._tag === "VibeAppServerRequestError" &&
            cause.code !== "terminated",
          (cause) =>
            Effect.gen(function* () {
              // Subagents live in the old process too. "In use" keeps orchestration from
              // falling back to a fresh native session.
              if (state.thread && hasActiveSubagents()) {
                return yield* new ProviderAdapter.ProviderAdapterThreadInUseError({
                  driver: VIBE_PROVIDER,
                  providerThreadId: state.thread.id,
                  detail: `Vibe subagents are still running, and Vibe refused to reopen the session: ${cause.detail}. Wait for them to finish, or stop them, then try again.`,
                  cause,
                });
              }
              yield* replaceConnection();
              // Whatever the old process sent has nowhere left to be answered.
              adoption.notifications.length = 0;
              return yield* open;
            }),
        ),
        Effect.mapError((cause) =>
          cause._tag === "ProviderAdapterProtocolError" ||
          cause._tag === "ProviderAdapterThreadInUseError"
            ? cause
            : protocolError(cause),
        ),
      );
      const nativeThreadId = started.state.session.id;
      // A tracked turn belongs to the session that ran it. Under another session no
      // notification can settle it, and it would refuse every later turn.
      if (state.activeTurn && nativeThreadId !== sessionIdOf()) state.activeTurn = undefined;
      // A saved session reopens with the approval policy it saved, whatever the resume asked
      // for, so it is set and read back before any turn.
      const settle = Effect.gen(function* () {
        const openedCwd = started.state.session.cwd;
        if (nativeId && isElsewhere(openedCwd)) return `it opened in "${openedCwd}"`;
        const { runtime } = yield* connection.client.sessionAgentUpdate({
          sessionId: nativeThreadId,
          agentName: agent.agent,
        });
        return yield* runtimeRefusal(nativeThreadId, runtime, agent);
      });
      const refusal = yield* settle.pipe(Effect.catch(refusalDetail));
      if (refusal !== undefined) {
        adoption.notifications.length = 0;
        return yield* closeRefused(
          nativeThreadId,
          ensureInput.existingProviderThread?.id ??
            idAllocator.derive.providerThread({
              driver: VIBE_PROVIDER,
              providerInstanceId: options.instanceId,
              nativeThreadId,
            }),
          refusal,
        );
      }
      // Vibe runs these now, even if the rest of the open fails.
      state.planMode = planMode;
      state.approvalPolicy = agent.agent;
      const attached = connection;
      attached.attachedSessionId = undefined;
      // A same-session resume can settle the tracked turn while its history is unavailable.
      attached.unreconciledSessionId =
        nativeId && nativeThreadId === sessionIdOf() ? nativeThreadId : undefined;
      const watermark = started.state.eventId ?? started.lastEventId;
      if (attached.unreconciledSessionId !== undefined) {
        adoption.snapshot = { state: started.state, watermark };
      }
      const retainedHistory = nativeId ? yield* readAllHistoryEntries(nativeThreadId) : [];
      const nativeTurns = started.state.turns ?? [];
      state.turnOrdinals = new Map(
        retainedTurnIds(retainedHistory, nativeTurns).map((id, index) => [id, index + 1]),
      );
      const updatedAt = yield* DateTime.now;
      const thread: OrchestrationV2ProviderThread = {
        ...(ensureInput.existingProviderThread ?? {
          id: idAllocator.derive.providerThread({
            driver: VIBE_PROVIDER,
            providerInstanceId: options.instanceId,
            nativeThreadId,
          }),
          driver: VIBE_PROVIDER,
          ownerNodeId: null,
          nativeConversationHeadRef: null,
          firstRunOrdinal: null,
          lastRunOrdinal: null,
          handoffIds: [],
          forkedFrom: null,
          createdAt: updatedAt,
        }),
        providerInstanceId: options.instanceId,
        providerSessionId,
        appThreadId: ensureInput.threadId,
        nativeThreadRef: nativeRef(nativeThreadId),
        status: state.activeTurn ? "active" : "idle",
        goal: vibeProviderGoal(started.state.session.goal),
        updatedAt,
      };
      const runningTurn = nativeTurns.find((turn) => turn.status === "in_progress");
      const trackedTurnId =
        nativeThreadId === sessionIdOf() ? state.activeTurn?.nativeTurnId : undefined;
      // The open response's history and event watermark describe the same instant.
      state.historyWatermark = watermark === undefined ? undefined : { eventId: watermark };
      state.entries.clear();
      state.streamingEntries.clear();
      state.reasoningEmittedLength.clear();
      for (const item of started.state.history ?? []) {
        const entry = asRecord(item);
        const entryId = str(entry?.["id"]);
        if (!entryId || !entry) continue;
        state.entries.set(entryId, entry);
        noteCompaction(entryId, entry);
        if (entry["generationStatus"] === "in_progress") state.streamingEntries.add(entryId);
      }
      const spent = started.state.session.tokenUsage;
      // Vibe leaves `tokenUsage` null until a session has billed something.
      state.tokenTotals = spent
        ? vibeTokenTotals(spent.inputTokens, spent.outputTokens, spent.cachedInputTokens)
        : vibeTokenTotals(0, 0, 0);
      state.thread = thread;
      yield* emit({
        type: "provider_thread.updated",
        driver: VIBE_PROVIDER,
        providerThread: thread,
      });
      yield* applyGoal(started.state.session.goal);
      if (trackedTurnId !== undefined) {
        for (const [entryId, entry] of state.entries) {
          if (entry["turnId"] === trackedTurnId) {
            yield* projectHistoryEntry(entry, entryId, rootTarget(ensureInput.threadId));
          }
        }
      }
      if (runningTurn && stopLeftTurn) {
        // The announcement is still buffered, and following it would refuse the next message.
        state.stoppedTurnId = runningTurn.id;
        yield* stopTurnLeftRunning(nativeThreadId, runningTurn.id);
      }
      if (runningTurn && !interruptLeftTurn) {
        yield* onNotification("turn/started", { sessionId: nativeThreadId, turn: runningTurn });
      }
      let replayed = 0;
      for (const event of adoption.notifications) {
        yield* event.replay;
        replayed++;
      }
      const settledTurn = trackedTerminalTurn(nativeTurns);
      if (settledTurn) {
        yield* onNotification("turn/completed", { sessionId: nativeThreadId, turn: settledTurn });
        // Settling the snapshot can suspend while the reader buffers more events.
        for (; replayed < adoption.notifications.length; replayed++) {
          yield* adoption.notifications[replayed]!.replay;
        }
      }
      attached.attachedSessionId = nativeThreadId;
      attached.unreconciledSessionId = undefined;
      state.adoptingThread = undefined;
      yield* restoreSubagents(started.state.childSessions ?? []);
      return state.thread ?? thread;
    });

    const turnInputLock = yield* Semaphore.make(1);

    /**
     * Vibe reloads its config by itself, after a skill folder change or at a turn's end, and
     * can then run turns of its own under it. The notification only prompts a fresh read:
     * one sent while the session was opening can predate the policy T3 set.
     */
    const recheckRuntime = Effect.fnUntraced(
      function* (): Effect.fn.Return<void, ProviderAdapter.ProviderAdapterThreadInUseError> {
        const sessionId = connection.attachedSessionId ?? connection.unreconciledSessionId;
        const policy = state.approvalPolicy;
        // Full access asks for no prompts anyway.
        if (connection.closing || !state.thread || sessionId === undefined) return;
        if (policy === undefined || policy === "auto-approve") return;
        const agent = state.planMode
          ? vibeAgentForRuntimeMode("approval-required", "plan")
          : { agent: policy };
        const refusal = yield* connection.client.runtimeRead(sessionId).pipe(
          Effect.flatMap(({ runtime }) => runtimeRefusal(sessionId, runtime, agent)),
          Effect.catch(refusalDetail),
        );
        if (refusal === undefined) return;
        // A saved active goal would carry on at the next resume.
        if (goalActive() || state.activeTurn?.hold) yield* pauseGoal();
        return yield* closeRefused(sessionId, state.thread.id, refusal);
      },
      turnInputLock.withPermits(1),
      Effect.ignoreCause({ log: true }),
    );

    const adoptThread: ProviderAdapter.ProviderAdapterV2SessionRuntime["ensureThread"] = (
      ensureInput,
    ) =>
      Effect.suspend(() => {
        const adoption: ThreadAdoption = { notifications: [] };
        state.adoptingThread = adoption.notifications;
        const before = connection;
        return ensureNativeThread(ensureInput, adoption).pipe(
          Effect.onError(() => {
            return Effect.gen(function* () {
              // The old process took its subagents with it, and no open will restore them.
              if (connection !== before) yield* endActiveSubagents();
              if (connection.attachedSessionId !== undefined) {
                for (const event of adoption.notifications) yield* event.replay;
                state.adoptingThread = undefined;
                return;
              }
              const sessionId = connection.unreconciledSessionId;
              if (sessionId !== undefined) yield* recoverFailedAdoption(sessionId, adoption);
              state.adoptingThread = undefined;
              const outcomes = yield* Effect.forEach(
                adoption.notifications,
                (event) => event.cancel ?? Effect.succeed(true),
                { concurrency: "unbounded" },
              );
              if (outcomes.some((settled) => !settled)) {
                const failed = connection;
                failed.closing = true;
                yield* Scope.close(failed.scope, Exit.void);
              }
            });
          }),
          Effect.ensuring(
            Effect.sync(() => {
              state.adoptingThread = undefined;
            }),
          ),
        );
      });

    const ensureThread: ProviderAdapter.ProviderAdapterV2SessionRuntime["ensureThread"] = (
      ensureInput,
    ) =>
      turnInputLock
        .withPermits(1)(adoptThread(ensureInput))
        .pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterEnsureThreadError({
                driver: VIBE_PROVIDER,
                threadId: ensureInput.threadId,
                cause,
              }),
          ),
        );

    const resumeThread: ProviderAdapter.ProviderAdapterV2SessionRuntime["resumeThread"] = (
      resumeInput,
    ) =>
      turnInputLock
        .withPermits(1)(
          adoptThread({
            threadId: resumeInput.threadId ?? input.threadId,
            modelSelection: resumeInput.modelSelection ?? input.modelSelection,
            runtimePolicy: resumeInput.runtimePolicy ?? input.runtimePolicy,
            providerSessionId,
            existingProviderThread: resumeInput.providerThread,
          }),
        )
        .pipe(
          Effect.mapError((cause) =>
            cause._tag === "ProviderAdapterThreadInUseError"
              ? cause
              : cause._tag === "ProviderAdapterProtocolError" && isVibeSessionBusy(cause.cause)
                ? new ProviderAdapter.ProviderAdapterThreadInUseError({
                    driver: VIBE_PROVIDER,
                    providerThreadId: resumeInput.providerThread.id,
                    detail: VIBE_THREAD_IN_USE_MESSAGE,
                    cause,
                  })
                : new ProviderAdapter.ProviderAdapterResumeThreadError({
                    driver: VIBE_PROVIDER,
                    providerSessionId,
                    providerThreadId: resumeInput.providerThread.id,
                    cause,
                  }),
          ),
        );

    /** Every attachment is named by its saved path; images Vibe can see are also sent inline. */
    const attachmentContent = Effect.fn("VibeAdapterV2.attachmentContent")(function* (
      text: string,
      attachments: ReadonlyArray<ChatAttachment>,
    ) {
      const images = yield* Effect.forEach(
        attachments.filter(isProviderNativeImageAttachment),
        (attachment) =>
          Effect.gen(function* () {
            const unreadable = (cause?: unknown) =>
              new ProviderAdapter.ProviderAdapterProtocolError({
                driver: VIBE_PROVIDER,
                detail: "Vibe could not read the attached image.",
                reason: "attachment_unreadable",
                ...(cause === undefined ? {} : { cause }),
              });
            const attachmentPath = host.resolveAttachmentPath(attachment);
            if (attachmentPath === null) return yield* unreadable();
            const bytes = yield* fileSystem
              .readFile(attachmentPath)
              .pipe(Effect.mapError(unreadable));
            return {
              type: "image",
              attachment: {
                source: { kind: "inline", data: Buffer.from(bytes).toString("base64") },
                alias: attachment.name,
                mimeType: attachment.mimeType,
              },
            };
          }),
      );
      return {
        text: yield* providerMessageTextWithAttachmentPaths({
          text,
          attachments,
          resolveAttachmentPath: host.resolveAttachmentPath,
          resolveExtractedTextPath: host.resolveExtractedTextPath,
        }),
        images,
      };
    });

    const withSkillInvocations = (sessionId: string, text: string) =>
      // Without a currency sign there is no mention to look up.
      !/\p{Sc}/u.test(text)
        ? Effect.succeed(text)
        : connection.client.skillsList({ sessionId }).pipe(
            Effect.map(({ skills }) => vibeSkillPrompt(text, vibeProviderSkills(skills))),
            // The message still goes, with the mention as the user wrote it.
            Effect.catch((cause) =>
              Effect.as(Effect.logWarning("Vibe skills could not be listed", { cause }), text),
            ),
          );

    /** The native session a new turn runs in, attached and with nothing else running. */
    const idleSessionFor = Effect.fnUntraced(function* (
      turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
    ) {
      if (
        connection.attachedSessionId === undefined ||
        (turnInput.runtimePolicy.interactionMode === "plan") !== state.planMode ||
        vibeAgentForRuntimeMode(
          turnInput.runtimePolicy.runtimeMode,
          turnInput.runtimePolicy.interactionMode,
        ).agent !== state.approvalPolicy
      ) {
        yield* adoptThread({
          threadId: turnInput.threadId,
          existingProviderThread: turnInput.providerThread,
          runtimePolicy: turnInput.runtimePolicy,
          modelSelection: turnInput.modelSelection,
        });
      }
      if (state.activeTurn || state.startingRun) {
        return yield* new ProviderAdapter.ProviderAdapterProtocolError({
          driver: VIBE_PROVIDER,
          detail: "Wait for the active Vibe turn to finish before starting another.",
          reason: "previous_turn_active",
        });
      }
      const nativeSessionId = connection.attachedSessionId;
      if (nativeSessionId === undefined) {
        return yield* new ProviderAdapter.ProviderAdapterProtocolError({
          driver: VIBE_PROVIDER,
          detail: "No Mistral Vibe session owns this thread.",
        });
      }
      state.goalStopped = false;
      return nativeSessionId;
    });

    const turnStartError = (
      turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
      cause: unknown,
    ) =>
      new ProviderAdapter.ProviderAdapterTurnStartError({
        driver: VIBE_PROVIDER,
        threadId: turnInput.threadId,
        providerThreadId: turnInput.providerThread.id,
        runId: turnInput.runId,
        cause,
      });

    const writeModel = Effect.fnUntraced(function* (
      turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
      nativeSessionId: string,
    ) {
      const modelAlias = resolveVibeModelId(turnInput.modelSelection.model);
      const modelWriteRejected = (cause: unknown) =>
        turnStartError(turnInput, vibeModelWriteError(modelAlias, cause));
      const modelWrite = yield* connection.client
        .configModelWrite({
          sessionId: nativeSessionId,
          modelAlias,
          reasoningEffort: getModelSelectionStringOptionValue(turnInput.modelSelection, "thinking"),
          sessionOnly: true,
        })
        .pipe(Effect.mapError(modelWriteRejected));
      if (state.approvalPolicy !== "auto-approve" && modelWrite.runtime?.bypassToolPermissions) {
        return yield* closeRefused(
          nativeSessionId,
          turnInput.providerThread.id,
          VIBE_BYPASS_REFUSAL,
        );
      }
      if (modelWrite.rejected || modelWrite.failures?.length) {
        return yield* modelWriteRejected(
          new VibeAppServerError.VibeAppServerRequestError({
            method: "config/model/write",
            code: "rejected",
            detail:
              [modelWrite.reason, ...(modelWrite.failures ?? [])].filter(Boolean).join("; ") ||
              "The model change was not applied.",
          }),
        );
      }
    });

    /**
     * Restarts a turn Vibe ended on a transient model failure. The same input entry
     * starts the new turn, which joins the run as its next provider turn, and the row
     * the user watches is the one Vibe's own retries use. The failed turn stays active
     * until the restart takes its place, so no other turn can start in between.
     */
    const restartFailedTurn = Effect.fnUntraced(function* (
      endedTurn: ActiveTurn,
      failure: OrchestrationV2ProviderFailure,
      attempt: number,
    ) {
      const input = endedTurn.adapterRetry;
      if (input === undefined) return;
      const row: RetryRow = {
        retry: {
          attempt,
          maxAttempts: VIBE_TURN_RETRIES,
          retryDelayMs: Duration.toMillis(vibeTurnRetryDelay(attempt)),
        },
        failure,
        startedAt: endedTurn.retry?.startedAt ?? (yield* DateTime.now),
        source: "adapter",
        itemId: input.itemId,
      };
      const settled = yield* Deferred.make<void>();
      const retry: AdapterTurnRetry = {
        ...input,
        phase: "waiting",
        interrupted: false,
        settled,
      };
      // The restart replays the input to the session that took the failed turn; a session
      // replaced in between would answer it as a message it has never seen.
      const nativeSessionId = sessionIdOf();
      state.activeTurn = { ...endedTurn, retry: row, adapterRetry: retry };
      yield* emitRetry(endedTurn, row, "running");
      yield* Effect.gen(function* () {
        yield* Effect.sleep(vibeTurnRetryDelay(attempt));
        if (
          retry.interrupted ||
          nativeSessionId === undefined ||
          sessionIdOf() !== nativeSessionId ||
          state.activeTurn?.adapterRetry !== retry
        )
          return;
        retry.phase = "sending";
        state.startingRun = {
          ...endedTurn.run!,
          providerTurnOrdinal: endedTurn.providerTurn.ordinal + 1,
        };
        const started = yield* Effect.exit(
          connection.client.turnStart({
            sessionId: nativeSessionId,
            clientUserMessageId: retry.clientUserMessageId,
            ...(retry.userDisplayContent === undefined
              ? {}
              : { userDisplayContent: retry.userDisplayContent }),
            message: [...retry.message],
          }),
        );
        if (Exit.isSuccess(started)) {
          yield* onNotification("turn/started", {
            sessionId: nativeSessionId,
            turn: started.value.turn,
          });
          const restarted = state.activeTurn;
          if (restarted !== undefined && restarted.nativeTurnId === started.value.turn.id) {
            retry.phase = "started";
            state.activeTurn = {
              ...restarted,
              retry: row,
              adapterRetry: retry,
              earlierTurnIds: [...(restarted.earlierTurnIds ?? []), endedTurn.providerTurn.id],
            };
          }
          return;
        }
        // The restart could not start, so the run fails with the failure it answered to.
        state.startingRun = undefined;
        state.activeTurn = undefined;
        if (state.thread === undefined) return;
        const providerThreadId = state.thread.id;
        yield* updateThread({ status: "idle" });
        yield* emit({
          type: "turn.terminal",
          driver: VIBE_PROVIDER,
          providerThreadId,
          providerTurnId: endedTurn.providerTurn.id,
          runOrdinal: endedTurn.runOrdinal,
          failureItemOrdinal: 1,
          failureItemId: row.itemId,
          retry: row.retry,
          retryStartedAt: row.startedAt,
          status: "failed",
          failure,
          threadDisposition: "reusable",
        });
      }).pipe(
        // An interrupt waits on this once the restart is in the air.
        Effect.ensuring(Deferred.succeed(settled, undefined).pipe(Effect.ignore)),
        Effect.forkIn(sessionScope, { startImmediately: true }),
      );
    });

    /** Both ways to open a turn take turns at the session and report a start failure. */
    const openingTurn = <A, E, R>(
      effect: Effect.Effect<A, E, R>,
      turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
    ) =>
      effect.pipe(
        turnInputLock.withPermits(1),
        Effect.mapError((cause) =>
          isTurnStartError(cause) ? cause : turnStartError(turnInput, cause),
        ),
      );

    const startTurn: ProviderAdapter.ProviderAdapterV2SessionRuntime["startTurn"] = Effect.fn(
      "VibeAdapterV2.startTurn",
    )(function* (turnInput) {
      const goalCommand = parseGoalCommand(turnInput.message);
      if (goalCommand !== null) return yield* runGoalCommand(turnInput, goalCommand);
      const nativeSessionId = yield* idleSessionFor(turnInput);
      const content = yield* attachmentContent(
        yield* withSkillInvocations(
          nativeSessionId,
          turnInput.resume ? ProviderAdapter.RESUME_PROMPT : turnInput.message.text,
        ),
        turnInput.message.attachments,
      );
      yield* writeModel(turnInput, nativeSessionId);
      const instructions = yield* t3Instructions(turnInput.threadId, turnInput);
      const promptText = t3OrchestrationPrompt({ prompt: content.text, ...instructions.owed });
      state.startingRun = runIdentity(turnInput);
      const { turn } = yield* connection.client
        .turnStart({
          sessionId: nativeSessionId,
          clientUserMessageId: turnInput.message.messageId,
          ...(turnInput.resume ? { userDisplayContent: VIBE_RESUME_DISPLAY_CONTENT } : {}),
          message: [{ type: "text", text: promptText }, ...content.images],
        })
        .pipe(
          Effect.mapError(protocolError),
          Effect.onError(() =>
            Effect.sync(() => {
              state.startingRun = undefined;
            }),
          ),
        );
      // Vibe already runs the turn, so finish projecting it even if this start is interrupted.
      yield* Effect.uninterruptible(
        onNotification("turn/started", { sessionId: nativeSessionId, turn }),
      );
      yield* instructions.delivered;
      // The input a transient model failure replays: Vibe binds a restart to the same
      // history entry, so the turn it starts continues the run rather than repeating it.
      const started = state.activeTurn;
      if (started !== undefined && started.run !== undefined) {
        state.activeTurn = {
          ...started,
          adapterRetry: {
            clientUserMessageId: turnInput.message.messageId,
            ...(turnInput.resume ? { userDisplayContent: VIBE_RESUME_DISPLAY_CONTENT } : {}),
            message: [{ type: "text", text: promptText }, ...content.images],
            itemId: retryItemId(started),
            phase: "started",
            interrupted: false,
          },
        };
      }
    }, openingTurn);

    /** Opens a provider turn for a command T3 runs itself, which Vibe has no turn for. */
    const beginLocalTurn = Effect.fnUntraced(function* (
      turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
      nativeTurnId: string,
      extra: { readonly interruptCompaction?: Effect.Effect<void> } = {},
    ) {
      const providerTurn: OrchestrationV2ProviderTurn = {
        id: idAllocator.derive.providerTurn({ driver: VIBE_PROVIDER, nativeTurnId }),
        providerThreadId: turnInput.providerThread.id,
        nodeId: turnInput.rootNodeId,
        runAttemptId: turnInput.attemptId,
        nativeTurnRef: { ...nativeRef(nativeTurnId), strength: "weak" },
        ordinal: turnInput.providerTurnOrdinal,
        status: "running",
        startedAt: yield* DateTime.now,
        completedAt: null,
      };
      state.activeTurn = {
        providerTurn,
        nativeTurnId,
        run: runIdentity(turnInput),
        runOrdinal: turnInput.runOrdinal,
        baseline: state.tokenTotals,
        ...extra,
      };
      state.observedTurns.set(nativeTurnId, providerTurn);
      state.turnOrdinals.set(nativeTurnId, turnInput.providerTurnOrdinal);
      yield* updateThread({ status: "active" });
      yield* emit({ type: "provider_turn.updated", driver: VIBE_PROVIDER, providerTurn });
      yield* flushNotices();
      return providerTurn;
    });

    /** `/goal` goes to Vibe's `goal/*` calls, never to the model as a prompt. */
    const runGoalCommand = Effect.fnUntraced(function* (
      turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
      command: OrchestrationV2GoalCommand,
    ) {
      const sessionId = yield* idleSessionFor(turnInput);
      const continues = command.type === "set" || command.type === "resume";
      // The goal's turns run on whatever the session runs on.
      if (continues) yield* writeModel(turnInput, sessionId);
      const current = (yield* connection.client
        .goalGet(sessionId)
        .pipe(Effect.mapError(protocolError))).goal;
      const goalId = str(asRecord(current)?.["goalId"]);
      const missing = command.type !== "set" && goalId === undefined;
      if (continues && !missing) yield* deliverGoalInstructions(sessionId);

      const nativeTurnId = `${GOAL_TURN_PREFIX}${turnInput.attemptId}`;
      const providerTurn = yield* beginLocalTurn(turnInput, nativeTurnId);
      // Held before the request: Vibe can start the goal's turn as soon as it answers.
      const hold: GoalHold | undefined =
        continues && !missing
          ? {
              completedTurn: {
                ...providerTurn,
                status: "completed",
                completedAt: providerTurn.startedAt,
              },
              next: yield* Deferred.make<void>(),
              pending: true,
            }
          : undefined;
      if (hold && state.activeTurn) state.activeTurn = { ...state.activeTurn, hold };

      const request: Effect.Effect<unknown, VibeAppServerError.VibeAppServerError> =
        command.type === "show" || missing
          ? Effect.succeed(current)
          : command.type === "clear"
            ? connection.client
                .goalClear({ sessionId, expectedGoalId: goalId! })
                .pipe(Effect.as(undefined))
            : connection.client
                .goalSet(
                  command.type === "set"
                    ? { sessionId, objective: command.objective, status: "active", replace: true }
                    : { sessionId, status: command.type === "pause" ? "paused" : "active" },
                )
                .pipe(Effect.map(({ goal }) => goal));
      const outcome = yield* Effect.result(request);
      // Vibe's goal turn has taken the run over, and its notifications are newer.
      if (state.activeTurn?.nativeTurnId !== nativeTurnId) return;
      if (Result.isFailure(outcome)) {
        state.activeTurn = { ...state.activeTurn, hold: undefined };
        const error = outcome.failure;
        yield* onNotification("turn/failed", {
          turn: {
            id: nativeTurnId,
            status: "failed",
            error:
              error._tag === "VibeAppServerRequestError"
                ? { code: error.code, message: error.detail }
                : { message: error.message },
          },
        });
        return;
      }
      yield* applyGoal(outcome.success);
      const goal = vibeProviderGoal(outcome.success);
      const reply = missing
        ? "No goal is set."
        : command.type === "show" && goal
          ? describeVibeGoal(goal)
          : undefined;
      if (reply !== undefined) {
        yield* projectHistoryEntry(
          { type: "message", role: "assistant", content: [{ type: "text", text: reply }] },
          nativeTurnId,
          rootTarget(turnInput.threadId),
        );
      }
      if (hold && goal?.status === "active") {
        hold.pending = false;
        yield* awaitGoalTurn(hold);
        return;
      }
      state.activeTurn = { ...state.activeTurn, hold: undefined };
      yield* onNotification("turn/completed", {
        turn: { id: nativeTurnId, status: "completed" },
      });
    });

    const compactThread = Effect.fn("VibeAdapterV2.compactThread")(function* (
      turnInput: ProviderAdapter.ProviderAdapterV2TurnInput,
    ) {
      const nativeSessionId = yield* idleSessionFor(turnInput);
      yield* writeModel(turnInput, nativeSessionId);
      const nativeTurnId = `${COMPACT_TURN_PREFIX}${turnInput.attemptId}`;
      const providerTurn: OrchestrationV2ProviderTurn = yield* beginLocalTurn(
        turnInput,
        nativeTurnId,
        {
          // `end` is declared below, with the rows it closes.
          interruptCompaction: Effect.suspend(() => end("interrupted")),
        },
      );
      const { startedAt } = providerTurn;
      const nativeItemId = `compaction:${providerTurn.id}`;
      const emitRow = Effect.fnUntraced(function* (
        status: "running" | "completed" | "failed" | "interrupted",
        summary?: string,
      ) {
        const now = yield* DateTime.now;
        const completedAt = status === "running" ? null : now;
        yield* emitItemNode(rootTarget(turnInput.threadId), {
          nativeItemId,
          kind: "system",
          status,
          startedAt,
          completedAt,
        });
        yield* emit({
          type: "turn_item.updated",
          driver: VIBE_PROVIDER,
          turnItem: {
            id: idAllocator.derive.turnItemFromProviderItem({
              driver: VIBE_PROVIDER,
              nativeItemId,
            }),
            threadId: turnInput.threadId,
            runId: turnInput.runId,
            nodeId: idAllocator.derive.nodeFromProviderItem({
              driver: VIBE_PROVIDER,
              nativeItemId,
            }),
            providerThreadId: providerTurn.providerThreadId,
            providerTurnId: providerTurn.id,
            nativeItemRef: nativeRef(nativeItemId),
            parentItemId: null,
            ordinal: 0,
            status,
            title: null,
            startedAt,
            completedAt,
            updatedAt: now,
            type: "compaction",
            driver: VIBE_PROVIDER,
            ...(summary ? { summary: summary.slice(0, 8_000) } : {}),
          },
        });
      });
      let ended = false;
      const end = Effect.fnUntraced(function* (
        status: "completed" | "failed" | "interrupted",
        result: { readonly summary?: string; readonly error?: unknown } = {},
      ): Effect.fn.Return<void> {
        if (ended || state.activeTurn?.nativeTurnId !== nativeTurnId) return;
        ended = true;
        yield* emitRow(status, result.summary);
        yield* onNotification(`turn/${status}`, {
          turn: { id: nativeTurnId, status, error: result.error },
        });
      });
      yield* emitRow("running");
      // Forked: the reply waits for the whole compaction, and Stop must stay reachable.
      yield* connection.client.sessionCompact(nativeSessionId).pipe(
        Effect.matchEffect({
          onFailure: (error) =>
            end("failed", {
              error:
                error._tag === "VibeAppServerRequestError"
                  ? { code: error.code, message: error.detail }
                  : { message: error.message },
            }),
          onSuccess: ({ summary }) => end("completed", { summary }),
        }),
        Effect.forkIn(sessionScope),
      );
    }, openingTurn);

    const steerTurn: ProviderAdapter.ProviderAdapterV2SessionRuntime["steerTurn"] = Effect.fn(
      "VibeAdapterV2.steerTurn",
    )(function* (steerInput) {
      const nativeSessionId = sessionIdOf();
      if (!nativeSessionId) {
        return yield* new ProviderAdapter.ProviderAdapterSteerRunUnsupportedError({
          driver: VIBE_PROVIDER,
          providerThreadId: steerInput.providerThread.id,
        });
      }
      // Declined, so orchestration queues the message instead of failing it.
      const declined = new ProviderAdapter.ProviderAdapterSteerDeclinedError({
        driver: VIBE_PROVIDER,
        providerThreadId: steerInput.providerThread.id,
        providerTurnId: steerInput.providerTurnId,
      });
      let activeTurn = state.activeTurn;
      if (!isRunTurn(activeTurn, steerInput.providerTurnId) || activeTurn.interruptCompaction) {
        return yield* declined;
      }
      if (activeTurn.hold) {
        // Between two goal turns: wait for the next rather than queue behind the whole goal.
        yield* Deferred.await(activeTurn.hold.next).pipe(
          Effect.timeoutOption(VIBE_GOAL_STEER_WAIT),
        );
        activeTurn = state.activeTurn;
        if (!isRunTurn(activeTurn, steerInput.providerTurnId) || activeTurn.hold) {
          return yield* declined;
        }
      }
      const content = yield* attachmentContent(
        yield* withSkillInvocations(nativeSessionId, steerInput.message.text),
        steerInput.message.attachments,
      );
      yield* Effect.mapError(
        connection.client.turnSteer({
          sessionId: nativeSessionId,
          clientUserMessageId: steerInput.message.messageId,
          expectedTurnId: activeTurn.nativeTurnId,
          message: [{ type: "text", text: content.text }, ...content.images],
        }),
        (cause) =>
          isVibeTurnGone(cause) ||
          (cause._tag === "VibeAppServerRequestError" && cause.code === "not_steerable")
            ? declined
            : protocolError(cause),
      );
    });

    const interruptTurn: ProviderAdapter.ProviderAdapterV2SessionRuntime["interruptTurn"] =
      Effect.fn("VibeAdapterV2.interruptTurn")(function* (interruptInput) {
        const nativeSessionId = sessionIdOf();
        if (!nativeSessionId) {
          return yield* new ProviderAdapter.ProviderAdapterSessionStoppedError({
            driver: VIBE_PROVIDER,
          });
        }
        let activeTurn = state.activeTurn;
        if (!activeTurn) {
          // Stop on a finished turn is for the subagents it left running.
          if (hasActiveSubagents()) {
            yield* Effect.mapError(
              interruptSubagents(connection.client, nativeSessionId),
              protocolError,
            );
          }
          return;
        }
        if (!isRunTurn(activeTurn, interruptInput.providerTurnId)) {
          if (interruptInput.requestRuntimeRestart) return;
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: VIBE_PROVIDER,
            detail: "The Vibe turn to stop is no longer active.",
          });
        }
        const restart = activeTurn.adapterRetry;
        if (restart !== undefined && restart.phase !== "started") {
          // The failed turn is gone. A restart still waiting never runs; one already
          // sending starts a turn this interrupt stops once it lands.
          restart.interrupted = true;
          if (restart.phase === "waiting") {
            const row = activeTurn.retry;
            state.activeTurn = undefined;
            if (state.thread !== undefined) {
              const providerThreadId = state.thread.id;
              yield* updateThread({ status: "idle" });
              if (row !== undefined) yield* emitRetry(activeTurn, row, "interrupted");
              if (hasActiveSubagents())
                yield* interruptSubagents(connection.client, nativeSessionId).pipe(
                  Effect.ignoreCause({ log: true }),
                  Effect.forkIn(sessionScope),
                );
              yield* emit({
                type: "turn.terminal",
                driver: VIBE_PROVIDER,
                providerThreadId,
                providerTurnId: activeTurn.providerTurn.id,
                runOrdinal: activeTurn.runOrdinal,
                status: "interrupted",
                failure: null,
                threadDisposition: "reusable",
              });
            }
            return;
          }
          yield* Deferred.await(restart.settled!);
          const restarted = state.activeTurn;
          if (restarted === undefined || restarted.adapterRetry?.phase !== "started") {
            // The restart failed and settled the run on its own.
            return;
          }
          activeTurn = restarted;
        }
        if (activeTurn.interruptCompaction) {
          // Vibe has no call that stops a compaction, but a stopped process abandons it.
          yield* turnInputLock.withPermits(1)(
            Effect.andThen(activeTurn.interruptCompaction, replaceConnection()),
          );
          yield* endActiveSubagents();
          return;
        }
        const pausing = activeTurn.hold !== undefined || goalActive();
        if (pausing) {
          // Pausing is what keeps the next turn from starting, so it comes first: Vibe may
          // already have ended this one.
          yield* pauseGoal();
          // What Vibe sent ahead of its reply is handled by now, a turn's end included.
          const paused = state.activeTurn;
          if (!paused || paused.hold) {
            if (paused?.hold) yield* settleGoalHold(paused.hold, "interrupted");
            if (hasActiveSubagents()) {
              yield* Effect.mapError(
                interruptSubagents(connection.client, nativeSessionId),
                protocolError,
              );
            }
            return;
          }
        }
        yield* connection.client
          .turnInterrupt({
            sessionId: nativeSessionId,
            expectedTurnId: activeTurn.nativeTurnId,
          })
          .pipe(
            // The turn ended on its own, and with the goal paused nothing follows it. Its
            // end reads as completed, so its subagents are stopped here.
            Effect.catchIf(
              (cause) => pausing && isVibeTurnGone(cause),
              () =>
                hasActiveSubagents()
                  ? interruptSubagents(connection.client, nativeSessionId)
                  : Effect.void,
            ),
            Effect.mapError(protocolError),
          );
      });

    const respondToRuntimeRequest: ProviderAdapter.ProviderAdapterV2SessionRuntime["respondToRuntimeRequest"] =
      Effect.fn("VibeAdapterV2.respondToRuntimeRequest")(function* (responseInput) {
        const nativeSessionId = sessionIdOf();
        if (!nativeSessionId) {
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: VIBE_PROVIDER,
            detail: "No Mistral Vibe session owns this runtime request.",
          });
        }
        const pending = state.callbackByRequest.get(responseInput.requestId);
        if (!pending) {
          return yield* new ProviderAdapter.ProviderAdapterProtocolError({
            driver: VIBE_PROVIDER,
            detail: "The Vibe runtime request is no longer pending.",
          });
        }
        const { callbackId, runtimeRequest } = pending;
        const requestKind = runtimeRequest.kind;
        // An answer-only response (no decision) on a user_input callback must still deliver the
        // answers; defaulting to cancel here would discard them.
        const decision =
          responseInput.decision ?? (requestKind === "user_input" ? undefined : "cancel");
        // vibe-app-server CallbackOutput contract: approvals and user input have distinct envelopes.
        const output =
          requestKind === "user_input"
            ? vibeQuestionResult(
                pending.turnItem?.type === "user_input_request" ? pending.turnItem.questions : [],
                responseInput.answers ?? {},
                decision === "cancel",
              )
            : {
                type: "approval" as const,
                decision: {
                  type: (decision === "accept"
                    ? "approve"
                    : decision === "acceptForSession"
                      ? "approve_for_session"
                      : decision === "acceptAlways"
                        ? "approve_permanently"
                        : decision === "decline"
                          ? "deny"
                          : "cancel_turn") as string,
                },
                ...(responseInput.feedback ? { feedback: responseInput.feedback } : {}),
              };
        // Vibe closes a request before it replies to the answer. Claim it first, so that
        // close, or the turn ending, is not recorded as a cancel.
        state.callbackByRequest.delete(responseInput.requestId);
        const answeredOn = connection;
        yield* answeredOn.client
          .callbackResult({
            sessionId: pending.child?.sessionId ?? nativeSessionId,
            callbackId,
            result: output,
          })
          .pipe(
            Effect.mapError(protocolError),
            Effect.onError(() =>
              Effect.sync(() => {
                if (connection === answeredOn)
                  state.callbackByRequest.set(responseInput.requestId, pending);
              }),
            ),
          );
        const resolvedAt = yield* DateTime.now;
        yield* emitRequest({
          ...pending,
          runtimeRequest: {
            ...runtimeRequest,
            status: "resolved",
            resolvedAt,
            decision,
            ...(responseInput.answers ? { answers: responseInput.answers } : {}),
          } satisfies OrchestrationV2RuntimeRequest,
          ...(pending.turnItem
            ? {
                turnItem: {
                  ...pending.turnItem,
                  status: decision === "cancel" ? "cancelled" : "completed",
                  completedAt: resolvedAt,
                  updatedAt: resolvedAt,
                },
              }
            : {}),
        });
      });

    const buildThreadSnapshot = Effect.fn("VibeAdapterV2.buildThreadSnapshot")(function* (
      providerThread: OrchestrationV2ProviderThread,
      historyEntries: ReadonlyArray<Record<string, unknown>>,
    ) {
      const now = yield* DateTime.now;
      const messages: OrchestrationV2ConversationMessage[] = [];
      for (const entry of historyEntries) {
        const role = entry["role"];
        if (entry["type"] !== "message" || (role !== "user" && role !== "assistant")) continue;
        const display = asRecord(entry["userDisplayContent"]);
        if (
          role === "user" &&
          display?.["host"] === VIBE_RESUME_DISPLAY_CONTENT.host &&
          Array.isArray(display["content"]) &&
          asRecord(display["content"][0])?.["type"] === VIBE_RESUME_DISPLAY_CONTENT.content[0]?.type
        )
          continue;
        const text =
          role === "user" ? stripT3PromptInstructions(entryText(entry)) : entryText(entry);
        if (!text) continue;
        const nativeItemId = str(entry["id"]) ?? `entry-${messages.length}`;
        const createdAt = entryTime(entry, "createdAt") ?? now;
        messages.push({
          createdBy: role === "user" ? "user" : "agent",
          creationSource: "provider",
          id: idAllocator.derive.messageFromProviderItem({
            driver: VIBE_PROVIDER,
            nativeItemId,
          }),
          threadId: input.threadId,
          runId: null,
          nodeId: null,
          role,
          text,
          attachments: [],
          streaming: false,
          createdAt,
          updatedAt: entryTime(entry, "updatedAt") ?? createdAt,
        });
      }
      return {
        providerThread,
        messages,
        runtimeRequests: [],
      } satisfies ProviderAdapter.ProviderAdapterV2ThreadSnapshot;
    });

    const readThreadSnapshot = Effect.fn("VibeAdapterV2.readThreadSnapshot")(function* (
      snapshotInput: ProviderAdapter.ProviderAdapterV2ReadThreadSnapshotInput,
    ) {
      const nativeSessionId = snapshotInput.providerThread.nativeThreadRef?.nativeId;
      if (!nativeSessionId) {
        return yield* new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
          driver: VIBE_PROVIDER,
          providerThreadId: snapshotInput.providerThread.id,
        });
      }
      const historyEntries = yield* readAllHistoryEntries(nativeSessionId);
      return yield* buildThreadSnapshot(snapshotInput.providerThread, historyEntries);
    });

    const rollbackThread: ProviderAdapter.ProviderAdapterV2SessionRuntime["rollbackThread"] =
      Effect.fn("VibeAdapterV2.rollbackThread")(function* (rollbackInput) {
        const nativeSessionId = rollbackInput.providerThread.nativeThreadRef?.nativeId;
        if (!nativeSessionId) {
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
          });
        }
        if (rollbackInput.target.type === "thread_start") {
          // Vibe has no native "reset conversation" call; report it as unsupported instead of
          // returning an unchanged snapshot that would leave history intact.
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
            checkpointId: rollbackInput.target.checkpointId,
          });
        }
        // A `/compact` or `/goal` turn is not in Vibe's history; rewinding to it keeps what
        // rewinding to the turn before it keeps, a compaction included.
        const requested = rollbackInput.target.providerTurn;
        const target = isLocalTurn(requested)
          ? rollbackInput.providerThreadTurns
              .filter((turn) => turn.ordinal < requested.ordinal && !isLocalTurn(turn))
              .toSorted((left, right) => right.ordinal - left.ordinal)[0]
          : requested;
        const targetTurnId = target?.nativeTurnRef?.nativeId;
        if (!targetTurnId) {
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
            checkpointId: rollbackInput.target.checkpointId,
          });
        }
        if (connection.attachedSessionId !== nativeSessionId) {
          yield* adoptThread({
            threadId: input.threadId,
            existingProviderThread: rollbackInput.providerThread,
            modelSelection: input.modelSelection,
            runtimePolicy: input.runtimePolicy,
          }).pipe(
            Effect.mapError(
              (cause) =>
                new ProviderAdapter.ProviderAdapterRollbackThreadError({
                  driver: VIBE_PROVIDER,
                  providerThreadId: rollbackInput.providerThread.id,
                  checkpointId: rollbackInput.target.checkpointId,
                  cause,
                }),
            ),
          );
        }
        const historyEntries = yield* readAllHistoryEntries(nativeSessionId);
        // A goal turn has no user message, and one stopped early only has its notice.
        const targetIndex = historyEntries.findLastIndex(
          (entry) => str(entry["turnId"]) === targetTurnId,
        );
        if (targetIndex < 0) {
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
            checkpointId: rollbackInput.target.checkpointId,
          });
        }
        // Native rewind drops its anchor; T3 keeps the target turn, so anchor the next input.
        const nextInput = historyEntries.findIndex(
          (entry, index) =>
            index > targetIndex &&
            str(entry["role"]) === "user" &&
            str(entry["turnId"]) !== targetTurnId,
        );
        const anchor = nextInput < 0 ? historyEntries.length : nextInput;
        const anchorEntryId = nextInput < 0 ? undefined : str(historyEntries[anchor]?.["id"]);
        if (nextInput >= 0 && anchorEntryId === undefined) {
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
            checkpointId: rollbackInput.target.checkpointId,
          });
        }
        // Vibe rewinds from a user message, which goal turns lack: any left before the
        // anchor would stay in the conversation.
        const goalTurnIds = vibeGoalTurnIds(historyEntries);
        const keepsGoalTurns = historyEntries.slice(targetIndex + 1, anchor).some((entry) => {
          const turnId = str(entry["turnId"]);
          return turnId !== undefined && turnId !== targetTurnId && goalTurnIds.has(turnId);
        });
        if (keepsGoalTurns) {
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
            checkpointId: rollbackInput.target.checkpointId,
            cause: "Vibe cannot rewind past goal turns that no message of yours follows.",
          });
        }
        const rewind =
          anchorEntryId === undefined
            ? undefined
            : yield* Effect.mapError(
                connection.client.sessionRewind({
                  sessionId: nativeSessionId,
                  entryId: anchorEntryId,
                  inplace: true,
                }),
                (cause) =>
                  new ProviderAdapter.ProviderAdapterRollbackThreadError({
                    driver: VIBE_PROVIDER,
                    providerThreadId: rollbackInput.providerThread.id,
                    checkpointId: rollbackInput.target.checkpointId,
                    cause,
                  }),
              );
        const nativeState = decodeNativeSessionState(asRecord(rewind)?.["state"]);
        const retainedHistory = historyEntries.slice(0, anchor);
        // The turns dropped after a compaction may be the ones that carried the instructions again.
        if (
          rewind !== undefined &&
          (nextInput >= 0 || retainedHistory.some(vibeContextCompacted))
        ) {
          state.instructionsDelivered = { orchestration: false, device: false, browser: false };
        }
        if (nativeSessionId === sessionIdOf()) {
          const retainedIds = retainedTurnIds(
            retainedHistory,
            Option.getOrUndefined(nativeState)?.turns ?? [],
          );
          const persistedOrdinals = new Map(
            rollbackInput.providerThreadTurns.map((turn) => [
              turn.nativeTurnRef?.nativeId,
              turn.ordinal,
            ]),
          );
          state.turnOrdinals = new Map(
            retainedIds.map((id, index) => [
              id,
              state.observedTurns.get(id)?.ordinal ??
                persistedOrdinals.get(id) ??
                state.turnOrdinals.get(id) ??
                index + 1,
            ]),
          );
          state.entries.clear();
          state.streamingEntries.clear();
          state.reasoningEmittedLength.clear();
          for (const entry of retainedHistory) {
            const id = str(entry["id"]);
            if (id) state.entries.set(id, entry);
          }
          for (const nativeTurnId of state.observedTurns.keys()) {
            if (!state.turnOrdinals.has(nativeTurnId)) state.observedTurns.delete(nativeTurnId);
          }
        }
        return yield* buildThreadSnapshot(rollbackInput.providerThread, retainedHistory);
      }, turnInputLock.withPermits(1));

    const forkThread: ProviderAdapter.ProviderAdapterV2SessionRuntime["forkThread"] = Effect.fn(
      "VibeAdapterV2.forkThread",
    )(function* (forkInput) {
      const forkError = (cause?: unknown) =>
        new ProviderAdapter.ProviderAdapterForkThreadError({
          driver: VIBE_PROVIDER,
          providerThreadId: forkInput.sourceProviderThread.id,
          ...(cause === undefined ? {} : { cause }),
        });
      const sourceNativeSessionId = forkInput.sourceProviderThread.nativeThreadRef?.nativeId;
      if (!sourceNativeSessionId) return yield* forkError();
      if (state.activeTurn !== undefined || state.startingRun !== undefined) {
        return yield* forkError("A Vibe turn is running on the source thread.");
      }
      const sourceTurn =
        forkInput.providerTurnId === undefined
          ? undefined
          : forkInput.sourceProviderTurns?.find((turn) => turn.id === forkInput.providerTurnId);
      const sourceTurnId = sourceTurn?.nativeTurnRef?.nativeId;
      if (!sourceTurnId) {
        return yield* forkError("Vibe can only fork from a turn it ran natively.");
      }
      if (connection.attachedSessionId !== sourceNativeSessionId) {
        yield* adoptThread({
          threadId: input.threadId,
          existingProviderThread: forkInput.sourceProviderThread,
          modelSelection: input.modelSelection,
          runtimePolicy: input.runtimePolicy,
        }).pipe(Effect.mapError((cause) => forkError(cause)));
      }
      const historyEntries = yield* readAllHistoryEntries(sourceNativeSessionId);
      const sourceIndex = historyEntries.findLastIndex(
        (entry) => str(entry["turnId"]) === sourceTurnId,
      );
      if (sourceIndex < 0) return yield* forkError();
      // Vibe forks at a user message: the fork keeps everything before it and drops the
      // rest, so the fork point is the message that follows the turn being forked.
      const nextInput = historyEntries.findIndex(
        (entry, index) =>
          index > sourceIndex &&
          str(entry["role"]) === "user" &&
          str(entry["turnId"]) !== sourceTurnId,
      );
      const anchorEntryId = nextInput < 0 ? undefined : str(historyEntries[nextInput]?.["id"]);
      if (anchorEntryId === undefined) {
        return yield* forkError(
          "Vibe forks at a later message, so the last turn cannot be forked natively.",
        );
      }
      const rewind = yield* connection.client
        .sessionRewind({
          sessionId: sourceNativeSessionId,
          entryId: anchorEntryId,
          inplace: false,
        })
        .pipe(Effect.mapError((cause) => forkError(cause)));
      const forkedSessionId = Option.getOrUndefined(
        decodeNativeSessionState(asRecord(rewind)?.["state"]),
      )?.session.id;
      if (!forkedSessionId) return yield* forkError("Vibe did not report the forked session.");
      // The app server activates the fork, so this connection no longer streams the source.
      connection.attachedSessionId = undefined;
      connection.unreconciledSessionId = undefined;
      const now = yield* DateTime.now;
      return {
        id: idAllocator.derive.providerThread({
          driver: VIBE_PROVIDER,
          providerInstanceId: options.instanceId,
          nativeThreadId: forkedSessionId,
        }),
        driver: VIBE_PROVIDER,
        providerInstanceId: options.instanceId,
        providerSessionId,
        appThreadId: forkInput.targetThreadId,
        ownerNodeId: forkInput.ownerNodeId ?? null,
        nativeThreadRef: nativeRef(forkedSessionId),
        nativeConversationHeadRef: null,
        status: "idle",
        firstRunOrdinal: null,
        lastRunOrdinal: null,
        handoffIds: [],
        forkedFrom: {
          providerThreadId: forkInput.sourceProviderThread.id,
          ...(forkInput.providerTurnId === undefined
            ? {}
            : { providerTurnId: forkInput.providerTurnId }),
        },
        createdAt: now,
        updatedAt: now,
      } satisfies OrchestrationV2ProviderThread;
    }, turnInputLock.withPermits(1));

    return {
      instanceId: options.instanceId,
      driver: VIBE_PROVIDER,
      providerSessionId,
      providerSession: state.session,
      // Subagents run in the app server process, which an idle release would close.
      hasPendingBackgroundWork: Effect.sync(hasActiveSubagents),
      backgroundTasksEndWithProcess: true,
      // Fail the event stream when the app-server process dies so pumps don't wait forever.
      events: Stream.merge(
        Stream.fromPubSub(events),
        Stream.fromEffect(Deferred.await(termination)),
      ),
      ensureThread,
      resumeThread,
      startTurn,
      resumeTurn: (resumeInput) => startTurn(ProviderAdapter.resumeTurnInput(resumeInput)),
      compactThread,
      steerTurn,
      interruptTurn,
      respondToRuntimeRequest,
      readThreadSnapshot,
      rollbackThread,
      forkThread,
    } satisfies ProviderAdapter.ProviderAdapterV2SessionRuntime;
  });

  return ProviderAdapter.ProviderAdapterV2.of({
    instanceId: options.instanceId,
    driver: VIBE_PROVIDER,
    getCapabilities: Effect.fn("VibeAdapterV2.getCapabilities")(function () {
      return Effect.succeed(VibeProviderCapabilitiesV2);
    }),
    planSelectionTransition: Effect.fn("VibeAdapterV2.planSelectionTransition")(function () {
      return Effect.succeed(turnScopedSelectionTransition());
    }),
    openSession: Effect.fn("VibeAdapterV2.openSession")(function* (input) {
      return yield* Effect.provideService(
        Effect.provideService(
          Effect.provideService(
            openSessionInner(input),
            ChildProcessSpawner.ChildProcessSpawner,
            spawner,
          ),
          FileSystem.FileSystem,
          fileSystem,
        ),
        Path.Path,
        path,
      );
    }),
  });
});

export type VibeAdapterV2Env =
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | Path.Path
  | SecureRandom.SecureRandom
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ProviderHost.ProviderHost;

const decodeVibeAdapterSettings = Schema.decodeSync(VibeSettings);

/** Builds the adapter alone, so replay fixtures can drive it without the driver's snapshot probe. */
export const VibeAdapterV2Driver: ProviderAdapterDriver<VibeSettings, VibeAdapterV2Env> = {
  driverKind: VIBE_PROVIDER,
  configSchema: VibeSettings,
  defaultConfig: (): VibeSettings => decodeVibeAdapterSettings({}),
  create: Effect.fn("VibeAdapterV2Driver.create")(
    function* (input: ProviderAdapterDriverCreateInput<VibeSettings>) {
      return yield* makeVibeAdapterV2({
        instanceId: input.instanceId,
        settings: { ...input.config, enabled: input.enabled },
        environment: yield* mergeProviderInstanceEnvironment(input.environment),
      });
    },
    (effect, input) =>
      effect.pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapterDriverCreateError({
              driver: VIBE_PROVIDER,
              instanceId: input.instanceId,
              detail: "Failed to create Vibe adapter.",
              cause,
            }),
        ),
      ),
  ),
};
