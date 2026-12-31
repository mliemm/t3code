import { NodeId, type RunId, type ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import { parseGoalCommand } from "@t3tools/contracts/orchestrationV2";
import { isRuntimeModeAbove, type RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type {
  OrchestrationV2ProviderSession,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import {
  refuseVibeCallback,
  vibeApprovalResult,
  vibeCallback,
  vibeQuestionResult,
} from "./callbacks.ts";
import { vibeSlashCommandsFromSkills } from "./catalog.ts";
import type { VibeSettings } from "../settings.ts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import type * as Duration from "effect/Duration";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as VibeAppServer from "@t3tools/vibe-app-server/client";
import * as VibeAppServerError from "@t3tools/vibe-app-server/errors";
import { getModelSelectionStringOptionValue } from "@t3tools/shared/model";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderContinuationRequests from "@t3tools/provider-core/server/ProviderContinuationRequests";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { backgroundWorkNotification } from "@t3tools/provider-core/server/notification";
import { providerMessageTextWithAttachmentPaths } from "@t3tools/provider-core/server/attachmentPrompt";
import {
  makeLatestPromptSampler,
  offerablePromptSuggestion,
} from "@t3tools/provider-core/server/promptSuggestion";
import type { ServerProviderUsageLimits } from "@t3tools/contracts/providerUsageLimits";
import { withVibeAllowanceReset } from "./usageLimits.ts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { withAgentDeviceEnvironment } from "@t3tools/provider-core/server/mcpSession";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import {
  applyVibeHistoryPatch,
  VIBE_PROVIDER,
  VibeModeUnavailableError,
  readVibeImageAttachments,
  vibePermissionProblem,
  spawnVibeAppServer,
  unsupportedRequest,
  resolveVibeModelId,
  vibeAgentForRuntimeMode,
  vibeModelPickError,
} from "./appServerSupport.ts";
import { unsafeToolRule } from "./toolRules.ts";
import { readVibeSettings } from "./settingsFiles.ts";
import {
  completeGoalControlTurn,
  describeVibeGoal,
  providerGoalFromVibe,
  goalHooks,
  matchesGoalPrompt,
  goalTurnNotice,
  ownsGoalTurn,
  sameGoal,
  matchesGoalCallback,
} from "./goals.ts";
import { VibeHandoffForkCapabilities, VibeProviderCapabilities } from "./capabilities.ts";
import {
  makeVibeBackgroundProcesses,
  makeVibeWakes,
  vibeProcessWakeDetail,
} from "./backgroundProcesses.ts";
import { makeVibeChildThreads } from "./childThreads.ts";
import { isTurnTerminalNotification, nativeRef, type VibeEmit, type VibeEvent } from "./events.ts";
import { makeVibeMcpSignIn } from "./mcpSignIn.ts";
import {
  emitAssistantMessage,
  entryTime,
  runningCommandEvents,
  isOpenHistoryEntry,
  settledHistoryEntry,
  vibeEffectSettled,
  vibeHistoryTurnItem,
  type HistoryEntryUpdate,
} from "./historyItems.ts";
import { makeVibeMcpAppCaptures, makeVibeMcpAppRequests } from "./mcpApps.ts";
import { makeVibeContextMeter } from "./contextMeter.ts";
import { asRecord, entryText, nonEmpty } from "./record.ts";
import { makeVibeRuntimeRequests } from "./runtimeRequests.ts";
import {
  forkVibeSession,
  makeVibeHistoryStore,
  manualCompactionEntry,
  readVibeHistory,
  isVibeCompaction,
  retainedVibeTurnIds,
  VIBE_RESUME_DISPLAY_CONTENT,
  vibeHistoryEntries,
  vibeHistoryPages,
  vibeRewindAnchor,
  vibeThreadSnapshot,
} from "./nativeHistory.ts";
import { makeVibeSteerReceipts } from "./steerReceipts.ts";
import { isVibeSpawn, makeVibeSubagents } from "./subagents.ts";
import { makeVibeTurnInstructions } from "./turnInstructions.ts";
import {
  FAILURE_ITEM_ORDINAL,
  makeVibeProviderRetries,
  vibeCompactionError,
  vibeStatedReasonFailure,
  vibeTurnFailure,
  type ProviderRetry,
} from "./turnFailure.ts";
import {
  adapterError,
  isCallbackClosed,
  keepsNativeThread,
  sessionOpenError,
  sessionStopped,
  isTurnGone,
  protocolError,
  unconfirmed,
  unconfirmedRequest,
  unconfirmedStart,
} from "./errors.ts";
import { vibeMcpServers, vibeToolsEnvironment } from "./sessionTools.ts";

interface VibeAdapterOptions {
  readonly instanceId: ProviderInstanceId;
  readonly settings: VibeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly refreshLimits?: Effect.Effect<ServerProviderUsageLimits | undefined>;
  readonly onWorkspaceRescan?: (cwd: string) => Effect.Effect<void>;
  readonly onSessionAttached?: (
    client: VibeClient,
    getSessionId: () => string | undefined,
  ) => Effect.Effect<void, never, Scope.Scope>;
  readonly onSessionAuthenticationRequired?: Effect.Effect<void>;
  /** The context window Vibe's catalog advertises for a model, when it knows one. */
  readonly getContextWindow?: (model: string) => number | undefined;
}

// Agents and tools can still ask for Plan mode, which must never run with the tools of a normal turn.
const PLAN_MODE_UNSUPPORTED = "Vibe has no Plan mode in T3 Code. Use the default mode.";

const decodeRuntimeSkills = Schema.decodeUnknownOption(Schema.Array(VibeAppServer.SkillSummary));
const decodeNativeSessionState = Schema.decodeUnknownOption(VibeAppServer.PublicSessionState);

type VibeClient = VibeAppServer.VibeAppServerClient;

type TurnInput = ProviderAdapter.ProviderAdapterTurnInput;

interface GoalChain {
  readonly sessionId: string;
  readonly generation: string;
  readonly client: VibeClient;
  readonly goal: VibeAppServer.PublicGoal;
  readonly context: string;
  readonly admitted: Deferred.Deferred<void>;
  run: TurnInput;
  turnId?: string;
  waiting?: OrchestrationV2ProviderTurn;
  stopping: boolean;
}

interface VibeConnection {
  readonly interactive: boolean;
  readonly canInspectStoredSession: boolean;
  pristine?: boolean;
  /** The most access Vibe may have, counting a looser mode it did not confirm. */
  runtimeMode?: RuntimeMode;
  readonly client: VibeClient;
  readonly scope: Scope.Closeable;
  closing: boolean;
  attachedSessionId: string | undefined;
  unreconciledSessionId: string | undefined;
  /** The user's tools this process started with; undefined once the next turn has to reopen it. */
  toolsFingerprint: string | undefined;
  /**
   * The settings files Vibe loaded, as they read when it loaded them. Undefined until a load
   * finishes, and again when an edit makes it unclear which ones Vibe read.
   */
  loadedSettings: string | undefined;
}

const readSession = (client: VibeClient, input: Parameters<VibeClient["sessionRead"]>[0]) =>
  client.sessionRead(input).pipe(Effect.timeout("5 seconds"), Effect.mapError(protocolError));

/** The answer, or none when Vibe refuses or takes too long. */
const answerWithin =
  (duration: Duration.Input) =>
  <A, E, R>(request: Effect.Effect<A, E, R>) =>
    request.pipe(Effect.timeoutOption(duration), Effect.orElseSucceed(Option.none<A>));

/**
 * Why Vibe's tool rules would skip approvals in this mode, if they would. Vibe applies them
 * before the session's ask policy, so the policy alone proves nothing.
 */
const toolRuleProblem = (
  tools: Parameters<typeof unsafeToolRule>[0],
  agent: ReturnType<typeof vibeAgentForRuntimeMode>,
) => {
  if (agent.autoApprove) return undefined;
  const unsafe = unsafeToolRule(tools, agent.agent);
  return unsafe === undefined
    ? undefined
    : new VibeModeUnavailableError({
        detail: `Your Vibe settings would skip approvals in this access mode. Check ${unsafe} in Vibe, then send the message again.`,
      });
};

/** The tool rules Vibe applies, or why T3 cannot check them. */
const readToolRules = (client: VibeClient, sessionId: string) =>
  client.configEffectiveRead(sessionId).pipe(
    Effect.map((config) => config.tools),
    Effect.mapError(
      (cause) =>
        new VibeModeUnavailableError({
          detail:
            "T3 Code could not read your Vibe tool settings, so it cannot confirm this access mode. Update Vibe, or choose Full access.",
          cause,
        }),
    ),
  );

interface AdoptionEvent {
  readonly replay: Effect.Effect<void, ProviderAdapter.ProviderAdapterProtocolError>;
  readonly startedTurnId?: string | undefined;
  readonly cancel?: Effect.Effect<boolean>;
  readonly recover?: (sessionId: string) => Effect.Effect<void>;
}

interface ThreadAdoption {
  readonly notifications: AdoptionEvent[];
  unconfirmedOpen?: "timeout" | "interrupted" | "unconfirmed";
  snapshot?: {
    readonly state: VibeAppServer.PublicSessionState;
    readonly watermark: number | undefined;
  };
}

type TurnStart = Omit<OrchestrationV2ProviderTurn, "providerThreadId" | "status" | "completedAt">;

interface AdapterState {
  thread: OrchestrationV2ProviderThread | undefined;
  activeTurn:
    | {
        readonly providerTurn: OrchestrationV2ProviderTurn;
        readonly nativeTurnId: string;
        readonly run: TurnInput | undefined;
        readonly runOrdinal: number;
        providerRetry?: ProviderRetry;
      }
    | undefined;
  recoveredStop: AdapterState["activeTurn"];
  turnOrdinals: Map<string, number>;
  observedTurns: Map<
    string,
    { readonly turn: OrchestrationV2ProviderTurn; readonly runId: RunId | undefined }
  >;
  /** The turn T3 asked for that Vibe has not reported as started yet. */
  starting: TurnInput | undefined;
  /** An end Vibe sent before it answered the `turn/start` that names its turn. */
  unstartedTerminal:
    | { readonly nativeTurnId: string; readonly method: string; readonly params: unknown }
    | undefined;
  adoptingThread: AdoptionEvent[] | undefined;
  manualCompactions: Map<
    string,
    { readonly itemNativeId: string; readonly summary?: string | undefined }
  >;
  /** Terminals held back while a steer, callback reply, history reload or app read is in flight, by native turn id. */
  deferredTerminals: Map<
    string,
    {
      readonly method: string;
      readonly params: unknown;
      readonly turn: NonNullable<AdapterState["activeTurn"]>;
    }
  >;
  steering: number;
}

/**
 * How long Vibe may take to accept a message. When the chosen model has no vision, Vibe first has
 * another model describe the images, and answers only after that.
 */
const messageTimeout = (images: ReadonlyArray<unknown>) =>
  images.length > 0 ? "3 minutes" : "10 seconds";

export const makeVibeAdapter = Effect.fn("makeVibeAdapter")(function* (
  options: VibeAdapterOptions,
) {
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const host = yield* ProviderHost.ProviderHost;

  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const continuationRequests = yield* ProviderContinuationRequests.ProviderContinuationRequests;

  // Vibe refuses to fork a session another process holds, so the holder has to do it.
  const openConnections = new Set<VibeConnection>();
  // Optimistic until a process reports its protocol; Vibe before 3.2.2 forks through a handoff.
  let nativeFork = true;
  const capabilities = () => (nativeFork ? VibeProviderCapabilities : VibeHandoffForkCapabilities);

  const openSession = Effect.fn("VibeAdapter.openSession")(function* (
    input: ProviderAdapter.ProviderAdapterOpenSessionInput,
  ) {
    const cwd = input.runtimePolicy.cwd ?? host.paths.cwd;
    const environment = withAgentDeviceEnvironment(
      // Lets tools run from the agent's shell find their T3 thread, as Claude and Codex do.
      {
        ...options.environment,
        ...ProviderAdapter.runtimePolicyEnvironment(input.runtimePolicy),
        T3CODE_THREAD_ID: input.threadId,
      },
      yield* mcpSessions.read(input.threadId),
    );
    const sessionScope = yield* Scope.Scope;
    const termination = yield* Deferred.make<never, ProviderAdapter.ProviderAdapterProtocolError>();

    const spawnClient = Effect.fn("VibeAdapter.spawnClient")(function* (interactive = false) {
      const tools = (yield* mcpSessions.read(input.threadId))?.tools;
      const spawned = yield* spawnVibeAppServer({
        settings: options.settings,
        cwd,
        environment: vibeToolsEnvironment(environment, tools),
        clientName: "t3-code",
        capabilities: {
          callbackKinds: ["approval", "user_input"],
          childSessionEvents: true,
          mcpServerApps: true,
          ...(interactive
            ? { todoPlan: true, clientHooks: ["hooks/invoke"], clientHookDefinitions: goalHooks }
            : {}),
        },
      }).pipe(
        Effect.timeout("30 seconds"),
        Effect.mapError(protocolError),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      );
      const { client, registeredClientHooks, protocolVersion } = spawned;
      if (interactive && !goalHooks.every((hook) => registeredClientHooks?.includes(hook.id))) {
        return yield* adapterError(
          "Vibe did not register the required goal hooks. Update Vibe and try again.",
        );
      }
      nativeFork = protocolVersion === 1;
      return {
        client,
        canInspectStoredSession: protocolVersion === 1,
        toolsFingerprint: tools?.fingerprint ?? "",
      };
    });

    const events = yield* PubSub.unbounded<ProviderAdapter.ProviderAdapterEvent>();
    const emit: VibeEmit = (event) =>
      Effect.asVoid(
        PubSub.publish(events, {
          ...event,
          driver: VIBE_PROVIDER,
        } as ProviderAdapter.ProviderAdapterEvent),
      );
    const emitAll = (events: ReadonlyArray<VibeEvent>) =>
      Effect.forEach(events, emit, { discard: true });

    const childThreads = makeVibeChildThreads({
      instanceId: options.instanceId,
      derive: idAllocator.derive,
      emit,
    });

    const mcpAppCaptures = makeVibeMcpAppCaptures({
      snapshotMcpApp: host.snapshotMcpApp,
      emit,
      onSettled: Effect.suspend(() => flushDeferredTerminal),
    });

    const mcpSignIn = yield* makeVibeMcpSignIn({
      instanceId: options.instanceId,
      threadId: input.threadId,
      reportStartup: mcpSessions.reportStartup,
      mcpSession: mcpSessions.read(input.threadId),
      reopenForNextTurn: () => {
        connection.toolsFingerprint = undefined;
      },
      session: () => {
        const { client, scope, closing, attachedSessionId: sessionId } = connection;
        return closing || sessionId === undefined || state.thread === undefined
          ? undefined
          : { client, scope, sessionId, providerThreadId: state.thread.id };
      },
    });

    const providerRetries = makeVibeProviderRetries({ threadId: input.threadId, emit });

    const requests = makeVibeRuntimeRequests({
      threadId: input.threadId,
      providerSessionId: input.providerSessionId,
      idAllocator,
      emit,
    });

    const wakes = makeVibeWakes({
      threadId: input.threadId,
      request: continuationRequests.offer,
      providerThreadId: () => state.thread?.id,
      inTurn: () => Boolean(state.activeTurn || state.starting || chain),
    });

    const backgroundProcesses = makeVibeBackgroundProcesses();
    /** Publishes a change to the thread that no turn made, such as its goal or context use. */
    const patchThread = Effect.fnUntraced(function* (
      patch: Partial<OrchestrationV2ProviderThread>,
    ) {
      if (!state.thread) return;
      state.thread = { ...state.thread, ...patch, updatedAt: yield* DateTime.now };
      yield* emit({
        type: "provider_thread.updated",
        providerThread: state.thread,
        ...(!state.activeTurn ? { sessionScoped: true } : {}),
      });
    });
    const publishProcesses = () =>
      patchThread({ pendingBackgroundTasks: backgroundProcesses.tasks() });
    const updateProcesses = Effect.fnUntraced(function* (
      ...reported: Parameters<typeof backgroundProcesses.update>
    ) {
      const { changed, ended } = backgroundProcesses.update(...reported);
      if (changed) yield* publishProcesses();
      const notification = backgroundWorkNotification(ended);
      if (notification) yield* wakes.offer(vibeProcessWakeDetail(ended), notification);
    });

    const subagents = makeVibeSubagents({
      instanceId: options.instanceId,
      derive: idAllocator.derive,
      emit,
      childThreads,
      offerWake: wakes.offer,
      client: () => connection.client,
      onSessionEnded: Effect.fnUntraced(function* (sessionId) {
        for (const [requestId, request] of requests.pending) {
          if (request.sessionId === sessionId && !request.responding) {
            yield* requests.cancel(requestId, yield* DateTime.now);
          }
        }
      }),
    });

    const projectHistoryEntry = Effect.fnUntraced(function* (
      entry: Record<string, unknown>,
      nativeItemId: string,
      threadId: ThreadId,
      update?: HistoryEntryUpdate,
    ) {
      if (!state.thread) return;
      if (entry["type"] === "callback") {
        const status = asRecord(entry["state"])?.["status"];
        const pending =
          status === "expired" || status === "cancelled" || (chain && status === "answered")
            ? requests.find(entry["callbackId"], entry["sessionId"])
            : undefined;
        if (
          pending &&
          (!chain ||
            (entry["turnId"] === chain.turnId &&
              entry["sessionId"] === pending[1].sessionId &&
              entry["relatedEntryId"] === pending[1].delivered["relatedEntryId"]))
        ) {
          const closedAt = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
          if (chain && pending[1].responding) {
            pending[1].closedAt = closedAt;
            return;
          }
          yield* requests.cancel(pending[0], closedAt);
          if (chain && state.deferredTerminals.size)
            yield* flushDeferredTerminal.pipe(Effect.forkIn(connection.scope));
        }
        return;
      }
      const nativeTurnId = nonEmpty(entry["turnId"]);
      const observed =
        nativeTurnId === undefined ? undefined : state.observedTurns.get(nativeTurnId);
      if (entry["type"] === "agent_result") {
        yield* subagents.update(entry);
        return;
      }
      const streaming = entry["generationStatus"] === "in_progress";
      const manualCompaction =
        entry["type"] === "checkpoint" &&
        entry["kind"] === "compaction" &&
        nativeTurnId !== undefined
          ? state.manualCompactions.get(nativeTurnId)
          : undefined;
      const itemIdentity = {
        driver: VIBE_PROVIDER,
        providerThreadId: state.thread.id,
        nativeItemId: manualCompaction?.itemNativeId ?? nativeItemId,
      };
      const timestamp = entryTime(entry, "updatedAt") ?? (yield* DateTime.now);
      const generated =
        entry["type"] === "message" ||
        entry["type"] === "reasoning" ||
        entry["type"] === "checkpoint";
      const itemBase = {
        id: idAllocator.derive.turnItemFromProviderItem(itemIdentity),
        threadId,
        runId: observed?.runId ?? null,
        nodeId: observed?.turn.nodeId ?? null,
        providerTurnId: observed?.turn.id ?? null,
        providerThreadId: state.thread.id,
        nativeItemRef: manualCompaction ? null : nativeRef(nativeItemId),
        parentItemId: null,
        ordinal: 0,
        startedAt: null,
        completedAt: (generated ? !streaming : vibeEffectSettled(entry)) ? timestamp : null,
        updatedAt: timestamp,
      };
      if (entry["type"] !== "message") {
        const projected = vibeHistoryTurnItem(itemBase, entry);
        const turnItem =
          projected?.type === "compaction" && manualCompaction?.summary !== undefined
            ? { ...projected, summary: manualCompaction.summary }
            : projected;
        const detail = asRecord(entry["detail"]);
        if (observed && turnItem?.type === "dynamic_tool" && isVibeSpawn(turnItem, detail)) {
          yield* subagents.projectSpawn({
            entryId: nativeItemId,
            entry,
            detail,
            turnItem,
            turn: observed.turn,
            input: state.activeTurn?.run,
          });
          return;
        }
        if (turnItem?.type === "compaction" && turnItem.status === "completed") {
          instructions.forget();
        }
        if (turnItem?.type === "todo_list" && turnItem.nodeId) {
          yield* emit({
            type: "plan.updated",
            plan: {
              id: turnItem.planId,
              threadId,
              runId: turnItem.runId,
              nodeId: turnItem.nodeId,
              kind: "todo_list",
              status: turnItem.steps.every((step) => step.status === "completed")
                ? "completed"
                : "active",
              steps: turnItem.steps,
            },
          });
        }
        // Output streams only while the command's turn runs. A turn's end finishes its commands,
        // and a late copy of one Vibe left open must not start its output again.
        if (
          turnItem?.type === "command_execution" &&
          turnItem.completedAt === null &&
          observed?.turn.completedAt === null
        ) {
          yield* emitAll(runningCommandEvents(turnItem, entry, update));
          return;
        }
        if (turnItem?.type === "dynamic_tool") {
          yield* mcpAppCaptures.publish({
            turnItem,
            entry,
            client: connection.client,
            sessionId: sessionIdOf(),
            scope: connection.scope,
          });
          return;
        }
        if (turnItem) yield* emit({ type: "turn_item.updated", turnItem });
        return;
      }
      const role = nonEmpty(entry["role"]);
      // The app already owns the user's input, and system entries are not conversation.
      if (role !== "assistant") return;
      const text = entryText(entry);
      if (!text) return;
      yield* emitAssistantMessage(
        emit,
        itemBase,
        idAllocator.derive.messageFromProviderItem(itemIdentity),
        text,
        entryTime(entry, "createdAt") ?? timestamp,
      );
    });

    const now = yield* DateTime.now;
    const providerSessionId = input.providerSessionId;
    /** The parts of a T3 thread that a new native session starts with. */
    const newProviderThread = (nativeThreadId: string, createdAt: DateTime.Utc) => ({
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
      createdAt,
    });
    const providerSession: OrchestrationV2ProviderSession = {
      id: providerSessionId,
      driver: VIBE_PROVIDER,
      providerInstanceId: options.instanceId,
      status: "ready",
      cwd,
      model: input.modelSelection.model || null,
      capabilities: VibeProviderCapabilities,
      createdAt: now,
      updatedAt: now,
      lastError: null,
    };
    const state: AdapterState = {
      thread: undefined,
      activeTurn: undefined,
      recoveredStop: undefined,
      turnOrdinals: new Map(),
      observedTurns: new Map(),
      starting: undefined,
      unstartedTerminal: undefined,
      adoptingThread: undefined,
      manualCompactions: new Map(),
      deferredTerminals: new Map(),
      steering: 0,
    };

    const history = makeVibeHistoryStore();
    const instructions = makeVibeTurnInstructions();
    const steerReceipts = makeVibeSteerReceipts();
    let chain: GoalChain | undefined;
    const isActiveGoal = (owner: GoalChain) => chain === owner && !owner.stopping && !owner.waiting;
    const isActiveGoalTurn = (owner: GoalChain, turnId: string) =>
      isActiveGoal(owner) && owner.turnId === turnId;

    let activating: Deferred.Deferred<void> | undefined;
    let goalReadVersion = 0;
    const projectGoal = Effect.fnUntraced(function* (goal: VibeAppServer.PublicGoal | null) {
      if (!state.thread) return;
      goalReadVersion++;
      const projected = goal === null ? null : providerGoalFromVibe(goal);
      if (!Equal.equals(state.thread.goal ?? null, projected))
        yield* patchThread({ goal: projected });
    });

    /** Reads the goal again in the background; a newer read or an owner that moved on drops it. */
    const refreshGoal = (owner: GoalChain, isCurrent: () => boolean) => {
      const version = ++goalReadVersion;
      return owner.client.goalGet({ sessionId: owner.sessionId }).pipe(
        Effect.timeout("3 seconds"),
        Effect.flatMap((result) =>
          version === goalReadVersion && isCurrent()
            ? projectGoal(result.goal ?? null)
            : Effect.void,
        ),
        Effect.ignore,
        Effect.forkIn(connection.scope),
      );
    };

    let workspaceCwd: string | undefined;
    let lastCommands: ReturnType<typeof vibeSlashCommandsFromSkills> | undefined;
    const sessionIdOf = () => state.thread?.nativeThreadRef?.nativeId ?? undefined;
    const historyReloads = new Map<string, { revision: number }>();
    const historyReloadLock = yield* Semaphore.make(1);
    const notificationProjectionLock = yield* Semaphore.make(1);

    const contextMeter = makeVibeContextMeter({
      autoCompactThreshold: Number(options.settings.autoCompactThreshold),
      connection: () => connection,
      sessionId: sessionIdOf,
      lock: notificationProjectionLock,
      publish: (contextUsage) =>
        Effect.suspend(() =>
          Equal.equals(state.thread?.contextUsage ?? null, contextUsage)
            ? Effect.void
            : patchThread({ contextUsage }),
        ),
    });
    const hasLiveChild = () =>
      subagents.hasLiveSession() ||
      [...requests.pending.values()].some(({ sessionId }) => sessionId !== sessionIdOf());

    const promptSuggestionsEnabled = input.promptSuggestions ?? Effect.succeed(false);
    const runPromptSampler = makeLatestPromptSampler(
      sessionScope,
      "orchestration-v2.vibe-prompt-suggestion-failed",
    );
    const samplePromptSuggestion = Effect.fn("VibeAdapter.samplePromptSuggestion")(function* (
      client: VibeClient,
      nativeSessionId: string,
      nativeTurnId: string,
      turnInput: TurnInput,
      isCurrent: () => boolean,
    ) {
      if (!(yield* promptSuggestionsEnabled) || !isCurrent()) return;
      const result = yield* client
        .sessionSuggestPrompt({ sessionId: nativeSessionId })
        .pipe(Effect.timeout("15 seconds"));
      const text = offerablePromptSuggestion(turnInput, result.text ?? "");
      if (
        text === null ||
        !(yield* promptSuggestionsEnabled) ||
        !isCurrent() ||
        state.observedTurns.get(nativeTurnId)?.runId !== turnInput.runId
      ) {
        return;
      }
      yield* emit({
        type: "prompt_suggestion.updated",
        threadId: turnInput.threadId,
        runId: turnInput.runId,
        text,
      });
    });

    const isBusy = () =>
      Boolean(state.activeTurn || state.starting || requests.pending.size || hasLiveChild());

    const hasBackgroundWork = () =>
      chain !== undefined || hasLiveChild() || !backgroundProcesses.isEmpty();

    const updateThread = Effect.fnUntraced(function* (
      status: "active" | "idle",
      expectedTurnId: string | undefined,
    ) {
      const updatedAt = yield* DateTime.now;
      if (!state.thread || state.activeTurn?.nativeTurnId !== expectedTurnId) return;
      state.thread = { ...state.thread, status, updatedAt };
      yield* emit({
        type: "provider_thread.updated",
        providerThread: state.thread,
      });
    });

    const finishWaiting = Effect.fnUntraced(function* (
      owner: GoalChain,
      status: "completed" | "interrupted",
    ) {
      const turn = owner.waiting;
      if (chain !== owner || !turn) return;
      chain = undefined;
      yield* updateThread("idle", undefined);
      yield* emit({
        type: "turn.terminal",
        providerThreadId: turn.providerThreadId,
        providerTurnId: turn.id,
        runOrdinal: owner.run.runOrdinal,
        threadDisposition: "reusable",
        status,
        failure: null,
      });
      yield* wakes.offerUnread(status);
    });

    const pauseOwned = Effect.fnUntraced(function* (owner: GoalChain) {
      if (
        chain !== owner ||
        connection.client !== owner.client ||
        connection.attachedSessionId !== owner.sessionId
      )
        return;
      owner.stopping = true;
      const paused = yield* owner.client
        .goalSet({
          sessionId: owner.sessionId,
          expectedGoalId: owner.goal.goalId,
          expectedRevision: owner.goal.revision,
          status: "paused",
        })
        .pipe(answerWithin("3 seconds"));
      if (chain === owner && Option.isSome(paused)) yield* projectGoal(paused.value.goal);
    });

    const checkGoalEnd = Effect.fnUntraced(function* (
      owner: GoalChain,
      turn: OrchestrationV2ProviderTurn,
    ) {
      const read = yield* owner.client
        .goalGet({ sessionId: owner.sessionId })
        .pipe(answerWithin("3 seconds"));
      if (chain !== owner || owner.waiting !== turn) return;
      if (Option.isSome(read)) {
        const current = read.value.goal ?? null;
        yield* projectGoal(current);
        if (!sameGoal(owner.goal, current)) {
          return yield* finishWaiting(
            owner,
            current === null || current.status === "complete" ? "completed" : "interrupted",
          );
        }
      }
      // Vibe schedules continuations on an idle tick. A lost tick must not pin the run.
      yield* Effect.sleep("10 seconds");
      if (chain === owner && owner.waiting === turn) {
        yield* pauseOwned(owner);
        yield* finishWaiting(owner, "interrupted");
      }
    });

    const applyCompactionHandoff = Effect.fnUntraced(function* (record: Record<string, unknown>) {
      const previousSessionId = nonEmpty(record["oldSessionId"]);
      const decoded = decodeNativeSessionState(record["state"]);
      if (previousSessionId === undefined || Option.isNone(decoded) || !state.thread) return;
      const nativeState = decoded.value;
      const nativeSessionId = nativeState.session.id;
      if ((nonEmpty(record["sessionId"]) ?? nativeSessionId) !== nativeSessionId) return;
      const currentSessionId = sessionIdOf() ?? connection.attachedSessionId;
      if (currentSessionId !== previousSessionId) return;

      const changedSession = nativeSessionId !== previousSessionId;
      const compactedOwner = chain;
      if (compactedOwner) {
        compactedOwner.stopping = true;
        yield* finishWaiting(compactedOwner, "interrupted");
      }
      const previousEntries = new Map(history.entries);
      const updatedAt = yield* DateTime.now;
      const watermark =
        typeof record["eventId"] === "number" ? record["eventId"] : nativeState.eventId;
      if (changedSession) {
        connection.attachedSessionId = nativeSessionId;
        connection.unreconciledSessionId = undefined;
        for (const pending of requests.pending.values()) {
          if (pending.sessionId === previousSessionId) pending.sessionId = nativeSessionId;
        }
        for (const [nativeTurnId, deferred] of state.deferredTerminals) {
          const params = asRecord(deferred.params);
          if (params?.["sessionId"] === previousSessionId) {
            state.deferredTerminals.set(nativeTurnId, {
              ...deferred,
              params: {
                ...params,
                sessionId: nativeSessionId,
                turn: { ...asRecord(params["turn"]), sessionId: nativeSessionId },
              },
              turn: {
                ...deferred.turn,
                providerTurn: {
                  ...deferred.turn.providerTurn,
                  nativeThreadRef: nativeRef(nativeSessionId),
                },
              },
            });
          }
        }
      }

      instructions.forget();
      history.clear();
      historyReloads.clear();
      for (const [entryId, entry] of vibeHistoryEntries(nativeState.history))
        history.remember(entryId, entry, watermark);
      yield* subagents.adoptSessions(nativeState.childSessions, true);

      contextMeter.adopt(nativeState.session, watermark);
      if (!changedSession) {
        yield* contextMeter.project(nativeSessionId);
      } else {
        state.thread = {
          ...state.thread,
          contextUsage: contextMeter.snapshot(),
          nativeThreadRef: nativeRef(nativeSessionId),
          updatedAt,
        };
        yield* emit({
          type: "provider_thread.updated",
          providerThread: state.thread,
        });
        yield* contextMeter.refreshWindow(nativeSessionId);
        const active = state.activeTurn;
        if (active) {
          const migrated = state.deferredTerminals.get(active.nativeTurnId)?.turn ?? {
            ...active,
            providerTurn: { ...active.providerTurn, nativeThreadRef: nativeRef(nativeSessionId) },
          };
          const { providerTurn } = migrated;
          state.activeTurn = migrated;
          state.observedTurns.set(active.nativeTurnId, {
            turn: providerTurn,
            runId: active.run?.runId,
          });
          yield* emit({ type: "provider_turn.updated", providerTurn });
        }
      }

      yield* updateProcesses(nativeState.backgroundProcesses, watermark, true);
      if (connection.interactive) yield* projectGoal(nativeState.session.goal ?? null);
      const target = compactedOwner?.turnId;
      if (
        target &&
        compactedOwner &&
        chain === compactedOwner &&
        state.activeTurn?.nativeTurnId === target
      ) {
        // The handoff invalidates the hook generation. Only interrupt the already admitted turn.
        const attached = connection;
        yield* attached.client
          .turnInterrupt({ sessionId: nativeSessionId, expectedTurnId: target })
          .pipe(
            Effect.timeout("5 seconds"),
            Effect.ignore,
            Effect.andThen(Effect.sleep("10 seconds")),
            Effect.andThen(
              Effect.suspend(() =>
                chain === compactedOwner && state.activeTurn?.nativeTurnId === target
                  ? Deferred.fail(
                      termination,
                      unconfirmed("Vibe did not confirm the goal stopped after compaction."),
                    )
                  : Effect.void,
              ),
            ),
            Effect.forkIn(attached.scope),
          );
      }
      for (const [entryId, entry] of vibeHistoryEntries(nativeState.history)) {
        if (
          compactedOwner &&
          entry["type"] === "callback" &&
          entry["sessionId"] === nativeSessionId
        ) {
          yield* projectHistoryEntry(entry, entryId, input.threadId);
          continue;
        }
        if (entry["type"] !== "checkpoint" || entry["kind"] !== "compaction") continue;
        const previous = previousEntries.get(entryId);
        if (
          previous?.["generationStatus"] === entry["generationStatus"] &&
          previous?.["message"] === entry["message"] &&
          Equal.equals(previous?.["details"], entry["details"])
        ) {
          continue;
        }
        yield* projectHistoryEntry(entry, entryId, input.threadId, { previous });
      }
    });

    const onTurnStarted = Effect.fnUntraced(function* (
      record: Record<string, unknown>,
      persistedTurn: TurnStart | undefined,
    ) {
      const turn = asRecord(record["turn"]);
      const nativeTurnId = nonEmpty(turn?.["id"]);
      if (!nativeTurnId || !state.thread) return;
      yield* emitAll(steerReceipts.read(nativeTurnId, nonEmpty(turn?.["inputEntryId"])));
      const startedAt =
        entryTime(turn ?? {}, "startedAt") ?? persistedTurn?.startedAt ?? (yield* DateTime.now);
      const providerTurnId =
        persistedTurn?.id ??
        idAllocator.derive.providerTurn({
          driver: VIBE_PROVIDER,
          nativeTurnId,
        });
      if (state.observedTurns.has(nativeTurnId)) return;
      if (
        connection.interactive &&
        !persistedTurn &&
        (!state.starting || chain?.turnId !== nativeTurnId)
      )
        return;
      const run = state.starting;
      state.starting = undefined;
      let ordinal =
        run?.providerTurnOrdinal ?? persistedTurn?.ordinal ?? state.turnOrdinals.get(nativeTurnId);
      if (ordinal === undefined) {
        ordinal = 1;
        for (const assigned of state.turnOrdinals.values())
          ordinal = Math.max(ordinal, assigned + 1);
      }
      state.turnOrdinals.set(nativeTurnId, ordinal);
      const model = run ? resolveVibeModelId(run.modelSelection.model) : persistedTurn?.model;
      const providerTurn: OrchestrationV2ProviderTurn = {
        id: providerTurnId,
        providerThreadId: state.thread.id,
        nodeId:
          run?.rootNodeId ??
          persistedTurn?.nodeId ??
          state.thread.ownerNodeId ??
          NodeId.make(`vibe-root-${nativeTurnId}`),
        runAttemptId: run?.attemptId ?? persistedTurn?.runAttemptId ?? null,
        nativeTurnRef: persistedTurn?.nativeTurnRef ?? nativeRef(nativeTurnId),
        ...(persistedTurn?.nativeThreadRef === undefined
          ? {}
          : { nativeThreadRef: persistedTurn.nativeThreadRef }),
        ordinal,
        status: "running",
        startedAt,
        completedAt: null,
        ...(model ? { model } : {}),
      };
      state.activeTurn = {
        providerTurn,
        nativeTurnId,
        run,
        runOrdinal: run?.runOrdinal ?? state.thread.lastRunOrdinal ?? 1,
      };
      state.observedTurns.set(nativeTurnId, { turn: providerTurn, runId: run?.runId });
      yield* updateThread("active", nativeTurnId);
      if (state.activeTurn?.providerTurn !== providerTurn) return;
      yield* emit({
        type: "provider_turn.updated",
        providerTurn,
      });
    });

    const replacedTurnIds = new Set<string>();

    /**
     * Stops a turn no run owns, such as one Vibe resumed when its session reopened. It can wait
     * forever on a question the app no longer shows, so a new prompt replaces it.
     */
    const stopRunlessTurn = Effect.fnUntraced(function* (
      turn: NonNullable<AdapterState["activeTurn"]>,
    ): Effect.fn.Return<void> {
      const sessionId = connection.attachedSessionId;
      if (sessionId === undefined) return;
      replacedTurnIds.add(turn.nativeTurnId);
      yield* connection.client
        .turnInterrupt({ sessionId, expectedTurnId: turn.nativeTurnId })
        .pipe(Effect.timeout("10 seconds"), Effect.ignore({ log: true }));
      // The turn is over once its terminal notification has settled it.
      yield* Effect.sleep("25 millis").pipe(
        Effect.repeat({ while: () => state.activeTurn === turn }),
        Effect.timeoutOption("10 seconds"),
      );
      replacedTurnIds.delete(turn.nativeTurnId);
    });

    const onTurnTerminal = Effect.fnUntraced(function* (
      method: string,
      params: unknown,
      record: Record<string, unknown>,
      deferredTurn: AdapterState["activeTurn"],
    ) {
      const notificationSessionId = nonEmpty(record["sessionId"]);
      const turn = asRecord(record["turn"]);
      const nativeTurnId = nonEmpty(turn?.["id"]);
      if (!nativeTurnId || !state.thread) return;
      // A deferred terminal keeps its own turn: a resume may have made another turn active.
      const tracked =
        deferredTurn ??
        (state.activeTurn?.nativeTurnId === nativeTurnId
          ? state.activeTurn
          : state.recoveredStop?.nativeTurnId === nativeTurnId
            ? state.recoveredStop
            : undefined);
      if (!tracked) {
        if (
          state.starting &&
          notificationSessionId === sessionIdOf() &&
          !state.observedTurns.has(nativeTurnId)
        )
          state.unstartedTerminal = { nativeTurnId, method, params };
        return;
      }
      if (
        chain &&
        (notificationSessionId !== sessionIdOf() ||
          turn?.["sessionId"] !== notificationSessionId ||
          chain.turnId !== nativeTurnId)
      )
        return;
      // A held terminal can be replayed after another one already settled its turn.
      if (state.observedTurns.get(nativeTurnId)?.turn.completedAt != null) return;
      const { providerTurn, runOrdinal, run: turnInput } = tracked;
      const providerTurnId = providerTurn.id;
      if (
        state.steering > 0 ||
        historyReloads.size > 0 ||
        mcpAppCaptures.pending() ||
        [...requests.pending.values()].some(
          (pending) =>
            (pending.responding || chain?.turnId === nativeTurnId) &&
            pending.runtimeRequest.providerTurnId === providerTurnId,
        )
      ) {
        // The reader must keep running to receive the in-flight reply, which belongs to this turn.
        if (chain?.turnId === nativeTurnId && !state.deferredTerminals.has(nativeTurnId)) {
          const owner = chain;
          yield* Effect.sleep("20 seconds").pipe(
            Effect.andThen(
              Effect.suspend(() => {
                if (chain !== owner || !state.deferredTerminals.has(nativeTurnId))
                  return Effect.void;
                owner.stopping = true;
                return Deferred.fail(
                  termination,
                  unconfirmed("Vibe did not confirm closure of the goal request."),
                );
              }),
            ),
            Effect.forkIn(connection.scope),
          );
        }
        state.deferredTerminals.set(nativeTurnId, { method, params, turn: tracked });
        return;
      }
      if (state.recoveredStop?.nativeTurnId === nativeTurnId) state.recoveredStop = undefined;
      const completedAt = entryTime(turn ?? {}, "completedAt") ?? (yield* DateTime.now);
      const status = nonEmpty(turn?.["status"]) ?? method.replace("turn/", "");
      // Vibe reports a hook's skip or reject, and a truncated answer, as a completed turn.
      const statedReason = status === "completed" ? vibeStatedReasonFailure(turn ?? {}) : undefined;
      // A user-cancelled turn is its own terminal status, not a failure.
      const terminalStatus =
        chain?.turnId === nativeTurnId && chain.stopping && status === "completed"
          ? "interrupted"
          : statedReason !== undefined
            ? "failed"
            : (VibeAppServer.TERMINAL_TURN_STATUSES.find((terminal) => terminal === status) ??
              "completed");
      for (const [entryId, entry] of history.entries) {
        if (entry["turnId"] !== nativeTurnId || !isOpenHistoryEntry(entry)) continue;
        const finalEntry = settledHistoryEntry(entry, { status: terminalStatus, completedAt });
        history.remember(entryId, finalEntry);
        yield* projectHistoryEntry(finalEntry, entryId, input.threadId);
      }
      const { providerRetry } = tracked;
      // A failed turn's terminal settles the same row.
      if (terminalStatus !== "failed")
        yield* providerRetries.publish(tracked, terminalStatus, completedAt);
      yield* emitAll(
        steerReceipts.ended(
          nativeTurnId,
          nonEmpty(turn?.["inputEntryId"]),
          terminalStatus === "completed",
        ),
      );
      const completedTurn = {
        ...providerTurn,
        status: terminalStatus,
        completedAt,
      } satisfies OrchestrationV2ProviderTurn;
      state.observedTurns.set(nativeTurnId, { turn: completedTurn, runId: turnInput?.runId });
      yield* emit({
        type: "provider_turn.updated",
        providerTurn: completedTurn,
      });
      const replaced = replacedTurnIds.delete(nativeTurnId);
      for (const [requestId, { runtimeRequest }] of requests.pending) {
        if (runtimeRequest.providerTurnId !== providerTurnId) continue;
        // The ingestor cancels questions and their timeline cards together, on a terminal event.
        if (runtimeRequest.kind === "user_input" && !replaced) requests.forget(requestId);
        else yield* requests.cancel(requestId, completedAt);
      }
      if (state.activeTurn === tracked) state.activeTurn = undefined;
      const owner = chain;
      if (owner && owner.turnId === nativeTurnId) {
        if (!owner.stopping && terminalStatus === "completed") {
          owner.waiting = completedTurn;
          yield* checkGoalEnd(owner, completedTurn).pipe(Effect.forkIn(connection.scope));
          return;
        }
        chain = undefined;
        yield* refreshGoal(
          owner,
          () => connection.client === owner.client && !chain && sessionIdOf() === owner.sessionId,
        );
      }
      if (!state.activeTurn) yield* updateThread("idle", undefined);
      // This turn can carry the ordinal of the run replacing it, which a terminal would end.
      if (replaced) return;
      yield* emit({
        type: "turn.terminal",
        providerThreadId: state.thread.id,
        providerTurnId,
        runOrdinal,
        threadDisposition: "reusable",
        ...(terminalStatus === "failed"
          ? {
              status: terminalStatus,
              failure: statedReason ?? vibeTurnFailure(turn?.["error"]),
              failureItemOrdinal: FAILURE_ITEM_ORDINAL,
              ...(providerRetry && {
                retry: providerRetry.retry,
                retryStartedAt: providerRetry.startedAt,
              }),
            }
          : { status: terminalStatus, failure: null }),
      });
      yield* wakes.offerUnread(terminalStatus);
      if (
        terminalStatus === "completed" &&
        turnInput !== undefined &&
        !turnInput.resume &&
        turnInput.restartContinuationOfRunId === undefined &&
        !(
          turnInput.message.createdBy === "agent" && turnInput.message.creationSource === "provider"
        ) &&
        !turnInput.message.text.trim().startsWith("/")
      ) {
        const attached = connection;
        const nativeSessionId = sessionIdOf();
        if (nativeSessionId !== undefined) {
          yield* runPromptSampler(
            turnInput.threadId,
            samplePromptSuggestion(
              attached.client,
              nativeSessionId,
              nativeTurnId,
              turnInput,
              // The RPC names only a session, so publish only while this is still the latest turn.
              () =>
                connection === attached &&
                attached.attachedSessionId === nativeSessionId &&
                state.activeTurn === undefined &&
                state.starting === undefined &&
                [...state.observedTurns.keys()].at(-1) === nativeTurnId,
            ),
          );
        }
      }
    });

    // Notifications include streaming deltas; avoid a span for each update.
    const onNotification = Effect.fnUntraced(function* (
      method: string,
      params: unknown,
      persistedTurn?: TurnStart,
      deferredTurn?: AdapterState["activeTurn"],
    ) {
      const record = asRecord(params) ?? {};
      const notificationSessionId = nonEmpty(record["sessionId"]);
      const currentSessionId = sessionIdOf();
      yield* mcpSignIn.onNotification(method, record);
      if (method === "runtime/updated") {
        if (
          !workspaceCwd ||
          !options.onWorkspaceRescan ||
          !currentSessionId ||
          notificationSessionId !== currentSessionId
        )
          return;
        const skills = decodeRuntimeSkills(asRecord(record["runtime"])?.["skills"]);
        if (Option.isNone(skills)) return;
        const commands = vibeSlashCommandsFromSkills(skills.value);
        if (!Equal.equals(lastCommands, commands)) {
          lastCommands = commands;
          yield* options.onWorkspaceRescan(workspaceCwd);
        }
        return;
      }
      if (method === "session/compacted") {
        yield* applyCompactionHandoff(record);
        return;
      }
      const childSession =
        notificationSessionId !== undefined && subagents.hasSession(notificationSessionId);
      if (
        notificationSessionId !== undefined &&
        currentSessionId !== undefined &&
        notificationSessionId !== currentSessionId
      ) {
        if (!childSession || !method.startsWith("history/entry")) return;
        const entry = yield* childThreads.receive(notificationSessionId, method, record);
        if (entry === undefined) {
          const entryId = nonEmpty(record["entryId"]);
          if (entryId) yield* reloadHistoryEntry(notificationSessionId, entryId, true);
          return;
        }
        if (entry["type"] !== "callback") return;
      }
      if (method === "session/snapshot") {
        const eventId = record["eventId"];
        const snapshot = asRecord(record["state"]);
        yield* updateProcesses(
          snapshot?.["backgroundProcesses"],
          typeof eventId === "number" ? eventId : undefined,
        );
        yield* providerRetries.update(state.activeTurn, snapshot?.["retrying"]);
        return;
      }
      if (method === "session/childSessionUpdated") {
        if (notificationSessionId === currentSessionId)
          yield* subagents.recordSession(record["childSession"]);
        return;
      }
      if (method === "session/updated") {
        const owner = chain;
        const patch = record["patch"];
        if (currentSessionId && notificationSessionId === currentSessionId && Array.isArray(patch))
          yield* contextMeter.applyPatch(currentSessionId, patch, record["eventId"]);
        if (
          owner &&
          isActiveGoal(owner) &&
          notificationSessionId === owner.sessionId &&
          Array.isArray(patch) &&
          patch.some((op) => {
            const path = asRecord(op)?.["path"];
            return path === "/goal" || (typeof path === "string" && path.startsWith("/goal/"));
          })
        ) {
          yield* refreshGoal(owner, () => isActiveGoal(owner));
        }
        return;
      }
      const eventId = record["eventId"];
      const historyEntryId =
        method === "history/entryUpdated"
          ? nonEmpty(record["entryId"])
          : method === "history/entryAdded"
            ? nonEmpty(asRecord(record["entry"])?.["id"])
            : undefined;
      const historyEventId = !childSession && typeof eventId === "number" ? eventId : undefined;
      const projectedEventId =
        historyEntryId === undefined ? undefined : history.eventId(historyEntryId);
      if (
        historyEventId !== undefined &&
        projectedEventId !== undefined &&
        historyEventId <= projectedEventId
      )
        return;
      if (method === "turn/started") return yield* onTurnStarted(record, persistedTurn);
      if (isTurnTerminalNotification(method))
        return yield* onTurnTerminal(method, params, record, deferredTurn);
      if (method === "history/entryAdded") {
        const entry = asRecord(record["entry"]);
        if (!entry || !historyEntryId || !state.thread) return;
        const previous = history.entries.get(historyEntryId);
        history.remember(historyEntryId, entry, historyEventId);
        wakes.read(entry);
        yield* providerRetries.recover(state.activeTurn, entry);
        yield* projectHistoryEntry(entry, historyEntryId, input.threadId, { previous });
        return;
      }
      if (method === "history/entryUpdated") {
        // An update carries a JSON patch for the stored entry, not the entry.
        if (!historyEntryId || !state.thread) return;
        const stored = history.entries.get(historyEntryId);
        if (!stored) {
          const sessionId = notificationSessionId ?? currentSessionId;
          if (sessionId) yield* reloadHistoryEntry(sessionId, historyEntryId, childSession);
          return;
        }
        const patch = Array.isArray(record["patch"]) ? record["patch"] : [];
        const patched = applyVibeHistoryPatch(stored, patch);
        history.remember(historyEntryId, patched, historyEventId);
        wakes.read(patched);
        yield* providerRetries.recover(state.activeTurn, patched);
        yield* projectHistoryEntry(patched, historyEntryId, input.threadId, {
          previous: stored,
          patch,
        });
        return;
      }
    }, notificationProjectionLock.withPermits(1));
    const flushDeferredTerminal: Effect.Effect<void> = Effect.suspend(() => {
      const deferred = [...state.deferredTerminals.values()];
      state.deferredTerminals.clear();
      return Effect.forEach(
        deferred,
        ({ method, params, turn }) => onNotification(method, params, undefined, turn),
        { discard: true },
      );
    });

    const recoverNotification = Effect.fnUntraced(function* (
      sessionId: string,
      method: string,
      params: unknown,
    ) {
      const record = asRecord(params);
      const activeTurn = state.activeTurn;
      if (!activeTurn || record?.["sessionId"] !== sessionId) return;
      const entryId = nonEmpty(record["entryId"]);
      if (method === "history/entryUpdated" && entryId && !history.entries.has(entryId)) {
        // Only native history can say which turn an entry never seen belongs to.
        return yield* reloadHistoryEntry(sessionId, entryId, false, activeTurn.nativeTurnId);
      }
      const entry =
        method === "history/entryAdded"
          ? asRecord(record["entry"])
          : method === "history/entryUpdated" && entryId
            ? history.entries.get(entryId)
            : undefined;
      if (isTurnTerminalNotification(method) || entry?.["turnId"] === activeTurn.nativeTurnId) {
        yield* onNotification(method, params);
      }
    });

    const receiveNotification = (method: string, params: unknown) =>
      Effect.suspend(() => {
        const projection = onNotification(method, params);
        if (!state.adoptingThread) return projection;
        const record = asRecord(params) ?? {};
        state.adoptingThread.push({
          replay: projection,
          startedTurnId:
            method === "turn/started" ? nonEmpty(asRecord(record["turn"])?.["id"]) : undefined,
          recover: (sessionId) => recoverNotification(sessionId, method, params),
        });
        return Effect.void;
      });

    // Approvals and questions arrive as `callback/call`, and are answered with `callback/result`.
    const projectCallback = Effect.fn("VibeAdapter.projectCallback")(function* (
      callback: NonNullable<ReturnType<typeof vibeCallback>>,
      delivered: Record<string, unknown>,
    ) {
      const rootSessionId = sessionIdOf();
      const nativeSessionId = callback.sessionId ?? rootSessionId;
      if (!nativeSessionId) return false;
      const turn = nativeSessionId === rootSessionId ? state.activeTurn : undefined;
      if (nativeSessionId === rootSessionId) {
        if (callback.turnId !== undefined && callback.turnId !== turn?.nativeTurnId) return false;
      } else if (!subagents.hasSession(nativeSessionId)) {
        return false;
      }
      const duplicate = requests.find(callback.callbackId, nativeSessionId);
      if (duplicate)
        return !connection.interactive || Equal.equals(duplicate[1].delivered, delivered);
      return yield* requests.open(callback, delivered, {
        sessionId: nativeSessionId,
        providerThreadId: state.thread?.id ?? null,
        turn,
      });
    });

    const onServerRequest = Effect.fn("VibeAdapter.onServerRequest")(function* (
      client: VibeClient,
      method: string,
      params: unknown,
    ) {
      if (method !== "callback/call") {
        return yield* unsupportedRequest(method);
      }
      const callback = vibeCallback(params);
      const delivered = asRecord(asRecord(params)?.["callback"]);
      if (!callback || !delivered) return refuseVibeCallback(params);
      if (
        connection.interactive &&
        (state.adoptingThread ||
          !chain ||
          chain.stopping ||
          chain.turnId !== callback.turnId ||
          chain.sessionId !== callback.sessionId ||
          chain.client !== client ||
          !callback.turnId)
      )
        return refuseVibeCallback(params);
      const projection = projectCallback(callback, delivered);
      const callbackSessionId = callback.sessionId ?? sessionIdOf();
      if (state.adoptingThread) {
        if (!callbackSessionId) return refuseVibeCallback(params);
        const cancel = Effect.suspend(() => {
          if (requests.find(callback.callbackId, callbackSessionId)) return Effect.succeed(true);
          return client
            .callbackResult({
              sessionId: callbackSessionId,
              callbackId: callback.callbackId,
              result:
                callback.kind === "user_input"
                  ? vibeQuestionResult([], {}, true)
                  : vibeApprovalResult("cancel"),
            })
            .pipe(
              Effect.asVoid,
              Effect.catchIf(isCallbackClosed, () => Effect.void),
              Effect.timeoutOption("2 seconds"),
              Effect.map(Option.isSome),
              Effect.orElseSucceed(() => false),
              Effect.interruptible,
            );
        });
        state.adoptingThread.push({
          replay: Effect.gen(function* () {
            if ((yield* projection) || (yield* cancel)) return;
            const unsettled = adapterError("Could not settle an untracked Vibe callback.");
            yield* Deferred.fail(termination, unsettled);
            return yield* unsettled;
          }),
          cancel,
        });
      } else if (!(yield* projection)) return refuseVibeCallback(params);
      return { callbackId: callback.callbackId, accepted: true };
    });

    const handleGoalHook = Effect.fn("VibeAdapter.goalHook")(function* (
      attached: VibeConnection,
      params: unknown,
    ) {
      const deny = { decision: "deny" };
      const hook = asRecord(params);
      const turnId = nonEmpty(hook?.["turnId"]);
      const kind = hook?.["hookType"];
      if (activating) yield* Deferred.await(activating);
      const owner = chain;
      if (
        !owner ||
        owner.stopping ||
        !turnId ||
        !attached.interactive ||
        attached.closing ||
        attached.client !== owner.client ||
        hook?.["sessionId"] !== owner.sessionId ||
        hook["parentSessionId"] != null ||
        state.adoptingThread ||
        !goalHooks.some((h) => h.id === hook["hookId"] && h.type === kind)
      )
        return deny;
      if (kind !== "pre_agent") {
        if (!isActiveGoalTurn(owner, turnId) || state.activeTurn?.nativeTurnId !== turnId)
          return deny;
        const live = yield* owner.client.sessionRead({
          sessionId: owner.sessionId,
          history: null,
          turns: { limit: 10 },
        });
        if (
          live.runtimeGeneration !== owner.generation ||
          live.state.session.id !== owner.sessionId ||
          !live.state.turns?.some(
            (t) => t.id === turnId && t.sessionId === owner.sessionId && t.status === "in_progress",
          ) ||
          state.deferredTerminals.has(turnId) ||
          attached.closing
        )
          return deny;
        const { goal } = live.state.session;
        const finalReport =
          kind === "pre_llm" &&
          goal?.goalId === owner.goal.goalId &&
          goal.objectiveRevision === owner.goal.objectiveRevision &&
          goal.objective === owner.goal.objective &&
          (goal.status === "complete" || goal.status === "blocked");
        return isActiveGoalTurn(owner, turnId) && (sameGoal(owner.goal, goal) || finalReport)
          ? { decision: "allow" }
          : deny;
      }
      if (!matchesGoalPrompt(hook["input"], owner.goal)) return deny;
      const previous = owner.waiting;
      if (state.activeTurn || (owner.turnId && !previous) || state.observedTurns.has(turnId))
        return deny;
      const snapshot = yield* owner.client.sessionRead({
        sessionId: owner.sessionId,
        history: { limit: 100 },
        turns: { limit: 10 },
      });
      const native = snapshot.state;
      const turn = native.turns?.find((t) => t.id === turnId);
      if (
        !turn ||
        snapshot.runtimeGeneration !== owner.generation ||
        native.session.id !== owner.sessionId ||
        native.activeCallbacks?.length !== 0 ||
        !ownsGoalTurn(native, turnId, owner.goal)
      )
        return deny;
      if (previous) {
        const turns = yield* owner.client.sessionTurnsList(owner.sessionId);
        const predecessor = turns.items.filter((t) => t.id === owner.turnId);
        if (
          predecessor.length !== 1 ||
          predecessor[0]?.sessionId !== owner.sessionId ||
          predecessor[0].status !== "completed"
        )
          return deny;
      }
      if (
        chain !== owner ||
        owner.stopping ||
        owner.waiting !== previous ||
        state.activeTurn ||
        requests.pending.size ||
        attached.closing
      )
        return deny;
      if (previous)
        owner.run = { ...owner.run, providerTurnOrdinal: owner.run.providerTurnOrdinal + 1 };
      delete owner.waiting;
      owner.turnId = turnId;
      state.starting = owner.run;
      yield* onNotification("turn/started", { sessionId: owner.sessionId, turn });
      if (chain !== owner || owner.stopping || state.starting) return deny;
      yield* Deferred.succeed(owner.admitted, undefined);
      return {
        decision: "allow",
        ...(!previous && owner.context.trim() ? { additionalContext: owner.context } : {}),
      };
    });

    const openConnection = Effect.fn("VibeAdapter.openConnection")(function* (interactive = false) {
      const scope = yield* Scope.fork(sessionScope);
      const { client, canInspectStoredSession, toolsFingerprint } = yield* spawnClient(
        interactive,
      ).pipe(
        Effect.provideService(Scope.Scope, scope),
        Effect.onError(() => Scope.close(scope, Exit.void)),
      );
      const connection: VibeConnection = {
        interactive,
        canInspectStoredSession,
        client,
        scope,
        closing: false,
        attachedSessionId: undefined,
        unreconciledSessionId: undefined,
        toolsFingerprint,
        loadedSettings: undefined,
      };
      openConnections.add(connection);
      yield* Scope.addFinalizer(
        scope,
        Effect.sync(() => openConnections.delete(connection)),
      );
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
        Effect.suspend(() => {
          if (method === "hooks/invoke")
            return handleGoalHook(connection, params).pipe(
              Effect.timeout("7 seconds"),
              Effect.orElseSucceed(() => ({ decision: "deny" })),
            );
          if (acceptsEvents()) {
            return onServerRequest(client, method, params);
          }
          if (method === "callback/call")
            return Effect.succeed<unknown>(refuseVibeCallback(params));
          return Effect.fail(
            new VibeAppServerError.VibeAppServerRequestError({
              method,
              code: "conflict",
              detail: "No attached Vibe session.",
            }),
          );
        }),
      );
      yield* client.awaitTermination.pipe(
        Effect.catch((cause) =>
          connection.closing
            ? Effect.void
            : Deferred.fail(
                termination,
                state.starting ? unconfirmedStart(cause) : protocolError(cause),
              ),
        ),
        Effect.forkIn(scope),
      );
      return connection;
    });
    let connection: VibeConnection = yield* openConnection();

    /** The settings files Vibe reads for this thread, as they are now. */
    const readSettings = (cwd: string | null | undefined) =>
      readVibeSettings(options.environment, cwd ?? host.paths.cwd).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
      );

    /**
     * Remembers the settings Vibe loads, unless an edit makes it unclear which ones it read.
     * Vibe applies edited tool rules at once but keeps reporting the ones it loaded.
     */
    const trackSettings = Effect.fn("trackSettings")(function* <A, E, R>(
      cwd: string | null | undefined,
      load: Effect.Effect<A, E, R>,
    ) {
      connection.loadedSettings = undefined;
      const before = yield* readSettings(cwd);
      const result = yield* load;
      if ((yield* readSettings(cwd)) === before) connection.loadedSettings = before;
      return result;
    });

    /**
     * Reloads Vibe's settings when the files changed since it loaded them. A reload also
     * refetches remote catalogs and restarts MCP discovery, so it is too slow for every message.
     */
    const syncSettings = Effect.fnUntraced(function* (
      cwd: string | null | undefined,
      mode: RuntimeMode,
    ) {
      // Full access asks for no prompts, so a stale rule cannot skip one.
      if (mode === "full-access") return;
      const sessionId = connection.attachedSessionId;
      if (sessionId === undefined) return;
      if ((yield* readSettings(cwd)) === connection.loadedSettings) return;
      yield* trackSettings(
        cwd,
        connection.client.configReload(sessionId).pipe(Effect.mapError(protocolError)),
      );
      if (connection.loadedSettings === undefined) {
        return yield* adapterError(
          "Your Vibe settings changed while they were loading. Send the message again.",
        );
      }
    });

    const retireConnection = Effect.fn("VibeAdapter.retireConnection")(function* (
      retiring: typeof connection,
    ) {
      retiring.closing = true;
      const nativeSessionId = retiring.attachedSessionId;
      retiring.attachedSessionId = undefined;
      if (nativeSessionId) {
        yield* retiring.client
          .sessionStop({ sessionId: nativeSessionId })
          .pipe(Effect.timeoutOption("2 seconds"), Effect.ignore);
      }
      yield* Scope.close(retiring.scope, Exit.void);
    });

    const replaceConnection = Effect.fn("VibeAdapter.replaceConnection")(function* (
      interactive = false,
    ) {
      const old = connection;
      connection = yield* openConnection(interactive);
      yield* retireConnection(old);
    });

    const reloadHistoryEntry = Effect.fnUntraced(function* (
      sessionId: string,
      entryId: string,
      childSession: boolean,
      onlyTurnId?: string,
    ): Effect.fn.Return<void> {
      const pending = historyReloads.get(entryId);
      if (pending) {
        pending.revision++;
        return;
      }
      const attached = connection;
      if (attached.closing) return;
      const reload = { revision: 0 };
      historyReloads.set(entryId, reload);
      yield* Effect.gen(function* () {
        while (
          historyReloads.get(entryId) === reload &&
          !attached.closing &&
          (childSession ? subagents.hasSession(sessionId) : sessionIdOf() === sessionId)
        ) {
          const revision = reload.revision;
          const entry = yield* vibeHistoryPages(sessionId, attached.client).pipe(
            Stream.flattenIterable,
            Stream.filter((item) => item["id"] === entryId),
            Stream.runHead,
          );
          const reread = yield* notificationProjectionLock.withPermits(1)(
            Effect.gen(function* () {
              if (
                historyReloads.get(entryId) !== reload ||
                attached.closing ||
                history.entries.has(entryId)
              )
                return false;
              // The page has no watermark, so a patch received during the read needs another read.
              if (revision !== reload.revision) return true;
              if (Option.isNone(entry))
                return yield* protocolError("Vibe history no longer contains the updated entry.");
              if (childSession) {
                if (!subagents.hasSession(sessionId)) return false;
                yield* childThreads.adopt(sessionId, entryId, entry.value);
                if (entry.value["type"] !== "callback") return false;
              }
              const nativeTurnId = nonEmpty(entry.value["turnId"]);
              if (onlyTurnId !== undefined && nativeTurnId !== onlyTurnId) return false;
              const turn =
                nativeTurnId === undefined
                  ? undefined
                  : state.observedTurns.get(nativeTurnId)?.turn;
              const recovered =
                turn?.completedAt != null && isOpenHistoryEntry(entry.value)
                  ? settledHistoryEntry(entry.value, {
                      status: turn.status,
                      completedAt: turn.completedAt,
                    })
                  : entry.value;
              history.remember(entryId, recovered);
              yield* projectHistoryEntry(recovered, entryId, input.threadId, {
                previous: undefined,
                replaceOutput: true,
              });
              return false;
            }),
          );
          if (!reread) return;
        }
      }).pipe(
        historyReloadLock.withPermits(1),
        Effect.timeout("10 seconds"),
        Effect.catch(() => Effect.logWarning("Could not reload an updated Vibe history entry")),
        Effect.ensuring(
          Effect.suspend(() => {
            if (historyReloads.get(entryId) === reload) historyReloads.delete(entryId);
            return flushDeferredTerminal;
          }),
        ),
        // Started here: a fiber interrupted before it runs would never release a held terminal.
        Effect.forkIn(attached.scope, { startImmediately: true }),
      );
    });

    const trackedTerminalTurn = (turns: ReadonlyArray<VibeAppServer.PublicTurn>) =>
      turns.find(
        (turn) =>
          turn.id === state.activeTurn?.nativeTurnId &&
          VibeAppServer.TERMINAL_TURN_STATUSES.some((status) => status === turn.status),
      );

    const recoverFailedAdoption = Effect.fn("VibeAdapter.recoverFailedAdoption")(function* (
      sessionId: string,
      adoption: ThreadAdoption,
    ) {
      const activeTurn = state.activeTurn;
      const { snapshot } = adoption;
      if (activeTurn && snapshot) {
        for (const [entryId, entry] of vibeHistoryEntries(snapshot.state.history)) {
          if (entry["turnId"] !== activeTurn.nativeTurnId) continue;
          const previous = history.entries.get(entryId);
          history.remember(entryId, entry, snapshot.watermark);
          yield* projectHistoryEntry(entry, entryId, input.threadId, { previous });
        }
      }
      for (const event of adoption.notifications) {
        yield* event.recover?.(sessionId) ?? Effect.void;
      }
      const settled = trackedTerminalTurn(snapshot?.state.turns ?? []);
      if (settled) {
        connection.unreconciledSessionId = undefined;
        yield* onNotification("turn/completed", { sessionId, turn: settled });
      }
      state.adoptingThread = undefined;
    });

    /**
     * Whether the user's tools changed since this process started. It has to be replaced to get
     * them, so while it still has work it keeps the old ones and a later turn asks again.
     */
    const needsToolsRestart = Effect.fn("VibeAdapter.needsToolsRestart")(function* (
      turnInput: TurnInput,
    ) {
      const { message, resume, restartContinuationOfRunId, threadId } = turnInput;
      const wake = message.createdBy === "agent" && message.creationSource === "provider";
      if (wake || resume || restartContinuationOfRunId !== undefined) return false;
      let mcpSession = yield* mcpSessions.read(threadId);
      if (mcpSession?.refreshGatewayTools)
        mcpSession = yield* mcpSession.refreshGatewayTools(turnInput.appThread);
      return (
        !connection.closing &&
        connection.toolsFingerprint !== (mcpSession?.tools?.fingerprint ?? "") &&
        !isBusy() &&
        !hasBackgroundWork() &&
        state.thread?.goal?.status !== "active"
      );
    });

    const ensureNativeThread = Effect.fn("VibeAdapter.ensureThread")(function* (
      ensureInput: ProviderAdapter.ProviderAdapterEnsureThreadInput,
      adoption: ThreadAdoption,
    ) {
      if (connection.closing) yield* replaceConnection();
      const agent = vibeAgentForRuntimeMode(ensureInput.runtimePolicy.runtimeMode);
      const threadCwd = ensureInput.runtimePolicy.cwd ?? cwd;
      const checkout = yield* Effect.option(fileSystem.realPath(threadCwd));
      const nativeId = ensureInput.forceNewNativeThread
        ? undefined
        : (ensureInput.existingProviderThread?.nativeThreadRef?.nativeId ?? undefined);
      if (nativeId && !connection.interactive && !connection.attachedSessionId && !state.thread) {
        // A crash can leave a native activation newer than T3's persisted thread projection.
        const stored = connection.canInspectStoredSession
          ? yield* connection.client
              .sessionRead({ sessionId: nativeId, history: { limit: 500 }, turns: { limit: 10 } })
              .pipe(
                Effect.timeout("5 seconds"),
                Effect.mapError((cause) =>
                  cause._tag === "VibeAppServerRequestError" && cause.code === "not_found"
                    ? protocolError(cause)
                    : unconfirmed("Vibe could not inspect the saved session.", cause),
                ),
              )
          : undefined;
        if (stored && stored.state.session.id !== nativeId)
          return yield* unconfirmed("Vibe returned another session.");
        const goal = stored ? stored.state.session.goal : ensureInput.existingProviderThread?.goal;
        if (
          goal &&
          (!stored ||
            goal.status === "active" ||
            stored.state.turns?.some(
              (t) =>
                t.status === "in_progress" ||
                (stored.state.session.goal &&
                  goalTurnNotice(stored.state, t.id, stored.state.session.goal.goalId)),
            ))
        )
          yield* replaceConnection(true).pipe(
            Effect.mapError((cause) =>
              unconfirmed("Vibe could not restore the goal hooks.", cause),
            ),
          );
      }
      const mcpSession = yield* mcpSessions.read(ensureInput.threadId);
      // No `worktree`: T3 already owns the checkout, so Vibe runs in place at `cwd`. Vibe
      // rejects `worktree` on resume, and `existing` fails outside linked worktrees.
      const agentConfig = {
        mcpServers: yield* vibeMcpServers(mcpSession),
        cwd: threadCwd,
        headless: !connection.interactive,
        trustWorkspace: false,
        ...agent,
      };
      const attached = connection;
      const previousAttachment = attached.attachedSessionId;
      const previousUnreconciled = attached.unreconciledSessionId;
      const previousSessionId = previousAttachment ?? previousUnreconciled;
      attached.attachedSessionId = undefined;
      attached.unreconciledSessionId =
        nativeId === previousSessionId ? previousSessionId : undefined;
      const open = nativeId
        ? attached.client.sessionResume({ sessionId: nativeId, agentConfig, historyLimit: 500 })
        : attached.client.sessionStart({
            agentConfig,
            ...(ensureInput.title ? { title: ensureInput.title } : {}),
            ...(ensureInput.modelSelection.model
              ? { model: resolveVibeModelId(ensureInput.modelSelection.model) }
              : {}),
            sessionOnly: true,
            reasoningEffort: getModelSelectionStringOptionValue(
              ensureInput.modelSelection,
              "thinking",
            ),
          });
      let started = yield* open.pipe(
        Effect.timeoutOrElse({
          duration: "30 seconds",
          orElse: () =>
            Effect.suspend(() => {
              adoption.unconfirmedOpen = "timeout";
              return Effect.fail(
                new VibeAppServerError.VibeAppServerProtocolError({
                  detail: "Timed out opening the Vibe session.",
                }),
              );
            }),
        }),
        Effect.tapError((cause) =>
          Effect.sync(() => {
            if (!unconfirmedRequest(cause)) {
              attached.attachedSessionId = previousAttachment;
              attached.unreconciledSessionId = previousUnreconciled;
            } else if (
              attached.unreconciledSessionId === undefined ||
              cause._tag !== "VibeAppServerProtocolError"
            ) {
              adoption.unconfirmedOpen ??= "unconfirmed";
            }
          }),
        ),
        Effect.tapError((cause) =>
          cause._tag === "VibeAppServerRequestError" && cause.code === "unauthorized"
            ? (options.onSessionAuthenticationRequired ?? Effect.void)
            : Effect.void,
        ),
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            adoption.unconfirmedOpen = "interrupted";
          }),
        ),
        Effect.mapError((cause) =>
          sessionOpenError(cause, {
            resumedThread: nativeId === undefined ? undefined : ensureInput.existingProviderThread,
            interactive: attached.interactive,
            model: resolveVibeModelId(ensureInput.modelSelection.model),
          }),
        ),
      );
      const nativeThreadId = started.state.session.id;
      attached.pristine = nativeId === undefined;
      const resumedGoal = started.state.session.goal;
      const leftover = started.state.turns?.find((t) => t.status === "in_progress");
      if (
        nativeId &&
        resumedGoal &&
        leftover &&
        started.state.session.id === nativeId &&
        started.runtimeGeneration &&
        ownsGoalTurn(started.state, leftover.id, resumedGoal) &&
        !chain
      ) {
        // Only stop a positively identified goal continuation, never all work on cold resume.
        yield* attached.client
          .turnInterrupt({ sessionId: nativeId, expectedTurnId: leftover.id })
          .pipe(
            Effect.timeout("5 seconds"),
            Effect.mapError((cause) =>
              unconfirmed("Vibe did not confirm interruption of the previous goal turn.", cause),
            ),
          );
        const confirmed = yield* attached.client
          .sessionRead({ sessionId: nativeId, history: { limit: 500 }, turns: { limit: 500 } })
          .pipe(
            Effect.timeout("5 seconds"),
            Effect.mapError((cause) =>
              unconfirmed("Vibe could not verify the previous goal turn stopped.", cause),
            ),
          );
        if (
          confirmed.runtimeGeneration !== started.runtimeGeneration ||
          confirmed.state.session.id !== nativeId ||
          confirmed.state.activeCallbacks?.length !== 0 ||
          !confirmed.state.turns?.some((t) => t.id === leftover.id && t.status === "interrupted")
        ) {
          return yield* unconfirmed(
            "Vibe could not confirm interruption of the previous goal turn.",
          );
        }
        started = confirmed;
      }
      if (
        resumedGoal &&
        leftover &&
        started.state.turns?.some((t) => t.status === "in_progress") &&
        attached.interactive
      ) {
        return yield* unconfirmed(
          "Vibe could not identify the unfinished turn in the goal session.",
        );
      }
      const sameNativeSession = nativeThreadId === sessionIdOf();
      // A same-session resume can settle the tracked turn even if adoption fails.
      attached.unreconciledSessionId = nativeId && sameNativeSession ? nativeThreadId : undefined;
      // The open response's history and event watermark describe the same instant.
      const nativeState = started.state;
      const watermark = nativeState.eventId ?? started.lastEventId;
      if (attached.unreconciledSessionId !== undefined)
        adoption.snapshot = { state: nativeState, watermark };
      // Vibe's own settings can overrule the mode asked for, so T3 must not show it unconfirmed.
      const response = yield* attached.client
        .request("runtime/read", { sessionId: nativeThreadId })
        .pipe(answerWithin("5 seconds"));
      const problem = vibePermissionProblem(agent, Option.getOrUndefined(response));
      if (problem) return yield* keepsNativeThread(ensureInput, problem);
      // A tool rule can bypass the session's ask policy, so read the rules Vibe applies.
      if (!agent.autoApprove && problem === undefined) {
        const rules = yield* readToolRules(attached.client, nativeThreadId).pipe(
          Effect.map((tools) => toolRuleProblem(tools, agent)),
          Effect.catch((cause) => Effect.succeed(cause)),
        );
        if (rules) return yield* keepsNativeThread(ensureInput, rules);
      }
      attached.runtimeMode = ensureInput.runtimePolicy.runtimeMode;
      // The settings Vibe just loaded, so a later edit is the only reason to reload them.
      attached.loadedSettings = yield* readSettings(ensureInput.runtimePolicy.cwd);
      const reportedCwd = started.state.session.cwd;
      const nativeCheckout =
        reportedCwd == null ? checkout : yield* Effect.option(fileSystem.realPath(reportedCwd));
      const inThreadCheckout =
        Option.isSome(checkout) &&
        Option.isSome(nativeCheckout) &&
        checkout.value === nativeCheckout.value;
      const updatedAt = yield* DateTime.now;
      const nativeTurns = nativeState.turns ?? [];
      if (!sameNativeSession) {
        for (const requestId of requests.pending.keys()) {
          yield* requests.cancel(requestId, updatedAt);
        }
        state.activeTurn = undefined;
        state.recoveredStop = undefined;
        state.observedTurns.clear();
        subagents.clear();
        backgroundProcesses.clear();
        wakes.forget();
        childThreads.clear();
        state.turnOrdinals.clear();
        historyReloads.clear();
        state.deferredTerminals.clear();
        state.manualCompactions.clear();
        instructions.forget();
      }
      for (const turn of ensureInput.providerThreadTurns ?? []) {
        const id = turn.nativeTurnRef?.nativeId;
        if (id != null) state.turnOrdinals.set(id, turn.ordinal);
      }
      yield* subagents.adoptSessions(nativeState.childSessions, false);
      contextMeter.adopt(nativeState.session, watermark);
      yield* contextMeter.loadWindow(nativeThreadId);
      const thread: OrchestrationV2ProviderThread = {
        ...(ensureInput.existingProviderThread ?? newProviderThread(nativeThreadId, updatedAt)),
        contextUsage: contextMeter.snapshot(),
        providerInstanceId: options.instanceId,
        providerSessionId,
        ...(nativeState.session.goal !== undefined
          ? {
              goal: nativeState.session.goal
                ? providerGoalFromVibe(nativeState.session.goal)
                : null,
            }
          : {}),
        appThreadId: ensureInput.threadId,
        nativeThreadRef: nativeRef(nativeThreadId),
        status: state.activeTurn ? "active" : "idle",
        pendingBackgroundTasks: backgroundProcesses.tasks(),
        updatedAt,
      };
      const runningTurn = nativeTurns.find((turn) => turn.status === "in_progress");
      const trackedTurnId = state.activeTurn?.nativeTurnId;
      let settledTurn = trackedTerminalTurn(nativeTurns);
      const settleTrackedTurn = Effect.suspend(() => {
        const turn = settledTurn;
        settledTurn = undefined;
        return turn
          ? onNotification("turn/completed", { sessionId: nativeThreadId, turn })
          : Effect.void;
      });
      const previousSnapshotEntries = new Map<string, Record<string, unknown> | undefined>();
      // The same live session has already supplied the pre-resume baseline for tracked entries.
      for (const [id, entry] of history.entries) {
        if (
          !sameNativeSession ||
          trackedTurnId === undefined ||
          entry["turnId"] !== trackedTurnId
        ) {
          history.forget(id);
        }
      }
      for (const [entryId, entry] of vibeHistoryEntries(nativeState.history)) {
        previousSnapshotEntries.set(entryId, history.entries.get(entryId));
        history.remember(entryId, entry, watermark);
      }
      if (!sameNativeSession || workspaceCwd !== threadCwd) lastCommands = undefined;
      workspaceCwd = inThreadCheckout ? threadCwd : undefined;
      state.thread = thread;
      yield* emit({
        type: "provider_thread.updated",
        providerThread: thread,
      });
      yield* updateProcesses(nativeState.backgroundProcesses, watermark, true);
      const projectSnapshotEntries = Effect.fnUntraced(function* (nativeTurnId: string) {
        for (const [entryId, entry] of history.entries) {
          if (entry["turnId"] === nativeTurnId && previousSnapshotEntries.has(entryId)) {
            yield* projectHistoryEntry(entry, entryId, ensureInput.threadId, {
              previous: previousSnapshotEntries.get(entryId),
            });
          }
        }
      });
      if (trackedTurnId !== undefined) yield* projectSnapshotEntries(trackedTurnId);
      if (runningTurn) {
        yield* settleTrackedTurn;
        const persistedTurn = ensureInput.providerThreadTurns?.find(
          (turn) =>
            turn.providerThreadId === thread.id && turn.nativeTurnRef?.nativeId === runningTurn.id,
        );
        yield* onNotification(
          "turn/started",
          { sessionId: nativeThreadId, turn: runningTurn },
          persistedTurn,
        );
        if (runningTurn.id !== trackedTurnId) yield* projectSnapshotEntries(runningTurn.id);
      }
      for (const entry of history.entries.values()) {
        if (entry["type"] === "agent_result" && !entry["turnId"]) yield* subagents.update(entry);
      }
      let replayed = 0;
      for (const event of adoption.notifications) {
        if (settledTurn && event.startedTurnId && event.startedTurnId !== settledTurn.id) {
          yield* settleTrackedTurn;
        }
        yield* event.replay;
        replayed++;
      }
      if (settledTurn) {
        yield* settleTrackedTurn;
        // Settling the snapshot can suspend while the reader buffers more events.
        for (; replayed < adoption.notifications.length; replayed++) {
          yield* adoption.notifications[replayed]!.replay;
        }
      }
      attached.attachedSessionId = nativeThreadId;
      attached.unreconciledSessionId = undefined;
      state.adoptingThread = undefined;
      yield* mcpSignIn.onAttached;
      if (options.onSessionAttached !== undefined) {
        yield* options
          .onSessionAttached(attached.client, () =>
            attached.closing ? undefined : attached.attachedSessionId,
          )
          .pipe(Effect.provideService(Scope.Scope, attached.scope));
      }
      return state.thread ?? thread;
    });

    const turnInputLock = yield* Semaphore.make(1);

    const adoptThread: ProviderAdapter.ProviderAdapterSessionRuntime["ensureThread"] = (
      ensureInput,
    ) =>
      Effect.suspend(() => {
        if (ensureInput.runtimePolicy.interactionMode === "plan")
          return Effect.fail(keepsNativeThread(ensureInput, PLAN_MODE_UNSUPPORTED));
        if (chain && state.thread) {
          if (
            !ensureInput.forceNewNativeThread &&
            ensureInput.existingProviderThread?.id === state.thread.id
          )
            return Effect.succeed(state.thread);
          return Effect.fail(adapterError("Stop the active Vibe goal before changing sessions."));
        }
        const adoption: ThreadAdoption = { notifications: [] };
        state.adoptingThread = adoption.notifications;
        return ensureNativeThread(ensureInput, adoption).pipe(
          Effect.onError(() =>
            Effect.gen(function* () {
              if (connection.attachedSessionId !== undefined) {
                // A committed adoption has already replayed its buffer.
                if (state.adoptingThread) {
                  for (const event of adoption.notifications) yield* Effect.ignore(event.replay);
                }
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
              // A tracked turn whose terminal is only held back has a known outcome.
              const unresolvedOpen =
                adoption.unconfirmedOpen !== undefined &&
                (sessionId === undefined ||
                  (state.activeTurn !== undefined &&
                    !state.deferredTerminals.has(state.activeTurn.nativeTurnId)) ||
                  state.starting !== undefined);
              // A failed callback replay has already failed `termination`; the connection is unusable.
              if (Deferred.isDoneUnsafe(termination)) {
                yield* retireConnection(connection);
                return;
              }
              if (unresolvedOpen || outcomes.some((settled) => !settled)) {
                yield* retireConnection(connection);
                yield* Deferred.fail(
                  termination,
                  adapterError(
                    unresolvedOpen
                      ? adoption.unconfirmedOpen === "timeout"
                        ? "Timed out recovering the Vibe session."
                        : adoption.unconfirmedOpen === "interrupted"
                          ? "Could not recover the Vibe session after an interrupted open."
                          : "Could not confirm the Vibe session opened."
                      : "Could not cancel a pending Vibe callback during session recovery.",
                  ),
                );
              }
            }),
          ),
          Effect.ensuring(
            Effect.sync(() => {
              state.adoptingThread = undefined;
            }),
          ),
        );
      });

    const ensureThread: ProviderAdapter.ProviderAdapterSessionRuntime["ensureThread"] = (input) =>
      turnInputLock.withPermits(1)(adoptThread(input));

    const goalControlTurn = (turnInput: TurnInput, reply: string | null) =>
      completeGoalControlTurn(emit, idAllocator.derive, turnInput, reply);

    const prepareTurnMessage = Effect.fn("VibeAdapter.prepareTurnMessage")(function* (
      text: string,
      attachments: ReadonlyArray<ChatAttachment>,
    ) {
      const images = yield* readVibeImageAttachments(attachments, host.resolveAttachmentPath).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
      );
      const message = yield* providerMessageTextWithAttachmentPaths({
        text,
        attachments,
        resolveAttachmentPath: host.resolveAttachmentPath,
        resolveExtractedTextPath: host.resolveExtractedTextPath,
      });
      return { text: message, images };
    });

    const applyRuntimeMode: ProviderAdapter.ProviderAdapterSessionRuntime["applyRuntimeMode"] =
      Effect.fn("VibeAdapter.applyRuntimeMode")(function* ({ providerThread, runtimeMode }) {
        const sessionId = connection.attachedSessionId;
        if (sessionId === undefined || sessionId !== providerThread.nativeThreadRef?.nativeId)
          return;
        const agent = vibeAgentForRuntimeMode(runtimeMode);
        const response = yield* connection.client
          .request("session/approvalPolicy/update", {
            sessionId,
            approvalPolicy: agent.autoApprove ? "auto-approve" : agent.agent,
          })
          .pipe(answerWithin("5 seconds"));
        let problem = vibePermissionProblem(agent, Option.getOrUndefined(response));
        if (problem === undefined && !agent.autoApprove) {
          problem = yield* readToolRules(connection.client, sessionId).pipe(
            Effect.map((tools) => toolRuleProblem(tools, agent)),
            Effect.catch((cause) => Effect.succeed(cause)),
          );
        }
        const previous = connection.runtimeMode ?? "full-access";
        connection.runtimeMode = runtimeMode;
        if (!problem) return;
        // Without a looser mode Vibe only asks more than needed. Reopening the session for the next
        // turn applies it, or tells the user why Vibe refuses.
        if (!isRuntimeModeAbove(previous, runtimeMode)) {
          connection.toolsFingerprint = undefined;
          return yield* Effect.logWarning(problem.message);
        }
        // Without a stricter one, work could go on with more access than T3 shows.
        yield* Deferred.fail(
          termination,
          unconfirmed("Stopped Vibe because it did not confirm the new permission mode.", problem),
        );
      });

    /** Shows, clears, pauses or starts the session's native goal. Only starting one runs a turn. */
    const runGoalCommand = Effect.fn("VibeAdapter.runGoalCommand")(function* (
      command: NonNullable<ReturnType<typeof parseGoalCommand>>,
      turnInput: TurnInput,
      nativeSessionId: string,
      context: string,
    ) {
      const snapshot = yield* readSession(connection.client, {
        sessionId: nativeSessionId,
        history: null,
        turns: { limit: 10 },
      });
      const { session, turns, activeCallbacks, turnQueue } = snapshot.state;
      const generation = snapshot.runtimeGeneration;
      if (
        !generation ||
        session.id !== nativeSessionId ||
        !session.capabilities?.supportsGoals ||
        !connection.interactive
      )
        return yield* adapterError("The attached Vibe session cannot run native goals.");
      const current = session.goal ?? null;
      yield* projectGoal(current);
      if (command.type === "show" || (!current && command.type !== "set")) {
        return yield* goalControlTurn(
          turnInput,
          current ? describeVibeGoal(current) : "No goal is set.",
        );
      }
      if (
        activeCallbacks?.length !== 0 ||
        !turns ||
        turns.some((t) => t.status === "in_progress") ||
        requests.pending.size ||
        hasLiveChild()
      )
        return yield* adapterError(
          "Wait for Vibe to settle the current turn before changing its goal.",
        );
      if (command.type === "clear" && current) {
        const result = yield* connection.client
          .goalClear({
            sessionId: nativeSessionId,
            expectedGoalId: current.goalId,
            idempotencyKey: "clear-" + turnInput.attemptId,
          })
          .pipe(Effect.timeout("5 seconds"), Effect.mapError(protocolError));
        if (!result.cleared) return yield* adapterError("Vibe did not clear the current goal.");
        yield* projectGoal(null);
        return yield* goalControlTurn(turnInput, null);
      }
      if (command.type === "pause" && current?.status !== "active")
        return yield* goalControlTurn(turnInput, null);
      if (
        command.type !== "pause" &&
        (session.loops?.length !== 0 || turnQueue?.items.length !== 0 || turnQueue.paused)
      )
        return yield* adapterError(
          "Finish queued work and remove scheduled Vibe loops before starting a goal.",
        );
      if (command.type !== "pause") yield* turnInput.onPromptOffer ?? Effect.void;
      const gate = yield* Deferred.make<void>();
      activating = gate;
      const release = Effect.suspend(() => {
        if (activating === gate) activating = undefined;
        return Deferred.succeed(gate, undefined);
      });
      const { goal } = yield* connection.client
        .goalSet({
          sessionId: nativeSessionId,
          ...(current
            ? { expectedGoalId: current.goalId, expectedRevision: current.revision }
            : {}),
          ...(command.type === "set"
            ? { objective: command.objective, replace: current !== null }
            : {}),
          idempotencyKey: "goal-" + turnInput.attemptId,
          status: command.type === "pause" ? "paused" : "active",
        })
        .pipe(
          Effect.timeout("10 seconds"),
          Effect.mapError(protocolError),
          Effect.onError(() => release),
        );
      if (goal.status !== "active" || connection.attachedSessionId !== nativeSessionId) {
        yield* release;
        if (connection.attachedSessionId !== nativeSessionId)
          return yield* unconfirmed("Vibe changed sessions while setting the goal.");
        yield* projectGoal(goal);
        return yield* goalControlTurn(turnInput, describeVibeGoal(goal));
      }
      const owner: GoalChain = {
        sessionId: nativeSessionId,
        client: connection.client,
        generation,
        goal,
        context,
        run: turnInput,
        admitted: yield* Deferred.make<void>(),
        stopping: false,
      };
      chain = owner;
      yield* release;
      yield* projectGoal(goal);
      yield* Deferred.await(owner.admitted).pipe(
        Effect.timeoutOrElse({
          duration: "12 seconds",
          orElse: () => Effect.fail(adapterError("Vibe did not confirm the first goal turn.")),
        }),
        Effect.onError(() =>
          Effect.gen(function* () {
            yield* pauseOwned(owner);
            if (chain === owner) chain = undefined;
          }),
        ),
      );
    });

    const startTurn: ProviderAdapter.ProviderAdapterSessionRuntime["startTurn"] = Effect.fn(
      "VibeAdapter.startTurn",
    )(function* (turnInput) {
      wakes.supersede();
      const continuation = turnInput.resume || turnInput.restartContinuationOfRunId !== undefined;
      const command = continuation ? null : parseGoalCommand(turnInput.message);
      if (chain)
        return yield* adapterError("Stop the active Vibe goal before starting another turn.");
      if (turnInput.runtimePolicy.interactionMode === "plan")
        return yield* adapterError(PLAN_MODE_UNSUPPORTED);
      const interactive = command !== null;
      const switchMode = interactive !== connection.interactive;
      const changedTools = yield* needsToolsRestart(turnInput);
      const fresh =
        connection.pristine === true &&
        state.observedTurns.size === 0 &&
        history.entries.size === 0;
      if (switchMode) {
        if (isBusy())
          return yield* adapterError("Wait for Vibe to finish before changing the goal.");
        if (!backgroundProcesses.isEmpty())
          return yield* adapterError(
            "Starting or leaving a goal would end the commands Vibe runs in the background. Wait for them to finish, or press Stop, then send the message again.",
          );
        if (!interactive && connection.attachedSessionId) {
          const current = yield* readSession(connection.client, {
            sessionId: connection.attachedSessionId,
            history: null,
            turns: { limit: 10 },
          });
          if (
            current.state.session.id !== connection.attachedSessionId ||
            current.state.session.goal?.status === "active" ||
            current.state.activeCallbacks?.length !== 0 ||
            !current.state.turns ||
            current.state.turns.some((t) => t.status === "in_progress")
          )
            return yield* adapterError(
              "Pause or clear the current Vibe goal before sending another message.",
            );
        }
      }
      if (switchMode || changedTools) yield* replaceConnection(interactive);
      if (connection.attachedSessionId === undefined) {
        yield* adoptThread({
          threadId: turnInput.threadId,
          existingProviderThread: state.thread ?? turnInput.providerThread,
          ...((switchMode || changedTools) && fresh ? { forceNewNativeThread: true } : {}),
          runtimePolicy: turnInput.runtimePolicy,
          modelSelection: turnInput.modelSelection,
        });
      }
      const adopted = state.activeTurn;
      if (continuation && adopted && !adopted.run && !state.starting) {
        // Vibe resumes an interrupted turn when its session reopens; the continuation takes it over.
        state.activeTurn = undefined;
        state.observedTurns.delete(adopted.nativeTurnId);
        state.starting = turnInput;
        return yield* onNotification(
          "turn/started",
          { sessionId: connection.attachedSessionId, turn: { id: adopted.nativeTurnId } },
          adopted.providerTurn,
        );
      }
      if (adopted && !adopted.run && !state.starting) yield* stopRunlessTurn(adopted);
      if (state.activeTurn || state.starting) {
        return yield* adapterError(
          "Wait for the active Vibe turn to finish before starting another.",
        );
      }
      const nativeSessionId = connection.attachedSessionId;
      if (nativeSessionId === undefined) {
        return yield* adapterError("No Mistral Vibe session owns this thread.");
      }
      yield* syncSettings(turnInput.runtimePolicy.cwd, turnInput.runtimePolicy.runtimeMode);
      /** Vibe has not taken the prompt, so the same message can be sent again. */
      const refused = (cause: unknown) =>
        new ProviderAdapter.ProviderAdapterTurnStartError({
          driver: VIBE_PROVIDER,
          threadId: turnInput.threadId,
          providerThreadId: turnInput.providerThread.id,
          runId: turnInput.runId,
          cause,
          refusedBeforePrompt: true,
        });
      const message = yield* prepareTurnMessage(
        turnInput.resume ? "Continue where you left off." : turnInput.message.text,
        turnInput.message.attachments,
      ).pipe(Effect.mapError(refused));
      const modelAlias = resolveVibeModelId(turnInput.modelSelection.model);
      const thinking = getModelSelectionStringOptionValue(turnInput.modelSelection, "thinking");
      const modelWriteRejected = (cause: unknown) => refused(vibeModelPickError(modelAlias, cause));
      const modelWrite = yield* connection.client
        .configModelWrite({
          sessionId: nativeSessionId,
          modelAlias,
          reasoningEffort: thinking,
          sessionOnly: true,
        })
        .pipe(Effect.timeout("10 seconds"), Effect.mapError(modelWriteRejected));
      if (modelWrite.rejected || modelWrite.failures?.length) {
        return yield* modelWriteRejected(modelWrite);
      }
      // Vibe's own settings can keep the session on another model or level, so check what it runs.
      const applied = modelWrite.runtime?.config.activeModel;
      if (modelWrite.status === "pending")
        return yield* modelWriteRejected(
          adapterError("Vibe has not applied the model yet. Try again once the current turn ends."),
        );
      if (applied !== undefined && applied.alias !== modelAlias)
        return yield* modelWriteRejected(
          adapterError(`Vibe is running ${applied.alias} instead of ${modelAlias}.`),
        );
      if (applied !== undefined && thinking !== undefined && applied.thinking !== thinking)
        return yield* modelWriteRejected(
          adapterError(
            `Vibe is running thinking level ${applied.thinking} instead of ${thinking}.`,
          ),
        );
      yield* contextMeter.selectModel(nativeSessionId, modelAlias);
      const mcpSession = yield* mcpSessions.read(turnInput.threadId);
      const prompt = instructions.prompt(message.text, turnInput, mcpSession, interactive);
      if (command) return yield* runGoalCommand(command, turnInput, nativeSessionId, prompt.text);
      yield* turnInput.onPromptOffer ?? Effect.void;
      state.starting = turnInput;
      state.unstartedTerminal = undefined;
      const startingConnection = connection;
      const retireUnconfirmedStart = (error: ProviderAdapter.ProviderAdapterProtocolError) =>
        retireConnection(startingConnection).pipe(
          Effect.andThen(Deferred.fail(termination, error)),
        );
      const turn = yield* startingConnection.client
        .turnStart({
          sessionId: nativeSessionId,
          ...(steerReceipts.claimed(turnInput.message.messageId)
            ? {}
            : { clientUserMessageId: turnInput.message.messageId }),
          ...(turnInput.resume ? { userDisplayContent: VIBE_RESUME_DISPLAY_CONTENT } : {}),
          message: [{ type: "text", text: prompt.text }, ...message.images],
        })
        .pipe(
          Effect.map(({ turn }) => turn),
          Effect.timeoutOrElse({
            duration: messageTimeout(message.images),
            orElse: () =>
              Effect.fail(
                new VibeAppServerError.VibeAppServerProtocolError({
                  detail: "Timed out waiting for Vibe to start the turn.",
                }),
              ),
          }),
          Effect.catch(
            Effect.fnUntraced(function* (cause) {
              // An answered error means Vibe did not admit the turn, so the prompt is unsent.
              if (!unconfirmedRequest(cause)) return yield* refused(protocolError(cause));
              if (state.starting !== turnInput) return undefined;
              const failure = unconfirmedStart(cause);
              yield* retireUnconfirmedStart(failure);
              return yield* failure;
            }),
          ),
          Effect.onInterrupt(() =>
            Effect.suspend(() =>
              state.starting === turnInput
                ? retireUnconfirmedStart(unconfirmedStart())
                : Effect.void,
            ),
          ),
          Effect.onError(() =>
            Effect.sync(() => {
              if (state.starting === turnInput) state.starting = undefined;
            }),
          ),
        );
      if (turn !== undefined) {
        // Vibe already runs the turn, so finish projecting it even if this start is interrupted.
        yield* Effect.uninterruptible(
          Effect.gen(function* () {
            yield* onNotification("turn/started", { sessionId: nativeSessionId, turn });
            const ended = state.unstartedTerminal;
            state.unstartedTerminal = undefined;
            if (ended?.nativeTurnId !== turn.id) return;
            // Its history came before the turn too, so those rows don't belong to a run yet.
            yield* notificationProjectionLock.withPermits(1)(
              Effect.forEach(
                [...history.entries].filter(([, entry]) => entry["turnId"] === turn.id),
                ([entryId, entry]) => projectHistoryEntry(entry, entryId, input.threadId),
                { discard: true },
              ),
            );
            yield* onNotification(ended.method, ended.params);
          }),
        );
      }
      prompt.sent();
    }, turnInputLock.withPermits(1));

    const runManualCompaction = Effect.fn("VibeAdapter.runManualCompaction")(function* (
      attached: VibeConnection,
      previousSessionId: string,
      nativeTurnId: string,
      startedAt: DateTime.Utc,
    ) {
      const outcome = yield* attached.client
        .sessionCompact(previousSessionId)
        .pipe(Effect.timeout("20 minutes"), Effect.result);
      if (outcome._tag === "Failure") {
        const sessionId = sessionIdOf() ?? previousSessionId;
        yield* onNotification("turn/failed", {
          sessionId,
          turn: {
            id: nativeTurnId,
            sessionId,
            status: "failed",
            error: vibeCompactionError(outcome.failure),
          },
        });
        return;
      }

      const response = outcome.success;
      yield* notificationProjectionLock.withPermits(1)(
        applyCompactionHandoff({
          sessionId: response.state.session.id,
          oldSessionId: previousSessionId,
          state: response.state,
          eventId: response.state.eventId,
        }),
      );
      const manual = state.manualCompactions.get(nativeTurnId);
      if (!manual) return;
      state.manualCompactions.set(nativeTurnId, { ...manual, summary: response.summary });
      const sessionId = sessionIdOf() ?? response.state.session.id;
      const completedAt = yield* DateTime.now;
      yield* onNotification("history/entryAdded", {
        sessionId,
        entry: manualCompactionEntry(
          sessionId,
          nativeTurnId,
          manual.itemNativeId,
          startedAt,
          completedAt,
          response.summary,
        ),
      });
      yield* onNotification("turn/completed", {
        sessionId,
        turn: {
          id: nativeTurnId,
          sessionId,
          status: "completed",
          completedAt: DateTime.toEpochMillis(completedAt),
        },
      });
    });

    const compactThread: ProviderAdapter.ProviderAdapterSessionRuntime["compactThread"] = Effect.fn(
      "VibeAdapter.compactThread",
    )(function* (turnInput) {
      if (turnInput.runtimePolicy.interactionMode === "plan")
        return yield* adapterError(PLAN_MODE_UNSUPPORTED);
      if (connection.attachedSessionId === undefined) {
        yield* adoptThread({
          threadId: turnInput.threadId,
          existingProviderThread: turnInput.providerThread,
          runtimePolicy: turnInput.runtimePolicy,
          modelSelection: turnInput.modelSelection,
        });
      }
      if (state.activeTurn || state.starting) {
        return yield* adapterError("Wait for the active Vibe turn to finish before compacting it.");
      }
      const nativeSessionId = connection.attachedSessionId;
      if (nativeSessionId === undefined || !state.thread) {
        return yield* adapterError("No Mistral Vibe session owns this thread.");
      }

      yield* Effect.uninterruptible(
        Effect.gen(function* () {
          const startedAt = yield* DateTime.now;
          const nativeTurnId = `${nativeSessionId}:attempt:${turnInput.attemptId}`;
          const itemNativeId = `${nativeTurnId}:compaction`;
          state.starting = turnInput;
          state.manualCompactions.set(nativeTurnId, { itemNativeId });
          yield* onNotification(
            "turn/started",
            { sessionId: nativeSessionId, turn: { id: nativeTurnId } },
            {
              id: idAllocator.derive.providerTurn({ driver: VIBE_PROVIDER, nativeTurnId }),
              nodeId: turnInput.rootNodeId,
              runAttemptId: turnInput.attemptId,
              nativeTurnRef: { ...nativeRef(nativeTurnId), strength: "weak" },
              nativeThreadRef: nativeRef(nativeSessionId),
              ordinal: turnInput.providerTurnOrdinal,
              startedAt,
              model: resolveVibeModelId(turnInput.modelSelection.model),
            },
          );
          yield* onNotification("history/entryAdded", {
            sessionId: nativeSessionId,
            entry: manualCompactionEntry(nativeSessionId, nativeTurnId, itemNativeId, startedAt),
          });
          const attached = connection;
          yield* runManualCompaction(attached, nativeSessionId, nativeTurnId, startedAt).pipe(
            Effect.forkIn(attached.scope),
          );
        }),
      );
    }, turnInputLock.withPermits(1));

    const steerTurn: ProviderAdapter.ProviderAdapterSessionRuntime["steerTurn"] = Effect.fn(
      "VibeAdapter.steerTurn",
    )(function* (steerInput) {
      const nativeSessionId = sessionIdOf();
      if (!nativeSessionId || !state.activeTurn) {
        return yield* new ProviderAdapter.ProviderAdapterSteerRunUnsupportedError({
          driver: VIBE_PROVIDER,
          providerThreadId: steerInput.providerThread.id,
        });
      }
      const activeTurn = state.activeTurn;
      if (activeTurn.providerTurn.id !== steerInput.providerTurnId) {
        return yield* adapterError("The Vibe turn to steer is no longer active.");
      }
      const message = yield* prepareTurnMessage(
        steerInput.message.text,
        steerInput.message.attachments,
      );
      const { messageId } = steerInput.message;
      state.steering += 1;
      yield* Effect.gen(function* () {
        steerReceipts.sent({
          threadId: steerInput.threadId,
          runId: steerInput.runId,
          messageId,
          nativeTurnId: activeTurn.nativeTurnId,
        });
        const delivery = yield* connection.client
          .turnSteer({
            sessionId: nativeSessionId,
            clientUserMessageId: messageId,
            expectedTurnId: activeTurn.nativeTurnId,
            message: [{ type: "text", text: message.text }, ...message.images],
          })
          .pipe(Effect.timeoutOption(messageTimeout(message.images)), Effect.result);
        if (delivery._tag === "Failure" && !unconfirmedRequest(delivery.failure)) {
          const cause = delivery.failure;
          if (isTurnGone(cause)) {
            steerReceipts.declined(messageId);
            return yield* new ProviderAdapter.ProviderAdapterSteerDeclinedError({
              driver: VIBE_PROVIDER,
              providerThreadId: steerInput.providerThread.id,
              providerTurnId: steerInput.providerTurnId,
            });
          }
          yield* emitAll(steerReceipts.refused(messageId, steerInput.requeuedIfUnread === true));
          return yield* protocolError(cause);
        }
        if (delivery._tag === "Success" && Option.isSome(delivery.success)) {
          return steerReceipts.accepted(messageId);
        }
        // Vibe may have taken the steer, so sending it again could deliver it twice.
        const now = yield* DateTime.now;
        yield* emit({
          type: "turn_item.updated",
          turnItem: {
            id: idAllocator.derive.runSignalTurnItem({
              runId: steerInput.runId,
              signal: `unconfirmed-steer:${messageId}`,
            }),
            threadId: steerInput.threadId,
            runId: steerInput.runId,
            nodeId: activeTurn.providerTurn.nodeId,
            providerThreadId: steerInput.providerThread.id,
            providerTurnId: steerInput.providerTurnId,
            nativeItemRef: null,
            parentItemId: idAllocator.derive.userTurnItem({ messageId }),
            ordinal: 0,
            type: "system_notice",
            status: "completed",
            title: "Steer delivery not confirmed",
            message:
              "The provider did not confirm receipt. It may still have received your message.",
            startedAt: now,
            completedAt: now,
            updatedAt: now,
          },
        });
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() => {
            state.steering -= 1;
            return flushDeferredTerminal;
          }),
        ),
      );
    });

    const interruptSubagents = Effect.suspend(() => {
      wakes.supersede();
      wakes.forget();
      return subagents.interruptAll;
    });

    // Interrupting a Vibe turn leaves the commands it started in the background running too.
    const stopBackgroundProcesses = Effect.gen(function* () {
      const sessionId = sessionIdOf();
      const processIds = backgroundProcesses.release();
      if (sessionId === undefined) return;
      yield* Effect.forEach(
        processIds,
        (processId) =>
          connection.client
            .request("session/backgroundProcess/stop", { sessionId, processId })
            .pipe(
              Effect.timeout("5 seconds"),
              Effect.catch((cause) =>
                Effect.logWarning("Vibe did not confirm stopping a background process", { cause }),
              ),
            ),
        { concurrency: "unbounded", discard: true },
      );
      if (!backgroundProcesses.isEmpty()) yield* publishProcesses();
    });

    const awaitBackgroundTasks: ProviderAdapter.ProviderAdapterSessionRuntime["awaitBackgroundTasks"] =
      Effect.fn("VibeAdapter.awaitBackgroundTasks")(function* ({
        providerThread,
        taskIds,
        awaited,
        needsUserAction,
      }) {
        const sessionId = sessionIdOf();
        if (providerThread.id !== state.thread?.id || sessionId === undefined)
          return { matched: [] };
        // The agent can ask before Vibe's own report of the process it just started is handled.
        if (taskIds.some((taskId) => !backgroundProcesses.has(taskId))) {
          yield* connection.client
            .sessionRead({ sessionId, history: null, turns: { limit: 1 } })
            .pipe(
              Effect.timeout("5 seconds"),
              Effect.flatMap(({ state: current }) =>
                updateProcesses(current.backgroundProcesses, current.eventId),
              ),
              Effect.ignore,
            );
        }
        const matched = backgroundProcesses.mark(taskIds, awaited, needsUserAction === true);
        if (matched.length > 0) yield* publishProcesses();
        return { matched };
      });

    const stopSubagent: ProviderAdapter.ProviderAdapterSessionRuntime["stopSubagent"] = Effect.fn(
      "VibeAdapter.stopSubagent",
    )(function* ({ nativeTaskId, providerThread, requestedAt }) {
      if (providerThread.nativeThreadRef?.nativeId !== sessionIdOf())
        return yield* adapterError("This Vibe subagent is not running in the current session.");
      return yield* subagents.stop(nativeTaskId, requestedAt);
    });

    const interruptTurn: ProviderAdapter.ProviderAdapterSessionRuntime["interruptTurn"] = Effect.fn(
      "VibeAdapter.interruptTurn",
    )(function* (interruptInput) {
      const nativeSessionId = sessionIdOf();
      if (!nativeSessionId) {
        return yield* sessionStopped();
      }
      const activeTurn = state.activeTurn;
      const owner = chain;
      const stoppingSameRun =
        owner !== undefined &&
        [...state.observedTurns.values()].some(
          ({ turn, runId }) =>
            turn.id === interruptInput.providerTurnId &&
            runId === owner.run.runId &&
            turn.runAttemptId === owner.run.attemptId,
        );
      if (owner?.waiting && stoppingSameRun) {
        yield* pauseOwned(owner);
        yield* finishWaiting(owner, "interrupted");
        return;
      }
      if (
        activeTurn &&
        activeTurn.providerTurn.id !== interruptInput.providerTurnId &&
        !stoppingSameRun
      ) {
        if (interruptInput.requestRuntimeRestart) return;
        return yield* adapterError("The Vibe turn to stop is no longer active.");
      }
      const timeoutMs = 10_000;
      const unconfirmedStop = () =>
        new ProviderAdapter.ProviderAdapterInterruptTimeoutError({
          driver: VIBE_PROVIDER,
          providerThreadId: interruptInput.providerThread.id,
          providerTurnId: interruptInput.providerTurnId,
          timeoutMs,
        });
      // Vibe cannot cancel a compaction and refuses messages until it ends, so the turn stays open.
      if (activeTurn && state.manualCompactions.has(activeTurn.nativeTurnId))
        return yield* unconfirmedStop();
      const recorded = interruptInput.providerTurn;
      const recordedNativeTurnId = recorded?.nativeTurnRef?.nativeId;
      let recovered: typeof state.activeTurn;
      if (!activeTurn) {
        if (
          state.starting ||
          connection.attachedSessionId !== nativeSessionId ||
          interruptInput.providerThread.nativeThreadRef?.nativeId !== nativeSessionId ||
          recorded?.id !== interruptInput.providerTurnId ||
          recorded.status !== "running" ||
          recorded.providerThreadId !== state.thread?.id ||
          recorded.nativeTurnRef?.driver !== VIBE_PROVIDER ||
          recorded.nativeTurnRef.strength !== "strong" ||
          recordedNativeTurnId == null ||
          state.observedTurns.has(recordedNativeTurnId)
        )
          return;
        recovered = {
          nativeTurnId: recordedNativeTurnId,
          providerTurn: recorded,
          runOrdinal: state.thread.lastRunOrdinal ?? recorded.ordinal,
          run: undefined,
        };
        state.recoveredStop = recovered;
      }
      if (owner && activeTurn && owner.turnId === activeTurn.nativeTurnId) owner.stopping = true;
      const target = activeTurn ?? recovered;
      if (!target) return;
      const attached = connection;
      yield* attached.client
        .turnInterrupt({
          sessionId: nativeSessionId,
          expectedTurnId: target.nativeTurnId,
        })
        .pipe(
          Effect.catchIf(isTurnGone, () => Effect.void),
          Effect.tapError((cause) =>
            Effect.sync(() => {
              if (!unconfirmedRequest(cause) && recovered && state.recoveredStop === recovered) {
                state.recoveredStop = undefined;
              }
            }),
          ),
          Effect.mapError((cause) =>
            unconfirmedRequest(cause) ? unconfirmedStop() : protocolError(cause),
          ),
          Effect.timeoutOrElse({
            duration: timeoutMs,
            orElse: () => Effect.fail(unconfirmedStop()),
          }),
        );
      if (!recovered || state.recoveredStop !== recovered) return;
      const recent = yield* attached.client
        .sessionRead({ sessionId: nativeSessionId, history: null, turns: { limit: 500 } })
        .pipe(answerWithin("2 seconds"));
      if (state.recoveredStop !== recovered) return;
      if (
        Option.isNone(recent) ||
        recent.value.state.session.id !== nativeSessionId ||
        recent.value.state.turns == null
      ) {
        return yield* unconfirmedStop();
      }
      const saved = recent.value.state.turns.find((turn) => turn.id === recovered.nativeTurnId);
      if (saved?.status === "in_progress") {
        if (!state.activeTurn) {
          state.activeTurn = recovered;
          state.recoveredStop = undefined;
          state.observedTurns.set(recovered.nativeTurnId, {
            turn: recovered.providerTurn,
            runId: recovered.run?.runId,
          });
        }
        return;
      }
      yield* onNotification("turn/interrupted", {
        sessionId: nativeSessionId,
        turn: saved ?? { id: recovered.nativeTurnId, status: "interrupted" },
      });
    });
    const stopTurn: typeof interruptTurn = (interruptInput) =>
      Effect.suspend(() => {
        const active = state.activeTurn?.providerTurn.id;
        const stop =
          active === interruptInput.providerTurnId
            ? Effect.andThen(mcpAppCaptures.cancel, interruptTurn(interruptInput))
            : interruptTurn(interruptInput);
        // A late Stop for an earlier run must not reach the work of a newer one.
        return interruptInput.requestRuntimeRestart === true &&
          (active === undefined || active === interruptInput.providerTurnId)
          ? Effect.ensuring(
              stop,
              Effect.all([interruptSubagents, stopBackgroundProcesses], {
                concurrency: "unbounded",
                discard: true,
              }),
            )
          : stop;
      });

    const respondToRuntimeRequest: ProviderAdapter.ProviderAdapterSessionRuntime["respondToRuntimeRequest"] =
      Effect.fn("VibeAdapter.respondToRuntimeRequest")(function* (responseInput) {
        const nativeSessionId = sessionIdOf();
        if (!nativeSessionId) {
          return yield* adapterError("No Mistral Vibe session owns this runtime request.");
        }
        const pending = requests.pending.get(responseInput.requestId);
        if (!pending || pending.responding) {
          return yield* adapterError("The Vibe runtime request is no longer pending.");
        }
        const { callbackId, sessionId, runtimeRequest } = pending;
        const requestKind = runtimeRequest.kind;
        // An answer-only response (no decision) on a user_input callback must still deliver the
        // answers; defaulting to cancel here would discard them.
        const decision =
          responseInput.decision ?? (requestKind === "user_input" ? undefined : "cancel");
        if (
          pending.turnItem.type === "approval_request" &&
          pending.turnItem.options !== undefined &&
          !pending.turnItem.options.some((option) => option.decision === decision)
        ) {
          return yield* adapterError("Vibe did not offer this approval response.");
        }
        const output =
          requestKind === "user_input"
            ? vibeQuestionResult(
                pending.turnItem.type === "user_input_request" ? pending.turnItem.questions : [],
                responseInput.answers ?? {},
                decision === "cancel",
              )
            : vibeApprovalResult(decision, responseInput.feedback);
        if (connection.interactive) {
          const owner = chain;
          const turnId = owner?.turnId;
          if (
            !owner ||
            !turnId ||
            !isActiveGoal(owner) ||
            owner.sessionId !== sessionId ||
            owner.client !== connection.client ||
            state.activeTurn?.providerTurn.id !== runtimeRequest.providerTurnId
          )
            return yield* adapterError("This Vibe goal request is no longer active.");
          const fresh = yield* readSession(owner.client, {
            sessionId,
            history: { limit: 500 },
            turns: { limit: 10 },
          });
          if (
            !isActiveGoalTurn(owner, turnId) ||
            requests.pending.get(responseInput.requestId) !== pending ||
            state.deferredTerminals.has(turnId) ||
            (pending.turnItem.type === "approval_request" && !pending.turnItem.options) ||
            fresh.runtimeGeneration !== owner.generation ||
            fresh.state.session.id !== sessionId ||
            !ownsGoalTurn(fresh.state, turnId, owner.goal) ||
            !matchesGoalCallback(fresh.state, pending.delivered, turnId)
          )
            return yield* adapterError(
              "Vibe could not confirm this request still belongs to the active goal.",
            );
        }
        pending.responding = true;
        yield* Effect.gen(function* () {
          const closed = yield* connection.client
            .callbackResult({
              sessionId,
              callbackId,
              result: output,
            })
            .pipe(
              Effect.as(false),
              Effect.catchIf(isCallbackClosed, () => Effect.succeed(true)),
              Effect.timeout("15 seconds"),
              Effect.mapError(protocolError),
            );
          const resolvedAt = yield* DateTime.now;
          if (closed) return yield* requests.cancel(responseInput.requestId, resolvedAt);
          yield* requests.resolve(
            responseInput.requestId,
            pending,
            decision,
            responseInput.answers,
            resolvedAt,
          );
        }).pipe(
          Effect.ensuring(
            Effect.gen(function* () {
              pending.responding = false;
              if (pending.closedAt)
                yield* requests.cancel(responseInput.requestId, pending.closedAt);
              if (subagents.sessionEnded(sessionId)) {
                yield* requests.cancel(responseInput.requestId, yield* DateTime.now);
              }
              yield* flushDeferredTerminal;
            }),
          ),
        );
      }, turnInputLock.withPermits(1));

    const readThreadSnapshot = Effect.fn("VibeAdapter.readThreadSnapshot")(function* (
      snapshotInput: ProviderAdapter.ProviderAdapterReadThreadSnapshotInput,
    ) {
      const nativeSessionId = snapshotInput.providerThread.nativeThreadRef?.nativeId;
      if (!nativeSessionId) {
        return yield* new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
          driver: VIBE_PROVIDER,
          providerThreadId: snapshotInput.providerThread.id,
        });
      }
      return yield* vibeThreadSnapshot(
        idAllocator.derive,
        input.threadId,
        snapshotInput.providerThread,
        yield* readVibeHistory(nativeSessionId, connection.client),
      );
    });

    const rollbackThread: ProviderAdapter.ProviderAdapterSessionRuntime["rollbackThread"] =
      Effect.fn("VibeAdapter.rollbackThread")(function* (rollbackInput) {
        const nativeSessionId = rollbackInput.providerThread.nativeThreadRef?.nativeId;
        if (!nativeSessionId) {
          return yield* new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
          });
        }
        const target = rollbackInput.target;
        const rollbackError = (cause?: unknown) =>
          new ProviderAdapter.ProviderAdapterRollbackThreadError({
            driver: VIBE_PROVIDER,
            providerThreadId: rollbackInput.providerThread.id,
            checkpointId: target.checkpointId,
            ...(cause === undefined ? {} : { cause }),
          });
        // Work still running would report into the history this rewind cuts.
        if (hasBackgroundWork())
          return yield* rollbackError(
            adapterError("Stop the running Vibe work before rolling back this thread."),
          );
        const targetTurnId =
          target.type === "provider_turn"
            ? (target.providerTurn.nativeTurnRef?.nativeId ?? undefined)
            : undefined;
        if (target.type === "provider_turn" && !targetTurnId) return yield* rollbackError();
        if (connection.attachedSessionId !== nativeSessionId) {
          yield* adoptThread({
            threadId: input.threadId,
            existingProviderThread: rollbackInput.providerThread,
            providerThreadTurns: rollbackInput.providerThreadTurns,
            modelSelection: input.modelSelection,
            runtimePolicy: input.runtimePolicy,
          }).pipe(Effect.mapError(rollbackError));
        }
        const historyEntries = yield* readVibeHistory(nativeSessionId, connection.client);
        const anchor = vibeRewindAnchor(
          historyEntries,
          targetTurnId,
          target.type === "thread_start" && rollbackInput.providerThread.forkedFrom !== null
            ? new Set(rollbackInput.providerThreadTurns.map((turn) => turn.nativeTurnRef?.nativeId))
            : undefined,
        );
        if (!anchor) return yield* rollbackError();
        if (anchor.index > 0 && historyEntries.slice(anchor.index).some(isVibeCompaction)) {
          // Vibe would forget the replies it compacted. T3 replaces a session in `error` with a
          // fresh one that gets the kept history.
          const abandoned = { ...rollbackInput.providerThread, status: "error" as const };
          if (state.thread && nativeSessionId === sessionIdOf()) state.thread = abandoned;
          yield* emit({ type: "provider_thread.updated", providerThread: abandoned });
          return { providerThread: abandoned, messages: [], runtimeRequests: [] };
        }
        const rewind = !anchor.cut
          ? undefined
          : yield* connection.client
              .request("session/rewind", {
                sessionId: nativeSessionId,
                entryId: anchor.entryId,
                inplace: true,
              })
              .pipe(Effect.timeoutOption("30 seconds"), Effect.result);
        // Vibe can cut the history and then answer `internal_error` while building its reply.
        if (
          rewind?._tag === "Failure" &&
          rewind.failure._tag === "VibeAppServerRequestError" &&
          rewind.failure.code !== "terminated" &&
          rewind.failure.code !== "internal_error"
        ) {
          return yield* rollbackError(rewind.failure);
        }
        const receipt = rewind?._tag === "Success" ? rewind.success : Option.none();
        const nativeState = decodeNativeSessionState(
          asRecord(Option.getOrUndefined(receipt))?.["state"],
        ).pipe(Option.filter(({ session }) => session.id === nativeSessionId));
        let retainedHistory = historyEntries.slice(0, anchor.index);
        if (rewind !== undefined && Option.isNone(nativeState)) {
          // A missing or malformed acknowledgement does not tell us whether Vibe removed the anchor.
          const unanswered =
            rewind._tag === "Failure"
              ? unconfirmedRequest(rewind.failure)
                ? protocolError(rewind.failure)
                : undefined
              : Option.isNone(rewind.success)
                ? adapterError("Vibe did not answer the rewind in time.")
                : undefined;
          const liveRead = yield* (
            unanswered
              ? Effect.fail(unanswered)
              : readVibeHistory(nativeSessionId, connection.client)
          ).pipe(Effect.result);
          const connectionLost = liveRead._tag === "Failure" ? liveRead.failure : undefined;
          if (connectionLost) yield* retireConnection(connection);
          const recovery = connectionLost
            ? yield* Effect.scoped(
                spawnClient().pipe(
                  Effect.flatMap(({ client }) => readVibeHistory(nativeSessionId, client)),
                ),
              ).pipe(Effect.result)
            : liveRead;
          // Vibe 3.2 leaves a `checkpoint` entry where it cut the history.
          const actual =
            recovery._tag === "Success"
              ? recovery.success.filter((entry) => entry["type"] !== "checkpoint")
              : undefined;
          const expected = retainedHistory.filter((entry) => entry["type"] !== "checkpoint");
          const matches =
            actual?.length === expected.length &&
            actual.every((entry, index) => {
              const id = nonEmpty(entry["id"]);
              return id !== undefined && id === nonEmpty(expected[index]?.["id"]);
            });
          if (!matches) {
            const failure = adapterError(
              "Could not confirm the Vibe rewind after losing its reply.",
              recovery._tag === "Failure" ? { cause: recovery.failure } : {},
            );
            if (!connection.closing) yield* retireConnection(connection);
            yield* Deferred.fail(termination, failure);
            return yield* rollbackError(failure);
          }
          retainedHistory = actual;
          if (connectionLost) yield* Deferred.fail(termination, connectionLost);
        }
        if (nativeSessionId === sessionIdOf()) {
          if (rewind !== undefined) {
            instructions.forget();
          }
          const retainedIds = retainedVibeTurnIds(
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
              state.observedTurns.get(id)?.turn.ordinal ??
                persistedOrdinals.get(id) ??
                state.turnOrdinals.get(id) ??
                index + 1,
            ]),
          );
          history.clear();
          historyReloads.clear();
          for (const entry of retainedHistory) {
            const id = nonEmpty(entry["id"]);
            if (id) history.remember(id, entry);
          }
          subagents.retainSpawns((nativeTurnId) => state.turnOrdinals.has(nativeTurnId));
          for (const nativeTurnId of state.observedTurns.keys()) {
            if (!state.turnOrdinals.has(nativeTurnId)) state.observedTurns.delete(nativeTurnId);
          }
        }
        return yield* vibeThreadSnapshot(
          idAllocator.derive,
          input.threadId,
          rollbackInput.providerThread,
          retainedHistory,
        );
      }, turnInputLock.withPermits(1));

    const forkThread: ProviderAdapter.ProviderAdapterSessionRuntime["forkThread"] = Effect.fn(
      "VibeAdapter.forkThread",
    )(
      function* (forkInput) {
        if (chain || state.activeTurn || state.starting)
          return yield* adapterError("Cannot fork into a Vibe session with a running turn.");
        const source = forkInput.sourceProviderThread;
        const sourceSessionId = source.nativeThreadRef?.nativeId;
        if (!sourceSessionId) return yield* adapterError("The fork source has no Vibe session.");
        const sourceTurn = forkInput.sourceProviderTurns?.find(
          (turn) => turn.id === forkInput.providerTurnId && turn.providerThreadId === source.id,
        );
        const nativeTurnId = sourceTurn?.nativeTurnRef?.nativeId ?? undefined;
        if (
          forkInput.providerTurnId !== undefined &&
          (nativeTurnId === undefined || sourceTurn?.status === "running")
        )
          return yield* adapterError("The turn to fork from has no finished Vibe turn.");
        if (connection.closing) yield* replaceConnection();
        const holder =
          [...openConnections].find(
            (open) => !open.closing && open.attachedSessionId === sourceSessionId,
          ) ?? connection;
        if (!nativeFork) return yield* adapterError("This Vibe version cannot fork sessions.");

        const runtimePolicy = forkInput.runtimePolicy ?? input.runtimePolicy;
        const targetCwd = yield* fileSystem
          .realPath(runtimePolicy.cwd ?? cwd)
          .pipe(Effect.mapError(protocolError));
        const inTargetCwd = (sessionCwd: string | null | undefined) =>
          sessionCwd == null
            ? Effect.succeed(false)
            : fileSystem.realPath(sessionCwd).pipe(
                Effect.map((real) => real === targetCwd),
                Effect.orElseSucceed(() => false),
              );
        const forked = yield* forkVibeSession(holder.client, sourceSessionId, nativeTurnId);
        return yield* Effect.gen(function* () {
          // Vibe pins a fork to its source's folder, whatever `cwd` the fork or resume asks for.
          if (!(yield* inTargetCwd(forked.cwd))) {
            const moved = yield* holder.client
              .sessionRelocate({ sessionId: forked.id, cwd: targetCwd })
              .pipe(Effect.timeout("30 seconds"), Effect.mapError(protocolError));
            if (!(yield* inTargetCwd(moved.state.session.cwd)))
              return yield* adapterError("Vibe did not move the fork to its checkout.");
          }
          const now = yield* DateTime.now;
          return yield* adoptThread({
            threadId: forkInput.targetThreadId,
            modelSelection: forkInput.modelSelection ?? input.modelSelection,
            runtimePolicy,
            existingProviderThread: {
              ...newProviderThread(forked.id, now),
              providerInstanceId: options.instanceId,
              providerSessionId,
              appThreadId: forkInput.targetThreadId,
              ownerNodeId: forkInput.ownerNodeId ?? null,
              nativeThreadRef: nativeRef(forked.id),
              status: "idle",
              forkedFrom: {
                providerThreadId: source.id,
                ...(forkInput.providerTurnId === undefined
                  ? {}
                  : { providerTurnId: forkInput.providerTurnId }),
              },
              updatedAt: now,
            },
          });
        }).pipe(
          // A retry or handoff starts another session, so do not leave this one in Vibe's list.
          Effect.onError(() =>
            holder.client
              .sessionDelete(forked.id)
              .pipe(Effect.timeoutOption("5 seconds"), Effect.ignore),
          ),
        );
      },
      (effect, forkInput) =>
        effect.pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapter.ProviderAdapterForkThreadError({
                driver: VIBE_PROVIDER,
                providerThreadId: forkInput.sourceProviderThread.id,
                cause,
              }),
          ),
          turnInputLock.withPermits(1),
        ),
    );

    const applyThreadTitle: ProviderAdapter.ProviderAdapterSessionRuntime["applyThreadTitle"] =
      Effect.fn("VibeAdapter.applyThreadTitle")(function* ({ providerThread, title }) {
        const nativeSessionId = providerThread.nativeThreadRef?.nativeId;
        if (nativeSessionId == null) return;
        yield* connection.client
          .request("session/rename", { sessionId: nativeSessionId, title })
          .pipe(Effect.timeoutOption("10 seconds"), Effect.ignore);
      });

    return {
      instanceId: options.instanceId,
      driver: VIBE_PROVIDER,
      providerSessionId,
      providerSession: { ...providerSession, capabilities: capabilities() },
      // Fail the event stream when the app-server process dies so pumps don't wait forever.
      events: Stream.merge(
        // The JSON-RPC reader delivers both terminal notifications and account/read replies.
        // Refresh from the consumer so the reader stays free to deliver that reply.
        Stream.fromPubSub(events).pipe(
          Stream.mapEffect((event) => withVibeAllowanceReset(event, options.refreshLimits)),
        ),
        Stream.fromEffect(Deferred.await(termination)),
      ),
      ensureThread,
      resumeThread: (resumeInput) =>
        resumeInput.providerThread.status === "error"
          ? Effect.fail(adapterError("This Vibe session was abandoned."))
          : ensureThread({
              threadId: resumeInput.threadId ?? input.threadId,
              modelSelection: resumeInput.modelSelection ?? input.modelSelection,
              runtimePolicy: resumeInput.runtimePolicy ?? input.runtimePolicy,
              providerSessionId,
              existingProviderThread: resumeInput.providerThread,
              ...(resumeInput.providerThreadTurns === undefined
                ? {}
                : { providerThreadTurns: resumeInput.providerThreadTurns }),
            }),
      startTurn,
      compactThread,
      resumeTurn: (resumeInput) => startTurn(ProviderAdapter.resumeTurnInput(resumeInput)),
      reportsSteerAcceptance: true,
      steerTurn,
      interruptTurn: stopTurn,
      stopSubagent,
      awaitBackgroundTasks,
      applyRuntimeMode,
      hasPendingBackgroundWork: Effect.sync(() => !connection.closing && hasBackgroundWork()),
      // The catalog's window answers before the first turn, which a handoff needs.
      getModelContextWindow: (modelSelection) => options.getContextWindow?.(modelSelection.model),
      // Vibe reuses a model connection for 30 seconds after its last answer, even a dead one, and
      // then waits up to 12 minutes for the next answer.
      releaseOnNetworkChange: Effect.sync(
        () => !isBusy() && !state.adoptingThread && !hasBackgroundWork(),
      ),
      backgroundTasksEndWithProcess: true,
      respondToRuntimeRequest,
      mcpApps: makeVibeMcpAppRequests((providerThread) =>
        connection.closing ||
        connection.attachedSessionId === undefined ||
        providerThread.id !== state.thread?.id
          ? undefined
          : { client: connection.client, sessionId: connection.attachedSessionId },
      ),
      mcpSignIn: mcpSignIn.signIn,
      readThreadSnapshot,
      rollbackThread,
      forkThread,
      applyThreadTitle,
    } satisfies ProviderAdapter.ProviderAdapterSessionRuntime;
  });

  return ProviderAdapter.ProviderAdapter.of({
    instanceId: options.instanceId,
    driver: VIBE_PROVIDER,
    getCapabilities: Effect.fn("VibeAdapter.getCapabilities")(function () {
      return Effect.succeed(capabilities());
    }),
    planSelectionTransition: Effect.fn("VibeAdapter.planSelectionTransition")(function () {
      return Effect.succeed(turnScopedSelectionTransition());
    }),
    // A handshake that never answers fails here, so callers see the session, not the transport.
    openSession: Effect.fn("VibeAdapter.openSessionError")((openInput) =>
      openSession(openInput).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapter.ProviderAdapterOpenSessionError({
              driver: VIBE_PROVIDER,
              providerSessionId: openInput.providerSessionId,
              cause,
            }),
        ),
      ),
    ),
  });
});

export type VibeAdapterEnv =
  | ChildProcessSpawner.ChildProcessSpawner
  | FileSystem.FileSystem
  | Path.Path
  | IdAllocator.IdAllocatorV2
  | McpProviderSessions.McpProviderSessions
  | ProviderHost.ProviderHost;
