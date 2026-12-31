import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as VibeError from "./errors.ts";
import * as VibeProtocol from "./protocol.ts";

const ServerInfo = Schema.Struct({
  name: Schema.String,
  version: Schema.String,
});
export type ServerInfo = typeof ServerInfo.Type;
const InitializeResult = Schema.Struct({
  serverInfo: ServerInfo,
  protocolVersion: Schema.optional(Schema.Number),
  registeredClientHooks: Schema.optional(Schema.Array(Schema.String)),
});

const TokenUsage = Schema.Struct({
  inputTokens: Schema.optional(Schema.Number),
  outputTokens: Schema.optional(Schema.Number),
  cachedTokens: Schema.optional(Schema.Number),
  cachedInputTokens: Schema.optional(Schema.Number),
});

export const PublicGoal = Schema.Struct({
  goalId: Schema.String,
  revision: Schema.Number,
  objectiveRevision: Schema.Number,
  objective: Schema.String,
  status: Schema.Literals([
    "active",
    "paused",
    "blocked",
    "complete",
    "budget_limited",
    "usage_limited",
  ]),
  tokenBudget: Schema.optional(Schema.NullOr(Schema.Number)),
  tokensUsed: Schema.Number,
  timeUsedSeconds: Schema.Number,
});
export type PublicGoal = typeof PublicGoal.Type;

const PublicSession = Schema.Struct({
  id: Schema.String,
  title: Schema.optional(Schema.NullOr(Schema.String)),
  createdAt: Schema.optional(Schema.Number),
  updatedAt: Schema.optional(Schema.Number),
  cwd: Schema.optional(Schema.NullOr(Schema.String)),
  model: Schema.optional(Schema.NullOr(Schema.String)),
  contextUsage: Schema.optional(Schema.Unknown),
  tokenUsage: Schema.optional(Schema.NullOr(TokenUsage)),
  capabilities: Schema.optional(Schema.Struct({ supportsGoals: Schema.optional(Schema.Boolean) })),
  loops: Schema.optional(Schema.Array(Schema.Unknown)),
  goal: Schema.optional(Schema.NullOr(PublicGoal)),
});

export const PublicTurn = Schema.Struct({
  id: Schema.String,
  sessionId: Schema.String,
  status: Schema.String,
  inputEntryId: Schema.optional(Schema.NullOr(Schema.String)),
  queueItemId: Schema.optional(Schema.NullOr(Schema.String)),
  skipReason: Schema.optional(Schema.NullOr(Schema.String)),
  startedAt: Schema.optional(Schema.Number),
  completedAt: Schema.optional(Schema.NullOr(Schema.Number)),
  error: Schema.optional(Schema.NullOr(Schema.Unknown)),
});
export type PublicTurn = typeof PublicTurn.Type;

export const TERMINAL_TURN_STATUSES = ["completed", "failed", "interrupted", "cancelled"] as const;

export const PublicSessionState = Schema.Struct({
  eventId: Schema.optional(Schema.Number),
  session: PublicSession,
  history: Schema.optional(Schema.NullOr(Schema.Array(Schema.Unknown))),
  turns: Schema.optional(Schema.NullOr(Schema.Array(PublicTurn))),
  activeCallbacks: Schema.optional(Schema.Array(Schema.Unknown)),
  turnQueue: Schema.optional(
    Schema.Struct({ items: Schema.Array(Schema.Unknown), paused: Schema.Boolean }),
  ),
  childSessions: Schema.optional(Schema.Array(Schema.Unknown)),
  backgroundProcesses: Schema.optional(Schema.Array(Schema.Unknown)),
});
export type PublicSessionState = typeof PublicSessionState.Type;

const SessionStateResult = Schema.Struct({
  runtimeGeneration: Schema.optional(Schema.NullOr(Schema.String)),
  lastEventId: Schema.optional(Schema.Number),
  state: PublicSessionState,
});

const SessionForkResult = Schema.Struct({ state: Schema.Struct({ session: PublicSession }) });

const PageResult = Schema.Struct({
  items: Schema.Array(Schema.Unknown),
  nextCursor: Schema.optional(Schema.NullOr(Schema.String)),
});

const SessionListResult = PageResult.mapFields((fields) => ({
  ...fields,
  items: Schema.Array(PublicSession),
}));

const AccountBudgetView = Schema.Struct({
  usagePercentage: Schema.Number,
  resetAt: Schema.optional(Schema.NullOr(Schema.String)),
  paygEnabled: Schema.optional(Schema.Boolean),
  windows: Schema.optional(
    Schema.Array(
      Schema.Struct({
        name: Schema.String,
        usagePercentage: Schema.Number,
        resetsAt: Schema.optional(Schema.NullOr(Schema.String)),
      }),
    ),
  ),
});
const AccountPlanView = Schema.Struct({
  kind: Schema.String,
  name: Schema.String,
  title: Schema.optional(Schema.NullOr(Schema.String)),
});
export const AccountView = Schema.Struct({
  status: Schema.String,
  plan: Schema.optional(Schema.NullOr(AccountPlanView)),
  budget: Schema.optional(Schema.NullOr(AccountBudgetView)),
});
export type AccountView = typeof AccountView.Type;
const AccountReadResult = Schema.Struct({ account: AccountView });

const IdentityScope = Schema.NullOr(Schema.Struct({ id: Schema.String }));
const IdentityView = Schema.Struct({
  id: Schema.String,
  workspace: Schema.optional(IdentityScope),
  organization: Schema.optional(IdentityScope),
});
const IdentityReadResult = Schema.Struct({
  identity: Schema.optional(Schema.NullOr(IdentityView)),
});

const ConfigModelEntry = Schema.Struct({
  name: Schema.String,
  alias: Schema.optional(Schema.String),
  displayName: Schema.optional(Schema.String),
  thinking: Schema.optional(Schema.String),
  thinkingLevels: Schema.optional(Schema.Array(Schema.String)),
  /** The model's context window, absent when Vibe does not know it. */
  maxContextLength: Schema.optional(Schema.NullOr(Schema.Number)),
  /** Set when the account's plan cannot run the model. */
  requires: Schema.optional(Schema.NullOr(Schema.Unknown)),
});
export const ConfigView = Schema.Struct({
  defaultModelAlias: Schema.optional(Schema.String),
  models: Schema.optional(Schema.Array(ConfigModelEntry)),
});
const ConfigReadResult = Schema.Struct({ config: ConfigView });
export type ConfigView = typeof ConfigView.Type;

const ConfigEffective = Schema.Struct({
  mcp_servers: Schema.optionalKey(
    Schema.Array(
      Schema.Struct({
        name: Schema.String,
        auth: Schema.optionalKey(Schema.NullOr(Schema.Struct({ type: Schema.String }))),
      }),
    ),
  ),
  /** Per-tool rules. A tool can carry a permission that skips the session's ask policy. */
  tools: Schema.optionalKey(
    Schema.Record(
      Schema.String,
      Schema.Struct({
        permission: Schema.optionalKey(Schema.String),
        allowlist: Schema.optionalKey(Schema.Array(Schema.Unknown)),
        allowlist_extra: Schema.optionalKey(Schema.Array(Schema.Unknown)),
      }),
    ),
  ),
});
const ConfigEffectiveReadResult = Schema.Struct({ config: ConfigEffective });

const ConfigWriteResult = Schema.Struct({
  rejected: Schema.optional(Schema.Boolean),
  reason: Schema.optional(Schema.NullOr(Schema.String)),
  failures: Schema.optional(Schema.Array(Schema.String)),
  /** `pending` means the session still runs the previous settings until its turn ends. */
  status: Schema.optional(Schema.Literals(["applied", "pending"])),
  /** The settings the write produced, so a caller can check what Vibe actually runs. */
  runtime: Schema.optional(
    Schema.Struct({
      config: Schema.Struct({
        activeModel: Schema.Struct({ alias: Schema.String, thinking: Schema.String }),
      }),
    }),
  ),
});

/**
 * One entry of `skills/list`. The wire carries more fields (`prompt`, `scope`,
 * `path`, ...); `path` is only populated by `skills/installed`, never by this
 * list, so catalog consumers cannot read a skill's file from it.
 */
export const SkillSummary = Schema.Struct({
  name: Schema.String,
  description: Schema.optional(Schema.String),
  /** Protocol defaults both to true; an absent field keeps the default. */
  userInvocable: Schema.optional(Schema.Boolean),
  enabled: Schema.optional(Schema.Boolean),
});
export type SkillSummary = typeof SkillSummary.Type;
const SkillsListResult = Schema.Struct({ skills: Schema.Array(SkillSummary) });

const SuggestPromptResult = Schema.Struct({
  text: Schema.optional(Schema.NullOr(Schema.String)),
});

const SessionCompactResult = Schema.Struct({
  summary: Schema.String,
  state: PublicSessionState,
});

const GoalGetResult = Schema.Struct({
  goal: Schema.optional(Schema.NullOr(PublicGoal)),
});
const GoalSetResult = Schema.Struct({ goal: PublicGoal });
const GoalClearResult = Schema.Struct({ cleared: Schema.Boolean });
const McpAppCallToolResult = Schema.Struct({
  result: Schema.Struct({
    content: Schema.Array(Schema.Unknown),
    structuredContent: Schema.optionalKey(Schema.Unknown),
    isError: Schema.optionalKey(Schema.Boolean),
    _meta: Schema.optionalKey(Schema.Unknown),
  }),
});
const McpAppReadResourceResult = Schema.Struct({ contents: Schema.Array(Schema.Unknown) });
export const McpState = Schema.Struct({
  sources: Schema.Array(
    Schema.Struct({
      name: Schema.String,
      /** `server`, or `connector` for one Mistral hosts. */
      kind: Schema.String,
      status: Schema.String,
      pluginName: Schema.optional(Schema.NullOr(Schema.String)),
    }),
  ),
  discoveryErrors: Schema.optional(Schema.Record(Schema.String, Schema.String)),
});
const McpReadResult = Schema.Struct({ mcp: McpState });

type ServerRequestHandler = (
  method: string,
  params: unknown,
) => Effect.Effect<unknown, VibeError.VibeAppServerError>;
type ServerNotificationHandler = (
  method: string,
  params: unknown,
) => Effect.Effect<void, VibeError.VibeAppServerError>;

const decode =
  <A>(schema: Schema.Schema<A>) =>
  (raw: unknown): Effect.Effect<A, VibeError.VibeAppServerError> =>
    Schema.decodeUnknownEffect(schema as Schema.Codec<A, unknown>)(raw).pipe(
      Effect.mapError(
        (error) =>
          new VibeError.VibeAppServerProtocolError({
            detail: "Invalid Vibe app-server response.",
            cause: error,
          }),
      ),
    );

const make = Effect.fn("@t3tools/vibe-app-server/VibeAppServerClient.make")(function* (
  stdio: Stdio.Stdio,
  processExit: Effect.Effect<VibeError.VibeAppServerError>,
) {
  let unknownRequestHandler: ServerRequestHandler | undefined;
  let unknownNotificationHandler: ServerNotificationHandler | undefined;

  const protocol = yield* VibeProtocol.makeVibeAppServerProtocol({
    stdio,
    processExit,
    onNotification: (notification) =>
      unknownNotificationHandler?.(notification.method, notification.params ?? {}) ?? Effect.void,
    onRequest: (request) =>
      unknownRequestHandler?.(request.method, request.params ?? {}) ??
      Effect.fail(
        new VibeError.VibeAppServerRequestError({
          method: request.method,
          code: "method_not_found",
          detail: `Method not found: ${request.method}`,
        }),
      ),
  });
  const { request } = protocol;
  const typed = <A>(method: string, schema: Schema.Schema<A>, params?: unknown) =>
    Effect.flatMap(request(method, params), decode(schema));

  return {
    awaitTermination: protocol.awaitTermination,
    request,
    handleUnknownServerRequest: (handler: ServerRequestHandler) =>
      Effect.sync(() => {
        unknownRequestHandler = handler;
      }),
    handleUnknownServerNotification: (handler: ServerNotificationHandler) =>
      Effect.sync(() => {
        unknownNotificationHandler = handler;
      }),

    initialize: (input: { clientName: string; clientVersion: string; capabilities?: unknown }) =>
      typed("initialize", InitializeResult, {
        // Vibe ignores a browser sign-in for a client with no entrypoint; "programmatic" still
        // prefers an API key from the environment.
        clientInfo: {
          name: input.clientName,
          version: input.clientVersion,
          entrypoint: "programmatic",
        },
        capabilities: input.capabilities,
      }),
    initialized: () => protocol.notify("initialized", {}),
    accountRead: (sessionId: string) =>
      Effect.map(typed("account/read", AccountReadResult, { sessionId }), ({ account }) => account),
    identityRead: (sessionId: string) =>
      Effect.map(
        typed("identity/read", IdentityReadResult, { sessionId }),
        ({ identity }) => identity ?? null,
      ),
    configRead: () =>
      Effect.map(typed("config/read", ConfigReadResult, {}), ({ config }) => config),
    configEffectiveRead: (sessionId: string) =>
      Effect.map(
        typed("config/effective/read", ConfigEffectiveReadResult, { sessionId }),
        ({ config }) => config,
      ),
    /** Re-reads the config files. Vibe also refetches remote catalogs and restarts MCP discovery. */
    configReload: (sessionId: string) =>
      // Vibe can spend 30 seconds on its remote connectors before it answers.
      Effect.asVoid(
        request("config/reload", { sessionId }).pipe(Effect.timeoutOption("60 seconds")),
      ),
    mcpRead: (sessionId: string) =>
      Effect.map(typed("mcp/read", McpReadResult, { sessionId }), ({ mcp }) => mcp),
    /** Answers once the sign-in ends; `mcp/authUrl` carries its page before that. */
    mcpLogin: (input: { sessionId: string; name: string }) => request("mcp/login", input),
    /** Connects every server again. Refused while a turn runs. */
    mcpRefresh: (sessionId: string) => request("mcp/refresh", { sessionId }),
    configWrite: (input: {
      sessionId: string;
      ops: ReadonlyArray<{ op: "set"; path: string; value: unknown; targetLayer: string }>;
      reason?: string;
    }) => typed("config/write", ConfigWriteResult, input),
    skillsList: (input: {
      cwd?: string | undefined;
      trustWorkspace?: boolean | undefined;
      sessionId?: string | undefined;
    }) => Effect.map(typed("skills/list", SkillsListResult, input), ({ skills }) => skills),
    configModelWrite: (input: {
      sessionId: string;
      modelAlias?: string | undefined;
      reasoningEffort?: string | undefined;
      sessionOnly?: boolean;
    }) => typed("config/model/write", ConfigWriteResult, input),
    sessionStart: (params: unknown) => typed("session/start", SessionStateResult, params),
    sessionResume: (input: { sessionId: string; agentConfig?: unknown; historyLimit?: number }) =>
      typed("session/resume", SessionStateResult, input),
    sessionContextRead: (sessionId: string) =>
      typed(
        "session/context/read",
        Schema.Struct({
          breakdown: Schema.Struct({
            contextWindow: Schema.Number,
            compactionThreshold: Schema.optional(Schema.Number),
          }),
        }),
        { sessionId },
      ),
    sessionRead: (input: { sessionId: string; history?: unknown; turns?: unknown }) =>
      typed("session/read", SessionStateResult, input),
    sessionList: (params?: unknown) => typed("session/list", SessionListResult, params ?? {}),
    sessionReadyWait: (sessionId: string) => request("session/ready/wait", { sessionId }),
    sessionDelete: (sessionId: string) => request("session/delete", { sessionId }),
    sessionStop: (input: { sessionId: string }) => request("session/stop", input),
    /**
     * Forks without attaching, so the connection keeps its own session. Vibe accepts `afterTurnId`
     * too but ignores it; only `entryId`, a user message, moves the cut.
     */
    sessionFork: (input: { sourceSessionId: string; entryId?: string }) =>
      typed("session/fork", SessionForkResult, { ...input, attach: false, historyLimit: 1 }),
    sessionRelocate: (input: { sessionId: string; cwd: string }) =>
      typed("session/relocate", SessionForkResult, input),
    sessionSuggestPrompt: (input: { sessionId: string }) =>
      typed("session/suggestPrompt", SuggestPromptResult, input),
    sessionCompact: (sessionId: string) =>
      typed("session/compact", SessionCompactResult, { sessionId, extraInstructions: "" }),
    goalGet: (input: { sessionId: string }) => typed("goal/get", GoalGetResult, input),
    goalSet: (input: {
      sessionId: string;
      idempotencyKey?: string | undefined;
      expectedGoalId?: string | undefined;
      expectedRevision?: number | undefined;
      replace?: boolean | undefined;
      objective?: string | undefined;
      status?: "active" | "paused" | undefined;
    }) => typed("goal/set", GoalSetResult, input),
    goalClear: (input: {
      sessionId: string;
      idempotencyKey?: string | undefined;
      expectedGoalId: string;
    }) => typed("goal/clear", GoalClearResult, input),
    mcpAppCallTool: (input: {
      sessionId: string;
      server: string;
      toolName: string;
      arguments: Record<string, unknown>;
    }) =>
      Effect.map(
        typed("session/mcpApp/callTool", McpAppCallToolResult, input),
        ({ result }) => result,
      ),
    mcpAppReadResource: (input: { sessionId: string; server: string; uri: string }) =>
      typed("session/mcpApp/readResource", McpAppReadResourceResult, input),
    turnStart: (input: {
      sessionId: string;
      message: ReadonlyArray<unknown>;
      userDisplayContent?: {
        readonly version: string;
        readonly host: string;
        readonly content: ReadonlyArray<Record<string, unknown>>;
      };
      clientUserMessageId?: string | undefined;
    }) => typed("turn/start", Schema.Struct({ turn: PublicTurn }), input),
    turnSteer: (input: {
      sessionId: string;
      expectedTurnId: string;
      message: ReadonlyArray<unknown>;
      clientUserMessageId?: string | undefined;
    }) => typed("turn/steer", Schema.Struct({ accepted: Schema.Literal(true) }), input),
    turnInterrupt: (input: { sessionId: string; expectedTurnId: string }) =>
      request("turn/interrupt", input),
    sessionTurnsList: (sessionId: string) =>
      typed("session/turns/list", Schema.Struct({ items: Schema.Array(PublicTurn) }), {
        sessionId,
        page: { limit: 10, direction: "backward" },
      }),
    sessionHistoryList: (input: {
      sessionId: string;
      cursor?: string | null | undefined;
      limit: number;
    }) =>
      typed("session/history/list", PageResult, {
        sessionId: input.sessionId,
        page: { limit: input.limit, cursor: input.cursor ?? undefined },
      }),
    callbackResult: (input: { sessionId: string; callbackId: string; result: unknown }) =>
      request("callback/result", {
        sessionId: input.sessionId,
        result: { callbackId: input.callbackId, output: input.result },
      }),
  };
});
export type VibeAppServerClient = Effect.Success<ReturnType<typeof make>>;

export const makeChildProcessClient = Effect.fn(
  "@t3tools/vibe-app-server/VibeAppServerClient.makeChildProcessClient",
)(function* (handle: ChildProcessSpawner.ChildProcessHandle) {
  const encoder = new TextEncoder();
  // Drain the child's stderr in a scoped fiber, or a chatty server can block on a full pipe.
  yield* Effect.forkScoped(handle.stderr.pipe(Stream.runDrain));
  const stdio = Stdio.make({
    args: Effect.succeed([]),
    stdin: handle.stdout,
    stdout: () =>
      Sink.mapInput(handle.stdin, (chunk: string | Uint8Array) =>
        typeof chunk === "string" ? encoder.encode(chunk) : chunk,
      ),
    stderr: () => Sink.drain,
  });
  const processExit = handle.exitStatus.pipe(
    Effect.map((status): VibeError.VibeAppServerError =>
      status._tag === "Signaled"
        ? new VibeError.VibeAppServerTerminatedError({
            exitCode: null,
            signal: status.signal,
          })
        : new VibeError.VibeAppServerTerminatedError({ exitCode: Number(status.code) }),
    ),
    Effect.catchCause((cause): Effect.Effect<VibeError.VibeAppServerError> =>
      Effect.succeed(new VibeError.VibeAppServerTerminatedError({ exitCode: null, cause })),
    ),
  );
  return yield* make(stdio, processExit);
});
