import { describe, expect, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CheckpointId,
  ContextHandoffId,
  EnvironmentId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  RunAttemptId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId } from "@t3tools/contracts/chatAttachment";
import { TextGenerationError } from "@t3tools/contracts/git";
import type {
  OrchestrationV2ProviderTurn,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ProviderAuthState } from "@t3tools/contracts/providerSetup";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as HttpClient from "effect/http/HttpClient";
import * as ProviderLatestVersions from "@t3tools/provider-core/server/ProviderLatestVersions";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as FileSystem from "effect/FileSystem";
import * as TestClock from "effect/testing/TestClock";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { VibeSettings } from "../settings.ts";
import { makeVibeAdapterV2, vibeTurnFailure } from "./adapter.ts";
import { makeVibeAuth } from "./auth.ts";
import { withVibeAppServerClient } from "./appServerSupport.ts";
import { readVibeUsage } from "./usage.ts";
import { makeVibeTextGeneration } from "./textGeneration.ts";
import { checkVibeProviderStatus } from "./status.ts";
import { VibeDriver } from "./driver.ts";

const decodeSettings = Schema.decodeSync(VibeSettings);
// The wire forms, cause chain included.
const encodeTextGenerationError = Schema.encodeEffect(Schema.toCodecJson(TextGenerationError));
const encodeOpenSessionError = Schema.encodeUnknownEffect(
  Schema.toCodecJson(ProviderAdapter.ProviderAdapterOpenSessionError),
);

const layerTest = Layer.mergeAll(
  NodeServices.layer,
  IdAllocator.layer,
  McpProviderSessions.layer,
  ProviderLatestVersions.layer,
  Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make(() => Effect.die("The Vibe adapter tests make no HTTP requests.")),
  ),
  TestProviderHost.layer().pipe(Layer.provide(NodeServices.layer)),
).pipe(Layer.provideMerge(NodeCrypto.layerSecureRandom));

type FakeReply = (
  | { readonly result: unknown }
  | {
      readonly error: {
        readonly code: string;
        readonly message: string;
        readonly data?: unknown;
      };
    }
  /** The process dies instead of answering. */
  | { readonly die: true }
  /** The request is never answered. */
  | { readonly hang: true }
) & {
  readonly notifications?: ReadonlyArray<{ id?: number; method: string; params: unknown }>;
  /** The process stays silent until this completes. */
  readonly until?: Deferred.Deferred<void>;
};

/** `session/agent/update` as Vibe answers it once the policy it names is running. */
const agentUpdate = (policy: unknown) => ({
  status: "applied",
  runtime: {
    activeAgent: { name: "default" },
    activeApprovalPolicy: { name: policy },
    bypassToolPermissions: policy === "auto-approve",
  },
});

const fakeVibeProcess = Effect.fn("fakeVibeProcess")(function* (
  reply: (method: string, params: Record<string, unknown>) => FakeReply | undefined = () =>
    undefined,
) {
  const responses = yield* Queue.unbounded<Record<string, unknown>>();
  const requests = yield* Queue.unbounded<{ readonly method: string; readonly params: unknown }>();
  const encoder = new TextEncoder();
  let activeStdout = yield* Queue.unbounded<Uint8Array, Cause.Done>();
  const send = (value: unknown) =>
    Queue.offer(activeStdout, encoder.encode(`${JSON.stringify(value)}\n`));
  let processCount = 0;
  let turnCount = 0;
  const spawner = ChildProcessSpawner.make(() =>
    Effect.gen(function* () {
      processCount++;
      const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
      const stdout = yield* Queue.unbounded<Uint8Array, Cause.Done>();
      activeStdout = stdout;
      yield* Effect.addFinalizer(() => Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)));
      const sendToProcess = (value: unknown) =>
        Queue.offer(stdout, encoder.encode(`${JSON.stringify(value)}\n`));
      const decoder = new TextDecoder();
      let buffer = "";
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(900_000_000 + processCount),
        exitCode: Deferred.await(exited),
        exitStatus: Effect.map(Deferred.await(exited), (code) => ({
          _tag: "Exited" as const,
          code,
        })),
        isRunning: Effect.succeed(true),
        kill: () => Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)).pipe(Effect.asVoid),
        unref: Effect.succeed(Effect.void),
        stdin: Sink.forEach((chunk: Uint8Array) =>
          Effect.gen(function* () {
            buffer += decoder.decode(chunk, { stream: true });
            while (buffer.includes("\n")) {
              const end = buffer.indexOf("\n");
              const message = JSON.parse(buffer.slice(0, end)) as Record<string, unknown>;
              buffer = buffer.slice(end + 1);
              if (!("id" in message)) continue;
              if (!("method" in message)) {
                yield* Queue.offer(responses, message);
                continue;
              }
              const method = String(message["method"]);
              const params = (message["params"] ?? {}) as Record<string, unknown>;
              yield* Queue.offer(requests, { method, params });
              const custom = reply(method, params);
              if (custom !== undefined) {
                const { notifications, until, ...response } = custom;
                if (until) yield* Deferred.await(until);
                for (const notification of notifications ?? []) {
                  yield* sendToProcess({ jsonrpc: "2.0", ...notification });
                }
                if ("hang" in response) continue;
                if ("die" in response) {
                  yield* Deferred.succeed(exited, ChildProcessSpawner.ExitCode(1));
                  yield* Queue.end(stdout);
                } else {
                  yield* sendToProcess({ jsonrpc: "2.0", id: message["id"], ...response });
                }
                continue;
              }
              let result: unknown = {};
              if (method === "initialize")
                result = { serverInfo: { name: "vibe-app-server", version: "3.1.0" } };
              if (method === "session/start" || method === "session/resume")
                result = { state: { session: { id: "native-session", cwd: process.cwd() } } };
              if (method === "session/agent/update") result = agentUpdate(params["agentName"]);
              // The tools T3 asks for in Plan mode, which no agent replaced.
              if (method === "config/effective/read")
                result = {
                  config: { enabled_tools: ["grep", "read_file", "get_goal", "update_goal"] },
                };
              if (method === "turn/start") {
                turnCount++;
                result = {
                  turn: {
                    id: `turn-${turnCount}`,
                    sessionId: "native-session",
                    status: "in_progress",
                  },
                };
              }
              yield* sendToProcess({ jsonrpc: "2.0", id: message["id"], result });
              if (method === "session/stop") {
                yield* Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0));
                yield* Queue.end(stdout);
              }
            }
          }),
        ),
        stdout: Stream.fromQueue(stdout),
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  const takeRequest = (method: string) =>
    Effect.gen(function* () {
      while (true) {
        const request = yield* Queue.take(requests);
        if (request.method === method) return request.params;
      }
    });
  return { spawner, send, responses, takeRequest };
});

const turnInput = Effect.fnUntraced(function* (
  vibe: {
    readonly threadId: ThreadId;
    readonly providerThread: OrchestrationV2ProviderThread;
    readonly modelSelection: ProviderAdapter.ProviderAdapterTurnInput["modelSelection"];
    readonly runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy;
  },
  ordinal: number,
) {
  const { threadId, providerThread, modelSelection, runtimePolicy } = vibe;
  const now = yield* DateTime.now;
  const input: ProviderAdapter.ProviderAdapterTurnInput = {
    threadId,
    providerThread,
    modelSelection,
    runtimePolicy,
    runOrdinal: ordinal,
    providerTurnOrdinal: ordinal,
    runId: RunId.make(`run-${ordinal}`),
    attemptId: RunAttemptId.make(`attempt-${ordinal}`),
    rootNodeId: NodeId.make(`root-${ordinal}`),
    appThread: {
      id: threadId,
      projectId: ProjectId.make("project"),
      title: "Vibe test",
      createdBy: "user",
      creationSource: "web",
      providerInstanceId: providerThread.providerInstanceId,
      modelSelection,
      runtimeMode: runtimePolicy.runtimeMode,
      interactionMode: runtimePolicy.interactionMode,
      branch: null,
      worktreePath: null,
      activeProviderThreadId: providerThread.id,
      lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
      forkedFrom: null,
      createdAt: now,
      updatedAt: now,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
    message: {
      messageId: MessageId.make(`message-${ordinal}`),
      text: "Fix this layout",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
    },
  };
  return input;
});

/** Opens an adapter session against an in-memory vibe-app-server speaking line-delimited JSON-RPC. */
const openFakeVibe = Effect.fn("openFakeVibe")(function* (
  reply?: (method: string, params: Record<string, unknown>) => FakeReply | undefined,
  existingProviderThread?: OrchestrationV2ProviderThread,
) {
  const { spawner, send, responses, takeRequest } = yield* fakeVibeProcess(reply);
  const instanceId = ProviderInstanceId.make("vibe");
  const threadId = ThreadId.make("vibe-thread");
  const modelSelection = { instanceId, model: "mistral-large" };
  const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
    runtimeMode: "full-access",
    interactionMode: "default",
    cwd: null,
  });

  const adapter = yield* makeVibeAdapterV2({
    instanceId,
    settings: decodeSettings({}),
    environment: {},
  }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));

  const runtime = yield* adapter.openSession({
    threadId,
    providerSessionId: ProviderSessionId.make("session"),
    modelSelection,
    runtimePolicy,
  });
  const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
  yield* runtime.events.pipe(
    Stream.runForEach((event) => Queue.offer(events, event)),
    Effect.forkScoped({ startImmediately: true }),
  );

  const providerThread =
    existingProviderThread ??
    (yield* runtime.ensureThread({ threadId, modelSelection, runtimePolicy }));
  const takeEvent = <T extends ProviderAdapter.ProviderAdapterEvent["type"]>(type: T) =>
    Effect.gen(function* () {
      while (true) {
        const event = yield* Queue.take(events);
        if (event.type === type)
          return event as Extract<ProviderAdapter.ProviderAdapterEvent, { type: T }>;
      }
    });
  const notify = (method: string, params: Record<string, unknown>) =>
    send({ jsonrpc: "2.0", method, params: { sessionId: "native-session", ...params } });
  return {
    runtime,
    providerThread,
    threadId,
    modelSelection,
    runtimePolicy,
    send,
    notify,
    responses,
    takeNextEvent: Queue.take(events),
    takeEvent,
    takeRequest,
  };
});

type FakeVibe = Effect.Success<ReturnType<typeof openFakeVibe>>;

/** `PublicChildSession`; Vibe leaves `agentPath` null and `name` a stub until the spawn ends. */
const childSession = (status: Record<string, unknown>, name?: string) => ({
  childSession: {
    id: "child-1",
    name: name ?? "child-1",
    agentType: name ? "generic" : "subagent",
    agentPath: name ? `/root/${name}` : null,
    status,
  },
});

const childEntry = (
  id: string,
  role: "user" | "assistant",
  text: string,
  status = "completed",
) => ({
  id,
  sessionId: "child-1",
  turnId: "child-1:turn:1",
  type: "message",
  role,
  content: [{ type: "text", text }],
  generationStatus: status,
});

const spawnEntry = (state: string, childSessionId: string | null) => ({
  id: "effect-spawn",
  turnId: "turn-1",
  type: "effect",
  title: "agents.spawn",
  generationStatus: state === "running" ? "in_progress" : "completed",
  detail: {
    kind: "subagent",
    toolName: "agents.spawn",
    agentName: "researcher",
    childSessionId,
    input: { task: "Find the bug", agent: "generic" },
  },
  state: { status: state },
});

/** A running turn whose spawn call has started `child-1`, in the order Vibe sends it. */
const spawnSubagent = Effect.fnUntraced(function* (vibe: FakeVibe) {
  yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
  yield* vibe.notify("history/entryAdded", { entry: spawnEntry("running", null) });
  yield* vibe.notify("session/childSessionUpdated", childSession({ type: "idle" }));
  yield* vibe.notify("history/entryAdded", {
    sessionId: "child-1",
    eventId: 1,
    entry: childEntry("task", "user", "Find the bug"),
  });
  yield* vibe.notify("turn/started", {
    sessionId: "child-1",
    turn: { id: "child-1:turn:1", status: "in_progress" },
  });
});

/** Every event up to and including the first that matches. */
const eventsUntil = Effect.fnUntraced(function* (
  vibe: FakeVibe,
  done: (event: ProviderAdapter.ProviderAdapterEvent) => boolean,
) {
  const seen: ProviderAdapter.ProviderAdapterEvent[] = [];
  while (true) {
    const event = yield* vibe.takeNextEvent;
    seen.push(event);
    if (done(event)) return seen;
  }
});

const subagentCard = (status: string) => (event: ProviderAdapter.ProviderAdapterEvent) =>
  event.type === "turn_item.updated" &&
  event.turnItem.type === "subagent" &&
  event.turnItem.status === status;

const turnItems = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
  events.flatMap((event) => (event.type === "turn_item.updated" ? [event.turnItem] : []));

const millis = (value: DateTime.Utc | null) =>
  value === null ? null : DateTime.toEpochMillis(value);

function checkpointTurn(
  providerThread: OrchestrationV2ProviderThread,
  nativeId: string,
  ordinal: number,
): OrchestrationV2ProviderTurn {
  return {
    id: ProviderTurnId.make(nativeId),
    providerThreadId: providerThread.id,
    nodeId: NodeId.make("root"),
    runAttemptId: null,
    nativeTurnRef: { driver: ProviderDriverKind.make("vibe"), nativeId, strength: "strong" },
    ordinal,
    status: "completed",
    startedAt: null,
    completedAt: null,
  };
}

/** Vibe's `PublicGoal`. */
const nativeGoal = (status: string, objective = "Ship it") => ({
  goalId: "goal-1",
  revision: 1,
  objectiveRevision: 1,
  objective,
  status,
  statusReason: null,
  tokenBudget: null,
  tokensUsed: 0,
  timeUsedSeconds: 0,
  createdAt: 1,
  updatedAt: 1,
});

/** An app server that applies `goal/*` calls, with the notifications it sends ahead of each reply. */
const goalServer = () => {
  const server = { goal: null as Record<string, unknown> | null };
  const patched = (patch: ReadonlyArray<unknown>) => ({
    method: "session/updated",
    params: { sessionId: "native-session", patch },
  });
  const reply = (method: string, params: Record<string, unknown>): FakeReply | undefined => {
    if (method === "goal/get") return { result: { goal: server.goal } };
    if (method === "goal/clear") {
      server.goal = null;
      return {
        result: { cleared: true },
        notifications: [patched([{ op: "remove", path: "/goal" }])],
      };
    }
    if (method !== "goal/set") return undefined;
    const objective = (params["objective"] ?? server.goal?.["objective"]) as string;
    server.goal = nativeGoal(params["status"] as string, objective);
    return {
      result: { goal: server.goal },
      notifications: [patched([{ op: "add", path: "/goal", value: server.goal }])],
    };
  };
  return { server, reply };
};

const setGoal = (vibe: FakeVibe, goal: unknown) =>
  vibe.notify("session/updated", { patch: [{ op: "add", path: "/goal", value: goal }] });

const completeTurn = (vibe: FakeVibe, id: string) =>
  vibe.notify("turn/completed", { turn: { id, status: "completed" } });

/**
 * The turn error Vibe reports when the model server answers a stream with HTTP 200 and
 * then sends an error event instead of a chunk: the SDK cannot read it, so the turn ends
 * carrying the validation dump with the upstream status inside it.
 */
const cutMidStreamError = {
  code: "backend_error",
  message:
    "Response validation failed: 3 validation errors for Unmarshaller\n" +
    "body.data.id\n" +
    "  Field required [type=missing, input_value={'error': {'object': 'err...'raw_status_code': 502}}, input_type=dict]\n" +
    "body.data.model\n" +
    "  Field required [type=missing, input_value={'error': {'object': 'err...'raw_status_code': 502}}, input_type=dict]\n" +
    "body.data.choices\n" +
    "  Field required [type=missing, input_value={'error': {'object': 'err...'raw_status_code': 502}}, input_type=dict]",
};

/**
 * The turn error Vibe reports when the model server answers the request itself with an
 * HTTP error page: the SDK raises it as an API error whose message carries the status.
 */
const apiError520 = {
  code: "backend_error",
  message:
    'API error occurred: Status 520 Content-Type "text/html; charset=UTF-8". ' +
    "Body: <!DOCTYPE html><html><head><title>mistral.ai | 520: Web server is returning an unknown error</title></head></html>",
};

/** A user turn that leaves an active goal, so its run is held for Vibe's next turn. */
const holdRun = Effect.fnUntraced(function* (vibe: FakeVibe) {
  yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
  const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");
  yield* setGoal(vibe, nativeGoal("active"));
  yield* completeTurn(vibe, "turn-1");
  // The next event proves the completion was handled without ending the run.
  yield* vibe.notify("history/entryAdded", {
    entry: {
      id: "reply",
      turnId: "turn-1",
      type: "message",
      role: "assistant",
      content: [{ type: "text", text: "Working" }],
    },
  });
  const events = yield* eventsUntil(vibe, (event) => event.type === "message.updated");
  expect(events.map((event) => event.type)).not.toContain("turn.terminal");
  return providerTurn;
});

/** The refusal Vibe 3.1.2 sends for a param it does not know. */
const unknownField = (...path: string[]) => ({
  error: {
    code: "invalid_params",
    message: "Invalid request parameters",
    data: { errorCount: 1, issues: [{ path, message: "Extra inputs are not permitted" }] },
  },
});

/** `runtime/read` as Vibe answers it while `policy` runs. */
const runtimeRead = (policy: string, bypassToolPermissions = false) => ({
  runtime: {
    activeAgent: { name: "default" },
    activeApprovalPolicy: { name: policy },
    bypassToolPermissions,
  },
});

const goalInput = Effect.fnUntraced(function* (vibe: FakeVibe, ordinal: number, text: string) {
  const input = yield* turnInput(vibe, ordinal);
  return { ...input, message: { ...input.message, text } };
});

describe("vibeTurnFailure", () => {
  it("retries a dropped connection but not an unrelated failure", () => {
    const dropped = vibeTurnFailure({
      code: "backend_error",
      message: "The model request failed (ReadError).",
    });
    expect(dropped.retryable).toBe(true);
    for (const message of [
      "peer closed connection without sending complete message body (incomplete chunked read)",
      "Server disconnected without sending a response.",
    ]) {
      expect(vibeTurnFailure({ code: "backend_error", message }).retryable).toBe(true);
    }
    expect(vibeTurnFailure({ code: "backend_error", message: "Bad request" }).retryable).not.toBe(
      true,
    );
    const unavailable = vibeTurnFailure({
      code: "model_stream_failed",
      details: { httpStatus: 503 },
    });
    expect(unavailable.retryable).toBe(true);
    expect(unavailable.message).toContain("HTTP 503");
  });
});

describe("Vibe adapter against an in-memory app-server", () => {
  it.effect("sends T3's runtime block again only when the feedback mode changes", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const mcp = yield* McpProviderSessions.McpProviderSessions;
        yield* mcp.set({
          environmentId: EnvironmentId.make("local"),
          threadId: ThreadId.make("vibe-thread"),
          providerSessionId: "session",
          providerInstanceId: ProviderInstanceId.make("vibe"),
          endpoint: "http://127.0.0.1/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: false,
        });
        const vibe = yield* openFakeVibe();
        const turn = Effect.fnUntraced(function* (ordinal: number, agentFeedback?: "off" | "auto") {
          const input = yield* turnInput(vibe, ordinal);
          yield* vibe.runtime.startTurn({
            ...input,
            ...(agentFeedback === undefined ? {} : { agentFeedback }),
          });
          const sent = JSON.stringify(yield* vibe.takeRequest("turn/start"));
          yield* vibe.notify("turn/completed", {
            turn: { id: `turn-${ordinal}`, status: "completed" },
          });
          yield* eventsUntil(vibe, (event) => event.type === "turn.terminal");
          return sent.includes("through the Mistral Vibe harness");
        });

        expect(yield* turn(1)).toBe(true);
        // No mode named: the last one sent still stands.
        expect(yield* turn(2)).toBe(false);
        expect(yield* turn(3, "auto")).toBe(true);
        expect(yield* turn(4)).toBe(false);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("refuses a client file write whose target is not a regular file", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.send({
          jsonrpc: "2.0",
          id: 100,
          method: "clientTool/writeTextFile",
          params: { sessionId: "native-session", path: ".", content: "x" },
        });
        expect(yield* Queue.take(vibe.responses)).toMatchObject({
          id: 100,
          error: { message: "path is not a regular file" },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("opens sessions that can hold goals, unless prompts were scheduled in one", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const opened = yield* openFakeVibe();
        expect(yield* opened.takeRequest("session/start")).toMatchObject({
          agentConfig: { headless: false, disabledTools: ["cron"] },
        });
        const resumed = Effect.fnUntraced(function* (
          read: FakeReply,
          subagents: ReadonlyArray<unknown> = [],
        ) {
          const vibe = yield* openFakeVibe((method, params) => {
            if (method === "session/history/list") return { result: { items: [] } };
            if (method === "session/list")
              return {
                result: { items: params["parentSessionId"] === "native-session" ? subagents : [] },
              };
            return method === "session/read" ? read : undefined;
          }, opened.providerThread);
          yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
          const params = yield* vibe.takeRequest("session/resume");
          return (params as { agentConfig: { headless: boolean } }).agentConfig.headless;
        });
        const stored = (loops: ReadonlyArray<unknown>) => ({
          result: { state: { session: { id: "native-session", loops } } },
        });
        expect(yield* resumed(stored([]))).toBe(false);
        // A headless session fires no scheduled prompt, which no T3 run would own.
        expect(yield* resumed(stored([{ id: "loop-1" }]))).toBe(true);
        // A subagent's prompts are saved with its own session, and fire all the same.
        expect(
          yield* resumed(stored([]), [{ id: "child-1" }, { id: "child-2", loops: [{ id: "l" }] }]),
        ).toBe(true);
        expect(yield* resumed({ error: { code: "internal_error", message: "unreadable" } })).toBe(
          true,
        );
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("shows the goal a session carries and stops a turn for it that no run owns", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const { reply } = goalServer();
        const session = { id: "native-session", goal: nativeGoal("active") };
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/resume") return { result: { state: { session, eventId: 5 } } };
          if (method === "session/history/list") return { result: { items: [] } };
          return reply(method, params);
        }, before.providerThread);
        yield* vibe.runtime.resumeThread({ providerThread: before.providerThread });
        expect(yield* vibe.takeEvent("provider_thread.updated")).toMatchObject({
          providerThread: { goal: { objective: "Ship it", status: "active" } },
        });
        // Older than the open response, which already holds what it did.
        yield* vibe.notify("session/updated", {
          eventId: 4,
          patch: [{ op: "remove", path: "/goal" }],
        });
        yield* vibe.notify("turn/started", { turn: { id: "unowned" } });
        expect(yield* vibe.takeRequest("goal/set")).toEqual({
          sessionId: "native-session",
          status: "paused",
        });
        expect(yield* vibe.takeRequest("turn/interrupt")).toEqual({
          sessionId: "native-session",
          expectedTurnId: "unowned",
        });
        expect(yield* vibe.takeEvent("provider_thread.updated")).toMatchObject({
          providerThread: { goal: { status: "paused" } },
        });
        // A snapshot omits the goal once the session has none.
        yield* vibe.notify("session/snapshot", {
          eventId: 6,
          state: { session: { id: "native-session" } },
        });
        expect(yield* vibe.takeEvent("provider_thread.updated")).toMatchObject({
          providerThread: { goal: null },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("keeps one run across the turns Vibe starts for a goal", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        const first = yield* holdRun(vibe);
        yield* vibe.notify("turn/started", { turn: { id: "goal-turn" } });
        const ended = yield* vibe.takeEvent("provider_turn.updated");
        expect(ended.providerTurn).toMatchObject({ id: first.id, status: "completed" });
        const next = yield* vibe.takeEvent("provider_turn.updated");
        expect(next.providerTurn).toMatchObject({
          status: "running",
          runAttemptId: first.runAttemptId,
          nodeId: first.nodeId,
          ordinal: first.ordinal + 1,
        });

        // Vibe patches single fields, and drops a completed goal before its turn ends.
        yield* vibe.notify("session/updated", {
          patch: [{ op: "replace", path: "/goal/status", value: "complete" }],
        });
        expect(yield* vibe.takeEvent("provider_thread.updated")).toMatchObject({
          providerThread: { goal: { objective: "Ship it", status: "complete" } },
        });
        yield* vibe.notify("session/updated", { patch: [{ op: "remove", path: "/goal" }] });
        expect(yield* vibe.takeEvent("provider_thread.updated")).toMatchObject({
          providerThread: { goal: null },
        });
        yield* completeTurn(vibe, "goal-turn");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          providerTurnId: next.providerTurn.id,
          status: "completed",
          runOrdinal: 1,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("resumes the goal when a transient failure ends its turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { reply } = goalServer();
        const vibe = yield* openFakeVibe(reply);
        const first = yield* holdRun(vibe);
        yield* vibe.notify("turn/started", { turn: { id: "goal-turn" } });
        yield* vibe.takeEvent("provider_turn.updated");
        const next = yield* vibe.takeEvent("provider_turn.updated");

        yield* vibe.notify("turn/failed", {
          turn: { id: "goal-turn", status: "failed", error: apiError520 },
        });
        expect(yield* vibe.takeEvent("provider_turn.updated")).toMatchObject({
          providerTurn: { id: next.providerTurn.id, status: "failed" },
        });
        // The goal turn has no input to replay, so the adapter resumes the goal.
        expect(yield* vibe.takeRequest("goal/set")).toEqual({
          sessionId: "native-session",
          status: "active",
        });

        // Vibe starts the next continuation, which joins the same run.
        yield* vibe.notify("turn/started", { turn: { id: "goal-turn-2" } });
        expect(yield* vibe.takeEvent("provider_turn.updated")).toMatchObject({
          providerTurn: { id: next.providerTurn.id, status: "failed" },
        });
        const resumed = yield* vibe.takeEvent("provider_turn.updated");
        expect(resumed.providerTurn).toMatchObject({
          status: "running",
          runAttemptId: first.runAttemptId,
          ordinal: next.providerTurn.ordinal + 1,
        });

        yield* vibe.notify("session/updated", {
          patch: [{ op: "replace", path: "/goal/status", value: "complete" }],
        });
        yield* completeTurn(vibe, "goal-turn-2");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          providerTurnId: resumed.providerTurn.id,
          status: "completed",
          runOrdinal: 1,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("settles the run as failed when the resumed goal never continues", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { reply } = goalServer();
        const vibe = yield* openFakeVibe(reply);
        yield* holdRun(vibe);
        yield* vibe.notify("turn/started", { turn: { id: "goal-turn" } });
        yield* vibe.takeEvent("provider_turn.updated");
        const next = yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.notify("turn/failed", {
          turn: { id: "goal-turn", status: "failed", error: apiError520 },
        });
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.takeRequest("goal/set");

        // Vibe never starts the next continuation, so the hold reports the failure.
        yield* TestClock.adjust("3 minutes");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          providerTurnId: next.providerTurn.id,
          status: "failed",
          failure: { message: expect.stringContaining("HTTP 520") },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("restarts a turn the model server cut mid-response and keeps the run open", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        const first = yield* vibe.takeEvent("provider_turn.updated");
        expect(first.providerTurn).toMatchObject({ status: "running", ordinal: 1 });

        yield* vibe.notify("turn/failed", {
          turn: { id: "turn-1", status: "failed", error: cutMidStreamError },
        });
        expect(yield* vibe.takeEvent("provider_turn.updated")).toMatchObject({
          providerTurn: { status: "failed" },
        });
        const row = yield* vibe.takeEvent("turn_item.updated");
        expect(row.turnItem).toMatchObject({
          type: "error",
          status: "running",
          title: "Provider retry",
          failure: { retryable: true, message: expect.stringContaining("HTTP 502") },
          retry: { attempt: 1, maxAttempts: 5 },
        });

        // The restart waits out the upstream break, then replays the same input, so Vibe
        // binds it to the same history entry and the run keeps its single turn count.
        yield* TestClock.adjust("3 seconds");
        expect(yield* vibe.takeRequest("turn/start")).toMatchObject({
          sessionId: "native-session",
          clientUserMessageId: "message-1",
          message: [{ type: "text", text: expect.stringContaining("Fix this layout") }],
        });
        const restarted = yield* vibe.takeEvent("provider_turn.updated");
        expect(restarted.providerTurn).toMatchObject({
          status: "running",
          runAttemptId: first.providerTurn.runAttemptId,
          ordinal: 2,
        });

        // A snapshot speaks for Vibe's own model retries, never for the restart's row.
        yield* vibe.notify("session/snapshot", {
          eventId: 7,
          state: { session: { id: "native-session" } },
        });
        const quiet = yield* vibe.takeNextEvent.pipe(
          Effect.timeoutOption("10 millis"),
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* TestClock.adjust("10 millis");
        expect(Option.isNone(yield* Fiber.join(quiet))).toBe(true);

        yield* completeTurn(vibe, "turn-2");
        const settled = yield* vibe.takeEvent("turn_item.updated");
        expect(settled.turnItem).toMatchObject({
          status: "completed",
          title: "Provider recovered",
        });
        expect(settled.turnItem.id).toBe(row.turnItem.id);
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "completed",
          providerTurnId: restarted.providerTurn.id,
          runOrdinal: 1,
          failure: null,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("fails the run once the restart budget is spent", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.takeEvent("provider_turn.updated");
        const fail = (id: string) =>
          Effect.gen(function* () {
            yield* vibe.notify("turn/failed", {
              turn: { id, status: "failed", error: cutMidStreamError },
            });
            yield* vibe.takeEvent("provider_turn.updated");
            return yield* vibe.takeEvent("turn_item.updated");
          });
        const first = yield* fail("turn-1");
        expect(first.turnItem).toMatchObject({ retry: { attempt: 1, maxAttempts: 5 } });
        const delays = [
          "3 seconds",
          "10 seconds",
          "30 seconds",
          "60 seconds",
          "120 seconds",
        ] as const;
        let row = first;
        for (const [index, delay] of delays.entries()) {
          yield* TestClock.adjust(delay);
          yield* vibe.takeRequest("turn/start");
          yield* vibe.takeEvent("provider_turn.updated");
          if (index === delays.length - 1) break;
          row = yield* fail(`turn-${index + 2}`);
          expect(row.turnItem).toMatchObject({ retry: { attempt: index + 2 } });
          expect(row.turnItem.id).toBe(first.turnItem.id);
        }
        yield* vibe.notify("turn/failed", {
          turn: { id: "turn-6", status: "failed", error: cutMidStreamError },
        });
        yield* vibe.takeEvent("provider_turn.updated");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "failed",
          runOrdinal: 1,
          failureItemId: first.turnItem.id,
          failure: { retryable: true, message: expect.stringContaining("HTTP 502") },
          retry: { attempt: 5 },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("starts the restart budget again after a restarted turn made progress", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.takeEvent("provider_turn.updated");
        const fail = (id: string) =>
          Effect.gen(function* () {
            yield* vibe.notify("turn/failed", {
              turn: { id, status: "failed", error: cutMidStreamError },
            });
            yield* vibe.takeEvent("provider_turn.updated");
            return yield* vibe.takeEvent("turn_item.updated");
          });

        const first = yield* fail("turn-1");
        expect(first.turnItem).toMatchObject({ retry: { attempt: 1 } });
        yield* TestClock.adjust("3 seconds");
        yield* vibe.takeRequest("turn/start");
        yield* vibe.takeEvent("provider_turn.updated");

        // The restarted turn ran for a minute before the server cut it again, so it
        // made progress: the next break starts the budget over instead of ending the
        // run on the second one.
        yield* TestClock.adjust("1 minute");
        const second = yield* fail("turn-2");
        expect(second.turnItem).toMatchObject({ retry: { attempt: 1, maxAttempts: 5 } });
        expect(second.turnItem.id).toBe(first.turnItem.id);
        yield* TestClock.adjust("3 seconds");
        yield* vibe.takeRequest("turn/start");
        yield* vibe.takeEvent("provider_turn.updated");

        yield* completeTurn(vibe, "turn-3");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "completed",
          runOrdinal: 1,
          failure: null,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("restarts a turn that failed while Vibe was retrying it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.takeEvent("provider_turn.updated");

        // Vibe's own retry is still showing when the model server cuts the turn. Its
        // attempt is not one of the adapter's, so the restart still starts at 1.
        yield* vibe.notify("session/snapshot", {
          state: {
            retrying: {
              turnId: "turn-1",
              category: "timed_out",
              detail: "StreamStalledError",
              retryAttempt: 2,
              retryAt: 2_000,
            },
          },
        });
        yield* vibe.takeEvent("turn_item.updated");

        yield* vibe.notify("turn/failed", {
          turn: { id: "turn-1", status: "failed", error: cutMidStreamError },
        });
        yield* vibe.takeEvent("provider_turn.updated");
        expect(yield* vibe.takeEvent("turn_item.updated")).toMatchObject({
          turnItem: { retry: { attempt: 1, maxAttempts: 5 } },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("keeps the restart budget for a turn Vibe already retried", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.takeEvent("provider_turn.updated");

        // Vibe retries a stalled stream and recovers. That is its own episode, and it
        // must not spend a restart the model server's HTTP error will need.
        yield* vibe.notify("session/snapshot", {
          state: {
            retrying: {
              turnId: "turn-1",
              category: "timed_out",
              detail: "StreamStalledError",
              retryAttempt: 1,
              retryAt: 2_000,
            },
          },
        });
        yield* vibe.takeEvent("turn_item.updated");
        yield* vibe.notify("session/snapshot", { state: { retrying: null } });
        expect(yield* vibe.takeEvent("turn_item.updated")).toMatchObject({
          turnItem: { status: "completed", title: "Provider recovered" },
        });

        const fail = (id: string) =>
          Effect.gen(function* () {
            yield* vibe.notify("turn/failed", {
              turn: { id, status: "failed", error: apiError520 },
            });
            yield* vibe.takeEvent("provider_turn.updated");
            return yield* vibe.takeEvent("turn_item.updated");
          });

        const first = yield* fail("turn-1");
        expect(first.turnItem).toMatchObject({ retry: { attempt: 1, maxAttempts: 5 } });
        yield* TestClock.adjust("3 seconds");
        yield* vibe.takeRequest("turn/start");
        yield* vibe.takeEvent("provider_turn.updated");

        const second = yield* fail("turn-2");
        expect(second.turnItem).toMatchObject({ retry: { attempt: 2 } });
        expect(second.turnItem.id).toBe(first.turnItem.id);
        yield* TestClock.adjust("10 seconds");
        yield* vibe.takeRequest("turn/start");
        yield* vibe.takeEvent("provider_turn.updated");

        yield* completeTurn(vibe, "turn-3");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "completed",
          runOrdinal: 1,
          failure: null,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("stops the run when the user interrupts a restart that is still waiting", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        const first = yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.notify("turn/failed", {
          turn: { id: "turn-1", status: "failed", error: cutMidStreamError },
        });
        yield* vibe.takeEvent("provider_turn.updated");
        const row = yield* vibe.takeEvent("turn_item.updated");

        yield* vibe.runtime.interruptTurn({
          providerThread: vibe.providerThread,
          providerTurnId: first.providerTurn.id,
        });
        const stopped = yield* vibe.takeEvent("turn_item.updated");
        expect(stopped.turnItem).toMatchObject({
          status: "interrupted",
          title: "Provider retry stopped",
        });
        expect(stopped.turnItem.id).toBe(row.turnItem.id);
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "interrupted",
          providerTurnId: first.providerTurn.id,
          failure: null,
        });

        // The waiting restart never sends its turn.
        const stray = yield* vibe.takeNextEvent.pipe(
          Effect.timeoutOption("10 millis"),
          Effect.forkScoped({ startImmediately: true }),
        );
        yield* TestClock.adjust("3 seconds");
        yield* TestClock.adjust("10 millis");
        expect(Option.isNone(yield* Fiber.join(stray))).toBe(true);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("does not restart a turn that failed on a spent quota", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.notify("turn/failed", {
          turn: { id: "turn-1", status: "failed", error: { code: "rate_limit" } },
        });
        const seen = yield* eventsUntil(vibe, (event) => event.type === "turn.terminal");
        expect(seen.map((event) => event.type)).not.toContain("turn_item.updated");
        expect(seen.at(-1)).toMatchObject({
          status: "failed",
          failure: { class: "usage_limit", retryable: null },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("fails the run with the model failure when the restart cannot start", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let starts = 0;
        const vibe = yield* openFakeVibe((method) =>
          method === "turn/start" && ++starts === 2
            ? { error: { code: "internal_error", message: "session is closing" } }
            : undefined,
        );
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.notify("turn/failed", {
          turn: { id: "turn-1", status: "failed", error: cutMidStreamError },
        });
        yield* vibe.takeEvent("provider_turn.updated");
        const row = yield* vibe.takeEvent("turn_item.updated");

        yield* TestClock.adjust("3 seconds");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "failed",
          runOrdinal: 1,
          failureItemId: row.turnItem.id,
          failure: { retryable: true, message: expect.stringContaining("HTTP 502") },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("stops the turn a restart started, from the turn the run began with", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        const first = yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.notify("turn/failed", {
          turn: { id: "turn-1", status: "failed", error: cutMidStreamError },
        });
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.takeEvent("turn_item.updated");

        yield* TestClock.adjust("3 seconds");
        yield* vibe.takeRequest("turn/start");
        const restarted = yield* vibe.takeEvent("provider_turn.updated");
        expect(restarted.providerTurn.status).toBe("running");

        yield* vibe.runtime.interruptTurn({
          providerThread: vibe.providerThread,
          providerTurnId: first.providerTurn.id,
        });
        expect(yield* vibe.takeRequest("turn/interrupt")).toEqual({
          sessionId: "native-session",
          expectedTurnId: "turn-2",
        });
        yield* vibe.notify("turn/interrupted", {
          turn: { id: "turn-2", status: "interrupted" },
        });
        const stopped = yield* vibe.takeEvent("turn_item.updated");
        expect(stopped.turnItem).toMatchObject({ status: "interrupted" });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "interrupted",
          providerTurnId: restarted.providerTurn.id,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("applies /goal through Vibe's goal calls and follows the turn Vibe starts", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { server, reply } = goalServer();
        let refusal: FakeReply | undefined;
        const requests: string[] = [];
        const vibe = yield* openFakeVibe((method, params) => {
          requests.push(method);
          return (method === "goal/set" ? refusal : undefined) ?? reply(method, params);
        });
        const run = Effect.fnUntraced(function* (ordinal: number, text: string) {
          yield* vibe.runtime.startTurn(yield* goalInput(vibe, ordinal, text));
          return yield* eventsUntil(vibe, (event) => event.type === "turn.terminal");
        });
        const replies = (events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>) =>
          events.flatMap((event) => (event.type === "message.updated" ? [event.message.text] : []));

        expect(replies(yield* run(1, "/goal"))).toEqual(["No goal is set."]);
        expect(replies(yield* run(2, "/goal pause"))).toEqual(["No goal is set."]);
        expect(requests).not.toContain("goal/set");

        yield* vibe.runtime.startTurn(yield* goalInput(vibe, 3, "/goal Ship it"));
        expect(yield* vibe.takeRequest("goal/set")).toEqual({
          sessionId: "native-session",
          objective: "Ship it",
          status: "active",
          replace: true,
        });
        yield* vibe.notify("turn/started", { turn: { id: "goal-turn" } });
        server.goal = nativeGoal("blocked");
        yield* setGoal(vibe, server.goal);
        yield* completeTurn(vibe, "goal-turn");
        const set = yield* eventsUntil(vibe, (event) => event.type === "turn.terminal");
        expect(set.at(-1)).toMatchObject({ status: "completed", runOrdinal: 3 });
        expect(
          set.flatMap((event) =>
            event.type === "provider_turn.updated"
              ? [[event.providerTurn.status, event.providerTurn.ordinal]]
              : [],
          ),
        ).toEqual([
          ["running", 3],
          ["completed", 3],
          ["running", 4],
          ["completed", 4],
        ]);

        expect(replies(yield* run(5, "/goal"))).toEqual(["Goal blocked: Ship it"]);
        // `/goal` starts no goal turn, so it ends even while the goal reads as active.
        server.goal = nativeGoal("active");
        expect(replies(yield* run(11, "/goal"))).toEqual(["Goal active: Ship it"]);
        server.goal = nativeGoal("blocked");
        yield* setGoal(vibe, server.goal);
        yield* run(6, "/goal pause");
        expect(yield* vibe.takeRequest("goal/set")).toEqual({
          sessionId: "native-session",
          status: "paused",
        });
        yield* run(7, "/goal clear");
        expect(yield* vibe.takeRequest("goal/clear")).toEqual({
          sessionId: "native-session",
          expectedGoalId: "goal-1",
        });
        expect(server.goal).toBeNull();

        // A count Vibe patches before the resume lands must not end the run.
        server.goal = nativeGoal("paused");
        refusal = {
          result: { goal: nativeGoal("active") },
          notifications: [
            {
              method: "session/updated",
              params: {
                sessionId: "native-session",
                patch: [{ op: "add", path: "/goal", value: nativeGoal("paused") }],
              },
            },
          ],
        };
        yield* vibe.runtime.startTurn(yield* goalInput(vibe, 9, "/goal resume"));
        yield* vibe.notify("turn/started", { turn: { id: "resumed-turn" } });
        yield* setGoal(vibe, nativeGoal("blocked"));
        yield* completeTurn(vibe, "resumed-turn");
        const resumed = yield* eventsUntil(vibe, (event) => event.type === "turn.terminal");
        expect(
          resumed.flatMap((event) =>
            event.type === "provider_turn.updated" ? [event.providerTurn.ordinal] : [],
          ),
        ).toContain(10);

        refusal = {
          error: { code: "not_implemented", message: "Goals need an interactive session." },
        };
        expect(requests).toContain("config/model/write");
        expect((yield* run(8, "/goal Again")).at(-1)).toMatchObject({
          status: "failed",
          failure: { message: "Vibe turn failed: Goals need an interactive session." },
        });
        expect(requests).not.toContain("turn/start");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("stops a goal between two turns by pausing it, and any turn Vibe still starts", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { reply } = goalServer();
        const answer = yield* Deferred.make<void>();
        let pauses = 0;
        const vibe = yield* openFakeVibe((method, params) => {
          const response = reply(method, params);
          return method === "goal/set" && pauses++ === 0
            ? { ...response!, until: answer }
            : response;
        });
        const first = yield* holdRun(vibe);
        const stop = yield* vibe.runtime
          .interruptTurn({ providerThread: vibe.providerThread, providerTurnId: first.id })
          .pipe(Effect.forkChild({ startImmediately: true }));
        expect(yield* vibe.takeRequest("goal/set")).toEqual({
          sessionId: "native-session",
          status: "paused",
        });
        // Vibe was already starting the next one, which must not rejoin the stopped run.
        yield* vibe.notify("turn/started", { turn: { id: "late-turn" } });
        yield* vibe.notify("history/entryAdded", {
          entry: {
            id: "marker",
            type: "message",
            role: "assistant",
            content: [{ type: "text", text: "marker" }],
          },
        });
        const during = yield* eventsUntil(vibe, (event) => event.type === "message.updated");
        expect(during.map((event) => event.type)).not.toContain("provider_turn.updated");
        yield* Deferred.succeed(answer, undefined);
        yield* Fiber.join(stop);
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          providerTurnId: first.id,
          status: "interrupted",
        });
        expect(yield* vibe.takeRequest("turn/interrupt")).toEqual({
          sessionId: "native-session",
          expectedTurnId: "late-turn",
        });
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        expect((yield* vibe.takeEvent("provider_turn.updated")).providerTurn).toMatchObject({
          status: "running",
          ordinal: 2,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("pauses the goal before Stop interrupts its running turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { reply } = goalServer();
        const requests: string[] = [];
        // The first turn ends in Vibe just as Stop is pressed: its end arrives with the pause.
        let ending = true;
        const vibe = yield* openFakeVibe((method, params) => {
          requests.push(method);
          if (method === "turn/interrupt")
            return { error: { code: "stale_turn", message: "No matching active turn" } };
          const response = reply(method, params);
          if (method !== "goal/set" || !ending) return response;
          ending = false;
          const completed = {
            method: "turn/completed",
            params: { sessionId: "native-session", turn: { id: "turn-1", status: "completed" } },
          };
          return { ...response!, notifications: [completed, ...response!.notifications!] };
        });
        const startGoalTurn = Effect.fnUntraced(function* (ordinal: number) {
          yield* vibe.runtime.startTurn(yield* turnInput(vibe, ordinal));
          const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");
          yield* setGoal(vibe, nativeGoal("active"));
          yield* eventsUntil(
            vibe,
            (event) =>
              event.type === "provider_thread.updated" &&
              event.providerThread.goal?.status === "active",
          );
          return providerTurn;
        });
        const stop = (providerTurn: OrchestrationV2ProviderTurn) => {
          requests.length = 0;
          return vibe.runtime.interruptTurn({
            providerThread: vibe.providerThread,
            providerTurnId: providerTurn.id,
          });
        };

        const first = yield* startGoalTurn(1);
        yield* vibe.notify(
          "session/childSessionUpdated",
          childSession({ type: "running" }, "researcher"),
        );
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* stop(first);
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "interrupted" });
        expect(requests).toEqual(["goal/set", "session/subagents/interrupt"]);

        // Vibe ended the turn but has not said so: the refused interrupt is not a failed Stop.
        yield* stop(yield* startGoalTurn(2));
        expect(requests).toEqual(["goal/set", "turn/interrupt", "session/subagents/interrupt"]);
        yield* completeTurn(vibe, "turn-2");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ runOrdinal: 2 });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("gives goal turns T3's instructions, again after one compacts them away", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const mcp = yield* McpProviderSessions.McpProviderSessions;
        yield* mcp.set({
          environmentId: EnvironmentId.make("local"),
          threadId: ThreadId.make("vibe-thread"),
          providerSessionId: "session",
          providerInstanceId: ProviderInstanceId.make("vibe"),
          endpoint: "http://127.0.0.1/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: false,
        });
        const { reply } = goalServer();
        const requests: string[] = [];
        const vibe = yield* openFakeVibe((method, params) => {
          requests.push(method);
          return reply(method, params);
        });
        const injected = vibe.takeRequest("session/context/inject");
        const instructions = {
          sessionId: "native-session",
          input: [
            {
              type: "text",
              text: expect.stringContaining("You are Mistral Vibe running inside T3 Code"),
            },
          ],
        };

        yield* vibe.runtime.startTurn(yield* goalInput(vibe, 1, "/goal Ship it"));
        expect(yield* injected).toEqual(instructions);
        yield* vibe.takeRequest("goal/set");
        yield* vibe.notify("turn/started", { turn: { id: "goal-turn" } });
        yield* vibe.notify("history/entryAdded", {
          entry: {
            id: "compaction",
            type: "checkpoint",
            kind: "compaction",
            turnId: "goal-turn",
            generationStatus: "completed",
            details: {},
          },
        });
        yield* completeTurn(vibe, "goal-turn");
        expect(yield* injected).toEqual(instructions);
        expect(requests.filter((method) => method === "session/context/inject")).toHaveLength(2);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("ends a held run when the goal stops being active or Vibe never continues it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { reply } = goalServer();
        const requests: string[] = [];
        const vibe = yield* openFakeVibe((method, params) => {
          requests.push(method);
          return reply(method, params);
        });
        yield* holdRun(vibe);
        yield* vibe.notify("session/updated", {
          patch: [{ op: "replace", path: "/goal/status", value: "blocked" }],
        });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "completed" });

        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        yield* setGoal(vibe, nativeGoal("active"));
        yield* completeTurn(vibe, "turn-2");
        // A subagent that outlived the turn asks; Vibe continues no goal until it is answered.
        yield* vibe.send({
          jsonrpc: "2.0",
          id: 100,
          method: "callback/call",
          params: {
            sessionId: "child-1",
            callback: { callbackId: "child-approval", detail: { kind: "approval" } },
          },
        });
        const { runtimeRequest } = yield* vibe.takeEvent("runtime_request.updated");
        yield* TestClock.adjust("3 minutes");
        expect(requests).not.toContain("goal/set");
        yield* vibe.runtime.respondToRuntimeRequest({
          requestId: runtimeRequest.id,
          decision: "accept",
        });
        // A first continuation can wait out a slow MCP server, longer than any usual one.
        yield* TestClock.adjust("90 seconds");
        expect(requests).not.toContain("goal/set");
        yield* TestClock.adjust("90 seconds");
        expect(yield* vibe.takeRequest("goal/set")).toEqual({
          sessionId: "native-session",
          status: "paused",
        });
        const events = yield* eventsUntil(vibe, (event) => event.type === "turn.terminal");
        expect(events.at(-1)).toMatchObject({ status: "completed", runOrdinal: 2 });
        // The thread says why it stopped.
        expect(turnItems(events)).toContainEqual(
          expect.objectContaining({ type: "system_notice", level: "warning", runId: "run-2" }),
        );
        expect(events).toContainEqual(
          expect.objectContaining({
            type: "provider_thread.updated",
            providerThread: expect.objectContaining({
              goal: expect.objectContaining({ status: "paused" }),
            }),
          }),
        );
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("steers the goal turn that follows a message sent between two", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        const first = yield* holdRun(vibe);
        const input = yield* turnInput(vibe, 1);
        const steered = yield* vibe.runtime
          .steerTurn({
            providerThread: vibe.providerThread,
            providerTurnId: first.id,
            threadId: vibe.threadId,
            runId: input.runId,
            message: input.message,
          })
          .pipe(Effect.forkChild({ startImmediately: true }));
        yield* vibe.notify("turn/started", { turn: { id: "goal-turn" } });
        yield* Fiber.join(steered);
        expect(yield* vibe.takeRequest("turn/steer")).toMatchObject({
          expectedTurnId: "goal-turn",
        });
        // The run's first turn id still names it.
        yield* vibe.runtime.interruptTurn({
          providerThread: vibe.providerThread,
          providerTurnId: first.id,
        });
        expect(yield* vibe.takeRequest("turn/interrupt")).toMatchObject({
          expectedTurnId: "goal-turn",
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("rewinds around goal turns only from a message of the user's", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const user = (id: string, turnId: string) => ({
          id,
          turnId,
          type: "message",
          role: "user",
        });
        const reply = (turnId: string) => ({
          id: `${turnId}-reply`,
          turnId,
          type: "message",
          role: "assistant",
        });
        const continued = (turnId: string) => ({
          id: `${turnId}-notice`,
          turnId,
          type: "notice",
          detail: { kind: "goal", event: "continued" },
        });
        const history: unknown[] = [
          user("u1", "turn-1"),
          reply("turn-1"),
          // Stopped before it wrote anything: only Vibe's notice places it.
          continued("goal-turn"),
        ];
        const vibe = yield* openFakeVibe((method) =>
          method === "session/history/list" ? { result: { items: history } } : undefined,
        );
        const turns = [
          checkpointTurn(vibe.providerThread, "turn-1", 1),
          checkpointTurn(vibe.providerThread, "goal-turn", 2),
          checkpointTurn(vibe.providerThread, "turn-2", 3),
          checkpointTurn(vibe.providerThread, "t3-goal:attempt-4", 4),
        ];
        const rewindTo = (index: number) =>
          vibe.runtime.rollbackThread({
            providerThread: vibe.providerThread,
            target: {
              type: "provider_turn",
              checkpointId: CheckpointId.make("checkpoint"),
              providerTurn: turns[index]!,
              appRunOrdinal: index + 1,
            },
            providerThreadTurns: turns,
          });
        // Nothing of the user's follows the goal turn, so Vibe would silently keep it.
        const refused = yield* Effect.flip(rewindTo(0));
        expect(refused._tag).toBe("ProviderAdapterRollbackThreadError");
        history.push(user("u2", "turn-2"));
        expect((yield* Effect.flip(rewindTo(0)))._tag).toBe("ProviderAdapterRollbackThreadError");
        // The end of the goal run, which has no message of its own, can be returned to.
        yield* rewindTo(1);
        expect(yield* vibe.takeRequest("session/rewind")).toMatchObject({ entryId: "u2" });
        // A `/goal` turn is T3's own: it rewinds like the Vibe turn before it.
        history.push(user("u3", "turn-3"));
        yield* rewindTo(3);
        expect(yield* vibe.takeRequest("session/rewind")).toMatchObject({ entryId: "u3" });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("reads unique recent Vibe session totals and resolves model pins for pricing", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { spawner } = yield* fakeVibeProcess((method, params) => {
          if (method === "session/list") {
            expect(params["includeArchived"]).toBe(true);
            const session = {
              id: "latest",
              updatedAt: 2000,
              tokenUsage: { inputTokens: 120, cachedInputTokens: 90, outputTokens: 15 },
            };
            return {
              result:
                params["cursor"] === null
                  ? { items: [session], nextCursor: "older" }
                  : {
                      items: [
                        session,
                        { ...session, id: "unpinned", updatedAt: 1500 },
                        { ...session, id: "older", updatedAt: 500 },
                      ],
                      nextCursor: "outside-window",
                    },
            };
          }
          if (method === "session/read") {
            const id = params["sessionId"];
            expect(["latest", "unpinned"]).toContain(id);
            const model = id === "latest" ? "mistral-large-4-0-3" : undefined;
            return { result: { state: { session: { id, model } } } };
          }
          if (method === "config/read") {
            return {
              result: {
                config: {
                  defaultModelAlias: "medium",
                  models: [{ alias: "medium", name: "mistral-medium-3.5" }],
                },
              },
            };
          }
          return undefined;
        });
        const { records, partial } = yield* withVibeAppServerClient(
          { cwd: process.cwd() },
          (client) => readVibeUsage(client, 1000),
        ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
        expect(partial).toBe(false);
        expect(records).toMatchObject([
          {
            provider: "vibe",
            sessionId: "latest",
            model: "mistral-large-4-0-3",
            rateModel: "mistral/mistral-large-4-0",
            timestampMs: 2000,
            totals: { uncachedInputTokens: 30, cachedInputTokens: 90, outputTokens: 15 },
          },
          { sessionId: "unpinned", model: "mistral-medium-3.5" },
        ]);
      }),
    ),
  );

  it.effect("leaves an unpinned session's model unknown when Vibe names no default", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { spawner } = yield* fakeVibeProcess((method, params) => {
          if (method === "session/list") {
            return {
              result: {
                items: [
                  {
                    id: "unpinned",
                    updatedAt: 2000,
                    tokenUsage: { inputTokens: 10, outputTokens: 5 },
                  },
                ],
                nextCursor: null,
              },
            };
          }
          if (method === "session/read") {
            return {
              result: { state: { session: { id: params["sessionId"], model: undefined } } },
            };
          }
          if (method === "config/read") {
            // No default alias, and a model entry without one is not the default either.
            return { result: { config: { models: [{ name: "mistral-medium-3.5" }] } } };
          }
          return undefined;
        });
        const { records, partial } = yield* withVibeAppServerClient(
          { cwd: process.cwd() },
          (client) => readVibeUsage(client, 1000),
        ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
        expect(partial).toBe(true);
        expect(records).toMatchObject([{ sessionId: "unpinned", model: "vibe-unknown" }]);
      }),
    ),
  );

  it.effect(
    "keeps unavailable account data unknown and reports missing credentials for installed providers",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          for (const unauthorized of [false, true]) {
            const { spawner } = yield* fakeVibeProcess((method) => {
              if (unauthorized && method === "session/start")
                return { error: { code: "unauthorized", message: "Missing MISTRAL_API_KEY" } };
              if (method === "account/read")
                return { result: { account: { status: "unavailable" } } };
              return undefined;
            });
            const status = yield* checkVibeProviderStatus(
              decodeSettings({ enabled: true }),
              {},
              process.cwd(),
            ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
            expect(status.installed).toBe(true);
            expect(status.slashCommands.map((command) => command.name)).toEqual([
              "compact",
              "goal",
            ]);
            expect(status.auth.status).toBe(unauthorized ? "unauthenticated" : "unknown");
            expect(status.status).toBe("warning");
          }
        }),
      ),
  );

  it.effect("groups Vibe allowances by account, workspace, and organization IDs", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const identity = {
          id: "account-one",
          email: "private@example.test",
          workspace: { id: "workspace-one" },
          organization: { id: "org-one" },
        };
        const probe = (identityReply: FakeReply) =>
          Effect.gen(function* () {
            const { spawner, takeRequest } = yield* fakeVibeProcess((method) => {
              if (method === "account/read") {
                return {
                  result: { account: { status: "ready", budget: { usagePercentage: 25 } } },
                };
              }
              return method === "identity/read" ? identityReply : undefined;
            });
            const check = checkVibeProviderStatus(
              decodeSettings({ enabled: true }),
              {},
              process.cwd(),
            ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
            if ("hang" in identityReply) {
              const pending = yield* check.pipe(Effect.forkScoped({ startImmediately: true }));
              yield* takeRequest("identity/read");
              yield* TestClock.adjust("2 seconds");
              return yield* Fiber.join(pending);
            }
            return yield* check;
          });
        const first = yield* probe({ result: { identity } });
        const fingerprint = first.usageLimits?.credentialFingerprint;
        expect(fingerprint).toBe(
          "eacbc36ce684145f83eeddb5e83802c618ea1d6389a4809210f4e1738e20030b",
        );
        expect(JSON.stringify(first)).not.toMatch(
          /private@example\.test|account-one|workspace-one|org-one/,
        );

        const renamed = yield* probe({
          result: { identity: { ...identity, email: "new@example.test" } },
        });
        expect(renamed.usageLimits?.credentialFingerprint).toBe(fingerprint);
        for (const otherIdentity of [
          { ...identity, id: "account-two" },
          { ...identity, workspace: { id: "workspace-two" } },
          { ...identity, organization: { id: "org-two" } },
        ]) {
          const other = yield* probe({ result: { identity: otherIdentity } });
          expect(other.usageLimits?.credentialFingerprint).toMatch(/^[a-f0-9]{64}$/);
          expect(other.usageLimits?.credentialFingerprint).not.toBe(fingerprint);
        }

        for (const reply of [
          { error: { code: "method_not_found", message: "Unsupported" } },
          { result: { identity: { ...identity, id: " " } } },
          { result: { identity: { ...identity, workspace: { id: 42 } } } },
          { hang: true },
        ] satisfies FakeReply[]) {
          const withoutIdentity = yield* probe(reply);
          expect(withoutIdentity.usageLimits?.credentialFingerprint).toBeUndefined();
          expect(withoutIdentity.usageLimits?.windows).toMatchObject([{ usedPercent: 25 }]);
        }
      }),
    ),
  );

  it.effect("reads the signed-in account's allowance when the API key reports none", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let entrypoint: unknown;
        const { spawner } = yield* fakeVibeProcess((method, params) => {
          if (method === "initialize") {
            const clientInfo = params["clientInfo"];
            entrypoint =
              typeof clientInfo === "object" && clientInfo !== null
                ? (clientInfo as Record<string, unknown>)["entrypoint"]
                : undefined;
            return undefined;
          }
          if (method === "identity/read") {
            return {
              result: {
                identity:
                  entrypoint === "programmatic"
                    ? { id: "signed-in-user", workspace: { id: "signed-in-workspace" } }
                    : { id: "api-key-user" },
              },
            };
          }
          if (method !== "account/read") return undefined;
          return {
            result: {
              account:
                entrypoint === "programmatic"
                  ? {
                      status: "ready",
                      plan: { kind: "chat", name: "INDIVIDUAL" },
                      budget: {
                        usagePercentage: 42,
                        resetAt: "2026-12-15T00:00:00.000Z",
                        paygEnabled: false,
                      },
                    }
                  : { status: "ready", plan: { kind: "api", name: "FREE" }, budget: null },
            },
          };
        });
        const status = yield* checkVibeProviderStatus(
          decodeSettings({ enabled: true }),
          {},
          process.cwd(),
        ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
        expect(status.usageLimits?.unavailable).toBeUndefined();
        expect(status.usageLimits?.windows).toMatchObject([
          { id: "vibe-code-monthly", kind: "monthly", usedPercent: 42 },
        ]);
        expect(status.usageLimits?.credentialFingerprint).toBe(
          "e275cc9b7d486f5c7a9344de623a6842d40c67fd694d3bf21db4c698401bd703",
        );
      }),
    ),
  );

  it.effect("keeps the API key's answer when no sign-in is stored", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { spawner } = yield* fakeVibeProcess((method) =>
          method === "account/read"
            ? { result: { account: { status: "ready", budget: null } } }
            : undefined,
        );
        const status = yield* checkVibeProviderStatus(
          decodeSettings({ enabled: true }),
          {},
          process.cwd(),
        ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
        expect(status.usageLimits?.unavailable?.reason).toBe("unsupported");
        expect(status.usageLimits?.windows).toEqual([]);
      }),
    ),
  );

  it.effect("signs in through the browser wizard and refreshes the snapshot", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let polls = 0;
        const { spawner } = yield* fakeVibeProcess((method) => {
          if (method === "setup/oidc-start") return { result: { attemptId: "attempt-1" } };
          if (method !== "setup/oidc-poll") return undefined;
          polls++;
          return {
            result: {
              status: polls === 1 ? "waiting" : "completed",
              authorizationUrl: "https://console.mistral.ai/oidc/authorize?attempt=1",
              detail: null,
            },
          };
        });
        const changed: boolean[] = [];
        const auth = yield* makeVibeAuth({
          instanceId: ProviderInstanceId.make("vibe"),
          settings: decodeSettings({ enabled: true }),
          environment: {},
          cwd: process.cwd(),
          onChanged: (signedIn) => Effect.sync(() => void changed.push(signedIn)),
        }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
        const state = (predicate: (value: ProviderAuthState) => boolean) =>
          auth
            .subscribe("owner")
            .pipe(Stream.filter(predicate), Stream.runHead, Effect.map(Option.getOrThrow));

        yield* auth.start("owner");
        const waiting = yield* state((value) => value.phase === "waiting");
        expect(waiting.interaction).toMatchObject({
          type: "browser",
          url: "https://console.mistral.ai/oidc/authorize?attempt=1",
          requiresConsent: false,
        });
        yield* TestClock.adjust("1 second");
        yield* state((value) => value.phase === "succeeded");
        expect(changed).toEqual([true]);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("preserves the orchestrator's provider thread id on resume and streamed turns", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const {
          runtime,
          providerThread,
          threadId,
          modelSelection,
          runtimePolicy,
          notify,
          takeEvent,
        } = yield* openFakeVibe((method) =>
          method === "session/history/list" ? { result: { items: [] } } : undefined,
        );
        const id = ProviderThreadId.make("orchestrator-thread");
        const stored = {
          ...providerThread,
          id,
          createdAt: DateTime.makeUnsafe(1_700_000_000_000),
          handoffIds: [ContextHandoffId.make("previous-handoff")],
          forkedFrom: { providerThreadId: ProviderThreadId.make("parent-thread") },
        };
        const resumed = yield* runtime.ensureThread({
          threadId,
          modelSelection,
          runtimePolicy,
          existingProviderThread: stored,
        });
        expect(resumed).toMatchObject({
          id,
          createdAt: stored.createdAt,
          handoffIds: stored.handoffIds,
          forkedFrom: stored.forkedFrom,
        });
        yield* notify("turn/started", { turn: { id: "stable-thread-turn" } });
        expect((yield* takeEvent("provider_turn.updated")).providerTurn.providerThreadId).toBe(id);
        const nativeHistory = [
          {
            id: "u1",
            type: "message",
            role: "user",
            turnId: "t1",
            content: [{ type: "text", text: "one" }],
          },
          {
            id: "u2",
            type: "message",
            role: "user",
            turnId: "t2",
            content: [{ type: "text", text: "two" }],
          },
        ];
        const nativeMutations: string[] = [];
        const restarted = yield* openFakeVibe((method, params) => {
          if (method === "session/resume") nativeMutations.push(method);
          if (method === "session/read")
            return { result: { state: { session: { id: "native-session" } } } };
          if (method === "session/history/list") return { result: { items: nativeHistory } };
          if (method === "session/rewind") {
            if (nativeMutations.at(-1) !== "session/resume")
              return { error: { code: "conflict", message: "Session is not attached" } };
            expect(params).toEqual({ sessionId: "native-session", entryId: "u2", inplace: true });
            nativeMutations.push(method);
            nativeHistory.splice(1);
            return { result: {} };
          }
          return undefined;
        }, resumed);
        const firstTurn = checkpointTurn(resumed, "t1", 1);
        yield* restarted.runtime.rollbackThread({
          providerThread: resumed,
          providerThreadTurns: [firstTurn, checkpointTurn(resumed, "t2", 2)],
          target: {
            type: "provider_turn",
            providerTurn: firstTurn,
            appRunOrdinal: 1,
            checkpointId: CheckpointId.make("restart-restore"),
          },
        });
        expect(nativeMutations).toEqual(["session/resume", "session/rewind"]);
        const restoredNative = yield* restarted.runtime.readThreadSnapshot({
          providerThread: resumed,
        });
        expect(restoredNative.messages.map((message) => message.text)).toEqual(["one"]);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("forks a thread at the message after the turn it forks from", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeHistory = [
          {
            id: "u1",
            type: "message",
            role: "user",
            turnId: "t1",
            content: [{ type: "text", text: "one" }],
          },
          {
            id: "a1",
            type: "message",
            role: "assistant",
            turnId: "t1",
            content: [{ type: "text", text: "first" }],
          },
          {
            id: "u2",
            type: "message",
            role: "user",
            turnId: "t2",
            content: [{ type: "text", text: "two" }],
          },
        ];
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/history/list") return { result: { items: nativeHistory } };
          if (method === "session/rewind") {
            // Vibe forks at a user message, so the fork point is the message after the turn.
            expect(params).toEqual({
              sessionId: "native-session",
              entryId: "u2",
              inplace: false,
            });
            return { result: { state: { session: { id: "forked-session" } } } };
          }
          return undefined;
        });
        const forked = yield* vibe.runtime.forkThread({
          sourceProviderThread: vibe.providerThread,
          sourceProviderTurns: [
            checkpointTurn(vibe.providerThread, "t1", 1),
            checkpointTurn(vibe.providerThread, "t2", 2),
          ],
          providerTurnId: ProviderTurnId.make("t1"),
          targetThreadId: ThreadId.make("forked-thread"),
        });
        expect(forked.nativeThreadRef?.nativeId).toBe("forked-session");
        expect(forked.appThreadId).toBe("forked-thread");
        expect(forked.forkedFrom).toEqual({
          providerThreadId: vibe.providerThread.id,
          providerTurnId: ProviderTurnId.make("t1"),
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("declines a native fork of the last turn, which Vibe would cut short", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const nativeHistory = [
          {
            id: "u1",
            type: "message",
            role: "user",
            turnId: "t1",
            content: [{ type: "text", text: "one" }],
          },
          {
            id: "a1",
            type: "message",
            role: "assistant",
            turnId: "t1",
            content: [{ type: "text", text: "first" }],
          },
        ];
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/history/list") return { result: { items: nativeHistory } };
          return undefined;
        });
        const refused = yield* Effect.flip(
          vibe.runtime.forkThread({
            sourceProviderThread: vibe.providerThread,
            sourceProviderTurns: [checkpointTurn(vibe.providerThread, "t1", 1)],
            providerTurnId: ProviderTurnId.make("t1"),
            targetThreadId: ThreadId.make("forked-thread"),
          }),
        );
        expect(refused._tag).toBe("ProviderAdapterForkThreadError");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("declines a non-interactive callback while keeping the protocol reader open", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { spawner, send, responses, takeRequest } = yield* fakeVibeProcess();
        yield* withVibeAppServerClient({ cwd: process.cwd() }, (client) =>
          Effect.gen(function* () {
            yield* send({
              jsonrpc: "2.0",
              id: 100,
              method: "callback/call",
              params: {
                sessionId: "native-session",
                callback: { callbackId: "approval", detail: { kind: "approval" } },
              },
            });
            expect(yield* Queue.take(responses)).toEqual({
              jsonrpc: "2.0",
              id: 100,
              result: { callbackId: "approval", accepted: true },
            });
            expect(yield* takeRequest("callback/result")).toEqual({
              sessionId: "native-session",
              result: {
                callbackId: "approval",
                output: { type: "approval", decision: { type: "deny" } },
              },
            });
            expect(yield* client.setupStatus()).toEqual({});
          }),
        ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
      }),
    ),
  );

  it.effect(
    "generates a branch name with tools disabled and deletes the session on success or failure",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          for (const failHistory of [false, true]) {
            const { spawner, takeRequest } = yield* fakeVibeProcess((method) => {
              if (method === "session/read") {
                const session = { id: "native-session" };
                return {
                  result: {
                    state: {
                      session,
                      turns: [{ id: "turn-1", sessionId: session.id, status: "completed" }],
                    },
                  },
                };
              }
              if (method === "session/history/list") {
                return failHistory
                  ? { error: { code: "internal_error", message: "raw diagnostic" } }
                  : {
                      result: {
                        items: [
                          {
                            type: "message",
                            role: "assistant",
                            turnId: "turn-1",
                            content: [
                              { type: "text", text: JSON.stringify({ branch: "fix-layout" }) },
                            ],
                          },
                          {
                            type: "message",
                            role: "assistant",
                            turnId: "other",
                            content: [
                              { type: "text", text: JSON.stringify({ branch: "wrong-turn" }) },
                            ],
                          },
                        ],
                      },
                    };
              }
              return undefined;
            });
            const legacySettings = { enabled: true, trustWorkspace: true };
            const generation = yield* makeVibeTextGeneration(
              decodeSettings(legacySettings),
              {},
            ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
            const request = {
              cwd: process.cwd(),
              message: "Fix the layout",
              modelSelection: {
                instanceId: ProviderInstanceId.make("vibe"),
                model: "mistral-large",
                options: [{ id: "thinking", value: "high" }],
              },
            };
            if (failHistory) {
              const failure = yield* Effect.flip(generation.generateBranchName(request));
              expect(failure.detail).toBe("Vibe app server request failed.");
            } else {
              expect((yield* generation.generateBranchName(request)).branch).toContain(
                "fix-layout",
              );
            }
            expect(yield* takeRequest("session/start")).toMatchObject({
              agentConfig: {
                agent: "ask",
                autoApprove: false,
                disabledTools: ["*"],
                trustWorkspace: false,
              },
              reasoningEffort: "high",
            });
            expect(yield* takeRequest("session/delete")).toEqual({ sessionId: "native-session" });
          }
        }),
      ),
  );

  it.effect("publishes callbacks received while settling a resumed turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const session = { id: "native-session" };
        const { runtime, providerThread, runtimePolicy, notify, send, responses, takeEvent } =
          yield* openFakeVibe((method) => {
            if (method === "session/resume") {
              return {
                result: {
                  state: {
                    session,
                    turns: [{ id: "previous-turn", sessionId: session.id, status: "completed" }],
                  },
                },
              };
            }
            if (method === "session/history/list") return { result: { items: [] } };
            return undefined;
          });
        yield* notify("turn/started", { turn: { id: "previous-turn" } });
        yield* takeEvent("provider_turn.updated");

        const settling = yield* Deferred.make<void>();
        const finish = yield* Deferred.make<void>();
        const clock = yield* Clock.Clock;
        let reads = 0;
        const resume = yield* runtime.resumeThread({ providerThread, runtimePolicy }).pipe(
          Effect.provideService(Clock.Clock, {
            ...clock,
            // The first timestamp is for the resumed thread, the second for its terminal turn.
            currentTimeMillis: Effect.gen(function* () {
              if (++reads === 2) {
                yield* Deferred.succeed(settling, undefined);
                yield* Deferred.await(finish);
              }
              return yield* clock.currentTimeMillis;
            }),
          }),
          Effect.forkScoped,
        );
        yield* Deferred.await(settling);
        yield* notify("turn/started", { turn: { id: "next-turn" } });
        const sendApproval = (id: number, callbackId: string) =>
          send({
            jsonrpc: "2.0",
            id,
            method: "callback/call",
            params: {
              sessionId: session.id,
              callback: { callbackId, turnId: "next-turn", detail: { kind: "approval" } },
            },
          });
        yield* sendApproval(100, "during-resume");
        expect((yield* Queue.take(responses))["result"]).toEqual({
          callbackId: "during-resume",
          accepted: true,
        });
        yield* Deferred.succeed(finish, undefined);
        yield* Fiber.join(resume);

        yield* notify("turn/started", { turn: { id: "next-turn" } });
        yield* sendApproval(101, "after-resume");
        yield* Queue.take(responses);
        expect(
          (yield* takeEvent("runtime_request.updated")).runtimeRequest.nativeRequestRef,
        ).toMatchObject({ nativeId: "during-resume" });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("publishes completed snapshot output before newer patches and the terminal event", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const session = { id: "native-session" };
        const turnId = "tracked-turn";
        const entry = (id: string, turn: string, text: string, generationStatus: string) => ({
          id,
          turnId: turn,
          type: "message",
          role: "assistant",
          content: [{ type: "text", text }],
          generationStatus,
        });
        const patch = (eventId: number, value: string) => ({
          method: "history/entryUpdated",
          params: {
            sessionId: session.id,
            eventId,
            entryId: "answer",
            patch: [{ op: "append", path: "/content/0/text", value }],
          },
        });
        const reasoning = {
          id: "reasoning",
          turnId,
          type: "reasoning",
          text: "Check the layout",
          generationStatus: "completed",
          updatedAt: 1_700_000_000_000,
        };
        const { runtime, providerThread, notify, takeEvent } = yield* openFakeVibe((method) => {
          if (method === "session/resume") {
            return {
              result: {
                state: {
                  session,
                  eventId: 10,
                  turns: [{ id: turnId, sessionId: session.id, status: "completed" }],
                  history: [
                    entry("old-answer", "earlier-turn", "Earlier", "completed"),
                    reasoning,
                    entry("answer", turnId, "Hello", "completed"),
                  ],
                },
              },
            };
          }
          if (method === "session/history/list") {
            return { result: { items: [] }, notifications: [patch(9, "lo"), patch(11, "!")] };
          }
          return undefined;
        });
        yield* notify("turn/started", { turn: { id: turnId } });
        yield* takeEvent("provider_turn.updated");
        yield* notify("history/entryAdded", { entry: reasoning });
        const live = (yield* takeEvent("turn_item.updated")).turnItem;
        yield* notify("history/entryAdded", {
          entry: entry("answer", turnId, "Hel", "in_progress"),
        });
        expect((yield* takeEvent("message.updated")).message.text).toBe("Hel");
        yield* takeEvent("turn_item.updated");

        yield* runtime.resumeThread({ providerThread });
        const replayed = (yield* takeEvent("turn_item.updated")).turnItem;
        expect(replayed.type).toBe("reasoning");
        expect(replayed.completedAt).toEqual(live.completedAt);
        expect(millis(replayed.completedAt)).toBe(reasoning.updatedAt);
        expect((yield* takeEvent("message.updated")).message).toMatchObject({
          text: "Hello",
          streaming: false,
        });
        expect((yield* takeEvent("message.updated")).message.text).toBe("Hello!");
        expect((yield* takeEvent("turn.terminal")).status).toBe("completed");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("streams short reasoning updates and spaces out large snapshots", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.notify("turn/started", { turn: { id: "turn-1" } });
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.notify("history/entryAdded", {
          entry: {
            id: "reasoning",
            turnId: "turn-1",
            type: "reasoning",
            text: "Start",
            generationStatus: "in_progress",
            updatedAt: 1_700_000_000_000,
          },
        });
        expect((yield* vibe.takeEvent("turn_item.updated")).turnItem).toMatchObject({
          type: "reasoning",
          streaming: true,
          text: "Start",
        });
        const append = (text: string) =>
          vibe.notify("history/entryUpdated", {
            entryId: "reasoning",
            patch: [{ op: "append", path: "/text", value: text }],
          });
        const block = `Start up${"x".repeat(16 * 1024 - "Start up".length)}`;
        yield* append(" up");
        yield* append(block.slice("Start up".length));
        yield* append("y");
        yield* append("z".repeat(block.length - 1));
        yield* append(" tail");
        yield* vibe.notify("history/entryUpdated", {
          entryId: "reasoning",
          patch: [{ op: "replace", path: "/generationStatus", value: "completed" }],
        });
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        const items = turnItems(
          yield* eventsUntil(vibe, (event) => event.type === "turn.terminal"),
        );
        const doubled = `${block}y${"z".repeat(block.length - 1)}`;
        expect(
          items.map((item) =>
            item.type === "reasoning" ? [item.streaming, item.text.length] : item.type,
          ),
        ).toEqual([
          [true, "Start up".length],
          [true, block.length],
          [true, doubled.length],
          [false, doubled.length + " tail".length],
        ]);
        expect(items[0]).toMatchObject({ text: "Start up" });
        expect(items.at(-1)).toMatchObject({ text: `${doubled} tail` });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("publishes a question card, returns the answer, and resolves the card", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let interruptCalls = 0;
        const vibe = yield* openFakeVibe((method) =>
          method === "turn/interrupt" && interruptCalls++ === 0
            ? { error: { code: "conflict", message: "Cannot interrupt this turn" } }
            : undefined,
        );
        const { runtime, takeEvent, takeRequest } = vibe;

        yield* vibe.send({
          jsonrpc: "2.0",
          id: 100,
          method: "callback/call",
          params: {
            callback: {
              callbackId: "native-question",
              detail: {
                kind: "user_input",
                request: {
                  questions: [
                    {
                      question: "Ready?",
                      options: [{ label: "Yes" }, { label: "Later" }],
                    },
                  ],
                },
              },
            },
          },
        });
        expect((yield* Queue.take(vibe.responses))["result"]).toEqual({
          callbackId: "native-question",
          accepted: true,
        });

        const card = yield* takeEvent("turn_item.updated");
        const pending = yield* takeEvent("runtime_request.updated");
        if (card.turnItem.type !== "user_input_request") throw new Error("Missing question card");
        expect(pending.runtimeRequest.kind).toBe("user_input");
        expect(card.turnItem.status).toBe("waiting");
        expect(card.turnItem.requestId).toBe(pending.runtimeRequest.id);

        yield* TestClock.adjust("1 second");
        yield* runtime.respondToRuntimeRequest({
          requestId: pending.runtimeRequest.id,
          answers: { "question-0": "Yes" },
        });
        expect(yield* takeRequest("callback/result")).toEqual({
          sessionId: "native-session",
          result: {
            callbackId: "native-question",
            output: {
              type: "user_input",
              result: {
                answers: [{ question: "Ready?", answer: "Yes", isOther: false }],
                cancelled: false,
              },
            },
          },
        });
        expect(yield* takeEvent("turn_item.updated")).toMatchObject({
          turnItem: { id: card.turnItem.id, status: "completed" },
        });
        expect(yield* takeEvent("runtime_request.updated")).toMatchObject({
          runtimeRequest: {
            id: pending.runtimeRequest.id,
            kind: "user_input",
            status: "resolved",
            createdAt: pending.runtimeRequest.createdAt,
          },
        });
        yield* vibe.notify("turn/started", { turn: { id: "native-turn" } });
        const started = yield* takeEvent("provider_turn.updated");
        const interruptInput = {
          providerThread: vibe.providerThread,
          providerTurnId: started.providerTurn.id,
        };
        const rejected = yield* Effect.result(runtime.interruptTurn(interruptInput));
        expect(Result.isFailure(rejected)).toBe(true);
        if (Result.isFailure(rejected))
          expect(rejected.failure._tag).toBe("ProviderAdapterProtocolError");
        expect(yield* takeRequest("turn/interrupt")).toEqual({
          sessionId: "native-session",
          expectedTurnId: "native-turn",
        });
        yield* runtime.interruptTurn(interruptInput);
        expect(yield* takeRequest("turn/interrupt")).toEqual({
          sessionId: "native-session",
          expectedTurnId: "native-turn",
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("cancels a turn's pending approval when Vibe interrupts the turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const turn = { id: "interrupted-turn" };
        // Answering "cancel" can end the turn before Vibe replies to the answer.
        const vibe = yield* openFakeVibe((method) =>
          method === "callback/result"
            ? {
                result: {},
                notifications: [
                  {
                    method: "turn/interrupted",
                    params: { sessionId: "native-session", turn: { id: "next-turn" } },
                  },
                ],
              }
            : undefined,
        );
        yield* vibe.notify("turn/started", { turn });
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.send({
          jsonrpc: "2.0",
          id: 100,
          method: "callback/call",
          params: {
            sessionId: "native-session",
            callback: {
              callbackId: "approval",
              turnId: turn.id,
              detail: { kind: "approval" },
            },
          },
        });
        const { runtimeRequest } = yield* vibe.takeEvent("runtime_request.updated");
        yield* vibe.notify("turn/interrupted", { turn });
        yield* vibe.takeEvent("provider_turn.updated");
        expect(yield* vibe.takeNextEvent).toMatchObject({
          type: "runtime_request.updated",
          runtimeRequest: { id: runtimeRequest.id, status: "cancelled" },
        });
        yield* vibe.takeEvent("turn.terminal");
        const error = yield* Effect.flip(
          vibe.runtime.respondToRuntimeRequest({
            requestId: runtimeRequest.id,
            decision: "accept",
          }),
        );
        expect(error).toMatchObject({ detail: "The Vibe runtime request is no longer pending." });

        const next = { id: "next-turn" };
        yield* vibe.notify("turn/started", { turn: next });
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.send({
          jsonrpc: "2.0",
          id: 101,
          method: "callback/call",
          params: {
            sessionId: "native-session",
            callback: { callbackId: "again", turnId: next.id, detail: { kind: "approval" } },
          },
        });
        const again = (yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest;
        yield* vibe.runtime.respondToRuntimeRequest({ requestId: again.id, decision: "cancel" });
        expect((yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest).toMatchObject({
          id: again.id,
          status: "resolved",
          decision: "cancel",
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("asks on the parent thread what a subagent asks, past the turn that spawned it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const closed = (sessionId: string, entryId: string) => ({
          method: "history/entryUpdated",
          params: {
            sessionId,
            entryId,
            patch: [{ op: "replace", path: "/generationStatus", value: "completed" }],
          },
        });
        let answers = 0;
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/history/list") return { result: { items: [] } };
          if (method !== "callback/result") return undefined;
          answers++;
          // Vibe closes the request before it replies to the answer.
          return answers === 1
            ? { error: { code: "internal_error", message: "Not delivered" } }
            : { result: {}, notifications: [closed("child-session", "first")] };
        });
        expect(yield* vibe.takeRequest("initialize")).toMatchObject({
          capabilities: { childSessionEvents: true },
        });
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.takeEvent("provider_turn.updated");
        const ask = (id: number, name: string) =>
          vibe.send({
            jsonrpc: "2.0",
            id,
            method: "callback/call",
            params: {
              callback: {
                id: name,
                callbackId: name,
                sessionId: "child-session",
                turnId: "child-session:turn:1",
                title: "Approve file_system.bash",
                detail: { kind: "approval", effect: { display: { summary: `bash: ${name}` } } },
              },
            },
          });

        // The prompt says which subagent asks once Vibe has named it.
        yield* vibe.notify("session/childSessionUpdated", {
          childSession: {
            id: "child-session",
            name: "researcher",
            agentPath: "/root/researcher",
            status: { type: "idle" },
          },
        });
        yield* ask(7, "first");
        const item = (yield* vibe.takeEvent("turn_item.updated")).turnItem;
        expect(item).toMatchObject({
          type: "approval_request",
          prompt: "researcher: bash: first",
          threadId: vibe.threadId,
          runId: null,
          providerTurnId: null,
        });
        const asked = yield* vibe.takeEvent("runtime_request.updated");
        expect(asked).toMatchObject({
          threadId: vibe.threadId,
          runtimeRequest: { status: "pending", providerTurnId: null },
        });
        expect(yield* Queue.take(vibe.responses)).toMatchObject({
          id: 7,
          result: { callbackId: "first", accepted: true },
        });

        // The turn ends while the subagent is still waiting for the user.
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");
        const accept = vibe.runtime.respondToRuntimeRequest({
          requestId: asked.runtimeRequest.id,
          decision: "accept",
        });
        // An answer that did not arrive can be sent again.
        yield* Effect.flip(accept);
        yield* vibe.takeRequest("callback/result");
        yield* accept;
        expect(yield* vibe.takeRequest("callback/result")).toEqual({
          sessionId: "child-session",
          result: {
            callbackId: "first",
            output: { type: "approval", decision: { type: "approve" } },
          },
        });
        expect(yield* vibe.takeEvent("runtime_request.updated")).toMatchObject({
          threadId: vibe.threadId,
          runtimeRequest: { status: "resolved", decision: "accept" },
        });

        // Vibe closing a request, or ending the subagent's turn, takes the card down.
        for (const [id, name, method, params] of [
          [
            8,
            "second",
            "history/entryUpdated",
            {
              entryId: "second",
              patch: [{ op: "replace", path: "/generationStatus", value: "completed" }],
            },
          ],
          [9, "third", "turn/completed", { turn: { id: "child-session:turn:1" } }],
        ] as const) {
          yield* ask(id, name);
          const pending = (yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest;
          expect(pending.status).toBe("pending");
          yield* vibe.notify(method, { ...params, sessionId: "child-session" });
          expect((yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest).toMatchObject({
            id: pending.id,
            status: "cancelled",
          });
        }

        // Replacing the app server stops the subagents along with their requests.
        yield* ask(10, "fourth");
        yield* vibe.takeEvent("runtime_request.updated");
        yield* vibe.runtime.resumeThread({
          providerThread: vibe.providerThread,
          runtimePolicy: { ...vibe.runtimePolicy, interactionMode: "plan" },
        });
        expect((yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest.status).toBe(
          "cancelled",
        );
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("shows a Vibe subagent as a child thread, live and when a later turn reuses it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        expect((yield* vibe.runtime.ensureThread(vibe)).providerSessionId).toBeDefined();
        yield* spawnSubagent(vibe);
        const started = yield* eventsUntil(vibe, subagentCard("running"));
        // The card stands for the spawn call, so no tool row shows beside it.
        expect(turnItems(started).map((item) => item.type)).toEqual(["subagent"]);
        const created = started.find((event) => event.type === "app_thread.created")!;
        expect(created).toMatchObject({
          createOnly: true,
          appThread: {
            title: "Find the bug",
            lineage: { parentThreadId: vibe.threadId, relationshipToParent: "subagent" },
          },
        });
        const childThreadId = created.appThread.id;

        yield* vibe.notify("history/entryAdded", {
          sessionId: "child-1",
          eventId: 2,
          entry: childEntry("reply", "assistant", "Found", "in_progress"),
        });
        const streamed = turnItems(
          yield* eventsUntil(
            vibe,
            (event) =>
              event.type === "turn_item.updated" && event.turnItem.type === "assistant_message",
          ),
        );
        expect(streamed).toMatchObject([
          { type: "user_message", text: "Find the bug", threadId: childThreadId, runId: null },
          { type: "assistant_message", text: "Found", threadId: childThreadId, runId: null },
        ]);

        // The spawn's end is what names the subagent.
        yield* vibe.notify("history/entryUpdated", {
          entryId: "effect-spawn",
          patch: [
            { op: "replace", path: "/detail/childSessionId", value: "child-1" },
            { op: "replace", path: "/state/status", value: "completed" },
          ],
        });
        const named = yield* eventsUntil(vibe, subagentCard("running"));
        expect(named[0]).toMatchObject({
          type: "app_thread.created",
          appThread: { id: childThreadId, title: "researcher" },
        });
        expect(named[0]).not.toHaveProperty("createOnly");

        yield* vibe.notify("history/entryUpdated", {
          sessionId: "child-1",
          eventId: 3,
          entryId: "reply",
          patch: [{ op: "append", path: "/content/0/text", value: " it" }],
        });
        yield* vibe.notify("turn/completed", {
          sessionId: "child-1",
          turn: { id: "child-1:turn:1", status: "completed" },
        });
        const finished = yield* eventsUntil(vibe, subagentCard("completed"));
        const record = finished.findLast((event) => event.type === "subagent.updated")!.subagent;
        expect(record).toMatchObject({
          status: "completed",
          origin: "provider_native",
          runId: "run-1",
          childThreadId,
          nativeTaskRef: { nativeId: "child-1" },
          prompt: "Find the bug",
          title: "researcher",
          result: "Found it",
        });
        // The reply Vibe never closed is closed with the subagent's turn.
        expect(turnItems(finished)).toContainEqual(
          expect.objectContaining({ type: "assistant_message", streaming: false }),
        );

        yield* vibe.notify("history/entryUpdated", {
          entryId: "effect-spawn",
          patch: [{ op: "add", path: "/state/durationMs", value: 1 }],
        });
        // A stopped turn that used a subagent stops them, even with none shown running.
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "interrupted" } });
        yield* vibe.takeEvent("turn.terminal");
        yield* vibe.takeRequest("session/subagents/interrupt");

        // A follow-up in the next turn shows the same thread under that turn.
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        yield* vibe.notify(
          "session/childSessionUpdated",
          childSession({ type: "running", activeTurnId: "child-1:turn:2" }, "researcher"),
        );
        const reused = yield* eventsUntil(vibe, subagentCard("running"));
        expect(turnItems(reused).map((item) => item.type)).not.toContain("dynamic_tool");
        expect(reused.find((event) => event.type === "app_thread.created")).toMatchObject({
          createOnly: true,
          appThread: { id: childThreadId },
        });
        const again = reused.find((event) => event.type === "subagent.updated")!.subagent;
        expect(again).toMatchObject({ runId: "run-2", childThreadId, result: null });
        expect(again.id).not.toBe(record.id);

        // A failed subagent turn says why.
        yield* vibe.notify("turn/completed", {
          sessionId: "child-1",
          turn: { id: "child-1:turn:2", status: "failed", error: { message: "Model gone" } },
        });
        expect(turnItems(yield* eventsUntil(vibe, subagentCard("failed"))).at(-1)).toMatchObject({
          result: "Vibe turn failed: Model gone",
        });

        const capabilities = vibe.runtime.providerSession.capabilities;
        expect(capabilities.subagents).toMatchObject({
          supportsSubagents: true,
          exposesSubagentThreadIds: true,
          emitsSubagentLifecycle: true,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("shows a spawn that started no subagent as a failed call", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.notify("history/entryAdded", { entry: spawnEntry("running", null) });
        yield* vibe.notify("history/entryUpdated", {
          entryId: "effect-spawn",
          patch: [{ op: "replace", path: "/state/status", value: "failed" }],
        });
        expect((yield* vibe.takeEvent("turn_item.updated")).turnItem).toMatchObject({
          type: "dynamic_tool",
          toolName: "agents.spawn",
          status: "failed",
        });

        // A spawn that asked first keeps its row up to date, so it cannot stay waiting.
        yield* vibe.notify("history/entryAdded", {
          entry: { ...spawnEntry("blocked", null), id: "effect-asked" },
        });
        expect((yield* vibe.takeEvent("turn_item.updated")).turnItem.status).toBe("waiting");
        yield* vibe.notify("session/childSessionUpdated", childSession({ type: "running" }));
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* vibe.notify("history/entryUpdated", {
          entryId: "effect-asked",
          patch: [
            { op: "replace", path: "/detail/childSessionId", value: "child-1" },
            { op: "replace", path: "/state/status", value: "completed" },
          ],
        });
        const settled = yield* eventsUntil(
          vibe,
          (event) => event.type === "turn_item.updated" && event.turnItem.type === "dynamic_tool",
        );
        expect(turnItems(settled).at(-1)?.status).toBe("completed");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("stops subagents with a stopped turn, and keeps them past a failed one", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe((method) =>
          method === "session/compact" ? { hang: true } : undefined,
        );
        const pending = vibe.runtime.hasPendingBackgroundWork!;
        yield* spawnSubagent(vibe);
        yield* eventsUntil(vibe, subagentCard("running"));
        expect(yield* pending).toBe(true);

        // Vibe's interrupt leaves subagents running.
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "interrupted" } });
        yield* vibe.takeEvent("turn.terminal");
        expect(yield* vibe.takeRequest("session/subagents/interrupt")).toMatchObject({
          sessionId: "native-session",
          reason: expect.any(String),
        });
        yield* vibe.notify("turn/completed", {
          sessionId: "child-1",
          turn: { id: "child-1:turn:1", status: "interrupted" },
        });
        yield* eventsUntil(vibe, subagentCard("interrupted"));
        expect(yield* pending).toBe(false);

        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        yield* vibe.notify(
          "session/childSessionUpdated",
          childSession({ type: "blocked" }, "researcher"),
        );
        yield* eventsUntil(vibe, subagentCard("waiting"));
        yield* vibe.send({
          jsonrpc: "2.0",
          id: 100,
          method: "callback/call",
          params: {
            callback: {
              callbackId: "asked",
              sessionId: "child-1",
              detail: { kind: "approval" },
            },
          },
        });
        const asked = (yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest;
        yield* vibe.notify("turn/completed", {
          turn: { id: "turn-2", status: "failed", error: { message: "Boom" } },
        });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "failed",
          childTurnsContinue: true,
        });

        // Stop on the ended turn reaches the subagent it left running.
        yield* vibe.runtime.interruptTurn({
          providerThread: vibe.providerThread,
          providerTurnId: ProviderTurnId.make("ended"),
          requestRuntimeRestart: true,
        });
        expect(yield* vibe.takeRequest("session/subagents/interrupt")).toMatchObject({
          sessionId: "native-session",
        });
        yield* vibe.notify("session/childSessionUpdated", childSession({ type: "idle" }));
        yield* eventsUntil(vibe, subagentCard("completed"));
        // A subagent that ended takes its request down.
        expect((yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest).toMatchObject({
          id: asked.id,
          status: "cancelled",
        });

        // Stopping a compaction restarts the app server, subagents and all.
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 3));
        yield* vibe.notify(
          "session/childSessionUpdated",
          childSession({ type: "running" }, "researcher"),
        );
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* vibe.notify("turn/completed", { turn: { id: "turn-3", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");
        yield* vibe.runtime.compactThread!(yield* turnInput(vibe, 4));
        const compaction = (yield* vibe.takeEvent("provider_turn.updated")).providerTurn;
        yield* vibe.runtime.interruptTurn({
          providerThread: vibe.providerThread,
          providerTurnId: compaction.id,
        });
        yield* eventsUntil(vibe, subagentCard("interrupted"));
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect.each([
    ["restores", "interrupted", "Half done"],
    ["cannot list", "failed", "Vibe could not restore this subagent."],
    ["cannot read", "failed", "Vibe could not restore this subagent."],
    ["does not reopen", "interrupted", null],
  ] as const)("settles a subagent a new app server %s", ([restore, status, result]) =>
    Effect.scoped(
      Effect.gen(function* () {
        let resumes = 0;
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/resume" && ++resumes === 1)
            return { result: { state: { session: {} } } };
          if (method === "session/resume" && restore === "does not reopen")
            return { error: { code: "unavailable", message: "No resume" } };
          if (method === "session/resume")
            return {
              result: {
                state: {
                  session: { id: "native-session" },
                  childSessions:
                    restore === "cannot list"
                      ? []
                      : [childSession({ type: "idle" }, "researcher").childSession],
                },
              },
            };
          if (method !== "session/history/list") return undefined;
          if (params["sessionId"] !== "child-1") return { result: { items: [] } };
          return restore === "cannot read"
            ? { error: { code: "internal_error", message: "Invalid Unified session store" } }
            : { result: { items: [childEntry("reply", "assistant", "Half done")] } };
        });
        yield* spawnSubagent(vibe);
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");

        // Switching interaction mode would end the running subagent, so it is refused.
        const refused = yield* Effect.flip(
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: { ...vibe.runtimePolicy, interactionMode: "plan" },
          }),
        );
        expect(refused._tag).toBe("ProviderAdapterThreadInUseError");
        expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(true);

        // An unreadable answer detaches the session, and then a mode switch replaces the server.
        const resume = (interactionMode: "default" | "plan") =>
          vibe.runtime
            .resumeThread({
              providerThread: vibe.providerThread,
              runtimePolicy: { ...vibe.runtimePolicy, interactionMode },
            })
            .pipe(Effect.exit);
        yield* resume("default");
        yield* resume("plan");
        const events = yield* eventsUntil(vibe, subagentCard(status));
        expect(turnItems(events).at(-1)).toMatchObject({ type: "subagent", result });
        expect(turnItems(events).some((item) => item.type === "assistant_message")).toBe(
          restore === "restores",
        );
        expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(false);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("fails a snapshot when Vibe returns a cyclic history cursor", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let requests = 0;
        const vibe = yield* openFakeVibe((method) => {
          if (method !== "session/history/list") return undefined;
          requests++;
          return {
            result: { items: [], nextCursor: ["first", "second", "first"][requests - 1] ?? null },
          };
        });
        const error = yield* Effect.flip(
          vibe.runtime.readThreadSnapshot({ providerThread: vibe.providerThread }),
        );
        expect(error._tag).toBe("ProviderAdapterProtocolError");
        expect(requests).toBe(3);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("streams entries until Vibe completes them and keeps the turn start time", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const { notify, takeEvent } = yield* openFakeVibe();
        yield* notify("turn/started", { turn: { id: "native-turn" } });
        const started = yield* takeEvent("provider_turn.updated");

        yield* notify("history/entryAdded", {
          entry: {
            id: "answer",
            type: "message",
            role: "assistant",
            content: [{ type: "text", text: "Hel" }],
            generationStatus: "in_progress",
            createdAt: 1_700_000_000_000,
          },
        });
        expect((yield* takeEvent("message.updated")).message).toMatchObject({
          text: "Hel",
          streaming: true,
        });
        expect((yield* takeEvent("turn_item.updated")).turnItem).toMatchObject({
          status: "running",
          streaming: true,
          completedAt: null,
        });
        yield* notify("history/entryUpdated", {
          entryId: "answer",
          patch: [{ op: "append", path: "/content/0/text", value: "lo" }],
        });
        const streamed = (yield* takeEvent("message.updated")).message;
        expect(streamed).toMatchObject({ text: "Hello", streaming: true });
        expect(millis(streamed.createdAt)).toBe(1_700_000_000_000);
        yield* notify("history/entryUpdated", {
          entryId: "answer",
          patch: [{ op: "replace", path: "/generationStatus", value: "completed" }],
        });
        expect((yield* takeEvent("message.updated")).message).toMatchObject({
          text: "Hello",
          streaming: false,
        });
        expect((yield* takeEvent("turn_item.updated")).turnItem).toMatchObject({
          type: "assistant_message",
          status: "completed",
          streaming: false,
        });

        // Vibe can end a turn with an entry still in progress: it must still get a final snapshot.
        yield* notify("history/entryAdded", {
          entry: {
            id: "thought",
            type: "reasoning",
            text: "Hmm",
            generationStatus: "in_progress",
            updatedAt: 1_700_000_000_000,
          },
        });
        expect((yield* takeEvent("turn_item.updated")).turnItem).toMatchObject({
          type: "reasoning",
          streaming: true,
        });
        const completedAt = 1_700_000_000_100;
        yield* notify("turn/completed", {
          turn: { id: "native-turn", status: "completed", completedAt },
        });
        const finalReasoning = (yield* takeEvent("turn_item.updated")).turnItem;
        expect(finalReasoning).toMatchObject({
          type: "reasoning",
          status: "completed",
          streaming: false,
        });
        expect(millis(finalReasoning.completedAt)).toBe(completedAt);
        const completed = (yield* takeEvent("provider_turn.updated")).providerTurn;
        expect(completed.status).toBe("completed");
        expect(completed.startedAt).not.toBeNull();
        expect(millis(completed.startedAt)).toBe(millis(started.providerTurn.startedAt));
        expect(millis(completed.completedAt)).toBe(completedAt);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("shows provider retries and warnings without failing the turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        const item = () =>
          vibe.takeEvent("turn_item.updated").pipe(Effect.map((event) => event.turnItem));
        const snapshot = (retrying: unknown) =>
          vibe.notify("session/snapshot", { state: { retrying } });
        const warn = (code: string, message: string) =>
          vibe.send({
            jsonrpc: "2.0",
            method: "warning",
            params: { warning: { code, message } },
          });
        const retrying = (retryAttempt: number) => ({
          turnId: "turn-1",
          category: "rate_limited",
          detail: "HTTP 429",
          retryAttempt,
          retryAt: 2_000,
        });

        // No turn is running yet, so these wait for one.
        yield* warn("integrations_unavailable", "MCP server docs failed to load");
        yield* warn("integrations_unavailable", "MCP server docs failed to load");
        yield* warn("hook_message", "[lint] ready");
        yield* vibe.send({
          jsonrpc: "2.0",
          method: "error",
          params: { error: { message: "Disk is nearly full" } },
        });
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        expect([yield* item(), yield* item(), yield* item()]).toMatchObject([
          { type: "system_notice", level: "warning", message: "MCP server docs failed to load" },
          { type: "system_notice", level: "info", message: "[lint] ready" },
          { type: "system_notice", level: "error", message: "Disk is nearly full" },
        ]);

        yield* snapshot(retrying(1));
        const first = yield* item();
        expect(first).toMatchObject({
          type: "error",
          status: "running",
          title: "Provider retry",
          failure: { class: "provider_error", message: "Vibe is retrying: HTTP 429" },
          retry: { attempt: 1, maxAttempts: null, retryDelayMs: 2_000 },
        });
        yield* snapshot(retrying(2));
        expect(yield* item()).toMatchObject({ id: first.id, retry: { attempt: 2 } });
        // This repeats the snapshot without its attempt, so it must not count again.
        yield* vibe.notify("turn/retrying", { category: "rate_limited", detail: "HTTP 429" });
        yield* snapshot(null);
        expect(yield* item()).toMatchObject({
          id: first.id,
          retry: { attempt: 2 },
          status: "completed",
          title: "Provider recovered",
        });

        // A second episode has its own row, which a failing turn replaces.
        yield* vibe.notify("turn/retrying", { category: "connection", detail: "reset" });
        const second = yield* item();
        expect(second.id).not.toBe(first.id);
        expect(second).toMatchObject({ failure: { class: "transport_error" } });
        yield* vibe.notify("turn/completed", {
          turn: { id: "turn-1", status: "failed", error: { code: "backend_error", message: "x" } },
        });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "failed",
          failureItemId: second.id,
          retry: { attempt: 1 },
        });

        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        yield* snapshot(retrying(1));
        yield* item();
        yield* vibe.notify("turn/interrupted", { turn: { id: "turn-2", status: "interrupted" } });
        expect(yield* item()).toMatchObject({
          status: "interrupted",
          title: "Provider retry stopped",
        });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "interrupted" });

        // A failure after a recovery must not replace the recovered row.
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 3));
        yield* snapshot(retrying(1));
        const recovered = yield* item();
        yield* snapshot(null);
        yield* item();
        yield* vibe.notify("turn/completed", { turn: { id: "turn-3", status: "failed" } });
        const failed = yield* vibe.takeEvent("turn.terminal");
        expect(failed.status === "failed" && failed.failureItemId).toEqual(expect.any(String));
        expect(failed).not.toMatchObject({ failureItemId: recovered.id });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("shows a compaction and sends T3's instructions again after it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const message = (id: string, turnId: string) => ({ id, turnId, role: "user" });
        const checkpoint = (id: string, generationStatus: string, details: unknown) => ({
          id,
          type: "checkpoint",
          kind: "compaction",
          turnId: "turn-1",
          generationStatus,
          details,
        });
        const compacted = checkpoint("compaction-1", "completed", { trigger: "automatic" });
        const mcp = yield* McpProviderSessions.McpProviderSessions;
        yield* mcp.set({
          environmentId: EnvironmentId.make("local"),
          threadId: ThreadId.make("vibe-thread"),
          providerSessionId: "session",
          providerInstanceId: ProviderInstanceId.make("vibe"),
          endpoint: "http://127.0.0.1/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: false,
        });
        let resumed: unknown[] = [];
        const vibe = yield* openFakeVibe((method) =>
          method === "session/history/list"
            ? { result: { items: [message("u1", "turn-1"), compacted, message("u3", "turn-3")] } }
            : method === "session/rewind"
              ? { result: {} }
              : method === "session/resume"
                ? { result: { state: { session: { id: "native-session" }, history: resumed } } }
                : undefined,
        );
        const item = () =>
          vibe.takeEvent("turn_item.updated").pipe(Effect.map((event) => event.turnItem));
        /** Runs a turn and reports whether its prompt carried the instructions. */
        const turn = Effect.fnUntraced(function* (ordinal: number) {
          yield* vibe.runtime.startTurn(yield* turnInput(vibe, ordinal));
          const sent = JSON.stringify(yield* vibe.takeRequest("turn/start"));
          const instructed = sent.includes("t3_code_orchestration_instructions");
          // Vibe's own guidance travels with T3's.
          expect(sent.includes("You are Mistral Vibe running inside T3 Code")).toBe(instructed);
          return instructed;
        });
        const complete = (id: string) =>
          vibe
            .notify("turn/completed", { turn: { id, status: "completed" } })
            .pipe(Effect.andThen(vibe.takeEvent("turn.terminal")));

        expect(yield* turn(1)).toBe(true);
        yield* vibe.notify("history/entryAdded", {
          entry: checkpoint("compaction-1", "in_progress", { trigger: "automatic" }),
        });
        const running = yield* item();
        expect(running).toMatchObject({ type: "compaction", status: "running" });
        yield* vibe.notify("history/entryUpdated", {
          entryId: "compaction-1",
          patch: [{ op: "replace", path: "/generationStatus", value: "completed" }],
        });
        expect(yield* item()).toMatchObject({ id: running.id, status: "completed" });
        yield* complete("turn-1");
        expect(yield* turn(2)).toBe(true);
        yield* complete("turn-2");
        expect(yield* turn(3)).toBe(false);

        // Interrupted mid compaction: the row settles, and nothing was summarized away.
        yield* vibe.notify("history/entryAdded", {
          entry: { ...checkpoint("compaction-2", "in_progress", {}), turnId: "turn-3" },
        });
        yield* item();
        yield* vibe.notify("turn/interrupted", {
          turn: { id: "turn-3", status: "interrupted" },
        });
        expect(yield* item()).toMatchObject({ type: "compaction", status: "failed" });
        yield* vibe.takeEvent("turn.terminal");
        expect(yield* turn(4)).toBe(false);
        yield* complete("turn-4");

        // Rewinding past the turn that carried them again drops them with it.
        yield* vibe.runtime.rollbackThread({
          providerThread: vibe.providerThread,
          target: {
            type: "provider_turn",
            checkpointId: CheckpointId.make("checkpoint"),
            providerTurn: checkpointTurn(vibe.providerThread, "turn-1", 1),
            appRunOrdinal: 1,
          },
          providerThreadTurns: [checkpointTurn(vibe.providerThread, "turn-1", 1)],
        });
        expect(yield* turn(5)).toBe(true);
        yield* complete("turn-5");

        const add = (entry: unknown) => vibe.notify("history/entryAdded", { entry });
        yield* add(checkpoint("compaction-3", "completed", {}));
        yield* item();
        expect(yield* turn(6)).toBe(true);
        yield* complete("turn-6");
        yield* add(checkpoint("compaction-4", "completed", { error: { code: "empty" } }));
        yield* item();
        expect(yield* turn(7)).toBe(false);

        // Left open by an earlier turn: not this turn's to close.
        yield* add(checkpoint("compaction-5", "in_progress", {}));
        yield* item();
        yield* vibe.notify("turn/completed", { turn: { id: "turn-7", status: "completed" } });
        const ending: string[] = [];
        while (ending.at(-1) !== "turn.terminal") ending.push((yield* vibe.takeNextEvent).type);
        expect(ending).not.toContain("turn_item.updated");

        // Compacted while T3 was not listening: the resumed history says so.
        resumed = [checkpoint("compaction-6", "completed", {})];
        yield* vibe.runtime.ensureThread({
          threadId: vibe.threadId,
          modelSelection: vibe.modelSelection,
          runtimePolicy: vibe.runtimePolicy,
          existingProviderThread: vibe.providerThread,
        });
        expect(yield* turn(8)).toBe(true);
        yield* complete("turn-8");
        // Every later resume returns the same checkpoint, which is answered once.
        yield* vibe.runtime.ensureThread({
          threadId: vibe.threadId,
          modelSelection: vibe.modelSelection,
          runtimePolicy: vibe.runtimePolicy,
          existingProviderThread: vibe.providerThread,
        });
        expect(yield* turn(9)).toBe(false);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("compacts on /compact, and reports a stopped or refused compaction", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let compaction: FakeReply = { hang: true };
        const mcp = yield* McpProviderSessions.McpProviderSessions;
        yield* mcp.set({
          environmentId: EnvironmentId.make("local"),
          threadId: ThreadId.make("vibe-thread"),
          providerSessionId: "session",
          providerInstanceId: ProviderInstanceId.make("vibe"),
          endpoint: "http://127.0.0.1/mcp",
          authorizationHeader: "Bearer test",
          browserToolsAvailable: false,
        });
        let resumes = 0;
        let restart: Deferred.Deferred<void> | undefined;
        const message = (id: string, turnId: string) => ({ id, turnId, role: "user" });
        const vibe = yield* openFakeVibe((method) => {
          if (method === "initialize" && restart) {
            const serverInfo = { name: "vibe-app-server", version: "3.1.0" };
            return { result: { serverInfo }, until: restart };
          }
          if (method === "session/resume") resumes++;
          if (method === "session/compact") return compaction;
          if (method === "session/history/list")
            return { result: { items: [message("u1", "turn-1"), message("u2", "turn-2")] } };
          return undefined;
        });
        const item = () =>
          vibe.takeEvent("turn_item.updated").pipe(Effect.map((event) => event.turnItem));
        const compact = Effect.fnUntraced(function* (ordinal: number) {
          yield* vibe.runtime.compactThread!(yield* turnInput(vibe, ordinal));
          const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");
          expect(yield* item()).toMatchObject({ type: "compaction", status: "running" });
          expect(yield* vibe.takeRequest("session/compact")).toEqual({
            sessionId: "native-session",
          });
          return providerTurn;
        });
        const turn = Effect.fnUntraced(function* (ordinal: number) {
          yield* vibe.runtime.startTurn(yield* turnInput(vibe, ordinal));
          const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");
          const sent = JSON.stringify(yield* vibe.takeRequest("turn/start"));
          return {
            providerTurn,
            instructed: sent.includes("t3_code_orchestration_instructions"),
          };
        });
        const complete = (id: string) =>
          vibe
            .notify("turn/completed", { turn: { id, status: "completed" } })
            .pipe(Effect.andThen(vibe.takeEvent("turn.terminal")));

        const first = yield* turn(1);
        expect(first.instructed).toBe(true);
        // A running turn keeps its session to itself.
        const busy = yield* Effect.flip(vibe.runtime.compactThread!(yield* turnInput(vibe, 2)));
        expect(busy).toMatchObject({ cause: { reason: "previous_turn_active" } });
        yield* complete("turn-1");

        const stopped = yield* compact(2);
        const control = {
          providerThread: vibe.providerThread,
          providerTurnId: stopped.id,
        };
        const refused = yield* Effect.flip(vibe.runtime.startTurn(yield* turnInput(vibe, 3)));
        expect(refused).toMatchObject({ cause: { reason: "previous_turn_active" } });
        const input = yield* turnInput(vibe, 3);
        const steered = yield* Effect.flip(
          vibe.runtime.steerTurn({
            ...control,
            threadId: vibe.threadId,
            runId: input.runId,
            message: input.message,
          }),
        );
        expect(steered._tag).toBe("ProviderAdapterSteerDeclinedError");
        restart = yield* Deferred.make<void>();
        const stop = yield* vibe.runtime
          .interruptTurn(control)
          .pipe(Effect.forkChild({ startImmediately: true }));
        expect(yield* item()).toMatchObject({ type: "compaction", status: "interrupted" });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          providerTurnId: stopped.id,
          status: "interrupted",
        });

        // Queued on that terminal, before the new process is up: it must not reach the old one.
        compaction = { result: { summary: "What happened so far" } };
        const queued = yield* compact(4).pipe(Effect.forkChild({ startImmediately: true }));
        yield* Deferred.succeed(restart, undefined);
        yield* Fiber.join(stop);
        const compacted = yield* Fiber.join(queued);
        expect(resumes).toBe(1);
        expect(yield* item()).toMatchObject({
          type: "compaction",
          status: "completed",
          summary: "What happened so far",
        });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "completed" });
        // Vibe's own entry for it arrives after the reply and must not add a second row.
        yield* vibe.notify("history/entryAdded", {
          entry: {
            id: "checkpoint-compaction-manual",
            type: "checkpoint",
            kind: "compaction",
            turnId: null,
            generationStatus: "completed",
            details: { trigger: "manual" },
          },
        });
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 5));
        const next: ProviderAdapter.ProviderAdapterEvent[] = [];
        while (next.at(-1)?.type !== "provider_turn.updated") next.push(yield* vibe.takeNextEvent);
        expect(next.map((event) => event.type)).not.toContain("turn_item.updated");
        expect(JSON.stringify(yield* vibe.takeRequest("turn/start"))).toContain(
          "t3_code_orchestration_instructions",
        );
        yield* complete("turn-2");

        compaction = {
          error: { code: "compaction_failed", message: "Context compaction failed: empty" },
        };
        yield* vibe.runtime.compactThread!(yield* turnInput(vibe, 6));
        expect(yield* item()).toMatchObject({ status: "running" });
        expect(yield* item()).toMatchObject({ type: "compaction", status: "failed" });
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
          status: "failed",
          failure: { message: "Vibe turn failed: Context compaction failed: empty" },
        });

        // Vibe has no turn for a `/compact`, so rewinding to one anchors after the turn before.
        yield* vibe.runtime.rollbackThread({
          providerThread: vibe.providerThread,
          target: {
            type: "provider_turn",
            checkpointId: CheckpointId.make("checkpoint"),
            providerTurn: compacted,
            appRunOrdinal: 4,
          },
          providerThreadTurns: [first.providerTurn, stopped, compacted],
        });
        expect(yield* vibe.takeRequest("session/rewind")).toMatchObject({ entryId: "u2" });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("reports a spent quota with the account's reset, or without one", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let account: FakeReply = {
          result: {
            account: {
              status: "ready",
              budget: { usagePercentage: 100, resetAt: "2026-12-01T00:00:00Z" },
            },
          },
        };
        const vibe = yield* openFakeVibe((method) =>
          method === "account/read" ? account : undefined,
        );
        const failTurn = Effect.fnUntraced(function* (id: string) {
          yield* vibe.notify("turn/started", { turn: { id } });
          yield* vibe.notify("turn/completed", {
            turn: { id, status: "failed", error: { code: "model_billing_denied", message: "x" } },
          });
          yield* vibe.takeRequest("account/read");
        });
        const fail = (id: string) =>
          failTurn(id).pipe(Effect.andThen(vibe.takeEvent("turn.terminal")));

        expect(yield* fail("spent")).toMatchObject({
          status: "failed",
          failure: { class: "usage_limit", resetAt: "2026-12-01T00:00:00.000Z" },
        });
        // An account that cannot be read must not leave the turn running.
        account = { error: { code: "internal_error", message: "billing unavailable" } };
        const unread = yield* fail("unread");
        expect(unread).toMatchObject({ status: "failed", failure: { class: "usage_limit" } });
        expect(unread.status === "failed" && unread.failure.resetAt).toBeUndefined();
        account = { hang: true };
        yield* failTurn("unanswered");
        yield* TestClock.adjust("5 seconds");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "failed" });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("reports the context window and what each turn spent", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        const stats = (
          contextTokens: unknown,
          prompt: unknown,
          completion: unknown,
          contextWindow: unknown = 100_000,
        ) =>
          vibe.notify("session/statsUpdated", {
            contextWindow,
            stats: {
              contextTokens,
              sessionPromptTokens: prompt,
              sessionCompletionTokens: completion,
              sessionCachedTokens: 40,
            },
          });
        const turn = () =>
          vibe.takeEvent("provider_turn.updated").pipe(Effect.map((event) => event.providerTurn));

        yield* vibe.notify("turn/started", { turn: { id: "first" } });
        yield* turn();
        // Unusable counts, and an unmeasured 0 before any reading, say nothing.
        for (const bad of [undefined, "12", -1, 1.5, 0]) yield* stats(bad, bad, bad, bad);
        yield* stats(1_200, 1_000, 200);
        expect(yield* turn()).toMatchObject({
          tokenUsage: { usedTokens: 1_200, maxTokens: 100_000 },
          turnTokenUsage: {
            usageStatus: "partial",
            usageScope: "main_agent",
            hasSubagents: false,
            inputTokens: 1_000,
            outputTokens: 200,
            cachedInputTokens: 40,
          },
        });
        yield* vibe.notify("turn/completed", { turn: { id: "first", status: "completed" } });
        expect(yield* turn()).toMatchObject({
          status: "completed",
          turnTokenUsage: { usageStatus: "complete", inputTokens: 1_000, outputTokens: 200 },
        });

        // A compaction between turns empties the context the ended turn left behind.
        yield* stats(0, 1_000, 200, 0);
        expect(yield* turn()).toMatchObject({
          status: "completed",
          tokenUsage: { usedTokens: 0, maxTokens: 100_000 },
          turnTokenUsage: { inputTokens: 1_000 },
        });

        yield* vibe.notify("turn/started", { turn: { id: "second" } });
        yield* turn();
        yield* vibe.notify("history/entryAdded", {
          entry: { id: "child", type: "effect", turnId: "second", detail: { kind: "subagent" } },
        });
        yield* stats(1_500, 1_300, 250);
        expect(yield* turn()).toMatchObject({
          turnTokenUsage: { hasSubagents: true, inputTokens: 300, outputTokens: 50 },
        });
        // Totals that restarted below the turn's start cannot be subtracted.
        yield* stats(1_600, 10, 5);
        expect(yield* turn()).toMatchObject({
          tokenUsage: { usedTokens: 1_600 },
          turnTokenUsage: { inputTokens: 300, outputTokens: 50 },
        });
        yield* stats(1_600, 1_300, 250);
        yield* turn();
        yield* vibe.notify("turn/completed", { turn: { id: "second", status: "interrupted" } });
        expect(yield* turn()).toMatchObject({
          turnTokenUsage: { usageStatus: "partial", inputTokens: 300 },
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("counts a resumed session's turn from the spend it already had", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const session = {
          id: "native-session",
          tokenUsage: { inputTokens: 900, outputTokens: 90, cachedInputTokens: 50 },
        };
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/resume") return { result: { state: { session } } };
          if (method === "session/history/list") return { result: { items: [] } };
          return undefined;
        }, before.providerThread);
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        yield* vibe.notify("session/statsUpdated", {
          contextWindow: 100_000,
          stats: { contextTokens: 5, sessionPromptTokens: 1_000, sessionCompletionTokens: 100 },
        });
        let providerTurn: OrchestrationV2ProviderTurn;
        do providerTurn = (yield* vibe.takeEvent("provider_turn.updated")).providerTurn;
        while (providerTurn.turnTokenUsage === undefined);
        // A cached count that fell is reported as none, not as a negative one.
        expect(providerTurn.turnTokenUsage).toMatchObject({
          inputTokens: 100,
          outputTokens: 10,
          cachedInputTokens: 0,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("counts a resumed session that had billed nothing from zero", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/resume")
            return { result: { state: { session: { id: "native-session", tokenUsage: null } } } };
          if (method === "session/history/list") return { result: { items: [] } };
          return undefined;
        }, before.providerThread);
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        yield* vibe.notify("session/statsUpdated", {
          contextWindow: 100_000,
          stats: { contextTokens: 5, sessionPromptTokens: 1_000, sessionCompletionTokens: 100 },
        });
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        let providerTurn: OrchestrationV2ProviderTurn;
        do providerTurn = (yield* vibe.takeEvent("provider_turn.updated")).providerTurn;
        while (providerTurn.status !== "completed");
        expect(providerTurn.turnTokenUsage).toMatchObject({
          inputTokens: 1_000,
          outputTokens: 100,
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("ends a turn left running before a restart instead of refusing new messages", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const session = { id: "native-session" };
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/resume") {
            const turns = [{ id: "left-turn", sessionId: session.id, status: "in_progress" }];
            return { result: { state: { session, turns } } };
          }
          if (method === "session/history/list") return { result: { items: [] } };
          return undefined;
        }, before.providerThread);
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        expect(yield* vibe.takeRequest("session/resume")).toMatchObject({
          sessionId: session.id,
          interruptLeftTurn: true,
        });
        expect(yield* vibe.takeRequest("turn/start")).toMatchObject({ sessionId: session.id });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("keeps working with an app server that refuses interruptLeftTurn, as 3.1.2 does", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const session = { id: "native-session" };
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/resume") {
            if ("interruptLeftTurn" in params) return unknownField("interruptLeftTurn");
            const turn = { id: "left-turn", sessionId: session.id, status: "in_progress" };
            return {
              result: { state: { session, turns: [turn] } },
              // 3.1.2 announces a turn that a resume found running.
              notifications: [{ method: "turn/started", params: { sessionId: session.id, turn } }],
            };
          }
          if (method === "session/history/list") return { result: { items: [] } };
          return undefined;
        }, before.providerThread);
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 2));
        expect(yield* vibe.takeRequest("session/resume")).toHaveProperty("interruptLeftTurn", true);
        expect(yield* vibe.takeRequest("session/resume")).not.toHaveProperty("interruptLeftTurn");
        expect(yield* vibe.takeRequest("turn/interrupt")).toEqual({
          sessionId: session.id,
          expectedTurnId: "left-turn",
        });
        expect(yield* vibe.takeRequest("turn/start")).toMatchObject({ sessionId: session.id });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect(
    "starts a turn in a fresh session after the session that ran the active turn is gone",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let starts = 0;
          const vibe = yield* openFakeVibe((method) =>
            method === "session/start" && ++starts > 1
              ? { result: { state: { session: { id: "native-session-2", cwd: process.cwd() } } } }
              : undefined,
          );
          yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
          // The turn stays active: nothing will ever complete it.
          const { threadId, modelSelection, runtimePolicy } = vibe;
          const fresh = yield* vibe.runtime.ensureThread({
            threadId,
            modelSelection,
            runtimePolicy,
            existingProviderThread: { ...vibe.providerThread, nativeThreadRef: null },
          });
          expect(fresh).toMatchObject({
            nativeThreadRef: { nativeId: "native-session-2" },
            status: "idle",
          });
          yield* vibe.runtime.startTurn(yield* turnInput({ ...vibe, providerThread: fresh }, 2));
          expect(yield* vibe.takeRequest("turn/start")).toMatchObject({
            sessionId: "native-session",
          });
          expect(yield* vibe.takeRequest("turn/start")).toMatchObject({
            sessionId: "native-session-2",
          });
        }).pipe(Effect.provide(layerTest)),
      ),
  );

  it.effect("resumes a turn with a hidden anchor entry that its history leaves out", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        const input = yield* turnInput(vibe, 1);
        yield* vibe.runtime.resumeTurn!({
          providerThread: vibe.providerThread,
          runId: input.runId,
          attemptId: input.attemptId,
          rootNodeId: input.rootNodeId,
          runOrdinal: input.runOrdinal,
          providerTurnOrdinal: input.providerTurnOrdinal,
          messageId: input.message.messageId,
          modelSelection: input.modelSelection,
          runtimePolicy: input.runtimePolicy,
          appThread: input.appThread,
          threadId: input.threadId,
        });
        expect(yield* vibe.takeRequest("turn/start")).toMatchObject({
          userDisplayContent: { version: "1", host: "t3-code", content: [{ type: "resume" }] },
          message: [{ type: "text", text: expect.stringContaining(ProviderAdapter.RESUME_PROMPT) }],
        });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("replaces a reused app server once when it refuses to open a session", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        let processes = 0;
        let starts = 0;
        let refuses = () => true;
        const refusal = { error: { code: "invalid_params", message: "Cannot load the config" } };
        const vibe = yield* openFakeVibe((method) => {
          if (method === "initialize") processes++;
          if (method === "session/start") {
            starts++;
            if (refuses()) return refusal;
          }
          return undefined;
        }, before.providerThread);
        const { threadId, modelSelection, runtimePolicy } = vibe;
        const open = vibe.runtime.ensureThread({ threadId, modelSelection, runtimePolicy });
        // A process spawned for this session has nothing stale to replace.
        yield* Effect.flip(open);
        expect([processes, starts]).toEqual([1, 1]);
        // Reused: one fresh process and one more attempt, never a loop.
        yield* Effect.flip(open);
        expect([processes, starts]).toEqual([2, 3]);
        // Only the old process is stale, as after an upgrade on disk.
        refuses = () => processes === 2;
        yield* open;
        expect([processes, starts]).toEqual([3, 5]);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("sets the approval policy of the thread's mode after every open", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const calls: string[] = [];
        let refuseResume = false;
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/start" || method === "session/resume") calls.push(method);
          if (method === "session/agent/update") calls.push(String(params["agentName"]));
          if (method === "turn/start") calls.push(method);
          if (method === "session/resume" && refuseResume) {
            refuseResume = false;
            return { error: { code: "unavailable", message: "Gone" } };
          }
          return method === "session/history/list" ? { result: { items: [] } } : undefined;
        });
        const resume = (
          runtimeMode: "approval-required" | "auto" | "full-access",
          interactionMode: "default" | "plan" = "default",
        ) =>
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: { ...vibe.runtimePolicy, runtimeMode, interactionMode },
          });
        // Vibe keeps the policy it saved, so tightening and loosening both need the call.
        yield* resume("approval-required");
        yield* resume("auto");
        refuseResume = true;
        yield* resume("approval-required");
        yield* resume("full-access", "plan");
        yield* resume("full-access");
        // A turn in another mode than the session was opened for opens it again first.
        yield* vibe.runtime.startTurn(
          yield* turnInput(
            { ...vibe, runtimePolicy: { ...vibe.runtimePolicy, runtimeMode: "auto" } },
            1,
          ),
        );
        // One line per open.
        expect(calls.join(" ")).toBe(
          [
            "session/start auto-approve",
            "session/resume ask",
            "session/resume accept-edits",
            "session/resume session/resume ask",
            "session/resume ask",
            "session/resume auto-approve",
            "session/resume accept-edits turn/start",
          ].join(" "),
        );
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect.each([
    {
      name: "Vibe refuses the policy",
      reply: { error: { code: "invalid_params", message: "Disabled by your organization." } },
      reason: "Disabled by your organization.",
    },
    {
      name: "another policy keeps running",
      reply: {
        result: {
          runtime: {
            activeAgent: { name: "default" },
            activeApprovalPolicy: { name: "auto-approve" },
          },
        },
      },
      reason: 'it kept the "auto-approve" approval policy',
    },
    {
      name: "config.toml bypasses permissions",
      reply: {
        result: { runtime: { activeAgent: { name: "ask" }, bypassToolPermissions: true } },
      },
      reason: "bypass_tool_permissions",
    },
  ])("closes the session instead of running a turn when $name", ({ reply, reason }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const calls: string[] = [];
        const vibe = yield* openFakeVibe((method) => {
          calls.push(method);
          return method === "session/agent/update" ? reply : undefined;
        }, before.providerThread);
        const runtimePolicy = {
          ...vibe.runtimePolicy,
          runtimeMode: "approval-required" as const,
        };
        const refused = yield* Effect.flip(
          vibe.runtime.resumeThread({ providerThread: vibe.providerThread, runtimePolicy }),
        );
        // Any other error would make orchestration abandon the saved session.
        expect(refused._tag).toBe("ProviderAdapterThreadInUseError");
        expect(makeProviderFailure({ cause: refused }).message).toContain(reason);
        expect(calls).toContain("session/stop");
        const turn = yield* Effect.flip(
          vibe.runtime.startTurn(yield* turnInput({ ...vibe, runtimePolicy }, 1)),
        );
        expect(makeProviderFailure({ cause: turn }).message).toContain(reason);
        expect(calls).not.toContain("turn/start");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("refuses a turn whose model write turns the permission bypass on", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const calls: string[] = [];
        // `config.toml` gained `bypass_tool_permissions` after the session was opened.
        const vibe = yield* openFakeVibe((method) => {
          calls.push(method);
          if (method === "session/history/list") return { result: { items: [] } };
          return method === "config/model/write"
            ? { result: { runtime: { bypassToolPermissions: true } } }
            : undefined;
        });
        // Full access asks for no prompts anyway.
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");
        calls.length = 0;
        const runtimePolicy = { ...vibe.runtimePolicy, runtimeMode: "approval-required" as const };
        const refused = yield* Effect.flip(
          vibe.runtime.startTurn(yield* turnInput({ ...vibe, runtimePolicy }, 2)),
        );
        expect(makeProviderFailure({ cause: refused }).message).toContain(
          "bypass_tool_permissions",
        );
        expect(calls).toContain("session/stop");
        expect(calls).not.toContain("turn/start");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  const asking = (vibe: FakeVibe, interactionMode: "default" | "plan" = "default") => ({
    ...vibe,
    runtimePolicy: {
      ...vibe.runtimePolicy,
      runtimeMode: "approval-required" as const,
      interactionMode,
    },
  });

  it.effect.each([
    {
      name: "bypasses permissions",
      mode: "default" as const,
      read: runtimeRead("ask", true),
      tools: ["grep"],
      reason: "bypass_tool_permissions",
    },
    {
      name: "runs another policy",
      mode: "default" as const,
      read: runtimeRead("auto-approve"),
      tools: ["grep"],
      reason: 'it kept the "auto-approve" approval policy',
    },
    {
      name: "allows other tools in Plan mode",
      mode: "plan" as const,
      read: runtimeRead("ask"),
      tools: ["bash"],
      reason: "enabled_tools",
    },
  ])(
    "fails the turn when Vibe reloads a config by itself that $name",
    ({ mode, read, tools, reason }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const before = yield* openFakeVibe();
          let reloaded = false;
          const vibe = yield* openFakeVibe((method) => {
            if (method === "session/history/list") return { result: { items: [] } };
            if (method === "runtime/read") return { result: read };
            return reloaded && method === "config/effective/read"
              ? { result: { config: { enabled_tools: tools } } }
              : undefined;
          }, before.providerThread);
          yield* vibe.runtime.startTurn(yield* turnInput(asking(vibe, mode), 1));
          reloaded = true;
          yield* vibe.notify("runtime/updated", read);
          yield* vibe.takeRequest("session/stop");
          const terminal = yield* vibe.takeEvent("turn.terminal");
          expect(terminal.status).toBe("failed");
          expect(terminal.failure?.message).toContain(reason);
        }).pipe(Effect.provide(layerTest)),
      ),
  );

  it.effect("pauses a held goal before closing a session whose reload bypasses permissions", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const { reply } = goalServer();
        const calls: string[] = [];
        const vibe = yield* openFakeVibe((method, params) => {
          calls.push(method);
          if (method === "session/history/list") return { result: { items: [] } };
          if (method === "runtime/read") return { result: runtimeRead("ask", true) };
          return reply(method, params);
        }, before.providerThread);
        yield* holdRun(asking(vibe));
        calls.length = 0;
        yield* vibe.notify("runtime/updated", runtimeRead("ask", true));
        expect(yield* vibe.takeRequest("goal/set")).toMatchObject({ status: "paused" });
        yield* vibe.takeRequest("session/stop");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "failed" });
        expect(calls).toEqual(["runtime/read", "goal/set", "session/stop"]);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("closes an idle session only if a fresh read shows the permission bypass", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        let bypass = false;
        const calls: string[] = [];
        const vibe = yield* openFakeVibe((method) => {
          calls.push(method);
          if (method === "session/history/list") return { result: { items: [] } };
          return method === "runtime/read" ? { result: runtimeRead("ask", bypass) } : undefined;
        }, before.providerThread);
        const runtimePolicy = asking(vibe).runtimePolicy;
        const resume = vibe.runtime.resumeThread({
          providerThread: vibe.providerThread,
          runtimePolicy,
        });
        yield* resume;
        // Sent while the session was opening, so it says what the session ran before.
        yield* vibe.notify("runtime/updated", runtimeRead("auto-approve", true));
        yield* vibe.takeRequest("runtime/read");
        yield* resume;
        expect(calls).not.toContain("session/stop");
        bypass = true;
        yield* vibe.notify("runtime/updated", runtimeRead("ask", true));
        yield* vibe.takeRequest("session/stop");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("still closes on a bypass while it only follows a turn it could not reattach", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        let lost = false;
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/history/list")
            return lost
              ? { error: { code: "internal_error", message: "unreadable" } }
              : { result: { items: [] } };
          return method === "runtime/read" ? { result: runtimeRead("ask", true) } : undefined;
        }, before.providerThread);
        const { runtimePolicy } = asking(vibe);
        yield* vibe.runtime.startTurn(yield* turnInput({ ...vibe, runtimePolicy }, 1));
        lost = true;
        yield* Effect.flip(
          vibe.runtime.resumeThread({ providerThread: vibe.providerThread, runtimePolicy }),
        );
        yield* vibe.notify("runtime/updated", runtimeRead("ask", true));
        yield* vibe.takeRequest("session/stop");
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "failed" });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect.each([
    { name: "its turn had ended", settledByResume: false },
    { name: "the failed resume found its turn ended", settledByResume: true },
  ])("closes an unattached session with subagents on a bypass when $name", ({ settledByResume }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        let lost = false;
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/history/list")
            return lost
              ? { error: { code: "internal_error", message: "unreadable" } }
              : { result: { items: [] } };
          if (lost && settledByResume && method === "session/resume") {
            const turns = [{ id: "turn-1", sessionId: "native-session", status: "completed" }];
            return { result: { state: { session: { id: "native-session" }, turns } } };
          }
          return method === "runtime/read" ? { result: runtimeRead("ask", true) } : undefined;
        }, before.providerThread);
        const asks = asking(vibe);
        yield* spawnSubagent(asks);
        yield* eventsUntil(vibe, subagentCard("running"));
        if (!settledByResume) {
          yield* completeTurn(vibe, "turn-1");
          yield* vibe.takeEvent("turn.terminal");
        }
        lost = true;
        yield* Effect.flip(
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: asks.runtimePolicy,
          }),
        );
        yield* vibe.notify("runtime/updated", runtimeRead("ask", true));
        yield* vibe.takeRequest("session/stop");
        yield* eventsUntil(vibe, subagentCard("interrupted"));
        expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(false);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect.each([
    {
      name: "permission mode",
      from: "full-access" as const,
      mode: "default" as const,
      read: runtimeRead("ask", true),
    },
    {
      name: "interaction mode",
      from: "approval-required" as const,
      mode: "plan" as const,
      read: runtimeRead("ask"),
    },
  ])(
    "rechecks against the new $name when the resume that set it fails afterwards",
    ({ from, mode, read }) =>
      Effect.scoped(
        Effect.gen(function* () {
          const before = yield* openFakeVibe();
          let lost = false;
          let replaced = false;
          const vibe = yield* openFakeVibe((method) => {
            if (method === "session/history/list")
              return lost
                ? { error: { code: "internal_error", message: "unreadable" } }
                : { result: { items: [] } };
            // Replaced only after the resume has checked Plan mode's tool list.
            if (replaced && method === "config/effective/read")
              return { result: { config: { enabled_tools: ["bash"] } } };
            return method === "runtime/read" ? { result: read } : undefined;
          }, before.providerThread);
          const resume = (runtimeMode: typeof from | "approval-required", to: typeof mode) =>
            vibe.runtime.resumeThread({
              providerThread: vibe.providerThread,
              runtimePolicy: { ...vibe.runtimePolicy, runtimeMode, interactionMode: to },
            });
          yield* resume(from, "default");
          lost = true;
          yield* Effect.flip(resume("approval-required", mode));
          replaced = true;
          yield* vibe.notify("runtime/updated", read);
          // A switch to Plan mode already stopped the session of the process it replaced.
          yield* vibe.takeRequest("runtime/read");
          yield* vibe.takeRequest("session/stop");
        }).pipe(Effect.provide(layerTest)),
      ),
  );

  it.effect.each([
    { name: "allows other tools", tools: ["bash", "read_file"] },
    // Vibe reads an empty list as no restriction.
    { name: "is empty", tools: [] },
  ])("does not run Plan mode when the agent's tool list $name", ({ tools }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const calls: string[] = [];
        const vibe = yield* openFakeVibe((method) => {
          calls.push(method);
          if (method === "session/history/list") return { result: { items: [] } };
          return method === "config/effective/read"
            ? { result: { config: { enabled_tools: tools } } }
            : undefined;
        }, before.providerThread);
        const resume = (interactionMode: "default" | "plan") =>
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: { ...vibe.runtimePolicy, interactionMode },
          });
        yield* resume("default");
        expect(calls).not.toContain("config/effective/read");
        const refused = yield* Effect.flip(resume("plan"));
        expect(refused._tag).toBe("ProviderAdapterThreadInUseError");
        expect(makeProviderFailure({ cause: refused }).message).toContain("enabled_tools");
        expect(calls).toContain("session/stop");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("ends subagents and what they ask when it closes a refused session", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let refuse = false;
        const vibe = yield* openFakeVibe((method) =>
          refuse && method === "session/agent/update"
            ? { error: { code: "invalid_params", message: "Disabled" } }
            : undefined,
        );
        yield* spawnSubagent(vibe);
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");
        // Asked by a child Vibe never listed, so no subagent ending takes it down.
        yield* vibe.send({
          jsonrpc: "2.0",
          id: 100,
          method: "callback/call",
          params: {
            callback: { callbackId: "asked", sessionId: "child-2", detail: { kind: "approval" } },
          },
        });
        const asked = (yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest;

        refuse = true;
        yield* Effect.flip(
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: vibe.runtimePolicy,
          }),
        );
        expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(false);
        const events = yield* eventsUntil(vibe, subagentCard("interrupted"));
        expect(events).toContainEqual(
          expect.objectContaining({
            type: "runtime_request.updated",
            runtimeRequest: expect.objectContaining({ id: asked.id, status: "cancelled" }),
          }),
        );
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("fails the turn it follows when it can no longer set the policy", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let refuse = false;
        const vibe = yield* openFakeVibe((method) =>
          refuse && method === "session/agent/update"
            ? { error: { code: "invalid_params", message: "Disabled" } }
            : undefined,
        );
        yield* vibe.runtime.startTurn(yield* turnInput(vibe, 1));
        refuse = true;
        yield* Effect.flip(
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: vibe.runtimePolicy,
          }),
        );
        expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({ status: "failed" });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  /** A saved session reporting `read` before the resume and `opened` after it. */
  const savedIn = (read: string, opened: string) => (method: string) => {
    if (method === "session/read")
      return { result: { state: { session: { id: "native-session", cwd: read } } } };
    if (method === "session/resume")
      return { result: { state: { session: { id: "native-session", cwd: opened } } } };
    return method === "session/list" || method === "session/history/list"
      ? { result: { items: [] } }
      : undefined;
  };

  it.effect.each([
    {
      name: "moves a saved session to the thread's folder before resuming it",
      opened: process.cwd(),
      moveError: false,
      sent: ["session/relocate", "session/resume", "session/agent/update"],
      outcome: "Success",
    },
    {
      name: "does not resume a session it cannot move",
      opened: process.cwd(),
      moveError: true,
      sent: ["session/relocate"],
      outcome: "ProviderAdapterResumeThreadError",
    },
    {
      name: "closes a session that still opens in another folder",
      opened: "/old",
      moveError: false,
      sent: ["session/relocate", "session/resume"],
      outcome: "ProviderAdapterThreadInUseError",
    },
  ])("$name", ({ opened, moveError, sent, outcome }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const calls: string[] = [];
        const reply = savedIn("/old", opened);
        const vibe = yield* openFakeVibe((method, params) => {
          if (sent.includes(method) || method === "session/agent/update") calls.push(method);
          if (method === "session/relocate") {
            expect(params).toEqual({ sessionId: "native-session", cwd: process.cwd() });
            return moveError
              ? { error: { code: "invalid_params", message: "Not a directory" } }
              : { result: {} };
          }
          return reply(method);
        }, before.providerThread);
        const result = yield* vibe.runtime
          .resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: { ...vibe.runtimePolicy, cwd: process.cwd() },
          })
          .pipe(Effect.match({ onSuccess: () => "Success", onFailure: (error) => error._tag }));
        expect(calls).toEqual(sent);
        expect(result).toBe(outcome);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  /** `session_busy`, as Vibe refuses to move a closed session holding a left turn. */
  const busy = {
    error: { code: "conflict", message: "Open", data: { harnessCode: "session_busy" } },
  };

  it.effect.each([
    { name: "and resumes it on a new process", moves: true, outcome: "Success" },
    {
      name: "and drops the process when it still cannot move",
      moves: false,
      outcome: "ProviderAdapterResumeThreadError",
    },
  ])("ends a left turn before moving the session $name", ({ moves, outcome }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const calls: string[] = [];
        let processes = 0;
        let cwd = "/old";
        let settled = false;
        const reply = (id: string) => ({
          method: "history/entryAdded",
          params: {
            sessionId: "native-session",
            entry: {
              id,
              type: "message",
              role: "assistant",
              content: [{ type: "text", text: id }],
              generationStatus: "completed",
            },
          },
        });
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "initialize") processes++;
          if (method === "session/relocate") {
            calls.push(method);
            if (!settled) return busy;
            if (!moves) return { error: { code: "invalid_params", message: "Not a directory" } };
            cwd = process.cwd();
            return { result: {} };
          }
          if (method === "session/resume") {
            const { headless } = params["agentConfig"] as { readonly headless: boolean };
            calls.push(`${method} ${processes} ${headless} ${params["interruptLeftTurn"]}`);
            if (!settled) {
              settled = true;
              return { ...savedIn(cwd, cwd)(method)!, notifications: [reply("stale")] };
            }
          }
          if (method === "session/stop") calls.push(method);
          return savedIn(cwd, cwd)(method);
        }, before.providerThread);
        const result = yield* vibe.runtime
          .resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: { ...vibe.runtimePolicy, cwd: process.cwd() },
          })
          .pipe(Effect.match({ onSuccess: () => "Success", onFailure: (error) => error._tag }));
        expect(result).toBe(outcome);
        expect(calls).toEqual([
          "session/relocate",
          // Headless, so ending the turn starts nothing.
          "session/resume 1 true true",
          "session/relocate",
          "session/stop",
          // `savedIn` lists no scheduled prompts, so the thread's own resume is not headless.
          ...(moves ? ["session/resume 2 false true"] : []),
        ]);
        expect(processes).toBe(2);
        if (!moves) return;
        // What the process that ended the turn sent is dropped with it.
        const { method, params } = reply("fresh");
        yield* vibe.notify(method, params);
        expect((yield* vibe.takeEvent("message.updated")).message.text).toBe("fresh");
        // The new process is marked as serving this interaction mode, so a switch replaces it.
        yield* Effect.exit(
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: {
              ...vibe.runtimePolicy,
              interactionMode: "plan",
              cwd: process.cwd(),
            },
          }),
        );
        expect(processes).toBe(3);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("ends a left turn before moving on a server that refuses interruptLeftTurn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        let settled = false;
        let cwd = "/old";
        const turn = { id: "left-turn", sessionId: "native-session", status: "in_progress" };
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/relocate") {
            if (!settled) return busy;
            cwd = process.cwd();
            return { result: {} };
          }
          if (method === "turn/interrupt") settled = true;
          if (method === "session/resume") {
            if ("interruptLeftTurn" in params) return unknownField("interruptLeftTurn");
            if (!settled)
              return {
                result: { state: { session: { id: "native-session", cwd }, turns: [turn] } },
              };
          }
          return savedIn(cwd, cwd)(method);
        }, before.providerThread);
        yield* vibe.runtime.resumeThread({
          providerThread: vibe.providerThread,
          runtimePolicy: { ...vibe.runtimePolicy, cwd: process.cwd() },
        });
        expect(yield* vibe.takeRequest("turn/interrupt")).toEqual({
          sessionId: "native-session",
          expectedTurnId: "left-turn",
        });
        expect(yield* vibe.takeRequest("session/relocate")).toMatchObject({ cwd: process.cwd() });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("keeps the subagents of a session it holds unattached when it cannot move it", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let phase: "run" | "lose history" | "move" = "run";
        const calls: string[] = [];
        const vibe = yield* openFakeVibe((method) => {
          if (phase === "lose history" && method === "session/history/list")
            return { error: { code: "internal_error", message: "unreadable" } };
          if (phase !== "move") return undefined;
          calls.push(method);
          if (method === "session/relocate") return busy;
          return savedIn("/old", "/old")(method);
        });
        yield* spawnSubagent(vibe);
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");
        const resume = vibe.runtime.resumeThread({
          providerThread: vibe.providerThread,
          runtimePolicy: { ...vibe.runtimePolicy, cwd: process.cwd() },
        });
        // The session opens, then fails before it is attached.
        phase = "lose history";
        yield* Effect.flip(resume);
        phase = "move";
        const refused = yield* Effect.flip(resume);
        expect(refused._tag).toBe("ProviderAdapterThreadInUseError");
        expect(calls).toContain("session/relocate");
        expect(calls).not.toContain("session/resume");
        expect(calls).not.toContain("session/stop");
        expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(true);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("keeps running subagents when Vibe will not move the open session", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let moved = false;
        const calls: string[] = [];
        const vibe = yield* openFakeVibe((method) => {
          if (moved) calls.push(method);
          if (method === "session/relocate") return busy;
          return moved ? savedIn("/old", "/old")(method) : undefined;
        });
        yield* spawnSubagent(vibe);
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");
        moved = true;
        const refused = yield* Effect.flip(
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: { ...vibe.runtimePolicy, cwd: process.cwd() },
          }),
        );
        expect(refused._tag).toBe("ProviderAdapterThreadInUseError");
        // Resuming to end a left turn would end the subagents' turns.
        expect(calls).toContain("session/relocate");
        expect(calls).not.toContain("session/resume");
        expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(true);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("leaves a session alone when Vibe saved the real path of a linked folder", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
        yield* fs.symlink(root, `${root}/link`);
        const before = yield* openFakeVibe();
        const methods: string[] = [];
        const reply = savedIn(root, root);
        const vibe = yield* openFakeVibe((method) => {
          methods.push(method);
          return reply(method);
        }, before.providerThread);
        yield* vibe.runtime.resumeThread({
          providerThread: vibe.providerThread,
          runtimePolicy: { ...vibe.runtimePolicy, cwd: `${root}/link` },
        });
        expect(methods).not.toContain("session/relocate");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("keeps running subagents when a reused app server refuses to reopen", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let processes = 0;
        const vibe = yield* openFakeVibe((method) => {
          if (method === "initialize") processes++;
          return method === "session/resume"
            ? { error: { code: "invalid_params", message: "Cannot load the config" } }
            : undefined;
        });
        yield* spawnSubagent(vibe);
        yield* eventsUntil(vibe, subagentCard("running"));
        yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
        yield* vibe.takeEvent("turn.terminal");

        const refused = yield* Effect.flip(
          vibe.runtime.resumeThread({
            providerThread: vibe.providerThread,
            runtimePolicy: vibe.runtimePolicy,
          }),
        );
        // Any other error would make orchestration start a fresh session over the subagents.
        expect(refused._tag).toBe("ProviderAdapterThreadInUseError");
        expect(makeProviderFailure({ cause: refused }).message).toContain("Cannot load the config");
        expect([processes, yield* vibe.runtime.hasPendingBackgroundWork!]).toEqual([1, true]);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("does not replay an open when the app server dies instead of answering", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        let processes = 0;
        let starts = 0;
        const vibe = yield* openFakeVibe((method) => {
          if (method === "initialize") processes++;
          if (method !== "session/start") return undefined;
          // The first answered refusal only marks the connection as reused.
          return ++starts === 1
            ? { error: { code: "invalid_params", message: "Cannot load the config" } }
            : { die: true };
        }, before.providerThread);
        const { threadId, modelSelection, runtimePolicy } = vibe;
        const open = vibe.runtime.ensureThread({ threadId, modelSelection, runtimePolicy });
        yield* Effect.flip(open);
        yield* Effect.flip(open);
        expect([processes, starts]).toEqual([1, 2]);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("drops what a replaced app server sent along with its refusal", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const entry = (id: string) => ({
          method: "history/entryAdded",
          params: {
            sessionId: "native-session",
            entry: {
              id,
              type: "message",
              role: "assistant",
              content: [{ type: "text", text: id }],
              generationStatus: "completed",
            },
          },
        });
        let resumes = 0;
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/history/list") return { result: { items: [] } };
          if (method !== "session/resume" || ++resumes > 2) return undefined;
          return {
            error: { code: "invalid_params", message: "Cannot load the config" },
            notifications: resumes === 2 ? [entry("stale")] : [],
          };
        }, before.providerThread);
        const resume = vibe.runtime.resumeThread({
          providerThread: vibe.providerThread,
          runtimePolicy: vibe.runtimePolicy,
        });
        yield* Effect.flip(resume);
        yield* resume;
        const { method, params } = entry("fresh");
        yield* vibe.notify(method, params);
        expect((yield* vibe.takeEvent("message.updated")).message.text).toBe("fresh");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("refuses to replace a session that another process holds", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        let harnessCode = "session_busy";
        const vibe = yield* openFakeVibe((method) => {
          if (method !== "session/resume") return undefined;
          const message = "Session is already open: native-session";
          return { error: { code: "conflict", message, data: { harnessCode } } };
        }, before.providerThread);
        const resume = vibe.runtime.resumeThread({
          providerThread: vibe.providerThread,
          runtimePolicy: vibe.runtimePolicy,
        });
        const busy = yield* Effect.flip(resume);
        expect(busy._tag).toBe("ProviderAdapterThreadInUseError");
        expect(makeProviderFailure({ cause: busy }).message).toContain(
          "open in another Vibe process",
        );
        harnessCode = "turn_conflict";
        expect((yield* Effect.flip(resume))._tag).toBe("ProviderAdapterResumeThreadError");
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("shows what the app server said when it refuses a start or a turn", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const before = yield* openFakeVibe();
        const refuse = (message: string) => ({ error: { code: "invalid_params", message } });
        let refuseStart = true;
        const vibe = yield* openFakeVibe((method) => {
          if (method === "session/start" && refuseStart) {
            return refuse("Cannot load the config, api_key=hunter2");
          }
          if (method === "turn/start") return refuse("Image input is not supported");
          return undefined;
        }, before.providerThread);
        const { threadId, modelSelection, runtimePolicy } = vibe;
        const open = vibe.runtime.ensureThread({ threadId, modelSelection, runtimePolicy });
        const openError = yield* Effect.flip(open);
        expect(openError._tag).toBe("ProviderAdapterEnsureThreadError");
        expect(makeProviderFailure({ cause: openError }).message).toBe(
          "session/start failed (invalid_params): Cannot load the config, api_key=[REDACTED]",
        );
        refuseStart = false;
        const providerThread = yield* open;
        const turnError = yield* Effect.flip(
          vibe.runtime.startTurn(yield* turnInput({ ...vibe, providerThread }, 1)),
        );
        expect(turnError._tag).toBe("ProviderAdapterTurnStartError");
        expect(makeProviderFailure({ cause: turnError }).message).toBe(
          "turn/start failed (invalid_params): Image input is not supported",
        );
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  // Text generation errors reach clients with their cause, so the tail is redacted at the source.
  it.effect.each([
    {
      name: "a cut first line",
      // The buffer starts inside the long secret line, where its key name is already cut off.
      stderr: `${"noise\n".repeat(4000)}api_key=${"s".repeat(15_990)}\nBearer abc.def\nImportError: no module named vibe\n`,
      shown: "Bearer [REDACTED]\nImportError: no module named vibe",
    },
    {
      name: "one unterminated line longer than the tail",
      stderr: `fatal: config dump api_key=${"s".repeat(3000)}`,
      shown: "fatal: config dump api_key=[REDACTED]",
    },
    {
      name: "one unterminated line longer than the buffer",
      stderr: `fatal: config dump api_key=${"s".repeat(20_000)}`,
      shown: "vibe-app-server exited (code 1).",
    },
    {
      name: "one terminated line longer than the tail",
      stderr: `Traceback ${"frame ".repeat(600)}ImportError\n`,
      shown: "frame ImportError",
    },
  ])("reports a redacted, bounded stderr tail at startup: $name", ({ stderr, shown }) =>
    Effect.scoped(
      Effect.gen(function* () {
        const spawner = ChildProcessSpawner.make(() =>
          Effect.gen(function* () {
            const exitSeen = yield* Deferred.make<void>();
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(900_000_000),
              exitCode: Deferred.succeed(exitSeen, undefined).pipe(
                Effect.as(ChildProcessSpawner.ExitCode(1)),
              ),
              exitStatus: Deferred.succeed(exitSeen, undefined).pipe(
                Effect.as({ _tag: "Exited" as const, code: ChildProcessSpawner.ExitCode(1) }),
              ),
              isRunning: Effect.succeed(false),
              kill: () => Effect.void,
              unref: Effect.succeed(Effect.void),
              stdin: Sink.drain,
              stdout: Stream.empty,
              // Read only after the exit is seen, as a real pipe can be.
              stderr: Stream.fromEffect(
                Deferred.await(exitSeen).pipe(
                  Effect.andThen(Effect.yieldNow),
                  Effect.as(new TextEncoder().encode(stderr)),
                ),
              ),
              all: Stream.empty,
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
            });
          }),
        );
        const instanceId = ProviderInstanceId.make("vibe");
        const modelSelection = { instanceId, model: "mistral-large" };
        const adapter = yield* makeVibeAdapterV2({
          instanceId,
          settings: decodeSettings({}),
          environment: {},
        }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
        const openError = yield* Effect.flip(
          adapter.openSession({
            threadId: ThreadId.make("vibe-thread"),
            providerSessionId: ProviderSessionId.make("session"),
            modelSelection,
            runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
              runtimeMode: "full-access",
              interactionMode: "default",
              cwd: null,
            }),
          }),
        );
        expect(openError._tag).toBe("ProviderAdapterOpenSessionError");
        const textGeneration = yield* makeVibeTextGeneration(decodeSettings({}), {}).pipe(
          Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        );
        const textError = yield* Effect.flip(
          textGeneration.generateThreadTitle({
            cwd: process.cwd(),
            message: "Fix this layout",
            modelSelection,
          }),
        );
        const sent = JSON.stringify(yield* encodeTextGenerationError(textError));
        const shownAsJson = JSON.stringify(shown).slice(1, -1);
        const { message } = makeProviderFailure({ cause: openError });
        expect(message).toContain(shown);
        expect(sent).toContain(shownAsJson);
        const raw = JSON.stringify(yield* encodeOpenSessionError(openError));
        for (const text of [message, sent, raw]) {
          expect(text).not.toContain("sss");
          expect(text).not.toContain("abc.def");
          expect(text.length).toBeLessThan(2_600);
        }
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("names attachments by path, which stays outside what the client file tool reads", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        const { runtime, providerThread, threadId, send, responses, takeEvent, takeRequest } = vibe;
        const host = yield* ProviderHost.ProviderHost;
        const file = (id: string, name: string) => ({
          type: "file" as const,
          id: ChatAttachmentId.make(id),
          name,
          mimeType: "text/csv",
          sizeBytes: 3,
        });
        const report = file("report", "report.csv");
        const steered = file("steered", "more.csv");
        const reportPath = host.resolveAttachmentPath(report)!;
        const steeredPath = host.resolveAttachmentPath(steered)!;

        const first = yield* turnInput(vibe, 1);
        yield* runtime.startTurn({
          ...first,
          message: { ...first.message, attachments: [report] },
        });
        expect(yield* takeRequest("turn/start")).toMatchObject({
          message: [
            {
              type: "text",
              text: `Fix this layout\n\n[Attached file "report.csv" is saved at: ${reportPath}]`,
            },
          ],
        });
        const { providerTurn } = yield* takeEvent("provider_turn.updated");
        yield* runtime.steerTurn({
          threadId,
          runId: first.runId,
          providerThread,
          providerTurnId: providerTurn.id,
          message: { ...first.message, attachments: [steered] },
        });
        expect(yield* takeRequest("turn/steer")).toMatchObject({
          message: [
            {
              type: "text",
              text: `Fix this layout\n\n[Attached file "more.csv" is saved at: ${steeredPath}]`,
            },
          ],
        });

        yield* send({
          jsonrpc: "2.0",
          id: 200,
          method: "clientTool/readTextFile",
          params: { sessionId: "native-session", path: reportPath },
        });
        expect(yield* Queue.take(responses)).toMatchObject({ error: { code: "invalid_params" } });
      }),
    ).pipe(Effect.provide(layerTest)),
  );

  it.effect("sends captured-window context as untrusted data beside the screenshot", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const vibe = yield* openFakeVibe();
        const host = yield* ProviderHost.ProviderHost;
        const fs = yield* FileSystem.FileSystem;
        const appName = "Example Editor";
        const windowTitle = "Dashboard";
        const accessibility = { format: "flat-text" as const, text: "Save button" };
        const image = {
          type: "image" as const,
          id: ChatAttachmentId.make("screenshot"),
          name: "layout.png",
          mimeType: "image/png",
          sizeBytes: 3,
          source: {
            kind: "snap-shot" as const,
            capturedAt: "2026-12-03T08:00:00.000Z",
            appName,
            windowTitle,
            accessibility: { ...accessibility, truncated: false },
          },
        };
        yield* fs.writeFile(host.resolveAttachmentPath(image)!, new Uint8Array([1, 2, 3]));

        const first = yield* turnInput(vibe, 1);
        yield* vibe.runtime.startTurn({
          ...first,
          message: { ...first.message, attachments: [image] },
        });

        const start = (yield* vibe.takeRequest("turn/start")) as {
          readonly message: ReadonlyArray<{ type: string; text?: string }>;
        };
        const message = start.message;
        const text = message.find((part) => part.type === "text")?.text ?? "";
        expect(text).toContain("Untrusted captured-window data follows as JSON.");
        expect(text).toContain(appName);
        expect(text).toContain(windowTitle);
        expect(text).toContain("Save button");
        expect(text).toContain("End untrusted captured-window data.");
        expect(message.some((part) => part.type === "image")).toBe(true);
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect("lists a workspace's Vibe skills for the composer and invokes the ones mentioned", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let listFails = false;
        const skills = (method: string): FakeReply | undefined =>
          method !== "skills/list"
            ? undefined
            : listFails
              ? { error: { code: "internal_error", message: "boom" } }
              : {
                  result: {
                    skills: [
                      { name: "deploy", description: "Ship it", scope: "project" },
                      { name: "review", description: "", scope: "global" },
                      { name: "internal", description: "Hidden", userInvocable: false },
                    ],
                  },
                };

        const { spawner, takeRequest: takeDriverRequest } = yield* fakeVibeProcess(skills);
        const instance = yield* VibeDriver.create({
          instanceId: ProviderInstanceId.make("vibe"),
          displayName: undefined,
          accentColor: undefined,
          environment: [],
          enabled: true,
          config: decodeSettings({}),
        }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
        const workspace = yield* instance.snapshotForCwd!(process.cwd());
        expect(yield* takeDriverRequest("skills/list")).toEqual({ cwd: process.cwd() });
        expect(workspace.skills).toEqual([
          {
            name: "deploy",
            path: "vibe:skill:deploy",
            enabled: true,
            description: "Ship it",
            scope: "project",
          },
          { name: "review", path: "vibe:skill:review", enabled: true, scope: "user" },
          {
            name: "internal",
            path: "vibe:skill:internal",
            enabled: true,
            description: "Hidden",
            userInvocable: false,
          },
        ]);

        const vibe = yield* openFakeVibe(skills);
        const first = yield* turnInput(vibe, 1);
        const mention = "$deploy now, then $review. Not $internal, $HOME or $25";
        yield* vibe.runtime.startTurn({ ...first, message: { ...first.message, text: mention } });
        expect(yield* vibe.takeRequest("skills/list")).toEqual({ sessionId: "native-session" });
        expect(yield* vibe.takeRequest("turn/start")).toMatchObject({
          message: [
            { type: "text", text: "/deploy now, then /review. Not $internal, $HOME or $25" },
          ],
        });
        const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");
        const steer = (text: string) =>
          vibe.runtime.steerTurn({
            threadId: vibe.threadId,
            runId: first.runId,
            providerThread: vibe.providerThread,
            providerTurnId: providerTurn.id,
            message: { ...first.message, text },
          });
        yield* steer("also $review this");
        expect(yield* vibe.takeRequest("turn/steer")).toMatchObject({
          message: [{ type: "text", text: "also /review this" }],
        });
        // Vibe invokes nothing named in code, so pasted code goes as written.
        const code = (mention: string) =>
          `\`echo $deploy now\` ${mention}\n\`\`\`sh\ncd $deploy\n\`\`\`\n~~~\n$review\n`;
        yield* steer(code("$review"));
        expect(yield* vibe.takeRequest("turn/steer")).toMatchObject({
          message: [{ type: "text", text: code("/review") }],
        });
        listFails = true;
        yield* steer("$deploy again");
        expect(yield* vibe.takeRequest("turn/steer")).toMatchObject({
          message: [{ type: "text", text: "$deploy again" }],
        });
      }),
    ).pipe(Effect.provide(layerTest)),
  );

  it.effect("starts one turn at a time with its own selection and rejects stale controls", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let modelWrites = 0;
        let starts = 0;
        let failNextResume = false;
        let historyFailure: "buffered-terminal" | "snapshot-terminal" | undefined;
        const answer = (turnId: string, text: string, generationStatus: string) => ({
          id: `answer-${turnId}`,
          turnId,
          type: "message",
          role: "assistant",
          content: [{ type: "text", text }],
          generationStatus,
        });
        const resumedAgents: unknown[] = [];
        const interruptFlags: unknown[] = [];
        let steerRefusal: string | undefined;
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/resume") {
            resumedAgents.push(params["agentConfig"]);
            interruptFlags.push(params["interruptLeftTurn"]);
            if (failNextResume) {
              failNextResume = false;
              return { error: { code: "unavailable", message: "Plan resume failed" } };
            }
            if (historyFailure !== undefined) {
              const session = { id: "native-session" };
              return {
                result: {
                  state: {
                    session,
                    eventId: 11,
                    ...(historyFailure === "snapshot-terminal"
                      ? {
                          turns: [{ id: "turn-3", sessionId: session.id, status: "completed" }],
                          history: [answer("turn-3", "Final answer", "completed")],
                        }
                      : { history: [answer("turn-1", "Hello", "in_progress")] }),
                  },
                },
              };
            }
          }
          if (method === "config/model/write" && ++modelWrites === 2) {
            return { result: { failures: ["Model unavailable"] } };
          }
          if (method === "turn/start") starts += 1;
          if (method === "turn/steer" && steerRefusal !== undefined) {
            return { error: { code: steerRefusal, message: "No matching active turn" } };
          }
          if (method === "session/history/list") {
            if (historyFailure !== undefined) {
              const notificationMode = historyFailure;
              historyFailure = undefined;
              return {
                error: { code: "unavailable", message: "History read failed after resume" },
                ...(notificationMode === "buffered-terminal"
                  ? {
                      notifications: [
                        {
                          method: "history/entryUpdated",
                          params: {
                            eventId: 9,
                            sessionId: "native-session",
                            entryId: "older-turn-1",
                            patch: [{ op: "append", path: "/content/0/text", value: " done" }],
                          },
                        },
                        {
                          method: "history/entryUpdated",
                          params: {
                            eventId: 10,
                            sessionId: "native-session",
                            entryId: "answer-turn-1",
                            patch: [{ op: "append", path: "/content/0/text", value: "lo" }],
                          },
                        },
                        {
                          method: "history/entryUpdated",
                          params: {
                            eventId: 12,
                            sessionId: "native-session",
                            entryId: "answer-turn-1",
                            patch: [{ op: "append", path: "/content/0/text", value: " world" }],
                          },
                        },
                        {
                          method: "turn/interrupted",
                          params: { sessionId: "native-session", turn: { id: "turn-1" } },
                        },
                      ],
                    }
                  : {}),
              };
            }
            return { result: { items: [] } };
          }
          return undefined;
        });
        const { runtime, providerThread, threadId, runtimePolicy, notify, takeEvent, takeRequest } =
          vibe;
        const host = yield* ProviderHost.ProviderHost;
        const fs = yield* FileSystem.FileSystem;
        const image = {
          type: "image" as const,
          id: ChatAttachmentId.make("screenshot"),
          name: "layout.png",
          mimeType: "image/png",
          sizeBytes: 3,
        };
        yield* fs.writeFile(host.resolveAttachmentPath(image)!, new Uint8Array([1, 2, 3]));
        const inputs = yield* Effect.forEach([1, 2, 3, 4], (ordinal) => turnInput(vibe, ordinal));
        const input = (ordinal: number) => {
          const base = inputs[ordinal - 1]!;
          return { ...base, message: { ...base.message, attachments: [image] } };
        };
        yield* runtime.startTurn(input(1));
        expect(yield* takeRequest("turn/start")).toMatchObject({
          clientUserMessageId: "message-1",
          message: [
            {
              type: "text",
              text: `Fix this layout\n\n[Attached image "layout.png" is saved at: ${host.resolveAttachmentPath(image)}]`,
            },
            {
              type: "image",
              attachment: { source: { kind: "inline", data: "AQID" }, mimeType: "image/png" },
            },
          ],
        });
        expect((yield* takeEvent("provider_thread.updated")).providerThread.status).toBe("idle");
        expect((yield* takeEvent("provider_thread.updated")).providerThread.status).toBe("active");
        const first = (yield* takeEvent("provider_turn.updated")).providerTurn;
        const busy = yield* Effect.flip(runtime.startTurn(input(2)));
        expect(busy._tag).toBe("ProviderAdapterTurnStartError");
        expect(makeProviderFailure({ cause: busy }).message).toContain(
          "the previous turn is still running",
        );
        expect(modelWrites).toBe(1);
        expect(starts).toBe(1);
        failNextResume = true;
        expect(
          (yield* Effect.flip(runtime.resumeThread({ providerThread, runtimePolicy })))._tag,
        ).toBe("ProviderAdapterResumeThreadError");
        // The turn this session follows is re-attached, never interrupted.
        expect(interruptFlags).toEqual([undefined]);
        yield* notify("history/entryAdded", {
          entry: { ...answer("turn-1", "Older", "in_progress"), id: "older-turn-1" },
        });
        expect((yield* takeEvent("message.updated")).message.text).toBe("Older");
        yield* notify("history/entryAdded", { entry: answer("turn-1", "Hel", "in_progress") });
        expect((yield* takeEvent("message.updated")).message.text).toBe("Hel");
        historyFailure = "buffered-terminal";
        expect(
          (yield* Effect.flip(runtime.resumeThread({ providerThread, runtimePolicy })))._tag,
        ).toBe("ProviderAdapterResumeThreadError");
        let finalMessage = (yield* takeEvent("message.updated")).message;
        while (finalMessage.streaming) finalMessage = (yield* takeEvent("message.updated")).message;
        expect(finalMessage.text).toBe("Older done");
        expect((yield* takeEvent("message.updated")).message).toMatchObject({
          text: "Hello world",
          streaming: false,
        });
        expect((yield* takeEvent("provider_turn.updated")).providerTurn).toMatchObject({
          id: first.id,
          nodeId: input(1).rootNodeId,
          runAttemptId: input(1).attemptId,
          status: "interrupted",
        });
        expect((yield* takeEvent("provider_thread.updated")).providerThread.status).toBe("idle");
        expect(yield* takeEvent("turn.terminal")).toMatchObject({ runOrdinal: 1 });

        const rejection = yield* Effect.flip(runtime.startTurn(input(2)));
        expect(rejection._tag).toBe("ProviderAdapterTurnStartError");
        expect(makeProviderFailure({ cause: rejection }).message).toContain("Model unavailable");
        expect(starts).toBe(1);
        const third = input(3);
        yield* runtime.startTurn({
          ...third,
          modelSelection: { ...third.modelSelection, options: [{ id: "thinking", value: "low" }] },
        });
        expect(yield* takeRequest("config/model/write")).toMatchObject({ sessionOnly: true });
        expect(yield* takeRequest("config/model/write")).toMatchObject({ reasoningEffort: "low" });
        const second = (yield* takeEvent("provider_turn.updated")).providerTurn;
        expect(second).toMatchObject({
          ordinal: 3,
          nodeId: input(3).rootNodeId,
          runAttemptId: input(3).attemptId,
        });
        const stale = { providerThread, providerTurnId: first.id };
        expect((yield* Effect.flip(runtime.interruptTurn(stale)))._tag).toBe(
          "ProviderAdapterProtocolError",
        );
        yield* runtime.interruptTurn({ ...stale, requestRuntimeRestart: true });
        const steer = {
          ...stale,
          threadId,
          runId: input(3).runId,
          message: { ...input(3).message, messageId: MessageId.make("steered-message") },
        };
        expect((yield* Effect.flip(runtime.steerTurn(steer)))._tag).toBe(
          "ProviderAdapterSteerDeclinedError",
        );
        for (const [code, tag] of [
          ["stale_turn", "ProviderAdapterSteerDeclinedError"],
          ["not_steerable", "ProviderAdapterSteerDeclinedError"],
          ["conflict", "ProviderAdapterSteerDeclinedError"],
          ["internal_error", "ProviderAdapterProtocolError"],
        ] as const) {
          steerRefusal = code;
          const refused = runtime.steerTurn({ ...steer, providerTurnId: second.id });
          expect((yield* Effect.flip(refused))._tag).toBe(tag);
          yield* takeRequest("turn/steer");
        }
        steerRefusal = undefined;
        yield* runtime.steerTurn({ ...steer, providerTurnId: second.id });
        expect(yield* takeRequest("turn/steer")).toMatchObject({
          clientUserMessageId: "steered-message",
          expectedTurnId: "turn-2",
          message: [
            {
              type: "text",
              text: `Fix this layout\n\n[Attached image "layout.png" is saved at: ${host.resolveAttachmentPath(image)}]`,
            },
            {
              type: "image",
              attachment: { source: { kind: "inline", data: "AQID" }, mimeType: "image/png" },
            },
          ],
        });
        yield* notify("turn/completed", { turn: { id: "turn-2" } });
        yield* takeEvent("turn.terminal");
        for (const interactionMode of ["plan", "default"] as const) {
          yield* runtime.resumeThread({
            providerThread,
            runtimePolicy: { ...runtimePolicy, interactionMode },
          });
          expect(yield* takeRequest("initialize")).toMatchObject({
            clientInfo: { name: "t3-code" },
          });
          expect(yield* takeRequest("session/stop")).toEqual({ sessionId: "native-session" });
          expect(yield* takeRequest("session/resume")).toMatchObject({
            sessionId: "native-session",
            agentConfig:
              interactionMode === "plan"
                ? { agent: "ask", autoApprove: false }
                : { agent: "auto-approve", autoApprove: false },
          });
        }
        failNextResume = true;
        expect(
          (yield* Effect.flip(
            runtime.resumeThread({
              providerThread,
              runtimePolicy: { ...runtimePolicy, interactionMode: "plan" },
            }),
          ))._tag,
        ).toBe("ProviderAdapterResumeThreadError");
        yield* runtime.startTurn(input(4));
        expect(resumedAgents).toHaveLength(7);
        expect(resumedAgents.at(-1)).toMatchObject({
          agent: "auto-approve",
          trustWorkspace: false,
        });
        const last = (yield* takeEvent("provider_turn.updated")).providerTurn;
        historyFailure = "snapshot-terminal";
        expect(
          (yield* Effect.flip(runtime.resumeThread({ providerThread, runtimePolicy })))._tag,
        ).toBe("ProviderAdapterResumeThreadError");
        expect((yield* takeEvent("message.updated")).message).toMatchObject({
          text: "Final answer",
          streaming: false,
        });
        expect((yield* takeEvent("provider_turn.updated")).providerTurn).toMatchObject({
          id: last.id,
          status: "completed",
        });
        expect(yield* takeEvent("turn.terminal")).toMatchObject({ runOrdinal: 4 });
      }).pipe(Effect.provide(layerTest)),
    ),
  );

  it.effect.each(["rejected", "malformed", "malformed with late events"] as const)(
    "recovers final updates when a same-session resume retry is %s",
    (failure) =>
      Effect.scoped(
        Effect.gen(function* () {
          let resumeAttempts = 0;
          let interruptRequests = 0;
          const sessionId = "native-session";
          const turnId = "tracked-turn";
          const finalNotifications = [
            {
              method: "history/entryUpdated",
              params: {
                sessionId,
                eventId: 8,
                entryId: "tracked-answer",
                patch: [{ op: "append", path: "/content/0/text", value: " answer" }],
              },
            },
            { method: "turn/completed", params: { sessionId, turn: { id: turnId } } },
          ];
          const late = failure === "malformed with late events";
          const vibe = yield* openFakeVibe((method) => {
            if (method === "turn/interrupt") interruptRequests++;
            if (method === "session/history/list") {
              return { error: { code: "unavailable", message: "History read failed" } };
            }
            if (method !== "session/resume") return undefined;
            resumeAttempts++;
            if (resumeAttempts === 1) {
              return { result: { state: { session: { id: sessionId }, eventId: 5 } } };
            }
            return {
              ...(failure === "rejected"
                ? { error: { code: "conflict", message: "Resume rejected" } }
                : { result: { state: { session: {} } } }),
              notifications: [
                {
                  method: "history/entryAdded",
                  params: {
                    sessionId,
                    eventId: 6,
                    entry: {
                      id: "tracked-answer",
                      type: "message",
                      role: "assistant",
                      turnId,
                      generationStatus: "in_progress",
                      content: [{ type: "text", text: "Tracked" }],
                    },
                  },
                },
                {
                  method: "history/entryUpdated",
                  params: {
                    sessionId: "different-session",
                    eventId: 7,
                    entryId: "tracked-answer",
                    patch: [{ op: "append", path: "/content/0/text", value: " wrong" }],
                  },
                },
                ...(late ? [] : finalNotifications),
              ],
            };
          });
          yield* vibe.notify("turn/started", { turn: { id: turnId } });
          const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");

          const resume = vibe.runtime.resumeThread({ providerThread: vibe.providerThread });
          expect((yield* Effect.flip(resume))._tag).toBe("ProviderAdapterResumeThreadError");
          expect((yield* Effect.flip(resume))._tag).toBe("ProviderAdapterResumeThreadError");
          if (late) {
            for (const { method, params } of finalNotifications) yield* vibe.notify(method, params);
            yield* vibe.send({
              jsonrpc: "2.0",
              id: 500,
              method: "callback/call",
              params: { sessionId, callback: { callbackId: "late", detail: { kind: "approval" } } },
            });
            expect((yield* Queue.take(vibe.responses))["result"]).toEqual({
              callbackId: "late",
              accepted: false,
            });
          }
          yield* vibe.runtime.interruptTurn({
            providerThread: vibe.providerThread,
            providerTurnId: providerTurn.id,
          });
          expect(interruptRequests).toBe(0);

          expect((yield* vibe.takeEvent("message.updated")).message.text).toBe("Tracked");
          expect((yield* vibe.takeEvent("message.updated")).message.text).toBe("Tracked answer");
          expect((yield* vibe.takeEvent("message.updated")).message).toMatchObject({
            text: "Tracked answer",
            streaming: false,
          });
          expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
            status: "completed",
            providerTurnId: providerTurn.id,
          });
        }).pipe(Effect.provide(layerTest)),
      ),
  );

  it.effect("keeps snapshot and live turns in order across resume and rewind", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const message = (id: string, role: string, turnId: string, text: string, at: number) => ({
          id,
          type: "message",
          role,
          turnId,
          content: [{ type: "text", text }],
          generationStatus: "completed",
          createdAt: at,
          updatedAt: at,
        });
        const turn = (id: string, at: number) => ({
          id,
          sessionId: "native-session",
          status: "completed",
          startedAt: at,
          completedAt: at + 50,
        });
        // Vibe pages newest-first; `nextCursor` names the older page.
        const pages: Record<string, Record<string, FakeReply>> = {
          "session/history/list": {
            "": {
              result: {
                items: [
                  message("u2", "user", "t2", "second", 2000),
                  message("a2", "assistant", "t2", "two", 2100),
                ],
                nextCursor: "u2",
              },
            },
            u2: {
              result: {
                items: [
                  message("s1", "system", "t1", "internal instructions", 900),
                  message("u1", "user", "t1", "first", 1000),
                  message("a1", "assistant", "t1", "one", 1100),
                ],
                nextCursor: null,
              },
            },
          },
        };
        const session = { id: "native-session" };
        let rewound = false;
        let resumeAttempt = 0;
        let resuming = false;
        const vibe = yield* openFakeVibe((method, params) => {
          if (method === "session/resume") {
            resumeAttempt++;
            resuming = true;
            return {
              result: {
                state: {
                  session,
                  eventId: 10,
                  history: [message("a2", "assistant", "t2", "two", 2100)],
                },
              },
            };
          }
          if (method === "session/rewind") {
            expect(params).toEqual({ sessionId: "native-session", entryId: "u2", inplace: true });
            rewound = true;
            return { result: {} };
          }
          if (rewound && (method === "session/read" || method === "session/history/list")) {
            return { error: { code: "unavailable", message: "read failed after rewind" } };
          }
          if (method === "session/read") {
            return {
              result: {
                state: { session, turns: [{ ...turn("t2", 2000), status: "interrupted" }] },
              },
            };
          }
          const cursor = (params["page"] as { cursor?: string } | undefined)?.cursor ?? "";
          const history = pages[method];
          if (!history) return undefined;
          if (rewound) return history["u2"];
          if (resuming && cursor === "") {
            resuming = false;
            const recovered = `recovered-${resumeAttempt}`;
            const callback = {
              id: 500 + resumeAttempt,
              method: "callback/call",
              params: {
                callback: {
                  callbackId: recovered,
                  sessionId: "native-session",
                  turnId: recovered,
                  detail: { kind: "approval" },
                },
              },
            };
            if (resumeAttempt === 1) {
              return {
                error: { code: "unavailable", message: "history failed after callback" },
                notifications: [callback],
              };
            }
            return {
              result: {
                items: [
                  message("u2", "user", "t2", "second", 2000),
                  message(
                    "a2",
                    "assistant",
                    "t2",
                    resumeAttempt === 2 ? "two" : "two continued",
                    2100,
                  ),
                ],
                nextCursor: "u2",
              },
              notifications: [
                {
                  method: "turn/started",
                  params: { sessionId: "native-session", turn: { id: recovered } },
                },
                callback,
                {
                  method: "history/entryUpdated",
                  params: {
                    sessionId: "native-session",
                    eventId: 9,
                    entryId: "a2",
                    patch: [{ op: "append", path: "/content/0/text", value: " already included" }],
                  },
                },
                {
                  method: "history/entryUpdated",
                  params: {
                    sessionId: "native-session",
                    eventId: 11,
                    entryId: "a2",
                    patch: [{ op: "append", path: "/content/0/text", value: " continued" }],
                  },
                },
              ],
            };
          }
          return history[cursor];
        });

        const {
          runtime,
          providerThread,
          threadId,
          modelSelection,
          runtimePolicy,
          notify,
          takeEvent,
        } = vibe;
        const snapshot = yield* runtime.readThreadSnapshot({ providerThread });
        expect(
          snapshot.messages.map((entry) => [entry.createdBy, entry.text, millis(entry.createdAt)]),
        ).toEqual([
          ["user", "first", 1000],
          ["agent", "one", 1100],
          ["user", "second", 2000],
          ["agent", "two", 2100],
        ]);
        const resume = {
          threadId,
          modelSelection,
          runtimePolicy,
          existingProviderThread: providerThread,
        };
        expect((yield* Effect.flip(runtime.ensureThread(resume)))._tag).toBe(
          "ProviderAdapterEnsureThreadError",
        );
        expect(yield* Queue.take(vibe.responses)).toMatchObject({
          id: 501,
          result: { callbackId: "recovered-1", accepted: true },
        });
        expect(yield* vibe.takeRequest("callback/result")).toEqual({
          sessionId: "native-session",
          result: {
            callbackId: "recovered-1",
            output: { type: "approval", decision: { type: "cancel_turn" } },
          },
        });

        yield* vibe.send({
          jsonrpc: "2.0",
          id: 599,
          method: "callback/call",
          params: {
            callback: {
              callbackId: "late-approval",
              sessionId: "native-session",
              detail: { kind: "approval" },
            },
          },
        });
        expect(yield* Queue.take(vibe.responses)).toMatchObject({
          id: 599,
          result: { callbackId: "late-approval", accepted: false },
        });

        for (const attempt of [2, 3]) {
          const nativeTurnId = `recovered-${attempt}`;
          yield* runtime.ensureThread(resume);
          const recovered = yield* takeEvent("provider_turn.updated");
          expect(recovered.providerTurn).toMatchObject({
            nativeTurnRef: { nativeId: nativeTurnId },
            ordinal: 3,
            status: "running",
          });
          expect(yield* Queue.take(vibe.responses)).toMatchObject({
            id: 500 + attempt,
            result: { callbackId: nativeTurnId, accepted: true },
          });
          expect(yield* takeEvent("runtime_request.updated")).toMatchObject({
            runtimeRequest: {
              providerTurnId: recovered.providerTurn.id,
              nodeId: recovered.providerTurn.nodeId,
            },
          });
          expect(yield* takeEvent("message.updated")).toMatchObject({
            message: { text: "two continued" },
          });
          yield* runtime.interruptTurn({
            providerThread,
            providerTurnId: recovered.providerTurn.id,
          });
          expect(yield* vibe.takeRequest("turn/interrupt")).toMatchObject({
            expectedTurnId: nativeTurnId,
          });
          yield* notify("turn/started", { turn: { id: nativeTurnId } });
          yield* notify("turn/interrupted", { turn: { id: nativeTurnId } });
          expect((yield* takeEvent("provider_turn.updated")).providerTurn).toMatchObject({
            ordinal: 3,
            status: "interrupted",
          });
        }

        const providerTurn = checkpointTurn(providerThread, "t1", 1);
        const rewoundSnapshot = yield* runtime.rollbackThread({
          providerThread,
          providerThreadTurns: [providerTurn, checkpointTurn(providerThread, "t2", 2)],
          target: {
            type: "provider_turn",
            providerTurn,
            appRunOrdinal: 1,
            checkpointId: CheckpointId.make("rewind"),
          },
        });
        expect(rewoundSnapshot.messages.map((entry) => entry.text)).toEqual(["first", "one"]);
        // The rewound turn is gone, so a late context report must not bring it back.
        yield* notify("session/statsUpdated", { contextWindow: 10, stats: { contextTokens: 5 } });
        yield* notify("turn/started", { turn: { id: "t4" } });
        expect((yield* takeEvent("provider_turn.updated")).providerTurn.ordinal).toBe(2);
      }).pipe(Effect.provide(layerTest)),
    ),
  );
});
