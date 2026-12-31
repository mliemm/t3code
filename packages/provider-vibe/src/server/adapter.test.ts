import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  CheckpointId,
  MessageId,
  NodeId,
  ProjectId,
  RunId,
  RunAttemptId,
  ProviderSessionId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ChatAttachmentId } from "@t3tools/contracts/chatAttachment";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import { knownProviderFailureMessage } from "@t3tools/provider-core/server/failure";
import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { VibeSettings } from "../settings.ts";
import { makeVibeAdapter } from "./adapter.ts";
import { makeFakeVibeAppServer, type FakeReplier } from "./fakeVibeAppServer.ts";

const decodeSettings = Schema.decodeSync(VibeSettings);

const layerTest = Layer.mergeAll(
  NodeServices.layer,
  IdAllocator.layer,
  McpProviderSessions.layer,
  TestProviderHost.layer().pipe(Layer.provide(NodeServices.layer)),
).pipe(Layer.provideMerge(NodeCrypto.layerSecureRandom));

const sessionReply = (state: Record<string, unknown> = {}) => ({
  result: { state: { session: { id: "native-session" }, ...state } },
});

const notification = (method: string, params: Record<string, unknown>) => ({
  method,
  params: { sessionId: "native-session", ...params },
});

const approval = (callbackId: string, fields: Record<string, unknown> = {}) => ({
  callbackId,
  ...fields,
  detail: { kind: "approval" },
});

const callbackCall = (id: number, params: Record<string, unknown>) => ({
  id,
  method: "callback/call",
  params,
});

/** Opens an adapter session against an in-memory vibe-app-server speaking line-delimited JSON-RPC. */
const openFakeVibe = Effect.fn("openFakeVibe")(function* (
  reply?: FakeReplier,
  options: {
    readonly environment?: NodeJS.ProcessEnv;
    readonly runtimeMode?: ProviderAdapter.ProviderAdapterRuntimePolicy["runtimeMode"];
    readonly cwd?: string;
    readonly getContextWindow?: (model: string) => number | undefined;
  } = {},
) {
  const { spawner, send, responses, seenRequests, takeRequest } =
    yield* makeFakeVibeAppServer(reply);
  const instanceId = ProviderInstanceId.make("vibe");
  const threadId = ThreadId.make("vibe-thread");
  const modelSelection = { instanceId, model: "mistral-large" };
  const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
    runtimeMode: options.runtimeMode ?? "full-access",
    interactionMode: "default",
    cwd: options.cwd ?? null,
  });

  const adapter = yield* makeVibeAdapter({
    refreshLimits: Effect.undefined,
    instanceId,
    settings: decodeSettings({}),
    environment: options.environment ?? {},
    ...(options.getContextWindow ? { getContextWindow: options.getContextWindow } : {}),
  }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));

  const runtime = yield* adapter.openSession({
    threadId,
    providerSessionId: ProviderSessionId.make("session"),
    modelSelection,
    runtimePolicy,
    promptSuggestions: Effect.succeed(false),
  });
  const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
  yield* runtime.events.pipe(
    Stream.runForEach((event) => Queue.offer(events, event)),
    Effect.forkScoped({ startImmediately: true }),
  );

  const providerThread = yield* runtime.ensureThread({ threadId, modelSelection, runtimePolicy });
  const takeEvent = <T extends ProviderAdapter.ProviderAdapterEvent["type"]>(
    type: T,
    predicate?: (event: Extract<ProviderAdapter.ProviderAdapterEvent, { type: T }>) => boolean,
  ) =>
    Effect.gen(function* () {
      while (true) {
        const event = yield* Queue.take(events);
        if (event.type !== type) continue;
        const typed = event as Extract<ProviderAdapter.ProviderAdapterEvent, { type: T }>;
        if (predicate && !predicate(typed)) continue;
        return typed;
      }
    });
  const notify = (method: string, params: Record<string, unknown>) =>
    send(notification(method, params));
  const turnStarted = (id: string) =>
    notify("turn/started", { turn: { id } }).pipe(
      Effect.andThen(takeEvent("provider_turn.updated")),
    );
  const now = yield* DateTime.now;
  const appThread = {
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
  } satisfies ProviderAdapter.ProviderAdapterTurnInput["appThread"];
  const turnInput = (ordinal: number): ProviderAdapter.ProviderAdapterTurnInput => ({
    threadId,
    providerThread,
    modelSelection,
    runtimePolicy,
    appThread,
    runOrdinal: ordinal,
    providerTurnOrdinal: ordinal,
    runId: RunId.make(`run-${ordinal}`),
    attemptId: RunAttemptId.make(`attempt-${ordinal}`),
    rootNodeId: NodeId.make(`root-${ordinal}`),
    message: {
      messageId: MessageId.make(`message-${ordinal}`),
      text: "Fix this layout",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
    },
  });
  return {
    runtime,
    providerThread,
    threadId,
    runtimePolicy,
    send,
    notify,
    turnStarted,
    turnInput,
    responses,
    seenRequests,
    takeNextEvent: Queue.take(events),
    takeEvent,
    takeRequest,
  };
});

// Built per test: the MCP session registry and the host's temp directory are per-test state.
const describeVibe = it.layer(layerTest, { buildPerTest: true });

describeVibe("Vibe adapter against an in-memory app-server", (it) => {
  it.effect("waits for Vibe to describe images before it accepts a message", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "turn/start" || method === "turn/steer" ? { hang: true } : undefined,
      );
      const answerLate = Effect.fn("answerLate")(function* <E>(
        call: Fiber.Fiber<unknown, E>,
        method: string,
        result: unknown,
      ) {
        yield* vibe.takeRequest(method);
        yield* TestClock.adjust("30 seconds");
        expect(call.pollUnsafe()).toBeUndefined();
        yield* vibe.send({
          id: vibe.seenRequests.find((request) => request.method === method)?.id,
          result,
        });
        yield* Fiber.join(call);
      });
      const host = yield* ProviderHost.ProviderHost;
      const fs = yield* FileSystem.FileSystem;
      const image = {
        type: "image" as const,
        id: ChatAttachmentId.make("photo"),
        name: "photo.png",
        mimeType: "image/png",
        sizeBytes: 3,
      };
      yield* fs.writeFile(host.resolveAttachmentPath(image)!, new Uint8Array([1, 2, 3]));
      const input = vibe.turnInput(1);
      const message = { ...input.message, attachments: [image] };

      const start = yield* vibe.runtime
        .startTurn({ ...input, message })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* answerLate(start, "turn/start", {
        turn: { id: "turn-1", sessionId: "native-session", status: "in_progress" },
      });
      const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");

      const steer = yield* vibe.runtime
        .steerTurn({
          threadId: vibe.threadId,
          runId: input.runId,
          providerThread: vibe.providerThread,
          providerTurnId: providerTurn.id,
          message: { ...message, messageId: MessageId.make("steer") },
        })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* answerLate(steer, "turn/steer", { accepted: true });
    }),
  );

  it.effect("shows that a manual compaction failed", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "session/compact"
          ? { error: { code: "compaction_failed", message: "Context compaction failed" } }
          : undefined,
      );
      yield* vibe.runtime.compactThread!(vibe.turnInput(1));
      const running = (yield* vibe.takeEvent("turn_item.updated")).turnItem;
      expect(running).toMatchObject({ type: "compaction", status: "running" });
      const ended = (yield* vibe.takeEvent("turn_item.updated")).turnItem;
      expect(ended).toMatchObject({ id: running.id, type: "compaction", status: "failed" });
      expect(ended.completedAt).not.toBeNull();
    }),
  );

  it.effect.each([
    ["model_unauthorized", { reason: "rejected" }, "console.mistral.ai/api-keys"],
    ["model_billing_denied", { httpStatus: 402 }, "organization/billing"],
    ["model_stream_failed", { httpStatus: 503 }, "HTTP 503"],
  ] as const)("says why a manual compaction failed (%s)", ([reason, details, message]) =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "session/compact"
          ? {
              error: {
                code: "compaction_failed",
                message: `Context compaction failed: ${reason}`,
                data: { reason, details },
              },
            }
          : undefined,
      );
      yield* vibe.runtime.compactThread!(vibe.turnInput(1));
      expect(yield* vibe.takeEvent("turn.terminal")).toMatchObject({
        status: "failed",
        failure: { message: expect.stringContaining(message) },
      });
    }),
  );

  it.effect("publishes a question card, returns the answer, and resolves the card", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe();
      const { runtime, takeEvent, takeRequest } = vibe;
      yield* vibe.turnStarted("question-turn");

      yield* vibe.send(
        callbackCall(100, {
          callback: {
            callbackId: "native-question",
            detail: {
              kind: "user_input",
              request: {
                questions: [
                  { question: "Ready?", options: [{ label: "Yes" }, { label: "Later" }] },
                ],
              },
            },
          },
        }),
      );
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
      expect(yield* vibe.takeNextEvent).toMatchObject({
        type: "turn_item.updated",
        turnItem: { id: card.turnItem.id, status: "completed" },
      });
      expect(yield* vibe.takeNextEvent).toMatchObject({
        type: "runtime_request.updated",
        runtimeRequest: {
          id: pending.runtimeRequest.id,
          kind: "user_input",
          status: "resolved",
          createdAt: pending.runtimeRequest.createdAt,
        },
      });
    }),
  );

  it.effect("answers a registered child session's approval through that session", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "session/resume" ? sessionReply({ childSessions: [] }) : undefined,
      );
      yield* vibe.turnStarted("parent-turn");
      yield* vibe.notify("session/childSessionUpdated", {
        childSession: { id: "child-session", status: { type: "blocked" } },
      });
      yield* vibe.send(
        callbackCall(100, {
          callback: approval("child-approval", {
            sessionId: "child-session",
            turnId: "child-turn",
          }),
        }),
      );
      expect((yield* Queue.take(vibe.responses))["result"]).toEqual({
        callbackId: "child-approval",
        accepted: true,
      });
      const { runtimeRequest } = yield* vibe.takeEvent("runtime_request.updated");
      expect(runtimeRequest.providerTurnId).toBeNull();
      yield* vibe.notify("turn/completed", { turn: { id: "parent-turn" } });
      yield* vibe.takeEvent("turn.terminal");
      yield* vibe.runtime.respondToRuntimeRequest({
        requestId: runtimeRequest.id,
        decision: "accept",
      });
      expect(yield* vibe.takeRequest("callback/result")).toMatchObject({
        sessionId: "child-session",
        result: {
          callbackId: "child-approval",
          output: { type: "approval", decision: { type: "approve" } },
        },
      });
      expect((yield* vibe.takeEvent("runtime_request.updated")).runtimeRequest.status).toBe(
        "resolved",
      );
      expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(true);
      expect(vibe.runtime.backgroundTasksEndWithProcess).toBe(true);
      yield* vibe.runtime.resumeThread({ providerThread: vibe.providerThread });
      expect(yield* vibe.runtime.hasPendingBackgroundWork!).toBe(false);
    }),
  );

  it.effect("requires Vibe to confirm Full Access", () =>
    Effect.gen(function* () {
      const error = yield* Effect.flip(
        openFakeVibe((method) =>
          method === "runtime/read"
            ? { result: { runtime: { bypassToolPermissions: false } } }
            : undefined,
        ),
      );
      expect(knownProviderFailureMessage(error)).toContain(
        "Vibe kept its approval prompts enabled",
      );
    }),
  );

  it.effect("refuses a mode that Vibe's own settings overrule and keeps the conversation", () =>
    Effect.gen(function* () {
      let overruled = false;
      const vibe = yield* openFakeVibe((method) =>
        method === "runtime/read" && overruled
          ? {
              result: {
                runtime: { bypassToolPermissions: true, activeApprovalPolicy: { name: "ask" } },
              },
            }
          : undefined,
      );
      const { providerThread } = vibe;
      const runtimePolicy = { ...vibe.runtimePolicy, runtimeMode: "approval-required" as const };
      overruled = true;
      expect(
        yield* Effect.flip(vibe.runtime.resumeThread({ providerThread, runtimePolicy })),
      ).toMatchObject({
        _tag: "ProviderAdapterThreadInUseError",
        detail: expect.stringContaining("bypass_tool_permissions"),
      });
      overruled = false;
      yield* vibe.runtime.resumeThread({ providerThread, runtimePolicy });
    }),
  );

  it.effect.each([
    {
      name: "a tool rule skips approvals",
      tools: { bash: { permission: "always" } },
      reason: "tools.bash.permission",
    },
    {
      name: "an allowlist rule covers the whole disk",
      tools: { bash: { allowlist: ["*"] } },
      reason: "tools.bash.allowlist",
    },
    {
      name: "an extra allowlist rule covers the whole disk",
      tools: { edit: { allowlist_extra: ["*.md"] } },
      reason: "tools.edit.allowlist_extra",
    },
  ])("refuses a mode when $name", ({ tools, reason }) =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "config/effective/read" ? { result: { config: { tools } } } : undefined,
      );
      const runtimePolicy = { ...vibe.runtimePolicy, runtimeMode: "approval-required" as const };
      expect(
        yield* Effect.flip(
          vibe.runtime.resumeThread({ providerThread: vibe.providerThread, runtimePolicy }),
        ),
      ).toMatchObject({
        _tag: "ProviderAdapterThreadInUseError",
        detail: expect.stringContaining(reason),
      });
    }),
  );

  it.effect("runs a turn when every tool rule is bounded", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "config/effective/read"
          ? {
              result: {
                config: {
                  tools: {
                    bash: { allowlist: ["ls /tmp", "[[ -f x ]]"] },
                    edit: { allowlist: ["/home/me/project/docs/*"] },
                    web_fetch: { allowlist: ["*"] },
                  },
                },
              },
            }
          : undefined,
      );
      const runtimePolicy = { ...vibe.runtimePolicy, runtimeMode: "approval-required" as const };
      yield* vibe.runtime.resumeThread({ providerThread: vibe.providerThread, runtimePolicy });
      yield* vibe.runtime.startTurn({ ...vibe.turnInput(1), runtimePolicy });
      expect(yield* vibe.takeRequest("turn/start")).toBeDefined();
    }),
  );

  it.effect("refuses a mode when it cannot read the tool rules", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "config/effective/read"
          ? { error: { code: "method_not_found", message: "Unknown method." } }
          : undefined,
      );
      const runtimePolicy = { ...vibe.runtimePolicy, runtimeMode: "approval-required" as const };
      expect(
        yield* Effect.flip(
          vibe.runtime.resumeThread({ providerThread: vibe.providerThread, runtimePolicy }),
        ),
      ).toMatchObject({
        _tag: "ProviderAdapterThreadInUseError",
        detail: expect.stringContaining("could not read your Vibe tool settings"),
      });
    }),
  );

  it.effect("reloads Vibe's settings only after an edit", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const home = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
      yield* fs.writeFileString(path.join(home, "config.toml"), "rules");
      const vibe = yield* openFakeVibe(undefined, {
        environment: { VIBE_HOME: home },
        runtimeMode: "approval-required",
      });
      yield* vibe.runtime.startTurn(vibe.turnInput(1));
      expect(vibe.seenRequests.map((request) => request.method)).not.toContain("config/reload");
      yield* vibe.notify("turn/completed", { turn: { id: "turn-1", status: "completed" } });
      yield* vibe.takeEvent("turn.terminal");
      // Vibe applies edited tool rules at once but keeps reporting the ones it loaded.
      yield* fs.writeFileString(path.join(home, "config.toml"), "rules-edited");
      yield* vibe.runtime.startTurn(vibe.turnInput(2));
      expect(vibe.seenRequests.map((request) => request.method)).toContain("config/reload");
    }),
  );

  it.effect("settles a steer once Vibe reads it and resends one it never read", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe();
      const start = Effect.fnUntraced(function* (ordinal: number, messageId?: MessageId) {
        const input = vibe.turnInput(ordinal);
        yield* vibe.runtime.startTurn(
          messageId ? { ...input, message: { ...input.message, messageId } } : input,
        );
        const { providerTurn } = yield* vibe.takeEvent("provider_turn.updated");
        const steer = (id: string) =>
          vibe.runtime.steerTurn({
            threadId: vibe.threadId,
            runId: input.runId,
            providerThread: vibe.providerThread,
            providerTurnId: providerTurn.id,
            message: { ...input.message, messageId: MessageId.make(id) },
          });
        const report = (method: string, inputEntryId: string) =>
          vibe.notify(method, { turn: { id: `turn-${ordinal}`, inputEntryId } });
        return { steer, report };
      });
      const settledUntilTerminal = Effect.gen(function* () {
        const settled: unknown[] = [];
        while (true) {
          const event = yield* vibe.takeNextEvent;
          if (event.type === "steer.updated")
            settled.push([event.messageId, event.status, event.atPromptStart]);
          if (event.type === "turn.terminal") return settled;
        }
      });

      const first = yield* start(1);
      yield* first.steer("one");
      yield* first.steer("two");
      yield* first.steer("three");
      yield* first.report("turn/started", "message-1");
      // Vibe names only the latest of the steers it read together.
      yield* first.report("turn/started", "two");
      yield* first.report("turn/completed", "two");
      expect(yield* settledUntilTerminal).toEqual([
        ["one", "completed", true],
        ["two", "completed", true],
        ["three", "completed", undefined],
      ]);

      const second = yield* start(2);
      yield* second.steer("unread");
      yield* second.report("turn/interrupted", "message-2");
      expect(yield* settledUntilTerminal).toEqual([]);

      // Vibe refuses a prompt that reuses the id of a steer it still holds.
      yield* start(3, MessageId.make("unread"));
      const prompts = vibe.seenRequests.filter(({ method }) => method === "turn/start");
      expect(prompts.map(({ params }) => params["clientUserMessageId"])).toEqual([
        "message-1",
        "message-2",
        undefined,
      ]);
    }),
  );
  it.effect("fails a turn Vibe completed with a stated reason", () =>
    Effect.gen(function* () {
      for (const [reason, expected] of [
        [{ skipReason: "" }, "skipped"],
        [{ rejectReason: "policy refused output" }, "policy refused output"],
        [{ stopReason: "length" }, "truncated"],
        [{ stopReason: "limit" }, "limit"],
      ] as const) {
        const vibe = yield* openFakeVibe();
        yield* vibe.runtime.startTurn(vibe.turnInput(1));
        yield* vibe.takeEvent("provider_turn.updated");
        yield* vibe.notify("turn/started", { turn: { id: "turn-1" } });
        yield* vibe.notify("turn/completed", {
          turn: { id: "turn-1", status: "completed", ...reason },
        });
        const terminal = yield* vibe.takeEvent("turn.terminal");
        expect(terminal.status).toBe("failed");
        expect(terminal.failure?.message).toContain(expected);
      }
    }),
  );
  it.effect("keeps an interrupted reply in the snapshot and drops a superseded draft", () =>
    Effect.gen(function* () {
      const entry = (id: string, cause: string, text: string) => ({
        id,
        sessionId: "native-session",
        type: "message",
        role: "assistant",
        generationStatus: "completed",
        outcome: { type: "discarded", cause },
        content: [{ type: "text", text }],
      });
      const vibe = yield* openFakeVibe((method) =>
        method === "session/history/list"
          ? {
              result: {
                items: [
                  entry("interrupted", "interrupt", "First paragraph"),
                  entry("draft", "retry", "Superseded draft"),
                ],
              },
            }
          : undefined,
      );
      const snapshot = yield* vibe.runtime.readThreadSnapshot({
        providerThread: vibe.providerThread,
      });
      expect(snapshot.messages.map((message) => message.text)).toEqual(["First paragraph"]);
    }),
  );
  it.effect("refuses a turn when Vibe keeps another model", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "config/model/write"
          ? {
              result: {
                status: "applied",
                runtime: { config: { activeModel: { alias: "other-model", thinking: "off" } } },
              },
            }
          : undefined,
      );
      const failure = yield* Effect.flip(vibe.runtime.startTurn(vibe.turnInput(1)));
      expect(failure).toMatchObject({
        _tag: "ProviderAdapterTurnStartError",
        refusedBeforePrompt: true,
        cause: { detail: expect.stringContaining("other-model") },
      });
    }),
  );
  it.effect("refuses a turn when Vibe keeps another thinking level", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "config/model/write"
          ? {
              result: {
                status: "applied",
                runtime: {
                  config: { activeModel: { alias: "mistral-large", thinking: "off" } },
                },
              },
            }
          : undefined,
      );
      const input = vibe.turnInput(1);
      const failure = yield* Effect.flip(
        vibe.runtime.startTurn({
          ...input,
          modelSelection: {
            ...input.modelSelection,
            options: [{ id: "thinking", value: "high" }],
          },
        }),
      );
      expect(failure).toMatchObject({
        _tag: "ProviderAdapterTurnStartError",
        refusedBeforePrompt: true,
        cause: { detail: expect.stringContaining("thinking level") },
      });
    }),
  );
  it.effect("refuses a rollback while Vibe work is still running", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe();
      yield* vibe.notify("session/snapshot", {
        state: {
          backgroundProcesses: [{ processId: "job", command: "make", status: "running" }],
        },
      });
      yield* vibe.takeEvent(
        "provider_thread.updated",
        (event) => event.providerThread.pendingBackgroundTasks?.length === 1,
      );
      const failure = yield* Effect.flip(
        vibe.runtime.rollbackThread({
          providerThread: vibe.providerThread,
          providerThreadTurns: [],
          target: {
            type: "thread_start",
            checkpointId: CheckpointId.make("checkpoint"),
            appRunOrdinal: 0,
          },
        }),
      );
      expect(failure).toMatchObject({ _tag: "ProviderAdapterRollbackThreadError" });
      expect(vibe.seenRequests.some(({ method }) => method === "session/rewind")).toBe(false);
    }),
  );
  it.effect("answers a model's context window from the catalog", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe(undefined, {
        getContextWindow: (model) => (model === "mistral-large" ? 1_048_576 : undefined),
      });
      const selection = vibe.turnInput(1).modelSelection;
      expect(vibe.runtime.getModelContextWindow?.(selection)).toBe(1_048_576);
      expect(
        vibe.runtime.getModelContextWindow?.({ ...selection, model: "other-model" }),
      ).toBeUndefined();
    }),
  );
  it.effect("moves a fork into the target checkout", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const source = yield* fs.makeTempDirectoryScoped({ prefix: "vibe-fork-source-" });
      const target = yield* fs.makeTempDirectoryScoped({ prefix: "vibe-fork-target-" });
      const vibe = yield* openFakeVibe(undefined, { cwd: source });

      const forked = yield* vibe.runtime.forkThread({
        sourceProviderThread: vibe.providerThread,
        targetThreadId: ThreadId.make("vibe-thread-fork"),
        runtimePolicy: ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          ...vibe.runtimePolicy,
          cwd: target,
        }),
      });

      // Vibe pins a fork to its source's folder, so the adapter has to move it.
      const relocate = vibe.seenRequests.find(({ method }) => method === "session/relocate");
      expect(relocate?.params["cwd"]).toBe(yield* fs.realPath(target));
      expect(forked.nativeThreadRef?.nativeId).toBe("native-session-fork-1");
    }),
  );
  it.effect("closes a Vibe that stops answering while it opens the session", () =>
    Effect.gen(function* () {
      let starts = 0;
      const { spawner, takeRequest, spawnCount } = yield* makeFakeVibeAppServer((method) => {
        if (method !== "session/start") return undefined;
        starts += 1;
        return starts === 1 ? { hang: true } : sessionReply();
      });
      const instanceId = ProviderInstanceId.make("vibe");
      const threadId = ThreadId.make("vibe-thread");
      const modelSelection = { instanceId, model: "mistral-large" };
      const runtimePolicy = ProviderAdapter.ProviderAdapterRuntimePolicy.make({
        runtimeMode: "full-access",
        interactionMode: "default",
        cwd: null,
      });
      const adapter = yield* makeVibeAdapter({
        refreshLimits: Effect.undefined,
        instanceId,
        settings: decodeSettings({}),
        environment: {},
      }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));
      const runtime = yield* adapter.openSession({
        threadId,
        providerSessionId: ProviderSessionId.make("session"),
        modelSelection,
        runtimePolicy,
        promptSuggestions: Effect.succeed(false),
      });

      const first = yield* runtime
        .ensureThread({ threadId, modelSelection, runtimePolicy })
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* takeRequest("session/start");
      yield* TestClock.adjust("30 seconds");
      yield* Fiber.join(first);

      expect(spawnCount()).toBe(1);
      // Left running, the stuck process would fail every later message too.
      const thread = yield* runtime.ensureThread({ threadId, modelSelection, runtimePolicy });
      expect(thread.nativeThreadRef?.nativeId).toBe("native-session");
      expect(spawnCount()).toBe(2);
    }),
  );
  it.effect("says Vibe stopped answering when a resume times out", () =>
    Effect.gen(function* () {
      const vibe = yield* openFakeVibe((method) =>
        method === "session/resume" ? { hang: true } : undefined,
      );
      const resume = yield* vibe.runtime
        .ensureThread({
          threadId: vibe.threadId,
          existingProviderThread: vibe.providerThread,
          modelSelection: vibe.turnInput(1).modelSelection,
          runtimePolicy: vibe.runtimePolicy,
        })
        .pipe(Effect.flip, Effect.forkChild({ startImmediately: true }));
      yield* vibe.takeRequest("session/resume");
      yield* TestClock.adjust("30 seconds");
      const failure = yield* Fiber.join(resume);
      expect(failure).toMatchObject({
        detail: "Vibe stopped answering. Send the message again.",
      });
    }),
  );
});
