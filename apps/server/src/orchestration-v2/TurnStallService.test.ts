import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderTurnId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2Run,
  OrchestrationV2TurnItem,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { ServerSettingsService, layerTest as layerSettings } from "../serverSettings.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import { EventSinkV2 } from "./EventSink.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import { layerFromAdapters } from "./ProviderAdapterRegistry.ts";
import * as TurnStallService from "./TurnStallService.ts";

const threadId = ThreadId.make("thread:turn-stall");
const instanceId = ProviderInstanceId.make("vibe");
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("vibe"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("The replay supplies the turn events"),
} as ProviderAdapter.ProviderAdapter["Service"];

const layerTest = Layer.merge(
  ProviderReplayHarness.layerWithRegistry({ name: "turn-stall" }, layerFromAdapters([adapter]), {
    runEffectWorker: false,
  }),
  layerSettings(),
);

type ReplayItem = Extract<
  OrchestrationV2TurnItem,
  {
    type:
      | "reasoning"
      | "assistant_message"
      | "command_execution"
      | "dynamic_tool"
      | "file_change"
      | "compaction"
      | "approval_request"
      | "subagent";
  }
>;

type ItemContent = {
  [Item in ReplayItem as Item["type"]]: Omit<
    Item,
    | "id"
    | "threadId"
    | "runId"
    | "nodeId"
    | "providerThreadId"
    | "providerTurnId"
    | "nativeItemRef"
    | "parentItemId"
    | "ordinal"
    | "title"
    | "startedAt"
    | "completedAt"
    | "updatedAt"
  >;
}[ReplayItem["type"]];

const makeReplay = Effect.gen(function* () {
  const orchestrator = yield* OrchestratorV2;
  const sink = yield* EventSinkV2;
  const store = yield* ProjectionStoreV2;
  yield* TestClock.setTime(Date.parse("2026-12-31T14:33:00Z"));
  yield* orchestrator.dispatch({
    type: "thread.create",
    commandId: CommandId.make("create-turn-stall"),
    threadId,
    projectId: ProjectId.make("project:turn-stall"),
    title: "AnimalKaiser",
    modelSelection: { instanceId, model: "deepseek-v4-1-flash-1017" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });
  yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make("start-turn-stall"),
    threadId,
    messageId: MessageId.make("message:turn-stall"),
    text: "Continue",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "user",
    creationSource: "web",
  });
  const run = (yield* store.getThreadRecords(threadId, ["runs"])).runs[0]!;
  const service = yield* TurnStallService.make;
  const start = service.start().pipe(Effect.andThen(TestClock.adjust(0)));
  let sequencing = 0;
  const setStatus = (status: OrchestrationV2Run["status"]) =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      yield* sink.write({
        events: [
          {
            id: EventId.make(`event:stall-replay:${++sequencing}`),
            type: "run.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: { ...run, status, startedAt: now },
          },
        ],
      });
    });
  const item = (name: string, content: ItemContent) =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const ordinal = ++sequencing;
      yield* sink.write({
        events: [
          {
            id: EventId.make(`event:stall-replay:${ordinal}`),
            type: "turn-item.updated",
            threadId,
            runId: run.id,
            occurredAt: now,
            payload: {
              id: TurnItemId.make(`stall-replay:${name}`),
              threadId,
              runId: run.id,
              nodeId: run.rootNodeId,
              providerThreadId: run.providerThreadId,
              providerTurnId: ProviderTurnId.make("provider-turn:stall-replay"),
              nativeItemRef: null,
              parentItemId: null,
              ordinal,
              title: null,
              startedAt: now,
              completedAt: content.status === "completed" ? now : null,
              updatedAt: now,
              ...content,
            },
          },
        ],
      });
    });
  const reasoning = (repeated = 1) =>
    item("reasoning", {
      type: "reasoning",
      text: "Let me do it. ".repeat(repeated),
      status: "running",
      streaming: true,
    });
  const actions = store
    .getThreadRecords(threadId, ["turnItems"], {
      turnItemRunId: run.id,
      turnItemTypes: ["system_notice", "run_interrupt_request"],
    })
    .pipe(
      Effect.map(({ turnItems }) =>
        turnItems.map((item) =>
          item.type === "system_notice" || item.type === "run_interrupt_request"
            ? { type: item.type, message: item.message }
            : { type: item.type },
        ),
      ),
    );
  return { start, run, setStatus, item, reasoning, actions };
});

describe("TurnStallService", () => {
  it.effect("warns then interrupts a Vibe turn with repeated reasoning and no progress", () =>
    Effect.gen(function* () {
      const replay = yield* makeReplay;
      yield* replay.start;
      yield* replay.setStatus("running");
      for (const repetitions of [1, 4, 7, 11, 14]) {
        yield* replay.reasoning(repetitions);
        yield* TestClock.adjust("1 minute");
      }
      yield* TestClock.adjust("3 minutes");
      expect(yield* replay.actions).toEqual([
        {
          type: "system_notice",
          message:
            "No progress for 8m. No tool call or assistant message has been recorded. T3 Code will interrupt this turn if it stays idle.",
        },
      ]);
      yield* TestClock.adjust("3 minutes");
      yield* replay.reasoning(20);
      expect(yield* replay.actions).toHaveLength(1);
      yield* TestClock.adjust("1 minute");
      expect(yield* replay.actions).toMatchObject([
        { type: "system_notice" },
        {
          type: "run_interrupt_request",
          message:
            "Turn interrupted. No progress for 12m. No tool call or assistant message has been recorded.",
        },
      ]);
      const store = yield* ProjectionStoreV2;
      expect((yield* store.getRun(threadId, replay.run.id))?.status).toBe("interrupted");
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect(
    "starts a fresh idle window after an assistant message and reports the last progress",
    () =>
      Effect.gen(function* () {
        const replay = yield* makeReplay;
        const settings = yield* ServerSettingsService;
        yield* settings.updateSettings({
          turnStall: { warnAfterMinutes: 1, interruptAfterMinutes: 2 },
        });
        yield* replay.start;
        yield* replay.setStatus("running");
        yield* replay.reasoning();
        yield* TestClock.adjust("1 minute");
        expect(yield* replay.actions).toHaveLength(1);
        yield* replay.item("assistant", {
          type: "assistant_message",
          messageId: MessageId.make("assistant"),
          text: "I found the issue.",
          status: "completed",
          streaming: false,
        });
        yield* TestClock.adjust("1 minute");
        expect(yield* replay.actions).toMatchObject([
          { type: "system_notice" },
          {
            type: "system_notice",
            message: expect.stringMatching(
              /No progress for 1m\. Last progress was assistant_message at \d{1,2}:\d{2}\./,
            ),
          },
        ]);
        yield* TestClock.adjust("1 minute");
        expect(yield* replay.actions).toMatchObject([
          { type: "system_notice" },
          { type: "system_notice" },
          {
            type: "run_interrupt_request",
            message: expect.stringMatching(
              /No progress for 2m\. Last progress was assistant_message at \d{1,2}:\d{2}\./,
            ),
          },
        ]);
      }).pipe(Effect.provide(layerTest)),
  );

  it.effect.each([
    { type: "command_execution", input: "build" },
    { type: "dynamic_tool", toolName: "test", input: {} },
    { type: "file_change", fileName: "example.ts" },
    { type: "compaction", driver: adapter.driver },
    {
      type: "approval_request",
      requestId: RuntimeRequestId.make("stall-approval"),
      requestKind: "command",
    },
    {
      type: "subagent",
      subagentId: NodeId.make("test-worker"),
      origin: "provider_native",
      driver: adapter.driver,
      providerInstanceId: instanceId,
      childThreadId: null,
      prompt: "Build",
      result: null,
    },
  ] as const)("suspends the timers while $type is active", (work) =>
    Effect.gen(function* () {
      const replay = yield* makeReplay;
      yield* replay.start;
      yield* replay.setStatus("running");
      yield* replay.reasoning();
      yield* TestClock.adjust("4 minutes");
      yield* replay.item("in-flight", {
        ...work,
        status: work.type === "approval_request" ? "waiting" : "running",
      });
      yield* TestClock.adjust("20 minutes");
      expect(yield* replay.actions).toEqual([]);
      yield* replay.item("in-flight", { ...work, status: "completed" });
      yield* TestClock.adjust("4 minutes");
      expect(yield* replay.actions).toEqual([]);
      yield* TestClock.adjust("4 minutes");
      expect(yield* replay.actions).toMatchObject([{ type: "system_notice" }]);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("suspends the timers while waiting for the user and cancels them on completion", () =>
    Effect.gen(function* () {
      const replay = yield* makeReplay;
      yield* replay.start;
      yield* replay.setStatus("running");
      yield* replay.reasoning();
      yield* TestClock.adjust("4 minutes");
      yield* replay.setStatus("waiting");
      yield* TestClock.adjust("20 minutes");
      expect(yield* replay.actions).toEqual([]);
      yield* replay.setStatus("running");
      yield* TestClock.adjust("4 minutes");
      expect(yield* replay.actions).toEqual([]);
      yield* TestClock.adjust("4 minutes");
      expect(yield* replay.actions).toHaveLength(1);
      yield* replay.setStatus("completed");
      yield* TestClock.adjust("20 minutes");
      expect(yield* replay.actions).toHaveLength(1);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("leaves a silent provider alone and discards pending timers at server restart", () =>
    Effect.gen(function* () {
      const replay = yield* makeReplay;
      yield* Effect.scoped(
        Effect.gen(function* () {
          yield* replay.start;
          yield* replay.setStatus("running");
          yield* TestClock.adjust("20 minutes");
          expect(yield* replay.actions).toEqual([]);
          yield* replay.reasoning();
          yield* TestClock.adjust("4 minutes");
        }),
      );
      yield* replay.start;
      yield* replay.reasoning(4);
      yield* TestClock.adjust("20 minutes");
      expect(yield* replay.actions).toEqual([]);
    }).pipe(Effect.provide(layerTest)),
  );

  it.effect("discards a stale warning and interrupt when progress was already committed", () =>
    Effect.gen(function* () {
      const replay = yield* makeReplay;
      const orchestrator = yield* OrchestratorV2;
      yield* replay.setStatus("running");
      const idleSince = DateTime.toEpochMillis(yield* DateTime.now);
      yield* TestClock.adjust("12 minutes");
      yield* replay.item("tool", { type: "command_execution", input: "test", status: "completed" });
      const target = {
        threadId,
        runId: replay.run.id,
        stall: { idleSince, attemptId: replay.run.activeAttemptId },
      };
      yield* orchestrator.dispatch({
        ...target,
        type: "run.stall-warning",
        commandId: CommandId.make("stale-warning"),
        message: "No progress for 5m.",
      });
      yield* orchestrator.dispatch({
        ...target,
        type: "run.interrupt",
        commandId: CommandId.make("stale-interrupt"),
        reason: "No progress for 12m.",
      });
      expect(yield* replay.actions).toEqual([]);
      const store = yield* ProjectionStoreV2;
      expect((yield* store.getRun(threadId, replay.run.id))?.status).toBe("running");
    }).pipe(Effect.provide(layerTest)),
  );
});
