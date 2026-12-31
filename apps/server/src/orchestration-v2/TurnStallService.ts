import {
  CommandId,
  type RunAttemptId,
  type RunId,
  type ThreadId,
  type TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts/orchestrationV2";
import { resolveTurnStall } from "@t3tools/contracts/settings";
import { createMessageTimeFormatter } from "@t3tools/shared/messageTimestamp";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FiberMap from "effect/FiberMap";
import * as Stream from "effect/Stream";

import { forkParked } from "../serverActivation.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { OrchestratorV2 } from "./Orchestrator.ts";
import { blocksStallTimer, isTurnProgress, type TurnProgressKind } from "./TurnStall.ts";

interface WatchedRun {
  readonly attemptId: RunAttemptId | null;
  readonly blockingItems: Set<TurnItemId>;
  running: boolean;
  stopping: boolean;
  sawProviderOutput: boolean;
  idleSince?: number | undefined;
  lastProgress?: { readonly kind: TurnProgressKind; readonly at: DateTime.Utc };
}

const formatTime = createMessageTimeFormatter(true);

function describeStall(run: WatchedRun, now: number, idleSince: number): string {
  const seconds = Math.floor((now - idleSince) / 1_000);
  const minutes = Math.floor(seconds / 60);
  const remainder = seconds % 60;
  const elapsed = minutes === 0 ? `${seconds}s` : `${minutes}m${remainder ? ` ${remainder}s` : ""}`;
  const last = run.lastProgress;
  return last === undefined
    ? `No progress for ${elapsed}. No tool call or assistant message has been recorded.`
    : `No progress for ${elapsed}. Last progress was ${last.kind} at ${formatTime(DateTime.formatIso(last.at), now)}.`;
}

export const make = Effect.gen(function* () {
  const orchestrator = yield* OrchestratorV2;
  const settings = yield* ServerSettingsService;

  const start = Effect.fn("TurnStallService.start")(function* () {
    const runs = new Map<RunId, WatchedRun>();
    const timers = yield* FiberMap.make<RunId>();

    const watch = Effect.fn("TurnStallService.watch")(function* (
      threadId: ThreadId,
      runId: RunId,
      run: WatchedRun,
    ) {
      const { warnAfterMs, interruptAfterMs } = yield* settings.getSettings.pipe(
        Effect.map((current) => resolveTurnStall(current.turnStall)),
        Effect.orElseSucceed(() => resolveTurnStall()),
      );
      let warnedSince: number | undefined;
      // Streamed messages move the deadline without allocating a new fiber for each delta.
      while (run.idleSince !== undefined) {
        const idleSince = run.idleSince;
        const warned = warnedSince === idleSince;
        const deadline = idleSince + (warned ? interruptAfterMs : warnAfterMs);
        const now = yield* Clock.currentTimeMillis;
        if (now < deadline) {
          yield* Effect.sleep(deadline - now);
          continue;
        }
        const message = describeStall(run, now, idleSince);
        const stall = { idleSince, attemptId: run.attemptId };
        if (warned) {
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make(`server:stall-interrupt:${runId}:${idleSince}`),
            threadId,
            runId,
            reason: `Turn interrupted. ${message}`,
            stall,
          });
          if (run.idleSince === idleSince) return;
        } else {
          warnedSince = idleSince;
          yield* orchestrator
            .dispatch({
              type: "run.stall-warning",
              commandId: CommandId.make(`server:stall-warning:${runId}:${idleSince}`),
              threadId,
              runId,
              message: `${message} T3 Code will interrupt this turn if it stays idle.`,
              stall,
            })
            .pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Could not record turn stall warning", { runId, cause }),
              ),
            );
        }
      }
    });

    const observe = Effect.fn("TurnStallService.observe")(function* (
      event: OrchestrationV2DomainEvent,
    ) {
      let runId: RunId;
      let madeProgress = false;
      if (event.type === "run.created" || event.type === "run.updated") {
        const { id, status, activeAttemptId } = event.payload;
        runId = id;
        if (status !== "starting" && status !== "running" && status !== "waiting") {
          runs.delete(runId);
          yield* FiberMap.remove(timers, runId);
          return;
        }
        const previous = runs.get(runId);
        const running = status === "running";
        if (previous?.attemptId === activeAttemptId) {
          if (previous.running === running) return;
          previous.running = running;
        } else {
          yield* FiberMap.remove(timers, runId);
          runs.set(runId, {
            attemptId: activeAttemptId,
            running,
            stopping: false,
            sawProviderOutput: false,
            blockingItems: new Set(),
          });
        }
      } else if (event.type === "turn-item.updated" && event.payload.runId !== null) {
        const item = event.payload;
        runId = event.payload.runId;
        const run = runs.get(runId);
        if (run === undefined || run.stopping) return;
        if (item.type === "run_interrupt_request") {
          run.stopping = true;
        } else {
          const firstOutput = !run.sawProviderOutput;
          if (isTurnProgress(item.type)) {
            run.sawProviderOutput = true;
            run.lastProgress = { kind: item.type, at: item.updatedAt };
            madeProgress = true;
          } else if (item.providerTurnId !== null || item.type === "reasoning") {
            run.sawProviderOutput = true;
          }
          if (blocksStallTimer(item)) {
            if (run.blockingItems.has(item.id)) return;
            run.blockingItems.add(item.id);
          } else if (!run.blockingItems.delete(item.id) && !madeProgress && !firstOutput) {
            return;
          }
        }
      } else {
        return;
      }

      const run = runs.get(runId);
      if (run === undefined) return;
      if (!run.running || run.stopping || !run.sawProviderOutput || run.blockingItems.size > 0) {
        run.idleSince = undefined;
        yield* FiberMap.remove(timers, runId);
        return;
      }
      if (madeProgress || run.idleSince === undefined)
        run.idleSince = yield* Clock.currentTimeMillis;
      yield* FiberMap.run(
        timers,
        runId,
        watch(event.threadId, runId, run).pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not interrupt stalled turn", { runId, cause }),
          ),
        ),
        { onlyIfMissing: true },
      );
    });

    yield* forkParked(
      Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), observe),
    );
  });

  return { start };
});
