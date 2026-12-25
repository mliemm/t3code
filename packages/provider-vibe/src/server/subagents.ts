import type {
  NodeId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
} from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Subagent,
} from "@t3tools/contracts/orchestrationV2";
import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  makeSubagentChildThread,
  subagentThreadTitle,
} from "@t3tools/provider-core/server/subagentProjection";
import type * as DateTime from "effect/DateTime";

import { VIBE_PROVIDER } from "./appServerSupport.ts";

/** The parent turn that shows a subagent; a later turn that reuses the subagent shows it again. */
export interface VibeSubagentRun {
  readonly runId: RunId;
  readonly rootNodeId: NodeId;
  readonly appThread: OrchestrationV2AppThread;
  readonly modelSelection: ModelSelection;
}

export interface VibeSubagent {
  readonly sessionId: string;
  readonly ordinal: number;
  run: VibeSubagentRun;
  providerThreadId: ProviderThreadId;
  providerTurnId: ProviderTurnId;
  status: "running" | "waiting" | "completed" | "failed" | "interrupted";
  name: string | undefined;
  prompt: string;
  /** Its latest reply, which becomes the result once its turn ends. */
  reply: string | null;
  result: string | null;
  startedAt: DateTime.Utc;
  completedAt: DateTime.Utc | null;
  /** The name its thread was last titled with; null until the thread is offered. */
  titledName: string | undefined | null;
  published: string | undefined;
  /** The subagent session's history entries, so their patches can be applied. */
  readonly entries: Map<string, Record<string, unknown>>;
  readonly streaming: Set<string>;
}

export const isVibeSubagentActive = (subagent: VibeSubagent) =>
  subagent.status === "running" || subagent.status === "waiting";

const nativeRef = (nativeId: string) => ({
  driver: VIBE_PROVIDER,
  nativeId,
  strength: "strong" as const,
});

export function vibeSubagentThreadIds(
  derive: IdAllocator.IdAllocatorV2["Service"]["derive"],
  providerInstanceId: ProviderInstanceId,
  sessionId: string,
) {
  return {
    threadId: derive.subagentThread({
      driver: VIBE_PROVIDER,
      providerInstanceId,
      nativeThreadId: sessionId,
    }),
    rootNodeId: derive.nodeFromProviderItem({
      driver: VIBE_PROVIDER,
      nativeItemId: `child:${sessionId}:root`,
    }),
  };
}

/**
 * The subagent's thread, its row on the parent and the parent's timeline card. The thread
 * goes first: the run only takes events of a child thread it has been told about.
 */
export function vibeSubagentEvents(input: {
  readonly subagent: VibeSubagent;
  readonly derive: IdAllocator.IdAllocatorV2["Service"]["derive"];
  readonly providerInstanceId: ProviderInstanceId;
  readonly now: DateTime.Utc;
}): ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> {
  const { subagent, derive, providerInstanceId, now } = input;
  const { run, status, completedAt } = subagent;
  const identity = `subagent:${subagent.sessionId}:${run.runId}`;
  const nodeId = derive.nodeFromProviderItem({ driver: VIBE_PROVIDER, nativeItemId: identity });
  const child = vibeSubagentThreadIds(derive, providerInstanceId, subagent.sessionId);
  const title = subagentThreadTitle({
    parentTitle: run.appThread.title,
    title: subagent.name ?? null,
    prompt: subagent.prompt,
    ordinal: subagent.ordinal,
  });
  const taskRef = nativeRef(subagent.sessionId);
  const record: OrchestrationV2Subagent = {
    id: nodeId,
    threadId: run.appThread.id,
    runId: run.runId,
    parentNodeId: run.rootNodeId,
    origin: "provider_native",
    createdBy: "agent",
    driver: VIBE_PROVIDER,
    providerInstanceId,
    // Vibe lets only the parent send to a subagent, so it has no provider thread of its own.
    providerThreadId: null,
    childThreadId: child.threadId,
    nativeTaskRef: taskRef,
    prompt: subagent.prompt,
    title,
    model: null,
    status,
    result: subagent.result,
    startedAt: subagent.startedAt,
    completedAt,
    updatedAt: now,
  };
  const node = {
    countsForRun: false,
    nativeItemRef: taskRef,
    runtimeRequestId: null,
    checkpointScopeId: null,
    status,
    startedAt: subagent.startedAt,
    completedAt,
  };
  return [
    {
      type: "app_thread.created",
      driver: VIBE_PROVIDER,
      appThread: makeSubagentChildThread({
        parentThread: run.appThread,
        childThreadId: child.threadId,
        parentNodeId: nodeId,
        activeProviderThreadId: null,
        providerInstanceId,
        modelSelection: run.modelSelection,
        title,
        now: subagent.startedAt,
        createdBy: "agent",
        creationSource: "provider",
      }),
      // Retitle only when Vibe names the subagent, so a rename by the user stays.
      ...(subagent.titledName === null || subagent.titledName === subagent.name
        ? { createOnly: true }
        : {}),
    },
    { type: "subagent.updated", driver: VIBE_PROVIDER, subagent: record },
    {
      type: "node.updated",
      driver: VIBE_PROVIDER,
      node: {
        ...node,
        id: child.rootNodeId,
        threadId: child.threadId,
        runId: null,
        parentNodeId: null,
        rootNodeId: child.rootNodeId,
        kind: "root_turn",
        providerThreadId: null,
        providerTurnId: null,
      },
    },
    {
      type: "node.updated",
      driver: VIBE_PROVIDER,
      node: {
        ...node,
        id: nodeId,
        threadId: run.appThread.id,
        runId: run.runId,
        parentNodeId: run.rootNodeId,
        rootNodeId: run.rootNodeId,
        kind: "subagent",
        providerThreadId: subagent.providerThreadId,
        providerTurnId: subagent.providerTurnId,
      },
    },
    {
      type: "turn_item.updated",
      driver: VIBE_PROVIDER,
      turnItem: {
        id: derive.turnItemFromProviderItem({ driver: VIBE_PROVIDER, nativeItemId: identity }),
        threadId: run.appThread.id,
        runId: run.runId,
        nodeId,
        providerThreadId: subagent.providerThreadId,
        providerTurnId: subagent.providerTurnId,
        nativeItemRef: taskRef,
        parentItemId: null,
        ordinal: 0,
        status,
        title,
        startedAt: subagent.startedAt,
        completedAt,
        updatedAt: now,
        type: "subagent",
        subagentId: nodeId,
        origin: "provider_native",
        driver: VIBE_PROVIDER,
        providerInstanceId,
        childThreadId: child.threadId,
        prompt: subagent.prompt,
        result: subagent.result,
      },
    },
  ];
}
