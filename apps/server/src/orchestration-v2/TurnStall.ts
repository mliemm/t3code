import type { RunAttemptId } from "@t3tools/contracts/baseSchemas";
import type { OrchestrationV2TurnItem } from "@t3tools/contracts/orchestrationV2";

export const turnProgressTypes = [
  "assistant_message",
  "command_execution",
  "dynamic_tool",
  "file_change",
  "file_search",
  "web_search",
] as const satisfies ReadonlyArray<OrchestrationV2TurnItem["type"]>;

export type TurnProgressKind = (typeof turnProgressTypes)[number];

const blockingTypes: ReadonlySet<OrchestrationV2TurnItem["type"]> = new Set([
  ...turnProgressTypes.filter((type) => type !== "assistant_message"),
  "subagent",
  "compaction",
  "approval_request",
  "user_input_request",
  "secret_request",
  "link_request",
  "handoff_request",
  "feedback_request",
]);

export const stallRelevantTypes = [
  ...blockingTypes,
  "assistant_message",
  "run_interrupt_request",
] as const;

export function isTurnProgress(type: OrchestrationV2TurnItem["type"]): type is TurnProgressKind {
  return turnProgressTypes.some((kind) => kind === type);
}

export function blocksStallTimer(item: OrchestrationV2TurnItem): boolean {
  return blockingTypes.has(item.type) && (item.status === "running" || item.status === "waiting");
}

/** Evidence from the worker, checked again against the current run before accepting its command. */
export interface TurnStallObservation {
  readonly idleSince: number;
  readonly attemptId: RunAttemptId | null;
}
