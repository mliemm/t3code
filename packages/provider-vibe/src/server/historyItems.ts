import { type MessageId, PlanId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2PlanStep,
  OrchestrationV2ProviderTurn,
  OrchestrationV2TurnItem,
  OrchestrationV2TurnItemStatus,
  OrchestrationV2WebSearchResult,
} from "@t3tools/contracts/orchestrationV2";

import { claudeMcpToolName, MCP_APP_OUTPUT_KEY } from "@t3tools/shared/mcpApp";
import { compactDynamicToolOutput } from "@t3tools/shared/toolOutput";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import { VIBE_PROVIDER } from "./appServerSupport.ts";
import type { VibeEmit, VibeEvent } from "./events.ts";
import { vibeMcpApp } from "./mcpApps.ts";
import { asRecord, nonBlank, nonEmpty } from "./record.ts";

type HistoryItemBase = Omit<
  Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>,
  "type" | "toolName" | "input" | "output" | "status" | "title"
>;

export const emitAssistantMessage = Effect.fnUntraced(function* (
  emit: VibeEmit,
  base: HistoryItemBase,
  messageId: MessageId,
  text: string,
  createdAt: DateTime.Utc,
) {
  const { threadId, runId, nodeId, updatedAt } = base;
  const streaming = base.completedAt === null;
  yield* emit({
    type: "message.updated",
    message: {
      id: messageId,
      threadId,
      runId,
      nodeId,
      role: "assistant",
      createdBy: "agent",
      creationSource: "provider",
      text,
      streaming,
      attachments: [],
      createdAt,
      updatedAt,
    },
  });
  yield* emit({
    type: "turn_item.updated",
    turnItem: {
      ...base,
      type: "assistant_message",
      status: streaming ? "running" : "completed",
      title: null,
      messageId,
      text,
      streaming,
      textOmitted: true,
    },
  });
});

const text = (value: unknown): string | undefined =>
  typeof value === "string" ? value : undefined;

// Search output stays on the timeline wire, so keep it a preview.
const SEARCH_PREVIEW_MAX_CHARS = 8_000;

function recordedEditPatch(value: unknown): string | undefined {
  if (!Array.isArray(value) || value.length < 2) return undefined;
  const lines = (value: string) => (value === "" ? [] : value.replace(/\r?\n$/, "").split(/\r?\n/));
  const hunks: string[] = [];
  for (const occurrence of value as unknown[]) {
    const entry = asRecord(occurrence);
    const { startLine, newStartLine = startLine, oldText, newText } = entry ?? {};
    if (
      typeof startLine !== "number" ||
      !Number.isSafeInteger(startLine) ||
      startLine < 1 ||
      typeof newStartLine !== "number" ||
      !Number.isSafeInteger(newStartLine) ||
      newStartLine < 1 ||
      typeof oldText !== "string" ||
      typeof newText !== "string"
    )
      return undefined;
    const before = lines(oldText);
    const after = lines(newText);
    const newlineChanged = oldText.endsWith("\n") !== newText.endsWith("\n");
    const missingNewline = "\\ No newline at end of file";
    hunks.push(
      [
        `@@ -${startLine},${before.length} +${newStartLine},${after.length} @@`,
        ...before.map((line) => `-${line}`),
        ...(newlineChanged && before.length > 0 && !oldText.endsWith("\n") ? [missingNewline] : []),
        ...after.map((line) => `+${line}`),
        ...(newlineChanged && after.length > 0 && !newText.endsWith("\n") ? [missingNewline] : []),
      ].join("\n"),
    );
  }
  return hunks.join("\n") + "\n";
}

const EFFECT_STATUS: Record<string, OrchestrationV2TurnItemStatus> = {
  pending: "pending",
  running: "running",
  blocked: "waiting",
  completed: "completed",
  skipped: "completed",
  failed: "failed",
  cancelled: "cancelled",
};

/** Whether a Vibe effect state is terminal, so the item gets a `completedAt`. */
export function vibeEffectSettled(entry: Record<string, unknown>): boolean {
  const status = nonBlank(asRecord(entry["state"])?.["status"]);
  return (
    status !== undefined && status !== "pending" && status !== "running" && status !== "blocked"
  );
}

export const entryTime = (
  entry: Record<string, unknown>,
  key: "createdAt" | "updatedAt" | "startedAt" | "completedAt",
) => {
  const millis = entry[key];
  return typeof millis === "number" ? Option.getOrNull(DateTime.make(millis)) : null;
};

const isCompactionEntry = (entry: Record<string, unknown>) =>
  entry["type"] === "checkpoint" && entry["kind"] === "compaction";

export const isOpenHistoryEntry = (entry: Record<string, unknown>) =>
  entry["type"] === "effect"
    ? !vibeEffectSettled(entry)
    : (entry["type"] === "message" || entry["type"] === "reasoning" || isCompactionEntry(entry)) &&
      entry["generationStatus"] === "in_progress";

export const settledHistoryEntry = (
  entry: Record<string, unknown>,
  turn: Pick<OrchestrationV2ProviderTurn, "status"> & { readonly completedAt: DateTime.Utc },
) => ({
  ...entry,
  ...(entry["type"] === "effect"
    ? {
        state: {
          ...asRecord(entry["state"]),
          status: turn.status === "interrupted" ? "cancelled" : turn.status,
        },
      }
    : { generationStatus: "completed" }),
  // Vibe has no status for a compaction that its turn ended with.
  ...(isCompactionEntry(entry) && turn.status !== "completed"
    ? {
        settledStatus: turn.status === "interrupted" ? "cancelled" : turn.status,
        message:
          turn.status === "failed" ? "Context compaction failed" : "Context compaction stopped",
      }
    : {}),
  updatedAt: DateTime.toEpochMillis(turn.completedAt),
});

function todoSteps(value: unknown): OrchestrationV2PlanStep[] | undefined {
  if (!Array.isArray(value)) return undefined;
  const steps: OrchestrationV2PlanStep[] = [];
  const ids = new Set<string>();
  for (const item of value as unknown[]) {
    const todo = asRecord(item);
    const id = nonBlank(todo?.["id"])?.trim();
    const text = nonBlank(todo?.["content"])?.trim();
    const status = todo?.["status"];
    if (status === "cancelled") continue;
    if (!id || !text || ids.has(id)) return undefined;
    if (status !== "pending" && status !== "in_progress" && status !== "completed")
      return undefined;
    ids.add(id);
    steps.push({ id, text, status: status === "in_progress" ? "running" : status });
  }
  return steps;
}

function effectOutput(state: Record<string, unknown> | undefined): string | undefined {
  const outputText = text(state?.["outputText"]);
  if (outputText) return outputText;
  const output = state?.["output"];
  const record = asRecord(output);
  const shellOutput =
    text(record?.["output"]) ||
    [text(record?.["stdout"]), text(record?.["stderr"])].filter(Boolean).join("\n");
  if (shellOutput) return shellOutput;
  // A command that printed nothing still reports an output record with empty fields.
  if (output === null || output === undefined || (record !== undefined && "stdout" in record)) {
    return nonBlank(asRecord(state?.["error"])?.["message"]) ?? nonBlank(state?.["reason"]);
  }
  return typeof output === "string" ? output : JSON.stringify(output, null, 2);
}

/**
 * The turn item of a Vibe history entry that is no message: reasoning, an effect or a compaction.
 * Undefined for entries the timeline does not show, such as callbacks and notices.
 */
export function vibeHistoryTurnItem(
  base: HistoryItemBase,
  entry: Record<string, unknown>,
): OrchestrationV2TurnItem | undefined {
  if (isCompactionEntry(entry)) {
    const streaming = entry["generationStatus"] === "in_progress";
    const details = asRecord(entry["details"]);
    const beforeTokenCount = details?.["currentContextTokens"];
    const summary = text(details?.["summary"]);
    return {
      ...base,
      status: streaming
        ? "running"
        : asRecord(details?.["error"])
          ? "failed"
          : (EFFECT_STATUS[String(entry["settledStatus"])] ?? "completed"),
      title: text(entry["message"]) ?? (streaming ? "Compacting context" : "Context compacted"),
      type: "compaction",
      driver: VIBE_PROVIDER,
      ...(summary ? { summary } : {}),
      ...(typeof beforeTokenCount === "number" &&
      Number.isInteger(beforeTokenCount) &&
      beforeTokenCount >= 0
        ? { beforeTokenCount }
        : {}),
    };
  }
  if (entry["type"] === "reasoning") {
    const reasoning = text(entry["text"]);
    if (!reasoning) return undefined;
    const streaming = entry["generationStatus"] === "in_progress";
    return {
      ...base,
      status: streaming ? "running" : "completed",
      title: null,
      type: "reasoning",
      text: reasoning,
      streaming,
    };
  }
  if (entry["type"] !== "effect") return undefined;

  const detail = asRecord(entry["detail"]);
  const state = asRecord(entry["state"]);
  const input = asRecord(detail?.["input"]);
  // Vibe names MCP tools `mcp_<server>.<tool>`; T3's tool labels expect `mcp__<server>__<tool>`.
  // A call with an app keeps the server's real name, which clients match the app against.
  const app = vibeMcpApp(entry);
  const toolName = app
    ? claudeMcpToolName(app.server, app.tool)
    : (nonBlank(detail?.["toolName"])?.replace(/^mcp_([^.]+)\.(.+)$/, "mcp__$1__$2") ?? null);
  const status = EFFECT_STATUS[nonBlank(state?.["status"]) ?? ""] ?? "running";
  const title =
    nonBlank(asRecord(detail?.["display"])?.["summary"]) ?? nonBlank(entry["title"]) ?? null;
  const outputRecord = asRecord(state?.["output"]);
  const common = { ...base, status, title };

  switch (nonBlank(detail?.["kind"])) {
    case "todo": {
      // A write replaces the list. Only a successful result confirms what Vibe stored.
      if (state?.["status"] !== "completed" || !base.providerTurnId || !base.nodeId) break;
      const steps = todoSteps(outputRecord?.["todos"]);
      if (!steps) break;
      return {
        ...common,
        type: "todo_list",
        planId: PlanId.make(`vibe-todo-${base.providerTurnId}`),
        steps,
      };
    }
    case "shell": {
      const output = effectOutput(state);
      const exitCode = outputRecord?.["exitCode"];
      return {
        ...common,
        type: "command_execution",
        input: nonBlank(input?.["command"]) ?? title ?? toolName ?? "shell",
        ...(output === undefined ? {} : { output }),
        ...(typeof exitCode === "number" && Number.isInteger(exitCode) ? { exitCode } : {}),
        ...(status === "failed" || asRecord(state?.["display"])?.["success"] === false
          ? { outputIndicatesFailure: true }
          : {}),
      };
    }
    case "file_edit":
    case "file_write": {
      const fileName = nonBlank(input?.["filePath"]);
      if (fileName === undefined) break;
      const occurrences = outputRecord?.["occurrences"];
      const diffStr = recordedEditPatch(occurrences);
      if (diffStr !== undefined) return { ...common, type: "file_change", fileName, diffStr };
      const singleOccurrence =
        Array.isArray(occurrences) && occurrences.length === 1
          ? asRecord(occurrences[0])
          : undefined;
      const changes = Array.isArray(input?.["changes"]) ? input["changes"].map(asRecord) : [];
      const oldStr =
        text(singleOccurrence?.["oldText"]) ??
        text(outputRecord?.["oldString"]) ??
        text(input?.["oldString"]) ??
        (detail?.["kind"] === "file_write" ? text(outputRecord?.["previousContent"]) : undefined) ??
        (changes.length > 0
          ? changes.map((c) => text(c?.["oldString"]) ?? "").join("\n")
          : undefined);
      const newStr =
        text(singleOccurrence?.["newText"]) ??
        text(outputRecord?.["newString"]) ??
        text(input?.["newString"]) ??
        text(input?.["content"]) ??
        (changes.length > 0
          ? changes.map((c) => text(c?.["newString"]) ?? "").join("\n")
          : undefined);
      return {
        ...common,
        type: "file_change",
        fileName,
        ...(oldStr === undefined ? {} : { oldStr }),
        ...(newStr === undefined ? {} : { newStr }),
      };
    }
    case "file_search": {
      const pattern = nonBlank(input?.["pattern"]);
      const matches = outputRecord?.["parsedMatches"];
      const results = Array.isArray(matches)
        ? matches.flatMap((match: unknown) => {
            const record = asRecord(match);
            const fileName = nonBlank(record?.["path"]);
            if (fileName === undefined) return [];
            const line = record?.["line"];
            return [
              {
                fileName,
                ...(typeof line === "number" && Number.isInteger(line) && line > 0 ? { line } : {}),
              },
            ];
          })
        : [];
      return {
        ...common,
        type: "file_search",
        ...(pattern === undefined ? {} : { pattern }),
        results,
      };
    }
    case "web_search": {
      const answer = nonBlank(outputRecord?.["answer"]);
      const sources = outputRecord?.["sources"];
      const results: OrchestrationV2WebSearchResult[] = [];
      if (answer !== undefined)
        results.push({ snippet: answer.slice(0, SEARCH_PREVIEW_MAX_CHARS) });
      if (Array.isArray(sources)) {
        for (const source of sources as unknown[]) {
          const record = asRecord(source);
          const url = nonBlank(record?.["url"]);
          const title = nonBlank(record?.["title"]);
          if (url !== undefined) results.push({ url, ...(title === undefined ? {} : { title }) });
        }
      }
      if (status === "failed" && results.length === 0) {
        const diagnostic = nonBlank(asRecord(state?.["error"])?.["message"]) ?? effectOutput(state);
        if (diagnostic?.trim())
          results.push({ snippet: diagnostic.slice(0, SEARCH_PREVIEW_MAX_CHARS) });
      }
      const query = nonBlank(input?.["query"]);
      return {
        ...common,
        type: "web_search",
        ...(query === undefined ? {} : { patterns: [query] }),
        ...(results.length === 0 ? {} : { results }),
      };
    }
  }
  const output = effectOutput(state);
  return {
    ...common,
    type: "dynamic_tool",
    toolName,
    input: detail?.["input"] ?? null,
    // Only the adapter writes app references: a tool's own output must not read as one.
    ...(output === undefined
      ? {}
      : {
          output:
            compactDynamicToolOutput(output)?.[MCP_APP_OUTPUT_KEY] === undefined
              ? output
              : { result: output },
        }),
  };
}

export const isCommandOutputPatch = (patch: ReadonlyArray<unknown>) =>
  patch.every((operation) => {
    const path = asRecord(operation)?.["path"];
    return path === "/state/outputText" || path === "/updatedAt";
  });

/** How an entry changed: from which copy, by which patch, or by a full reread. */
export interface HistoryEntryUpdate {
  readonly previous: Record<string, unknown> | undefined;
  readonly patch?: ReadonlyArray<unknown>;
  readonly replaceOutput?: boolean;
}

/**
 * A command that still runs sends its output as deltas, apart from the item itself, so a long
 * log is not repeated with every line it grows by.
 */
export function runningCommandEvents(
  turnItem: Extract<OrchestrationV2TurnItem, { type: "command_execution" }>,
  entry: Record<string, unknown>,
  update: HistoryEntryUpdate | undefined,
) {
  const events: VibeEvent[] = [];
  const { output, ...lifecycle } = turnItem;
  if (!update?.patch || !isCommandOutputPatch(update.patch)) {
    events.push({ type: "turn_item.updated", turnItem: lifecycle });
  }
  const previous = nonEmpty(asRecord(update?.previous?.["state"])?.["outputText"]) ?? "";
  const current = nonEmpty(asRecord(entry["state"])?.["outputText"]) ?? output ?? "";
  if (current !== previous || update?.previous === undefined || update.replaceOutput) {
    // With no earlier entry the hub may still hold this command's output: replace it.
    const appended =
      update?.previous !== undefined && !update.replaceOutput && current.startsWith(previous);
    events.push({
      type: "command_output.delta",
      threadId: turnItem.threadId,
      itemId: turnItem.id,
      chunk: appended ? current.slice(previous.length) : current,
      ...(appended ? {} : { replace: true as const }),
    });
  }
  return events;
}
