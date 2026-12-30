import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import type { IdAllocatorV2 } from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import type { PublicTurn, VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";

import { stripT3PromptInstructions } from "@t3tools/provider-core/server/orchestrationInstructions";
import { VIBE_PROVIDER } from "./appServerSupport.ts";
import { adapterError, protocolError } from "./errors.ts";
import { entryTime, isOpenHistoryEntry } from "./historyItems.ts";
import { repeatedCursor } from "./sessions.ts";
import { asRecord, entryText, nonEmpty } from "./record.ts";

// Resume needs a visible native user entry as a rewind anchor. The display
// annotation lets T3 omit that synthetic entry from its conversation.
export const VIBE_RESUME_DISPLAY_CONTENT = {
  version: "1",
  host: "t3-code",
  content: [{ type: "resume" }],
};

export const vibeHistoryPages = (sessionId: string, client: VibeAppServerClient) =>
  Stream.paginate({ cursor: null as string | null, seen: new Set<string>() }, ({ cursor, seen }) =>
    Effect.gen(function* () {
      const page = yield* client
        .sessionHistoryList({ sessionId, limit: 500, cursor })
        .pipe(Effect.mapError(protocolError));
      const next = page.nextCursor ?? null;
      if (repeatedCursor(seen, next))
        return yield* protocolError("Vibe history pagination repeated a cursor.");
      const entries = page.items.flatMap((item) => {
        const entry = asRecord(item);
        return entry ? [entry] : [];
      });
      return [
        [entries],
        next === null ? Option.none() : Option.some({ cursor: next, seen }),
      ] as const;
    }),
  );

export const readVibeHistory = Effect.fn("VibeAdapter.readAllHistoryEntries")(function* (
  nativeSessionId: string,
  client: VibeAppServerClient,
) {
  const pages = yield* vibeHistoryPages(nativeSessionId, client).pipe(
    Stream.runCollect,
    Effect.timeoutOrElse({
      duration: "30 seconds",
      orElse: () => Effect.fail(adapterError("Timed out reading Vibe session history.")),
    }),
  );
  // Vibe pages newest-first and `nextCursor` points at older items.
  return [...pages].reverse().flat();
});

const MAX_SETTLED_HISTORY_ENTRIES = 512;

/** History entries by native id, so `history/entryUpdated` patches can be applied. */
export function makeVibeHistoryStore() {
  const entries = new Map<string, Record<string, unknown>>();
  const eventIds = new Map<string, number>();
  const settled = new Set<string>();

  const forget = (id: string) => {
    entries.delete(id);
    eventIds.delete(id);
    settled.delete(id);
  };

  return {
    entries: entries as ReadonlyMap<string, Record<string, unknown>>,
    /** The event that last changed an entry, so an older copy of it is not projected again. */
    eventId: (id: string) => eventIds.get(id),
    forget,
    remember: (id: string, entry: Record<string, unknown>, eventId?: number) => {
      entries.set(id, entry);
      if (eventId !== undefined) eventIds.set(id, eventId);
      settled.delete(id);
      if (isOpenHistoryEntry(entry)) return;
      settled.add(id);
      if (settled.size > MAX_SETTLED_HISTORY_ENTRIES) forget(settled.values().next().value!);
    },
    clear: () => {
      entries.clear();
      eventIds.clear();
      settled.clear();
    },
  };
}

/** The entries of a session snapshot's history that carry an id, by that id. */
export const vibeHistoryEntries = (history: ReadonlyArray<unknown> | null | undefined) =>
  (history ?? []).flatMap((item) => {
    const entry = asRecord(item);
    const id = nonEmpty(entry?.["id"]);
    return entry && id ? [[id, entry] as const] : [];
  });

/**
 * Where a native rewind has to cut to drop everything after the target turn, or after the thread
 * start without one. Native rewind drops its anchor; at thread start the first user input is it.
 * Undefined when the history cannot be rewound to the target.
 */
export function vibeRewindAnchor(
  history: ReadonlyArray<Record<string, unknown>>,
  targetTurnId: string | undefined,
  /** A fork starts after the conversation it inherited, whose entries may have no turn id. */
  ownTurnIds: ReadonlySet<string | null | undefined> | undefined,
) {
  const targetIndex =
    targetTurnId === undefined
      ? -1
      : history.findIndex(
          (entry) =>
            nonEmpty(entry["turnId"]) === targetTurnId && nonEmpty(entry["role"]) === "user",
        );
  if (targetTurnId !== undefined && targetIndex < 0) return undefined;
  const isOwnEntry = (entry: Record<string, unknown>) => {
    if (ownTurnIds === undefined) return true;
    const turnId = nonEmpty(entry["turnId"]);
    return turnId !== undefined && ownTurnIds.has(turnId);
  };
  const nextInput = history.findIndex(
    (entry, index) =>
      index > targetIndex &&
      nonEmpty(entry["role"]) === "user" &&
      isOwnEntry(entry) &&
      (targetTurnId === undefined || nonEmpty(entry["turnId"]) !== targetTurnId),
  );
  if (
    targetTurnId === undefined &&
    nextInput < 0 &&
    history.some(
      (entry) =>
        isOwnEntry(entry) && entry["type"] !== "checkpoint" && nonEmpty(entry["role"]) !== "system",
    )
  )
    return undefined;
  return nextInput < 0
    ? { index: history.length, entryId: undefined, cut: false }
    : { index: nextInput, entryId: nonEmpty(history[nextInput]?.["id"]), cut: true };
}

export const retainedVibeTurnIds = (
  history: ReadonlyArray<Record<string, unknown>>,
  turns: ReadonlyArray<PublicTurn>,
) => {
  const ids = new Set<string>();
  for (const entry of history) {
    const id = nonEmpty(entry["turnId"]);
    if (id) ids.add(id);
  }
  for (const turn of turns) ids.add(turn.id);
  return [...ids];
};

export const isVibeCompaction = (entry: Record<string, unknown>) =>
  entry["type"] === "checkpoint" &&
  entry["kind"] === "compaction" &&
  entry["generationStatus"] === "completed";

export const manualCompactionEntry = (
  sessionId: string,
  nativeTurnId: string,
  itemNativeId: string,
  startedAt: DateTime.Utc,
  completedAt?: DateTime.Utc,
  summary?: string,
) => ({
  id: itemNativeId,
  sessionId,
  turnId: nativeTurnId,
  type: "checkpoint",
  kind: "compaction",
  message: completedAt ? "Context compacted" : "Compacting context",
  generationStatus: completedAt ? "completed" : "in_progress",
  createdAt: DateTime.toEpochMillis(startedAt),
  updatedAt: DateTime.toEpochMillis(completedAt ?? startedAt),
  details: summary === undefined ? {} : { summary },
});

export const vibeThreadSnapshot = Effect.fn("VibeAdapter.buildThreadSnapshot")(function* (
  derive: IdAllocatorV2["Service"]["derive"],
  threadId: ThreadId,
  providerThread: OrchestrationV2ProviderThread,
  historyEntries: ReadonlyArray<Record<string, unknown>>,
) {
  const now = yield* DateTime.now;
  const messages: OrchestrationV2ConversationMessage[] = [];
  for (const entry of historyEntries) {
    const role = entry["role"];
    if (entry["type"] !== "message" || (role !== "user" && role !== "assistant")) continue;
    const outcome = asRecord(entry["outcome"]);
    if (outcome?.["type"] === "discarded") {
      // Vibe keeps an interrupted or failed reply visible but out of the model's context. A draft
      // that a retry or a steer superseded was never the answer, so it stays out of the snapshot.
      const cause = nonEmpty(outcome["cause"]);
      if (role !== "assistant" || (cause !== "interrupt" && cause !== "failure")) continue;
    }
    const display = asRecord(entry["userDisplayContent"]);
    if (
      role === "user" &&
      display?.["host"] === VIBE_RESUME_DISPLAY_CONTENT.host &&
      Array.isArray(display["content"]) &&
      asRecord(display["content"][0])?.["type"] === VIBE_RESUME_DISPLAY_CONTENT.content[0]?.type
    )
      continue;
    const text = role === "user" ? stripT3PromptInstructions(entryText(entry)) : entryText(entry);
    if (!text) continue;
    const nativeItemId = nonEmpty(entry["id"]) ?? `entry-${messages.length}`;
    const createdAt = entryTime(entry, "createdAt") ?? now;
    messages.push({
      createdBy: role === "user" ? "user" : "agent",
      creationSource: "provider",
      id: derive.messageFromProviderItem({
        driver: VIBE_PROVIDER,
        providerThreadId: providerThread.id,
        nativeItemId,
      }),
      threadId,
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
  } satisfies ProviderAdapter.ProviderAdapterThreadSnapshot;
});

export const forkVibeSession = Effect.fn("VibeAdapter.forkNativeSession")(function* (
  client: VibeAppServerClient,
  sourceSessionId: string,
  nativeTurnId: string | undefined,
) {
  let entryId: string | undefined;
  if (nativeTurnId !== undefined) {
    const history = yield* readVibeHistory(sourceSessionId, client);
    const lastTurnId = history.map((entry) => nonEmpty(entry["turnId"])).findLast(Boolean);
    if (lastTurnId !== nativeTurnId) {
      // Vibe copies up to the next user message, so a steered turn ends at its last one.
      entryId = nonEmpty(
        history.findLast(
          (entry) =>
            entry["turnId"] === nativeTurnId &&
            entry["type"] === "message" &&
            entry["role"] === "user" &&
            asRecord(entry["outcome"])?.["type"] !== "discarded",
        )?.["id"],
      );
      if (entryId === undefined)
        return yield* adapterError("Vibe history no longer contains the turn to fork from.");
      const turnEnd = history.findLastIndex((entry) => entry["turnId"] === nativeTurnId);
      if (history.slice(turnEnd + 1).some(isVibeCompaction))
        return yield* adapterError("Vibe compacted the conversation after this turn");
    }
  }
  const forked = yield* client
    .sessionFork({ sourceSessionId, ...(entryId === undefined ? {} : { entryId }) })
    .pipe(Effect.timeout("30 seconds"), Effect.mapError(protocolError));
  const { session } = forked.state;
  if (session.id === sourceSessionId)
    return yield* adapterError("Vibe returned the source session instead of a fork.");
  return session;
});
