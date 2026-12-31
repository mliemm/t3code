import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { asRecord, nonEmpty } from "./record.ts";

const decodeMessage = Schema.decodeSync(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);

const NATIVE_SESSION_ID = "native-session";

/** What the fake remembers about one session, so fork, relocate and rewind answer like Vibe. */
type FakeSession = {
  cwd: string | undefined;
  history: Array<Record<string, unknown>>;
};

const textOf = (message: unknown) =>
  (Array.isArray(message) ? message : [])
    .flatMap((part) => {
      const record = asRecord(part);
      return record?.["type"] === "text" && typeof record["text"] === "string"
        ? [record["text"]]
        : [];
    })
    .join("\n");

/** The user entry Vibe records when a turn starts, which a rewind cuts at. */
const userEntry = (sessionId: string, turnId: string, message: unknown) => ({
  id: `entry:user:${turnId}`,
  sessionId,
  turnId,
  type: "message",
  role: "user",
  generationStatus: "completed",
  content: [{ type: "text", text: textOf(message) }],
  createdAt: 1_700_000_000_000,
  updatedAt: 1_700_000_000_000,
});

type FakeReply =
  | { readonly result: unknown }
  | {
      readonly error: { readonly code: string; readonly message: string; readonly data?: unknown };
    }
  /** Leaves the request unanswered, as a server that never got to it would. */
  | { readonly hang: true };

/** Answers a request; undefined leaves it to the fake's own defaults. */
export type FakeReplier = (
  method: string,
  params: Record<string, unknown>,
) => FakeReply | undefined;

/** An in-memory vibe-app-server speaking line-delimited JSON-RPC. Each spawn is a new process. */
export const makeFakeVibeAppServer = Effect.fn("makeFakeVibeAppServer")(function* (
  reply: FakeReplier = () => undefined,
) {
  const responses = yield* Queue.unbounded<Record<string, unknown>>();
  const requests = yield* Queue.unbounded<{
    readonly method: string;
    readonly params: Record<string, unknown>;
  }>();
  const seenRequests: Array<{ id: unknown; method: string; params: Record<string, unknown> }> = [];
  const encoder = new TextEncoder();
  const frame = (message: object) =>
    encoder.encode(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
  const processes: Array<Queue.Queue<Uint8Array, Cause.Done>> = [];
  let turnCount = 0;
  let forkCount = 0;
  const sessions = new Map<string, FakeSession>();
  const spawner = ChildProcessSpawner.make(() =>
    Effect.gen(function* () {
      let agentConfig: { agent?: string; autoApprove?: boolean } = {};
      // The settings this process runs, which `config/model/write` reports back.
      let activeModel = { alias: "mistral-large-4-0", thinking: "off" };
      const exited = yield* Deferred.make<ChildProcessSpawner.ExitCode>();
      const stdout = yield* Queue.unbounded<Uint8Array, Cause.Done>();
      const process = processes.push(stdout);
      yield* Effect.addFinalizer(() => Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)));
      const sendToProcess = (message: object) => Queue.offer(stdout, frame(message));
      const decoder = new TextDecoder();
      let buffer = "";
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(900_000_000 + process),
        exitCode: Deferred.await(exited),
        exitStatus: Effect.map(Deferred.await(exited), (code) => ({ _tag: "Exited", code })),
        isRunning: Effect.succeed(true),
        kill: () => Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)).pipe(Effect.asVoid),
        unref: Effect.succeed(Effect.void),
        stdin: Sink.forEach((chunk: Uint8Array) =>
          Effect.gen(function* () {
            buffer += decoder.decode(chunk, { stream: true });
            while (buffer.includes("\n")) {
              const end = buffer.indexOf("\n");
              const message = decodeMessage(buffer.slice(0, end));
              buffer = buffer.slice(end + 1);
              if (!("id" in message)) continue;
              if (!("method" in message)) {
                yield* Queue.offer(responses, message);
                continue;
              }
              const method = String(message["method"]);
              const params = (message["params"] ?? {}) as Record<string, unknown>;
              seenRequests.push({ id: message["id"], method, params });
              if (method === "session/start" || method === "session/resume") {
                agentConfig = (params["agentConfig"] ?? {}) as typeof agentConfig;
              }
              yield* Queue.offer(requests, { method, params });
              const custom = reply(method, params);
              if (custom !== undefined && "hang" in custom) continue;
              const sessionId = String(params["sessionId"] ?? NATIVE_SESSION_ID);
              let result: unknown = {};
              if (method === "initialize")
                result = {
                  serverInfo: { name: "vibe-app-server", version: "3.2.9" },
                  // Vibe 3.2 reports protocol 1, which is what unlocks native fork.
                  protocolVersion: 1,
                };
              if (method === "runtime/read") {
                const bypassToolPermissions = agentConfig.autoApprove === true;
                const name = bypassToolPermissions ? "auto-approve" : agentConfig.agent;
                result = { runtime: { bypassToolPermissions, activeApprovalPolicy: { name } } };
              }
              if (method === "session/start" || method === "session/resume") {
                const opened = method === "session/resume" ? sessionId : NATIVE_SESSION_ID;
                const started = params["agentConfig"] as { cwd?: string } | undefined;
                if (!sessions.has(opened)) sessions.set(opened, { cwd: started?.cwd, history: [] });
                activeModel = {
                  alias: nonEmpty(params["model"]) ?? activeModel.alias,
                  thinking: nonEmpty(params["reasoningEffort"]) ?? activeModel.thinking,
                };
                result = { state: { session: { id: opened, cwd: sessions.get(opened)?.cwd } } };
              }
              if (method === "config/model/write") {
                activeModel = {
                  alias: nonEmpty(params["modelAlias"]) ?? activeModel.alias,
                  thinking: nonEmpty(params["reasoningEffort"]) ?? activeModel.thinking,
                };
                result = { status: "applied", runtime: { config: { activeModel } } };
              }
              if (method === "session/history/list")
                result = { items: sessions.get(sessionId)?.history ?? [] };
              // No tool rule by default, so a mode check passes unless a test sets one.
              if (method === "config/effective/read") result = { config: { tools: {} } };
              if (method === "config/reload") result = { status: "applied" };
              if (method === "turn/start") {
                result = {
                  turn: { id: `turn-${++turnCount}`, sessionId, status: "in_progress" },
                };
              }
              if (method === "turn/steer") result = { accepted: true };
              if (method === "session/fork") {
                const source = sessions.get(String(params["sourceSessionId"]));
                const forkedId = `native-session-fork-${++forkCount}`;
                // Vibe pins a fork to its source's folder until a relocate moves it.
                sessions.set(forkedId, { cwd: source?.cwd, history: [...(source?.history ?? [])] });
                result = { state: { session: { id: forkedId, cwd: source?.cwd } } };
              }
              if (method === "session/relocate") {
                const moved = sessions.get(sessionId);
                if (moved) moved.cwd = String(params["cwd"]);
                result = { state: { session: { id: sessionId, cwd: moved?.cwd } } };
              }
              if (method === "session/rewind") {
                const rewound = sessions.get(sessionId);
                const at =
                  rewound?.history.findIndex((entry) => entry["id"] === params["entryId"]) ?? -1;
                // Vibe drops the anchor entry and everything after it.
                if (rewound && at >= 0) rewound.history = rewound.history.slice(0, at);
                result = { state: { session: { id: sessionId } } };
              }
              if (custom !== undefined && "result" in custom) result = custom.result;
              if (method === "turn/start") {
                const turnId = nonEmpty(asRecord(asRecord(result)?.["turn"])?.["id"]);
                const session = sessions.get(sessionId);
                if (turnId !== undefined && session)
                  session.history.push(userEntry(sessionId, turnId, params["message"]));
              }
              yield* sendToProcess({ id: message["id"], ...(custom ?? { result }) });
              if (method === "session/stop") {
                yield* Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0));
                yield* Queue.end(stdout);
              }
            }
          }),
        ).pipe(Sink.ensuring(Deferred.succeed(exited, ChildProcessSpawner.ExitCode(0)))),
        stdout: Stream.fromQueue(stdout),
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  const takeRequest = Effect.fn("fakeVibeAppServer.takeRequest")(function* (method: string) {
    while (true) {
      const request = yield* Queue.take(requests);
      if (request.method === method) return request.params;
    }
  });
  return {
    spawner,
    send: (message: object) => Effect.suspend(() => Queue.offer(processes.at(-1)!, frame(message))),
    /** Ends the newest process's stdout, as a transport that dies mid-turn would. */
    endStdout: Effect.suspend(() => Queue.end(processes.at(-1)!)),
    responses,
    seenRequests,
    takeRequest,
    /** How many processes the adapter spawned, so a test can tell a replacement from a reuse. */
    spawnCount: () => processes.length,
  };
});
