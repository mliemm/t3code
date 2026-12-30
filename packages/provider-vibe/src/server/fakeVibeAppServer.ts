import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

const decodeMessage = Schema.decodeSync(
  Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown)),
);

type FakeReply =
  | { readonly result: unknown }
  | { readonly error: { readonly code: string; readonly message: string } }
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
  const seenRequests: Array<{ method: string; params: Record<string, unknown> }> = [];
  const encoder = new TextEncoder();
  const frame = (message: object) =>
    encoder.encode(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);
  const processes: Array<Queue.Queue<Uint8Array, Cause.Done>> = [];
  let turnCount = 0;
  const spawner = ChildProcessSpawner.make(() =>
    Effect.gen(function* () {
      let agentConfig: { agent?: string; autoApprove?: boolean } = {};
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
              seenRequests.push({ method, params });
              if (method === "session/start" || method === "session/resume") {
                agentConfig = (params["agentConfig"] ?? {}) as typeof agentConfig;
              }
              yield* Queue.offer(requests, { method, params });
              const custom = reply(method, params);
              if (custom !== undefined) {
                if ("hang" in custom) continue;
                yield* sendToProcess({ id: message["id"], ...custom });
                continue;
              }
              let result: unknown = {};
              if (method === "initialize")
                result = { serverInfo: { name: "vibe-app-server", version: "3.2.9" } };
              if (method === "runtime/read") {
                const bypassToolPermissions = agentConfig.autoApprove === true;
                const name = bypassToolPermissions ? "auto-approve" : agentConfig.agent;
                result = { runtime: { bypassToolPermissions, activeApprovalPolicy: { name } } };
              }
              if (method === "session/start" || method === "session/resume") {
                const agentConfig = params["agentConfig"] as { cwd?: string } | undefined;
                result = { state: { session: { id: "native-session", cwd: agentConfig?.cwd } } };
              }
              if (method === "session/history/list") result = { items: [] };
              // No tool rule by default, so a mode check passes unless a test sets one.
              if (method === "config/effective/read") result = { config: { tools: {} } };
              if (method === "config/reload") result = { status: "applied" };
              if (method === "turn/start") {
                result = {
                  turn: {
                    id: `turn-${++turnCount}`,
                    sessionId: "native-session",
                    status: "in_progress",
                  },
                };
              }
              if (method === "turn/steer") result = { accepted: true };
              yield* sendToProcess({ id: message["id"], result });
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
  };
});
