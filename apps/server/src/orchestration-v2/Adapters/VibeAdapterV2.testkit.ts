import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import {
  ProviderReplayEntry,
  type ProviderReplayTranscript,
  type ProviderReplayEntry as ProviderReplayEntryType,
} from "@t3tools/contracts/orchestrationV2";
import {
  ProviderInstanceId,
  type ResolvedProviderInstanceEnvironment,
} from "@t3tools/contracts/providerInstance";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as TestProviderHost from "@t3tools/provider-testing/TestProviderHost";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { ProviderAdapterDriverCreateError } from "@t3tools/provider-core/server/adapterDriver";
import * as ProviderAdapterRegistry from "../ProviderAdapterRegistry.ts";
import type { OrchestratorV2ProviderReplayHarness } from "../../../testkit/ProviderReplayHarness.ts";
import { VIBE_PROVIDER, VibeAdapterV2Driver } from "@t3tools/provider-vibe/server";
import { VibeSettings } from "@t3tools/provider-vibe/settings";

export const VIBE_JSONRPC_REPLAY_PROTOCOL = "vibe.jsonrpc-stdio";
/** Matches any value, including one the recorder could not know in advance. */
export const VIBE_REPLAY_ANY = "<any>";
/** The replay workspace path differs from the recorded one, so it never compares equal. */
const VIBE_REPLAY_WORKSPACE = "<workspace>";

const VibeJsonRpcReplayTranscript = Schema.Struct({
  provider: Schema.Literal(VIBE_PROVIDER),
  protocol: Schema.Literal(VIBE_JSONRPC_REPLAY_PROTOCOL),
  version: Schema.String,
  scenario: Schema.String,
  metadata: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
  entries: Schema.Array(ProviderReplayEntry),
});
type VibeJsonRpcReplayTranscript = typeof VibeJsonRpcReplayTranscript.Type;
const decodeVibeJsonRpcReplayTranscript = Schema.decodeUnknownEffect(VibeJsonRpcReplayTranscript);

class VibeReplayTranscriptDecodeError extends Schema.TaggedError<VibeReplayTranscriptDecodeError>()(
  "VibeReplayTranscriptDecodeError",
  {
    driver: Schema.optional(Schema.String),
    protocol: Schema.optional(Schema.String),
    scenario: Schema.optional(Schema.String),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Failed to decode Vibe JSON-RPC replay transcript for scenario ${this.scenario ?? "<unknown>"}.`;
  }
}

class VibeReplayMismatchError extends Schema.TaggedError<VibeReplayMismatchError>()(
  "VibeReplayMismatchError",
  {
    scenario: Schema.String,
    cursor: Schema.Number,
    process: Schema.Number,
    label: Schema.optional(Schema.String),
    actualMethod: Schema.optional(Schema.String),
    expected: Schema.Unknown,
    actual: Schema.Unknown,
  },
) {
  override get message(): string {
    return `Vibe replay frame mismatch at cursor ${this.cursor} (expected ${this.label ?? "<none>"}, received ${this.actualMethod ?? "<untyped>"} from process ${this.process}) in scenario ${this.scenario}.`;
  }
}

class VibeReplayIncompleteError extends Schema.TaggedError<VibeReplayIncompleteError>()(
  "VibeReplayIncompleteError",
  {
    scenario: Schema.String,
    cursor: Schema.Number,
    remaining: Schema.Number,
    nextLabel: Schema.optional(Schema.String),
  },
) {
  override get message(): string {
    return `Vibe replay ended with ${this.remaining} unconsumed entries at cursor ${this.cursor} (next ${this.nextLabel ?? "<none>"}) in scenario ${this.scenario}.`;
  }
}

function entryLabel(entry: ProviderReplayEntryType | undefined): string | undefined {
  if (entry === undefined) return undefined;
  return entry.type === "runtime_exit" ? "runtime_exit" : (entry.label ?? entry.type);
}

const VibeOrchestratorReplayHarnessError = Schema.Union([
  VibeReplayTranscriptDecodeError,
  ProviderAdapterDriverCreateError,
]);
type VibeOrchestratorReplayHarnessError = typeof VibeOrchestratorReplayHarnessError.Type;

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function replayValueMatches(expected: unknown, actual: unknown): boolean {
  if (expected === VIBE_REPLAY_ANY || expected === VIBE_REPLAY_WORKSPACE) return true;
  if (Array.isArray(expected)) {
    return (
      Array.isArray(actual) &&
      expected.length === actual.length &&
      expected.every((entry, index) => replayValueMatches(entry, actual[index]))
    );
  }
  if (isRecord(expected)) {
    if (!isRecord(actual)) return false;
    const keys = new Set([...Object.keys(expected), ...Object.keys(actual)]);
    return [...keys].every((key) => replayValueMatches(expected[key], actual[key]));
  }
  return Object.is(expected, actual);
}

/**
 * JSON-RPC frames carry a per-connection request id, so a frame compares by what it asks for:
 * a method and its params, or a response's result. Ids are rebound separately.
 */
function comparableFrame(frame: unknown): unknown {
  if (!isRecord(frame)) return frame;
  if (typeof frame["method"] === "string") {
    return { method: frame["method"], params: frame["params"] ?? null };
  }
  if ("result" in frame) return { response: frame["result"] };
  if ("error" in frame) return { error: frame["error"] };
  return frame;
}

function frameMatches(expected: unknown, actual: unknown): boolean {
  return replayValueMatches(comparableFrame(expected), comparableFrame(actual));
}

function frameMethod(frame: unknown): string | undefined {
  if (!isRecord(frame)) return undefined;
  const method = frame["method"];
  if (typeof method === "string") return method;
  return "result" in frame || "error" in frame ? "response" : undefined;
}

function frameRequestId(frame: unknown): number | string | undefined {
  if (!isRecord(frame)) return undefined;
  const id = frame["id"];
  return typeof id === "number" || typeof id === "string" ? id : undefined;
}

function startsTurn(entry: ProviderReplayEntryType): boolean {
  if (entry.type !== "expect_outbound") return false;
  return frameMethod(entry.frame) === "turn/start";
}

function processStartFrame(command: ChildProcess.Command) {
  const args = ChildProcess.isStandardCommand(command) ? command.args : [];
  return { type: "process_start", args: [...args] };
}

function entryProcess(entry: ProviderReplayEntryType): number {
  const label = entry.type === "runtime_exit" ? undefined : entry.label;
  const match = label === undefined ? null : /@p(\d+)$/u.exec(label);
  return match === null ? 1 : Number(match[1]);
}

function recordLabel(frame: unknown, process: number): string | undefined {
  const base = frameMethod(frame);
  if (base === undefined || process === 1) return base;
  return `${base}@p${process}`;
}

const decodeJsonLine = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const encodeJsonLine = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

function makeLineSplitter() {
  let buffer = "";
  const decoder = new TextDecoder();
  return (chunk: Uint8Array): ReadonlyArray<string> => {
    buffer += decoder.decode(chunk, { stream: true });
    const lines = buffer.split("\n");
    buffer = lines.pop() ?? "";
    return lines.map((line) => line.replace(/\r$/u, "")).filter((line) => line.length > 0);
  };
}

interface VibeReplayProcess {
  readonly ordinal: number;
  readonly stdout: Queue.Queue<Uint8Array, Cause.Done>;
  readonly ids: Map<string, number | string>;
  /** Resolves when the process closes, so a kill reports an exit code instead of hanging teardown. */
  readonly exited: Deferred.Deferred<ChildProcessSpawner.ExitCode>;
  open: boolean;
}

/** Adapter fibers can reorder stdin writes; hold matches within the turn until reached, and fail unmatched writes. */
class VibeReplayController {
  private cursor = 0;
  private failure: unknown = null;
  private readonly consumed = new Set<number>();
  private readonly held: Array<{ readonly process: VibeReplayProcess; readonly actual: unknown }> =
    [];
  private readonly processes: Array<VibeReplayProcess> = [];
  private readonly transcript: VibeJsonRpcReplayTranscript;

  constructor(transcript: VibeJsonRpcReplayTranscript) {
    this.transcript = transcript;
  }

  spawn(
    command: ChildProcess.Command,
    stdout: Queue.Queue<Uint8Array, Cause.Done>,
  ): VibeReplayProcess {
    const process: VibeReplayProcess = {
      ordinal: this.processes.length + 1,
      stdout,
      ids: new Map(),
      exited: Deferred.makeUnsafe<ChildProcessSpawner.ExitCode>(),
      open: true,
    };
    this.processes.push(process);
    this.receive(process, processStartFrame(command));
    return process;
  }

  receive(process: VibeReplayProcess, actual: unknown): void {
    if (this.failure !== null) return;
    const entries = this.transcript.entries;
    let possible = false;
    for (let index = this.cursor; index < entries.length && !possible; index += 1) {
      const entry = entries[index]!;
      const pending = entry.type === "expect_outbound" && !this.consumed.has(index);
      possible =
        pending && entryProcess(entry) === process.ordinal && frameMatches(entry.frame, actual);
      if (!possible && pending && startsTurn(entry)) break;
    }
    if (!possible) {
      const expected = entries[this.cursor];
      const label = entryLabel(expected);
      const actualMethod = frameMethod(actual);
      this.fail(
        new VibeReplayMismatchError({
          scenario: this.transcript.scenario,
          cursor: this.cursor,
          process: process.ordinal,
          ...(label === undefined ? {} : { label }),
          ...(actualMethod === undefined ? {} : { actualMethod }),
          expected: expected ?? null,
          actual,
        }),
      );
      return;
    }
    this.held.push({ process, actual });
    this.advance();
  }

  close(process: VibeReplayProcess): void {
    if (!process.open) return;
    process.open = false;
    Queue.endUnsafe(process.stdout);
    Deferred.doneUnsafe(process.exited, Effect.succeed(ChildProcessSpawner.ExitCode(0)));
  }

  assertComplete(): void {
    if (this.failure !== null) throw this.failure;
    if (this.cursor !== this.transcript.entries.length || this.held.length > 0) {
      const nextLabel = entryLabel(this.transcript.entries[this.cursor]);
      throw new VibeReplayIncompleteError({
        scenario: this.transcript.scenario,
        cursor: this.cursor,
        remaining: this.transcript.entries.length - this.cursor,
        ...(nextLabel === undefined ? {} : { nextLabel }),
      });
    }
  }

  private advance(): void {
    let progressed = true;
    while (progressed && this.failure === null) {
      progressed = this.drainInbound();
      for (const [heldIndex, write] of this.held.entries()) {
        if (this.consumePending(write.process, write.actual)) {
          this.held.splice(heldIndex, 1);
          progressed = true;
          break;
        }
      }
    }
  }

  private consumePending(process: VibeReplayProcess, actual: unknown): boolean {
    const entries = this.transcript.entries;
    for (let index = this.cursor; index < entries.length; index += 1) {
      const entry = entries[index]!;
      if (entry.type !== "expect_outbound") return false;
      if (this.consumed.has(index) || entryProcess(entry) !== process.ordinal) continue;
      if (!frameMatches(entry.frame, actual)) continue;
      const recordedId = frameRequestId(entry.frame);
      const actualId = frameRequestId(actual);
      if (recordedId !== undefined && actualId !== undefined) {
        process.ids.set(String(recordedId), actualId);
      }
      this.consumed.add(index);
      while (this.consumed.has(this.cursor)) this.cursor += 1;
      return true;
    }
    return false;
  }

  private drainInbound(): boolean {
    let emitted = false;
    while (this.failure === null) {
      const entry = this.transcript.entries[this.cursor];
      if (entry?.type === "runtime_exit") {
        this.cursor += 1;
        emitted = true;
        const process = this.processes.at(-1);
        if (process !== undefined) this.close(process);
        continue;
      }
      if (entry?.type !== "emit_inbound") return emitted;
      const process = this.processes[entryProcess(entry) - 1];
      if (process === undefined) return emitted;
      this.cursor += 1;
      emitted = true;
      if (!process.open) continue;
      const frame = entry.frame;
      const recordedId = frameRequestId(frame);
      const reboundId = recordedId === undefined ? undefined : process.ids.get(String(recordedId));
      const rebound =
        isRecord(frame) && reboundId !== undefined ? { ...frame, id: reboundId } : frame;
      Queue.offerUnsafe(process.stdout, new TextEncoder().encode(`${encodeJsonLine(rebound)}\n`));
    }
    return emitted;
  }

  private fail(cause: unknown): void {
    if (this.failure !== null) return;
    this.failure = cause;
    for (const process of this.processes) Queue.endUnsafe(process.stdout);
  }
}

/** Deliberately outside the valid pid range so a group kill never lands. */
const REPLAY_PID = 999_999_999;

function makeVibeReplaySpawner(
  controller: VibeReplayController,
): ChildProcessSpawner.ChildProcessSpawner["Service"] {
  return ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      const process = controller.spawn(command, yield* Queue.unbounded<Uint8Array, Cause.Done>());
      yield* Effect.addFinalizer(() => Effect.sync(() => controller.close(process)));
      const split = makeLineSplitter();
      return ChildProcessSpawner.makeHandle({
        pid: ChildProcessSpawner.ProcessId(REPLAY_PID),
        exitCode: Deferred.await(process.exited),
        exitStatus: Effect.map(Deferred.await(process.exited), (code) => ({
          _tag: "Exited" as const,
          code,
        })),
        isRunning: Effect.sync(() => process.open),
        kill: () => Effect.sync(() => controller.close(process)),
        unref: Effect.succeed(Effect.void),
        stdin: Sink.forEach((chunk: Uint8Array) =>
          Effect.sync(() => {
            for (const line of split(chunk)) controller.receive(process, decodeJsonLine(line));
          }),
        ),
        stdout: Stream.fromQueue(process.stdout),
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
}

const DEFAULT_VIBE_SETTINGS = Schema.decodeSync(VibeSettings)({});

export function layer<E, R>(input: {
  readonly scenario: string;
  readonly spawner: Layer.Layer<ChildProcessSpawner.ChildProcessSpawner, E, R>;
  readonly binaryPath: string;
  readonly environment?: ResolvedProviderInstanceEnvironment;
}) {
  return ProviderAdapterRegistry.layerFromAdaptersEffect(
    VibeAdapterV2Driver.create({
      instanceId: ProviderInstanceId.make(VIBE_PROVIDER),
      environment: input.environment ?? [],
      displayName: undefined,
      enabled: true,
      config: {
        ...DEFAULT_VIBE_SETTINGS,
        binaryPath: input.binaryPath,
      },
    }).pipe(Effect.map((adapter) => [adapter])),
  ).pipe(
    Layer.provide(input.spawner),
    Layer.provide(
      Layer.mergeAll(
        TestProviderHost.layer().pipe(Layer.provide(NodeServices.layer)),
        NodeServices.layer,
        IdAllocator.layer,
      ).pipe(Layer.provideMerge(NodeCrypto.layer)),
    ),
  );
}

function metadataString(transcript: VibeJsonRpcReplayTranscript, key: string): string {
  const value = transcript.metadata?.[key];
  return typeof value === "string" ? value : "";
}

export const VibeOrchestratorReplayHarness: OrchestratorV2ProviderReplayHarness<
  VibeJsonRpcReplayTranscript,
  VibeOrchestratorReplayHarnessError
> = {
  driver: VIBE_PROVIDER,
  decodeTranscript: (transcript: ProviderReplayTranscript) =>
    decodeVibeJsonRpcReplayTranscript(transcript).pipe(
      Effect.mapError(
        (cause) =>
          new VibeReplayTranscriptDecodeError({
            driver: transcript.provider,
            protocol: transcript.protocol,
            scenario: transcript.scenario,
            cause,
          }),
      ),
    ),
  makeProviderAdapterRegistryLayer: (transcript) =>
    layer({
      scenario: transcript.scenario,
      binaryPath: metadataString(transcript, "binaryPath") || "vibe-app-server",
      spawner: Layer.effect(
        ChildProcessSpawner.ChildProcessSpawner,
        Effect.gen(function* () {
          const controller = new VibeReplayController(transcript);
          yield* Effect.addFinalizer(() => Effect.sync(() => controller.assertComplete()));
          return makeVibeReplaySpawner(controller);
        }),
      ),
    }),
};

export function makeVibeRecordingSpawner(
  live: ChildProcessSpawner.ChildProcessSpawner["Service"],
  entries: Array<ProviderReplayEntryType>,
): ChildProcessSpawner.ChildProcessSpawner["Service"] {
  let spawned = 0;
  return ChildProcessSpawner.make((command) =>
    Effect.gen(function* () {
      const handle = yield* live.spawn(command);
      const process = ++spawned;
      const record = (type: "expect_outbound" | "emit_inbound", frame: unknown) => {
        const label = recordLabel(frame, process);
        entries.push({ type, ...(label === undefined ? {} : { label }), frame });
      };
      const recordLines = (
        type: "expect_outbound" | "emit_inbound",
        lines: ReadonlyArray<string>,
      ) => {
        for (const line of lines) {
          try {
            record(type, decodeJsonLine(line));
          } catch {
            // The protocol drops non-JSON stdout lines, so the transcript does too.
          }
        }
      };
      record("expect_outbound", processStartFrame(command));
      const splitIn = makeLineSplitter();
      const splitOut = makeLineSplitter();
      return ChildProcessSpawner.makeHandle({
        ...handle,
        stdin: handle.stdin.pipe(
          Sink.mapInput((chunk: Uint8Array) => {
            recordLines("expect_outbound", splitIn(chunk));
            return chunk;
          }),
        ),
        stdout: handle.stdout.pipe(
          Stream.tap((chunk) => Effect.sync(() => recordLines("emit_inbound", splitOut(chunk)))),
        ),
      });
    }),
  );
}
