import { pipe } from "effect/Function";
import * as NodeServices from "@effect/platform-node/NodeServices";
import type { ProviderReplayEntry, ProviderReplayTranscript } from "@t3tools/contracts";
import * as Console from "effect/Console";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { TestClock } from "effect/testing";
import { ChildProcessSpawner } from "effect/process";

import {
  makeVibeRecordingSpawner,
  VIBE_JSONRPC_REPLAY_PROTOCOL,
  VIBE_REPLAY_ANY,
  VibeOrchestratorReplayHarness,
} from "../src/orchestration-v2/Adapters/VibeAdapterV2.testkit.ts";
import * as VibeAdapterV2Testkit from "../src/orchestration-v2/Adapters/VibeAdapterV2.testkit.ts";
import { VIBE_PROVIDER } from "@t3tools/provider-vibe/server";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import { provideDeterministicTestRuntime } from "../src/orchestration-v2/testkit/DeterministicRuntime.ts";
import { ORCHESTRATOR_REPLAY_FIXTURES } from "../src/orchestration-v2/testkit/fixtures/index.ts";
import { materializeFixtureInput } from "../src/orchestration-v2/testkit/fixtures/shared.ts";
import { runOrchestratorV2ProviderReplayScenario } from "../src/orchestration-v2/testkit/ProviderReplayHarness.ts";
import {
  checkpointWorkspace,
  makeCheckpointWorkspace,
} from "@t3tools/provider-testing/replayWorkspace";

const CLOCK_TICK = Duration.millis(20);

function readArgValue(name: string): string | undefined {
  const index = process.argv.indexOf(name);
  return index === -1 ? undefined : process.argv[index + 1];
}

const scenario = readArgValue("--scenario");
const fixture = ORCHESTRATOR_REPLAY_FIXTURES.find((entry) => entry.name === scenario);
const variant = fixture?.providers.find((provider) => provider.driver === VIBE_PROVIDER);
if (fixture === undefined || variant === undefined) {
  const names = ORCHESTRATOR_REPLAY_FIXTURES.filter((entry) =>
    entry.providers.some((provider) => provider.driver === VIBE_PROVIDER),
  ).map((entry) => entry.name);
  throw new Error(`Pass --scenario with a fixture that registers Vibe: ${names.join(", ")}`);
}

const vibeBinary = process.env.T3_VIBE_BIN ?? "vibe-app-server";
const home = process.env.HOME ?? "";

const UUID_PATTERN = /[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}/giu;
const ISO_TIMESTAMP_PATTERN = /\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z\b/gu;
const NORMALIZED_EPOCH_MS = DateTime.toEpochMillis(DateTime.makeUnsafe("2026-01-01T00:00:00.000Z"));

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// Normalize both directions consistently so echoed paths, UUIDs and times still match on replay.
function normalizeEntries(input: {
  readonly entries: ReadonlyArray<ProviderReplayEntry>;
  readonly workspace: string;
}): ReadonlyArray<ProviderReplayEntry> {
  const uuids = new Map<string, string>();
  let timeAnchorMs: number | undefined;
  const shiftTime = (ms: number): number => {
    timeAnchorMs ??= ms;
    return NORMALIZED_EPOCH_MS + (ms - timeAnchorMs);
  };
  const normalizeString = (value: string): string =>
    value
      .replaceAll(input.workspace, "<workspace>")
      .replaceAll(home.length > 1 ? home : "\0", "~")
      .replace(ISO_TIMESTAMP_PATTERN, (iso) =>
        pipe(
          DateTime.makeUnsafe(iso),
          DateTime.toEpochMillis,
          shiftTime,
          DateTime.makeUnsafe,
          DateTime.formatIso,
        ),
      )
      .replace(UUID_PATTERN, (uuid) => {
        const existing = uuids.get(uuid.toLowerCase());
        if (existing !== undefined) return existing;
        const next = `00000000-0000-4000-8000-${String(uuids.size + 1).padStart(12, "0")}`;
        uuids.set(uuid.toLowerCase(), next);
        return next;
      });
  const normalizeValue = (value: unknown): unknown => {
    if (typeof value === "string") return normalizeString(value);
    if (Array.isArray(value)) return value.map(normalizeValue);
    if (!isRecord(value)) return value;
    return Object.fromEntries(
      Object.entries(value).map(([key, entry]) => [
        key,
        key === "timestamp" && typeof entry === "number" ? shiftTime(entry) : normalizeValue(entry),
      ]),
    );
  };
  // The runtime payload carries the machine's whole skill catalog (about 200 KB per frame) and the
  // adapter never reads it, so the fixture keeps the shape and drops the contents.
  const trimRuntime = (frame: unknown): unknown => {
    if (!isRecord(frame)) return frame;
    const holder = isRecord(frame.result)
      ? "result"
      : isRecord(frame.params)
        ? "params"
        : undefined;
    if (holder === undefined) return frame;
    const body = frame[holder];
    if (!isRecord(body)) return frame;
    const runtime = body.runtime;
    if (!isRecord(runtime) || !Array.isArray(runtime.skills)) return frame;
    return { ...frame, [holder]: { ...body, runtime: { ...runtime, skills: [] } } };
  };
  // The orchestrator mints the user message id per run, so the fixture matches any value.
  const wildcardVolatile = (frame: unknown): unknown => {
    if (!isRecord(frame) || !isRecord(frame.params)) return frame;
    if (!("clientUserMessageId" in frame.params)) return frame;
    return { ...frame, params: { ...frame.params, clientUserMessageId: VIBE_REPLAY_ANY } };
  };
  return input.entries.map((entry) =>
    entry.type === "runtime_exit"
      ? entry
      : {
          ...entry,
          frame: normalizeValue(
            entry.type === "expect_outbound"
              ? wildcardVolatile(trimRuntime(entry.frame))
              : trimRuntime(entry.frame),
          ),
        },
  );
}

const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

function encodeTranscriptNdjson(transcript: ProviderReplayTranscript): string {
  const { entries, ...metadata } = transcript;
  return [
    encodeJson({ type: "transcript_start", ...metadata }),
    ...entries.map((entry) => encodeJson(entry)),
    "",
  ].join("\n");
}

// Follow wall time for live Vibe timers while retaining replay's TestClock steps.
const followWallClock = Effect.gen(function* () {
  while (true) {
    yield* TestClock.withLive(Effect.sleep(CLOCK_TICK));
    yield* TestClock.adjust(CLOCK_TICK);
  }
});

// The app server reports its version in the initialize response, not on a CLI flag.
function recordedVersion(entries: ReadonlyArray<ProviderReplayEntry>): string {
  for (const entry of entries) {
    if (entry.type !== "emit_inbound") continue;
    const frame = entry.frame;
    if (!isRecord(frame)) continue;
    const result = frame.result;
    if (!isRecord(result)) continue;
    const serverInfo = result.serverInfo;
    if (isRecord(serverInfo) && typeof serverInfo.version === "string") return serverInfo.version;
  }
  return "unknown";
}

const record = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const outputPath = readArgValue("--out") ?? (yield* path.fromFileUrl(variant.transcriptFile));
  const fixtureInput = fixture.buildInput();
  const workspace = yield* Effect.promise(() =>
    makeCheckpointWorkspace(`vibe-record-${fixture.name}`, fixtureInput.workspaceFiles),
  );
  yield* Effect.addFinalizer(() =>
    fs.remove(workspace, { recursive: true, force: true }).pipe(Effect.ignore),
  );

  const entries: Array<ProviderReplayEntry> = [];
  const placeholder: ProviderReplayTranscript = {
    provider: VIBE_PROVIDER,
    protocol: VIBE_JSONRPC_REPLAY_PROTOCOL,
    version: "unknown",
    scenario: fixture.name,
    entries: [],
  };
  const layerRecordingSpawner = Layer.effect(
    ChildProcessSpawner.ChildProcessSpawner,
    Effect.map(Effect.service(ChildProcessSpawner.ChildProcessSpawner), (live) =>
      makeVibeRecordingSpawner(live, entries),
    ),
  ).pipe(Layer.provide(NodeServices.layer));

  const materializeInput = materializeFixtureInput({
    scenario: fixture.name,
    fixtureInput,
    driver: variant.driver,
    modelSelection: variant.modelSelection,
  }).pipe(Effect.provide(IdAllocator.layer));
  const continuationOptions =
    variant.runContinuationWorker === true ? { runContinuationWorker: true } : {};

  yield* Effect.gen(function* () {
    yield* followWallClock.pipe(Effect.forkScoped);
    const materialized = yield* materializeInput;
    yield* runOrchestratorV2ProviderReplayScenario(
      {
        name: `${fixture.name}/vibe:record`,
        transcript: placeholder,
        commands: materialized.commands,
        steps: materialized.steps,
        projectionThreadIds: materialized.projectionThreadIds,
        runtimePolicyOverride: { ...variant.runtimePolicyOverride, cwd: workspace },
      },
      {
        driver: VIBE_PROVIDER,
        decodeTranscript: Effect.succeed,
        makeProviderAdapterRegistryLayer: () =>
          VibeAdapterV2Testkit.layer({
            scenario: fixture.name,
            binaryPath: vibeBinary,
            spawner: layerRecordingSpawner,
          }),
      },
      continuationOptions,
    );
  }).pipe(Effect.scoped, provideDeterministicTestRuntime);

  const vibeVersion = recordedVersion(entries);
  const transcript = {
    ...placeholder,
    version: vibeVersion,
    metadata: {
      generatedBy: "live-vibe-recorder",
      vibeVersion,
      model: variant.modelSelection.model,
      binaryPath: vibeBinary,
    },
    entries: normalizeEntries({ entries, workspace }),
  } satisfies ProviderReplayTranscript;

  // Write before verifying so a failed assertion still leaves the recording to inspect.
  yield* fs.makeDirectory(path.dirname(outputPath), { recursive: true });
  yield* fs.writeFileString(outputPath, encodeTranscriptNdjson(transcript));
  yield* Console.log(
    `Wrote ${transcript.entries.length} Vibe JSON-RPC replay entries to ${outputPath}`,
  );
  if (process.argv.includes("--no-verify")) return;

  // Assert on normalized replay; the live projection has raw paths.
  yield* Effect.gen(function* () {
    const replayWorkspace = yield* checkpointWorkspace(fixture.name, fixtureInput.workspaceFiles);
    const materialized = yield* materializeInput;
    const replayResult = yield* runOrchestratorV2ProviderReplayScenario(
      {
        name: `${fixture.name}/vibe:verify`,
        transcript: yield* VibeOrchestratorReplayHarness.decodeTranscript(transcript),
        commands: materialized.commands,
        steps: materialized.steps,
        projectionThreadIds: materialized.projectionThreadIds,
        runtimePolicyOverride: { ...variant.runtimePolicyOverride, cwd: replayWorkspace },
      },
      VibeOrchestratorReplayHarness,
      continuationOptions,
    );
    variant.assertOutput(replayResult, transcript);
  }).pipe(Effect.scoped, provideDeterministicTestRuntime);
  yield* Console.log("Replay verification passed.");
});

await Effect.runPromise(record.pipe(Effect.scoped, Effect.provide(NodeServices.layer)));
