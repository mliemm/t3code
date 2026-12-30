import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as AdapterContract from "@t3tools/provider-testing/adapterContract";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { VibeSettings } from "../settings.ts";
import { makeVibeAdapter } from "./adapter.ts";
import { VIBE_PROVIDER } from "./appServerSupport.ts";
import { makeFakeVibeAppServer, type FakeReplier } from "./fakeVibeAppServer.ts";
import { asRecord } from "./record.ts";

const decodeSettings = Schema.decodeSync(VibeSettings);

const NATIVE_SESSION_ID = "native-session";

type FakeVibeAppServer = Effect.Success<ReturnType<typeof makeFakeVibeAppServer>>;

const notification = (method: string, params: Record<string, unknown>) => ({
  method,
  params: { sessionId: NATIVE_SESSION_ID, ...params },
});

/** Vibe names the turn it starts, so the fake derives one from the prompt it was given. */
const turnIdFor = (params: Record<string, unknown>) =>
  `turn:${String(params["clientUserMessageId"])}`;

const turnStartReply: FakeReplier = (method, params) =>
  method === "turn/start"
    ? {
        result: {
          turn: { id: turnIdFor(params), sessionId: NATIVE_SESSION_ID, status: "in_progress" },
        },
      }
    : undefined;

const turnStarted = (fake: FakeVibeAppServer, turnId: string) =>
  fake.send(
    notification("turn/started", {
      turn: { id: turnId, sessionId: NATIVE_SESSION_ID, status: "in_progress" },
    }),
  );

const turnEnded = (
  fake: FakeVibeAppServer,
  turnId: string,
  status: string,
  extra: Record<string, unknown> = {},
) =>
  fake.send(
    notification("turn/completed", {
      turn: { id: turnId, sessionId: NATIVE_SESSION_ID, status, ...extra },
    }),
  );

const assistantEntry = (turnId: string, text: string) => ({
  id: `entry:${turnId}`,
  sessionId: NATIVE_SESSION_ID,
  turnId,
  type: "message",
  role: "assistant",
  generationStatus: "completed",
  content: [{ type: "text", text }],
  createdAt: 1_700_000_000_000,
  updatedAt: 1_700_000_000_000,
});

const makeContractAdapter = Effect.fn("VibeContract.makeAdapter")(function* (
  reply: FakeReplier = turnStartReply,
) {
  const fake = yield* makeFakeVibeAppServer(reply);
  const adapter = yield* makeVibeAdapter({
    instanceId: ProviderInstanceId.make("vibe-contract"),
    settings: decodeSettings({}),
    environment: {},
  }).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, fake.spawner));
  return { adapter, fake };
});

type TurnScript = (fake: FakeVibeAppServer, turnId: string, eventId: number) => Effect.Effect<void>;

/** Plays the script for every turn the adapter starts, as the app-server would. */
const driveTurns = (fake: FakeVibeAppServer, script: TurnScript) =>
  Effect.gen(function* () {
    let eventId = 0;
    while (true) {
      const params = yield* fake.takeRequest("turn/start");
      yield* script(fake, turnIdFor(params), ++eventId);
    }
  }).pipe(Effect.forkScoped);

const turnFixture = Effect.fn("VibeContract.turnFixture")(function* (script: TurnScript) {
  const { adapter, fake } = yield* makeContractAdapter();
  yield* driveTurns(fake, script);
  return { adapter };
});

const completeTurn: TurnScript = (fake, turnId, eventId) =>
  Effect.gen(function* () {
    yield* turnStarted(fake, turnId);
    yield* fake.send(
      notification("history/entryAdded", {
        eventId,
        entry: assistantEntry(turnId, "Hello from Vibe"),
      }),
    );
    yield* turnEnded(fake, turnId, "completed");
  });

const failTurn =
  (error: Record<string, unknown>): TurnScript =>
  (fake, turnId) =>
    Effect.gen(function* () {
      yield* turnStarted(fake, turnId);
      yield* turnEnded(fake, turnId, "failed", { error });
    });

AdapterContract.suite("VibeAdapter", {
  driver: VIBE_PROVIDER,
  defaultModel: "mistral-large",
  idle: () => turnFixture(completeTurn),
  basicTurn: () => turnFixture(completeTurn),
  multiTurn: () => turnFixture(completeTurn),
  interruptTurn: () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const { adapter, fake } = yield* makeContractAdapter();
      yield* driveTurns(fake, (server, turnId) =>
        Effect.gen(function* () {
          yield* turnStarted(server, turnId);
          yield* Deferred.succeed(started, undefined);
          yield* server.takeRequest("turn/interrupt");
          yield* turnEnded(server, turnId, "interrupted");
        }),
      );
      return { adapter, awaitTurnStarted: Deferred.await(started) };
    }),
  runtimeRequest: () =>
    Effect.gen(function* () {
      let answered: Record<string, unknown> | undefined;
      const { adapter, fake } = yield* makeContractAdapter();
      yield* driveTurns(fake, (server, turnId) =>
        Effect.gen(function* () {
          yield* turnStarted(server, turnId);
          yield* server.send({
            id: 100,
            method: "callback/call",
            params: {
              sessionId: NATIVE_SESSION_ID,
              callback: {
                callbackId: "vibe-approval-1",
                sessionId: NATIVE_SESSION_ID,
                turnId,
                detail: {
                  kind: "approval",
                  effect: { kind: "shell", input: { command: "echo hello" } },
                  choices: ["approve", "deny"],
                },
              },
            },
          });
          answered = yield* server.takeRequest("callback/result");
          yield* turnEnded(server, turnId, "completed");
        }),
      );
      return {
        adapter,
        responseFor: () => ({ decision: "accept" as const }),
        assertResponse: () =>
          Effect.sync(() => {
            const output = asRecord(asRecord(answered?.["result"])?.["output"]);
            const decision = asRecord(output?.["decision"]);
            if (output?.["type"] !== "approval" || decision?.["type"] !== "approve") {
              throw new Error(
                `expected Vibe approval output type="approval" decision="approve", got ${JSON.stringify(answered)}`,
              );
            }
          }),
      };
    }),
  turnFailure: () => turnFixture(failTurn({ code: "backend_error", details: { httpStatus: 500 } })),
  usageLimitFailure: () => turnFixture(failTurn({ code: "usage_limit" })),
  transportCrashMidTurn: () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      const { adapter, fake } = yield* makeContractAdapter();
      yield* driveTurns(fake, (server, turnId) =>
        Effect.gen(function* () {
          yield* turnStarted(server, turnId);
          yield* Deferred.succeed(started, undefined);
        }),
      );
      return { adapter, awaitTurnStarted: Deferred.await(started), triggerCrash: fake.endStdout };
    }),
  hungOpen: () =>
    Effect.gen(function* () {
      const hanging = yield* Deferred.make<void>();
      const { adapter, fake } = yield* makeContractAdapter((method) =>
        method === "initialize" ? { hang: true } : undefined,
      );
      yield* fake
        .takeRequest("initialize")
        .pipe(Effect.andThen(Deferred.succeed(hanging, undefined)), Effect.forkScoped);
      return {
        adapter,
        phase: "openSession" as const,
        awaitHanging: Deferred.await(hanging),
        timeoutAdvance: "31 seconds",
      };
    }),
});
