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

const notification = (
  method: string,
  params: Record<string, unknown>,
  sessionId = NATIVE_SESSION_ID,
) => ({
  method,
  params: { sessionId, ...params },
});

/** Vibe names the turn it starts, so the fake derives one from the prompt it was given. */
const turnIdFor = (params: Record<string, unknown>) =>
  `turn:${String(params["clientUserMessageId"])}`;

const textOf = (message: unknown) =>
  (Array.isArray(message) ? message : [])
    .flatMap((part) => {
      const record = asRecord(part);
      return record?.["type"] === "text" && typeof record["text"] === "string"
        ? [record["text"]]
        : [];
    })
    .join("\n");

const turnStartReply: FakeReplier = (method, params) =>
  method === "turn/start"
    ? {
        result: {
          turn: { id: turnIdFor(params), sessionId: NATIVE_SESSION_ID, status: "in_progress" },
        },
      }
    : undefined;

const turnStarted = (fake: FakeVibeAppServer, turnId: string, sessionId = NATIVE_SESSION_ID) =>
  fake.send(
    notification(
      "turn/started",
      { turn: { id: turnId, sessionId, status: "in_progress" } },
      sessionId,
    ),
  );

const turnEnded = (
  fake: FakeVibeAppServer,
  turnId: string,
  status: string,
  extra: Record<string, unknown> = {},
  sessionId = NATIVE_SESSION_ID,
) =>
  fake.send(
    notification(
      "turn/completed",
      { turn: { id: turnId, sessionId, status, ...extra } },
      sessionId,
    ),
  );

const assistantEntry = (turnId: string, text: string, sessionId = NATIVE_SESSION_ID) => ({
  id: `entry:${turnId}`,
  sessionId,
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

type TurnScript = (
  fake: FakeVibeAppServer,
  turnId: string,
  eventId: number,
  sessionId: string,
) => Effect.Effect<void>;

/** Plays the script for every turn the adapter starts, as the app-server would. */
const driveTurns = (fake: FakeVibeAppServer, script: TurnScript) =>
  Effect.gen(function* () {
    let eventId = 0;
    while (true) {
      const params = yield* fake.takeRequest("turn/start");
      yield* script(fake, turnIdFor(params), ++eventId, String(params["sessionId"]));
    }
  }).pipe(Effect.forkScoped);

const turnFixture = Effect.fn("VibeContract.turnFixture")(function* (script: TurnScript) {
  const { adapter, fake } = yield* makeContractAdapter();
  yield* driveTurns(fake, script);
  return { adapter };
});

const completeTurn: TurnScript = (fake, turnId, eventId, sessionId) =>
  Effect.gen(function* () {
    yield* turnStarted(fake, turnId, sessionId);
    yield* fake.send(
      notification(
        "history/entryAdded",
        { eventId, entry: assistantEntry(turnId, "Hello from Vibe", sessionId) },
        sessionId,
      ),
    );
    yield* turnEnded(fake, turnId, "completed", {}, sessionId);
  });

const failTurn =
  (error: Record<string, unknown>): TurnScript =>
  (fake, turnId, _eventId, sessionId) =>
    Effect.gen(function* () {
      yield* turnStarted(fake, turnId, sessionId);
      yield* turnEnded(fake, turnId, "failed", { error }, sessionId);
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
      yield* driveTurns(fake, (server, turnId, _eventId, sessionId) =>
        Effect.gen(function* () {
          yield* turnStarted(server, turnId, sessionId);
          yield* Deferred.succeed(started, undefined);
          yield* server.takeRequest("turn/interrupt");
          yield* turnEnded(server, turnId, "interrupted", {}, sessionId);
        }),
      );
      return { adapter, awaitTurnStarted: Deferred.await(started) };
    }),
  runtimeRequest: () =>
    Effect.gen(function* () {
      let answered: Record<string, unknown> | undefined;
      const { adapter, fake } = yield* makeContractAdapter();
      yield* driveTurns(fake, (server, turnId, _eventId, sessionId) =>
        Effect.gen(function* () {
          yield* turnStarted(server, turnId, sessionId);
          yield* server.send({
            id: 100,
            method: "callback/call",
            params: {
              sessionId,
              callback: {
                callbackId: "vibe-approval-1",
                sessionId,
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
          yield* turnEnded(server, turnId, "completed", {}, sessionId);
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
      yield* driveTurns(fake, (server, turnId, _eventId, sessionId) =>
        Effect.gen(function* () {
          yield* turnStarted(server, turnId, sessionId);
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
  steerTurn: () =>
    Effect.gen(function* () {
      const started = yield* Deferred.make<void>();
      let activeTurnId: string | undefined;
      const { adapter, fake } = yield* makeContractAdapter();
      yield* driveTurns(fake, (server, turnId, _eventId, sessionId) =>
        Effect.gen(function* () {
          activeTurnId = turnId;
          yield* turnStarted(server, turnId, sessionId);
          yield* Deferred.succeed(started, undefined);
        }),
      );
      return {
        adapter,
        awaitTurnStarted: Deferred.await(started),
        afterSteer: Effect.gen(function* () {
          const turnId = activeTurnId;
          if (turnId === undefined) return yield* Effect.die(new Error("no active turn to steer"));
          const steer = fake.seenRequests.find((request) => request.method === "turn/steer");
          const params = steer?.params;
          if (
            params?.["expectedTurnId"] !== turnId ||
            !textOf(params["message"]).includes("Follow-up steer")
          )
            return yield* Effect.die(
              new Error(
                `expected turn/steer for ${turnId} containing "Follow-up steer", got ${JSON.stringify(params)}`,
              ),
            );
          yield* fake.send(
            notification("history/entryAdded", {
              eventId: 1,
              entry: assistantEntry(turnId, "Steered reply"),
            }),
          );
          yield* turnEnded(fake, turnId, "completed");
        }),
        // A malformed `turn/steer` reply is treated as unconfirmed, so the turn still completes.
        // Only the receipt proves Vibe actually took the steer.
        verify: (harness) =>
          Effect.gen(function* () {
            const unconfirmed = harness
              .turnItems()
              .filter(
                (item) =>
                  item.type === "system_notice" && item.title === "Steer delivery not confirmed",
              );
            if (unconfirmed.length > 0)
              return yield* Effect.die(
                new Error("Vibe never confirmed the steer, so this proved nothing"),
              );
            yield* harness
              .awaitEventOf(
                "steer.updated",
                (event) => event.status === "completed",
                "steer accepted",
              )
              .pipe(Effect.orDie);
          }),
      };
    }),
  forkThread: () =>
    Effect.gen(function* () {
      const { adapter, fake } = yield* makeContractAdapter();
      yield* driveTurns(fake, completeTurn);
      return {
        adapter,
        // The fork has to run on its own native session, not the one it came from.
        verify: () =>
          Effect.sync(() => {
            const sessions = fake.seenRequests
              .filter(({ method }) => method === "turn/start")
              .map(({ params }) => params["sessionId"]);
            if (sessions.length !== 2 || sessions[1] !== "native-session-fork-1")
              throw new Error(
                `expected the forked turn on native-session-fork-1, got ${JSON.stringify(sessions)}`,
              );
          }),
      };
    }),
  rollbackThread: () => turnFixture(completeTurn),
});
