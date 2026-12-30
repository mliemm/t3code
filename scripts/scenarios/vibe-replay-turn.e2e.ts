import { expect } from "e2e";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import { T3_HOME } from "../e2e.config.ts";
import { makeState, rpcClient, runPromise, test, WEB } from "./t3.ts";

test(
  "A Vibe thread answers a turn through the replay app server",
  WEB,
  async ({ t3, app, screen }) => {
    const project = await t3.project("demo");
    // The dev seed registers the provider asynchronously, and its first probe lists only a
    // placeholder model. Start once the server advertises the replay model.
    await runPromise(
      Effect.gen(function* () {
        const client = yield* rpcClient(T3_HOME, app.baseUrl ?? "");
        yield* client.subscribeServerConfig({}).pipe(
          Stream.filter((event) =>
            (event.type === "snapshot"
              ? event.config.providers
              : event.type === "providerStatuses"
                ? event.payload.providers
                : []
            ).some(
              (provider) =>
                provider.instanceId === "vibeReplay" &&
                provider.models.some((model) => model.slug === "replay-model"),
            ),
          ),
          Stream.runHead,
          Effect.timeout("60 seconds"),
        );
      }).pipe(Effect.scoped),
    );
    const { cli } = makeState(T3_HOME);
    const started = await runPromise(
      cli(
        [
          "thread",
          "start",
          project,
          "Say hello",
          "--title",
          "Vibe replay",
          "--provider",
          "vibeReplay",
          "--model",
          "replay-model",
          "--wait",
          "--json",
        ],
        [0, 1],
      ),
    );
    const run = JSON.parse(started.stdout) as {
      threadId: string;
      status: string;
      reply: string | null;
    };
    expect(run.status).toBe("completed");
    expect(run.reply).toContain("VIBE_REPLAY_OK");

    await t3.open({ threadId: run.threadId });
    await screen.getByText("VIBE_REPLAY_OK", { exact: true }).waitFor({ timeout: 30_000 });
  },
);
