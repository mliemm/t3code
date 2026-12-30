import { expect, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { DEFAULT_SERVER_SETTINGS } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { VibeSettings } from "../settings.ts";
import { makeFakeVibeAppServer } from "./fakeVibeAppServer.ts";
import { vibeUsageReader } from "./usage.ts";

const decodeSettings = Schema.decodeSync(VibeSettings);

const layerTest = NodeServices.layer;

// Built per test: the fake app server and its temp state are per-test.
const describeUsage = it.layer(layerTest, { buildPerTest: true });

describeUsage("Vibe usage", (it) => {
  it.effect("counts a shared Vibe home once across instances", () =>
    Effect.gen(function* () {
      if (vibeUsageReader.kind !== "scan") throw new Error("Expected a scan reader");
      const fake = yield* makeFakeVibeAppServer((method) =>
        method === "session/list"
          ? {
              result: {
                items: [
                  {
                    id: "sess-abc",
                    updatedAt: 1_770_000_000_000,
                    tokenUsage: { inputTokens: 500, cachedInputTokens: 100, outputTokens: 50 },
                    model: "mistral/devstral-2",
                  },
                ],
              },
            }
          : undefined,
      );
      const instance = (id: string) => ({
        instanceId: ProviderInstanceId.make(id),
        config: decodeSettings({}),
        environment: { VIBE_HOME: "/shared/vibe" },
        configured: true,
      });
      const scans = yield* vibeUsageReader
        .scan({
          instances: [instance("a"), instance("b")],
          settings: DEFAULT_SERVER_SETTINGS,
          windowStartMs: 0,
          retentionCutoffMs: 0,
          awaitRefresh: true,
        })
        .pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, fake.spawner));
      const records = scans.flatMap((scan) => scan.files?.flatMap((file) => file.records) ?? []);
      // Both instances read the same home, so the session is counted once.
      expect(records).toHaveLength(1);
      expect(records[0]).toMatchObject({
        provider: "vibe",
        model: "mistral/devstral-2",
        totals: { uncachedInputTokens: 400, cachedInputTokens: 100, outputTokens: 50 },
      });
    }),
  );
  it.effect("prices a pinned model under the rate table's name", () =>
    Effect.gen(function* () {
      if (vibeUsageReader.kind !== "scan") throw new Error("Expected a scan reader");
      const fake = yield* makeFakeVibeAppServer((method) =>
        method === "session/list"
          ? {
              result: {
                items: [
                  {
                    id: "sess-pinned",
                    updatedAt: 1_770_000_000_000,
                    tokenUsage: { inputTokens: 10, outputTokens: 5 },
                    model: "mistral-large-4-0-3",
                  },
                ],
              },
            }
          : undefined,
      );
      const scans = yield* vibeUsageReader
        .scan({
          instances: [
            {
              instanceId: ProviderInstanceId.make("a"),
              config: decodeSettings({}),
              environment: { VIBE_HOME: "/shared/vibe" },
              configured: true,
            },
          ],
          settings: DEFAULT_SERVER_SETTINGS,
          windowStartMs: 0,
          retentionCutoffMs: 0,
          awaitRefresh: true,
        })
        .pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, fake.spawner));
      const records = scans.flatMap((scan) => scan.files?.flatMap((file) => file.records) ?? []);
      // Vibe pins this model to a revision the rate table lists under another name.
      expect(records[0]).toMatchObject({
        model: "mistral-large-4-0-3",
        rateModel: "mistral/mistral-large-4-0",
      });
    }),
  );
});
