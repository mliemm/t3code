import { expect, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { VibeSettings } from "../settings.ts";
import { makeFakeVibeAppServer } from "./fakeVibeAppServer.ts";
import { checkVibeProviderStatus } from "./status.ts";

const decodeSettings = Schema.decodeSync(VibeSettings);

const layerTest = NodeServices.layer;

// Built per test: the fake app server and its temp state are per-test.
const describeStatus = it.layer(layerTest, { buildPerTest: true });

describeStatus("Vibe provider status", (it) => {
  it.effect("discovers models, thinking levels, version and auth", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeVibeAppServer((method) => {
        if (method === "config/read")
          return {
            result: {
              config: {
                defaultModelAlias: "test-model",
                models: [
                  {
                    name: "test-reasoner",
                    alias: "test-model",
                    displayName: "Test Reasoner",
                    thinking: "xhigh",
                    thinkingLevels: ["low", "medium", "high", "xhigh"],
                    maxContextLength: 1_048_576,
                  },
                  { name: "plain", alias: "plain" },
                ],
              },
            },
          };
        if (method === "account/read")
          return { result: { account: { status: "ready", plan: { kind: "pro", name: "Pro" } } } };
        if (method === "agents/list")
          return { result: { approvalPolicies: [{ name: "ask" }, { name: "smart-approve" }] } };
        return undefined;
      });
      const windows = yield* Ref.make<ReadonlyMap<string, number>>(new Map());
      const snapshot = yield* checkVibeProviderStatus(
        decodeSettings({ enabled: true }),
        {},
        process.cwd(),
        undefined,
        undefined,
        windows,
      ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, fake.spawner));
      expect(snapshot.status).toBe("ready");
      expect(snapshot.version).toBe("3.2.9");
      expect(snapshot.auth).toMatchObject({ status: "authenticated", label: "Pro" });
      // Vibe offers smart-approve, so the mode picker gains it.
      expect(snapshot.supportedRuntimeModes).toEqual([
        "approval-required",
        "auto-accept-edits",
        "auto",
        "full-access",
      ]);
      expect(snapshot.models.map((model) => model.slug)).toEqual(["test-model", "plain"]);
      // Only a model that advertises thinking levels gets the picker.
      expect(snapshot.models[1]?.capabilities?.optionDescriptors ?? []).toEqual([]);
      expect(snapshot.models[0]?.capabilities?.optionDescriptors).toHaveLength(1);
      // The adapter answers a model's window before its first turn from this map.
      expect(Ref.getUnsafe(windows).get("test-model")).toBe(1_048_576);
      expect(Ref.getUnsafe(windows).has("plain")).toBe(false);
    }),
  );
  it.effect("reports an unauthorized account and keeps the three modes", () =>
    Effect.gen(function* () {
      const fake = yield* makeFakeVibeAppServer((method) => {
        if (method === "config/read") return { result: { config: { models: [] } } };
        if (method === "account/read") return { result: { account: { status: "unauthorized" } } };
        return undefined;
      });
      const snapshot = yield* checkVibeProviderStatus(
        decodeSettings({ enabled: true }),
        {},
        process.cwd(),
      ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, fake.spawner));
      expect(snapshot.auth).toMatchObject({ status: "unauthenticated" });
      // No smart-approve policy, so the mode picker keeps Vibe's three modes.
      expect(snapshot.supportedRuntimeModes).toEqual([
        "approval-required",
        "auto-accept-edits",
        "full-access",
      ]);
    }),
  );
});
