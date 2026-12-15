import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe } from "@effect/vitest";
import * as Effect from "effect/Effect";

import { VibeOrchestratorReplayHarness } from "../src/orchestration-v2/Adapters/VibeAdapterV2.testkit.ts";
import { itRunsReplayFixtures, runReplayFixture } from "./ProviderReplayFixtures.ts";

describe("Vibe replay fixtures", () => {
  itRunsReplayFixtures("vibe", (input) =>
    runReplayFixture({ ...input, harness: VibeOrchestratorReplayHarness }).pipe(
      Effect.provide(NodeCrypto.layerSecureRandom),
    ),
  );
});
