import { describe } from "@effect/vitest";

import { VibeOrchestratorReplayHarness } from "../Adapters/VibeAdapterV2.testkit.ts";
import { itRunsReplayFixtures, runReplayFixture } from "./ProviderReplayFixtures.ts";

describe("Vibe replay fixtures", () => {
  itRunsReplayFixtures("vibe", (input) =>
    runReplayFixture({ ...input, harness: VibeOrchestratorReplayHarness }),
  );
});
