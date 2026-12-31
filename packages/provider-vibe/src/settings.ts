import { TrimmedString } from "@t3tools/contracts/baseSchemas";
import { CustomModelSetting } from "@t3tools/contracts/model";
import { makeBinaryPathSetting, makeProviderSettingsSchema } from "@t3tools/contracts/settings";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

export const VIBE_DEFAULT_BINARY = "vibe-app-server";
const AUTO_COMPACT_THRESHOLD_PATTERN = /^(?:|[1-9]\d{4,5}|1000000)$/;

export const VibeSettings = makeProviderSettingsSchema(
  {
    enabled: Schema.Boolean.pipe(
      Schema.withDecodingDefault(Effect.succeed(false)),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
    binaryPath: makeBinaryPathSetting(VIBE_DEFAULT_BINARY).pipe(
      Schema.annotateKey({
        title: "Command",
        description: "Program to run, as a name or a full path.",
        providerSettingsForm: { placeholder: VIBE_DEFAULT_BINARY, clearWhenEmpty: "omit" },
      }),
    ),
    autoCompactThreshold: TrimmedString.check(
      Schema.isPattern(AUTO_COMPACT_THRESHOLD_PATTERN),
    ).pipe(
      Schema.withDecodingDefault(Effect.succeed("")),
      Schema.annotateKey({
        title: "Auto-compact after",
        description: "From 10,000 to 1,000,000 tokens.",
        providerSettingsForm: { placeholder: "e.g. 300000", short: true, clearWhenEmpty: "omit" },
      }),
    ),
    customModels: Schema.Array(CustomModelSetting).pipe(
      Schema.withDecodingDefault(Effect.succeed([])),
      Schema.annotateKey({ providerSettingsForm: { hidden: true } }),
    ),
  },
  {
    order: ["binaryPath", "autoCompactThreshold"],
  },
);
export type VibeSettings = typeof VibeSettings.Type;
