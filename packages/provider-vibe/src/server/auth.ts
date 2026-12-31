import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderSetupError, SignInUrl } from "@t3tools/contracts/providerSetup";
import * as ProviderAuthFlow from "@t3tools/provider-core/server/providerAuthFlow";
import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import type { VibeSettings } from "../settings.ts";
import { withVibeAppServerClient } from "./appServerSupport.ts";

const decodeSetup = Schema.decodeUnknownEffect(
  Schema.Struct({
    oidcEnabled: Schema.optional(Schema.Boolean),
  }),
);
const decodeDeviceStart = Schema.decodeUnknownEffect(
  Schema.Struct({ attemptId: Schema.NonEmptyString }),
);
const decodeProgress = Schema.decodeUnknownEffect(
  Schema.Struct({
    status: Schema.Literals(["waiting", "exchanging", "completed", "failed"]),
    verificationUri: Schema.optional(Schema.NullOr(SignInUrl)),
    userCode: Schema.optional(Schema.NullOr(Schema.NonEmptyString.check(Schema.isMaxLength(256)))),
  }),
);

const decodeLogout = Schema.decodeUnknownEffect(
  Schema.Struct({ envVarStillSet: Schema.optional(Schema.NullOr(Schema.String)) }),
);

const decodeAttempt = Schema.decodeUnknownEffect(
  Schema.Struct({ attemptId: Schema.NonEmptyString, signInUrl: SignInUrl }),
);

export const makeVibeAuth = Effect.fn("makeVibeAuth")(function* (input: {
  instanceId: ProviderInstanceId;
  settings: VibeSettings;
  environment: NodeJS.ProcessEnv;
  cwd: string;
  onChanged: Effect.Effect<void>;
}) {
  const { instanceId, environment, settings, onChanged } = input;
  if (environment.MISTRAL_API_KEY?.trim()) return undefined;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const launch = { settings, environment, cwd: input.cwd, clientName: "t3-code-vibe-auth" };
  // Vibe keeps its sign-in in the OS keyring, which every Vibe home shares, unless told to use files.
  const tokenStore = environment.VIBE_TOKEN_STORE?.trim().toLowerCase();
  const credentialKey =
    tokenStore === "file" || tokenStore === "memory"
      ? `vibe:${path.resolve(expandHomePath(environment.VIBE_HOME?.trim() || "~/.vibe", home))}`
      : "vibe:keyring";
  const failed = (operation: string, detail: string) =>
    new ProviderSetupError({ instanceId, operation, detail });
  return yield* ProviderAuthFlow.make({
    instanceId,
    credentialBinding: { owner: "provider", key: credentialKey },
    methods: Effect.succeed([{ id: "mistral", name: "Mistral", type: "agent", description: null }]),
    authenticate: (_, context) =>
      withVibeAppServerClient(launch, (client) =>
        Effect.gen(function* () {
          const setup = yield* decodeSetup(yield* client.request("setup/status", {}));
          if (setup.oidcEnabled) {
            // Device flow also works when the browser and the Vibe process run on different machines.
            const attempt = yield* decodeDeviceStart(
              yield* client.request("setup/oidc-start", { flow: "device" }),
            );
            let shown = false;
            while (true) {
              const progress = yield* decodeProgress(
                yield* client.request("setup/oidc-poll", attempt),
              );
              if (progress.status === "completed") return yield* context.verifying;
              if (progress.status === "failed")
                return yield* failed("login", "Vibe sign-in failed.");
              if (!shown && progress.verificationUri && progress.userCode) {
                yield* context.setInteraction({
                  type: "deviceCode",
                  id: context.flowId,
                  url: progress.verificationUri,
                  userCode: progress.userCode,
                });
                shown = true;
              }
              yield* Effect.sleep("1 second");
            }
          }
          const attempt = yield* decodeAttempt(
            yield* client.request("setup/browser-sign-in-start", {}),
          );
          yield* context.setInteraction({
            type: "browser",
            id: context.flowId,
            url: attempt.signInUrl,
            requiresConsent: false,
          });
          // Vibe polls and stores the credential on the connection that started the attempt.
          yield* client.request("setup/browser-sign-in-complete", { attemptId: attempt.attemptId });
          yield* context.verifying;
        }),
      ).pipe(
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
        Effect.mapError(() =>
          failed("login", "Vibe sign-in failed. Check your Vibe installation and try again."),
        ),
        Effect.andThen(onChanged),
      ),
    logout: withVibeAppServerClient(launch, (client) =>
      client.request("setup/logout", {}).pipe(Effect.flatMap(decodeLogout)),
    ).pipe(
      Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      Effect.scoped,
      Effect.timeout("15 seconds"),
      Effect.mapError(() =>
        failed("logout", "Vibe could not sign out. Check how your credentials are configured."),
      ),
      // Nothing stored is already signed out; a key in the environment keeps Vibe signed in.
      Effect.map(({ envVarStillSet }) =>
        envVarStillSet
          ? `Vibe still signs in with ${envVarStillSet} from the environment.`
          : undefined,
      ),
      // A failed sign-out can still have removed one of several credentials.
      Effect.ensuring(onChanged),
    ),
  });
});
