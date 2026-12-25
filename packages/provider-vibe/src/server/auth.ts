import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import { ProviderSetupError, type ProviderAuthMethod } from "@t3tools/contracts/providerSetup";
import type { VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import * as Effect from "effect/Effect";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as ProviderAuthFlow from "@t3tools/provider-core/server/providerAuthFlow";
import type { VibeSettings } from "../settings.ts";
import { withVibeAppServerClient } from "./appServerSupport.ts";

/** The wizard's own attempt expires well inside this; the bound only stops a stuck poll. */
const SIGN_IN_TIMEOUT_MS = 300_000;
const POLL_INTERVAL = "1 second";

/**
 * Vibe reads the monthly Vibe Code allowance from the signed-in account, and an API key
 * shadows that sign-in. The browser wizard is the only way to store one, and Vibe serves
 * it only to a CLI connection with `VIBE_CLI_OIDC_ENABLED` on.
 */
const METHODS: ReadonlyArray<ProviderAuthMethod> = [
  {
    id: "browser",
    name: "Sign in with browser",
    description:
      "Opens Mistral's sign-in page. The monthly Vibe Code allowance comes from this account.",
    type: "agent",
  },
];

export interface VibeAuthOptions {
  readonly instanceId: ProviderInstanceId;
  readonly settings: VibeSettings;
  readonly environment: NodeJS.ProcessEnv;
  readonly cwd: string;
  /** Refreshes the provider snapshot so the allowance appears without a restart. */
  readonly onChanged: (signedIn: boolean) => Effect.Effect<void, ProviderSetupError>;
}

export const makeVibeAuth = Effect.fn("VibeAuth.make")(function* (options: VibeAuthOptions) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const failure = (operation: string, detail: string, cause?: unknown) =>
    new ProviderSetupError({
      instanceId: options.instanceId,
      operation,
      detail,
      ...(cause === undefined ? {} : { cause }),
    });

  const withSetupClient = <A, E, R>(
    use: (client: VibeAppServerClient["Service"]) => Effect.Effect<A, E, R>,
  ) =>
    Effect.scoped(
      withVibeAppServerClient(
        {
          settings: options.settings,
          cwd: options.cwd,
          environment: { ...options.environment, VIBE_CLI_OIDC_ENABLED: "1" },
          clientInfo: {
            name: "t3-code-provider-setup",
            version: "0.0.0",
            entrypoint: "programmatic",
          },
        },
        (client) => use(client),
      ),
    ).pipe(Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner));

  const authenticate: (
    methodId: string,
    context: ProviderAuthFlow.ProviderAuthFlowContext,
  ) => Effect.Effect<void, ProviderSetupError> = Effect.fn("VibeAuth.authenticate")(function* (
    _methodId: string,
    context: ProviderAuthFlow.ProviderAuthFlowContext,
  ) {
    const outcome = yield* withSetupClient((client) =>
      Effect.gen(function* () {
        const started = yield* client.setupOidcStart();
        let shown = false;
        while (true) {
          const poll = yield* client.setupOidcPoll(started.attemptId);
          if (poll.status === "completed") return { signedIn: true as const };
          if (poll.status === "failed")
            return {
              signedIn: false as const,
              detail: poll.detail ?? "Mistral sign-in failed. Start sign-in again.",
            };
          // The URL arrives once the attempt is registered, before the browser answers.
          if (!shown && poll.authorizationUrl) {
            shown = true;
            yield* context.setInteraction({
              type: "browser",
              id: started.attemptId,
              url: poll.authorizationUrl,
              requiresConsent: false,
            });
          }
          yield* Effect.sleep(POLL_INTERVAL);
        }
      }),
    ).pipe(
      Effect.mapError((cause) =>
        failure("start", "Mistral sign-in failed. Start sign-in again.", cause),
      ),
      Effect.timeoutOrElse({
        duration: SIGN_IN_TIMEOUT_MS,
        orElse: () =>
          Effect.fail(failure("start", "Mistral sign-in did not finish in time. Start again.")),
      }),
    );
    if (!outcome.signedIn) return yield* failure("start", outcome.detail);
    yield* context.verifying;
    yield* options.onChanged(true);
  });

  const logout = withSetupClient((client) => client.setupOidcClear()).pipe(
    Effect.mapError((cause) =>
      failure("logout", "Could not sign out of Mistral Vibe. Try again.", cause),
    ),
    Effect.andThen(options.onChanged(false)),
    Effect.as("Signed out of Mistral Vibe."),
  );

  return yield* ProviderAuthFlow.make({
    instanceId: options.instanceId,
    // The sign-in is one per machine, in Vibe's own keyring slot, so instances share it.
    credentialBinding: { owner: "provider", key: "vibe:oidc" },
    methods: Effect.succeed(METHODS),
    authenticate,
    logout,
  });
});
