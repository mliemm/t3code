import type { ModelCapabilities } from "@t3tools/contracts/model";
import type { ServerProviderUsageLimits } from "@t3tools/contracts/providerUsageLimits";
import type { ServerProviderAuth, ServerProviderModel } from "@t3tools/contracts/server";
import {
  DEFAULT_VIBE_LOCAL_MODEL_ID,
  VIBE_DEFAULT_BINARY,
  type VibeSettings,
} from "../settings.ts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { createModelCapabilities } from "@t3tools/shared/model";

import {
  buildSelectOptionDescriptor,
  buildServerProvider,
  isCommandMissingCause,
  providerModelsFromSettings,
  resolveProviderProbeTimeoutMs,
  type ServerProviderDraft,
} from "@t3tools/provider-core/server/snapshotProbe";
import type { AccountView, ConfigView, VibeAppServerClient } from "@t3tools/vibe-app-server/client";
import {
  DEFAULT_VIBE_MODEL,
  vibeEphemeralSession,
  withoutVibeServers,
  withVibeAppServerClient,
} from "./appServerSupport.ts";
import { VIBE_BUILTIN_COMMANDS } from "./catalog.ts";
import { accountViewToUsageLimits } from "./usageLimits.ts";

const VIBE_PRESENTATION = {
  displayName: "Vibe",
  badgeLabel: "Early Access",
  showInteractionModeToggle: false,
  supportedRuntimeModes: ["approval-required", "auto-accept-edits", "full-access"] as const,
} as const;

const EMPTY_CAPABILITIES: ModelCapabilities = createModelCapabilities({
  optionDescriptors: [],
});

const fallbackModelsFor = (settings: VibeSettings): ReadonlyArray<ServerProviderModel> => [
  {
    slug: settings.localModelEnabled ? "local" : DEFAULT_VIBE_MODEL,
    name: settings.localModelEnabled
      ? settings.localModelId.trim() || DEFAULT_VIBE_LOCAL_MODEL_ID
      : "Mistral Large 4",
    isCustom: false,
    isDefault: true,
    capabilities: EMPTY_CAPABILITIES,
  },
];

const PROBE_TIMEOUT_MS = 30_000;

const encodeVibeAllowanceFingerprintKey = Schema.encodeEffect(
  Schema.fromJsonString(
    Schema.Tuple([
      Schema.Literal("vibe-allowance"),
      Schema.String,
      Schema.NullOr(Schema.String),
      Schema.NullOr(Schema.String),
    ]),
  ),
);

function authFromAccount(account: AccountView): ServerProviderAuth {
  switch (account.status) {
    case "ready":
      return {
        status: "authenticated",
        type: "vibe",
        label: account.plan?.title?.trim() || account.plan?.name?.trim() || "Vibe",
      };
    case "missing_key":
    case "unauthorized":
      return { status: "unauthenticated", type: "vibe", label: "Vibe" };
    default:
      return { status: "unknown" };
  }
}

/** Thinking levels advertised by a model become a select option descriptor, like Grok's effort picker. */
function buildVibeCapabilities(model: {
  thinkingLevels?: ReadonlyArray<string> | undefined;
  thinking?: string | undefined;
}): ModelCapabilities {
  const levels = (model.thinkingLevels ?? []).filter((level) => level.trim().length > 0);
  if (levels.length === 0) return EMPTY_CAPABILITIES;
  return createModelCapabilities({
    optionDescriptors: [
      buildSelectOptionDescriptor({
        id: "thinking",
        label: "Thinking",
        options: levels.map((level) => ({
          value: level,
          label: level,
          ...(model.thinking === level ? { isDefault: true } : {}),
        })),
      }),
    ],
  });
}

/** The context window each model advertises, keyed by the slug the picker uses. */
function vibeContextWindows(config: ConfigView): ReadonlyMap<string, number> {
  const windows = new Map<string, number>();
  for (const entry of config.models ?? []) {
    const slug = entry.alias?.trim() || entry.name.trim();
    const size = entry.maxContextLength;
    if (slug && typeof size === "number" && size > 0) windows.set(slug, size);
  }
  return windows;
}

function vibeModelsFromConfig(
  config: ConfigView,
  fallback: ReadonlyArray<ServerProviderModel>,
): ReadonlyArray<ServerProviderModel> {
  const entries = config.models ?? [];
  if (entries.length === 0) return [...fallback];
  const seen = new Set<string>();
  const models: ServerProviderModel[] = [];
  for (const entry of entries) {
    const slug = entry.alias?.trim() || entry.name.trim();
    if (!slug || seen.has(slug) || entry.requires != null) continue;
    seen.add(slug);
    models.push({
      slug,
      name: entry.displayName?.trim() || entry.name.trim() || slug,
      isCustom: false,
      ...(config.defaultModelAlias === slug ? { isDefault: true } : {}),
      capabilities: buildVibeCapabilities(entry),
    });
  }
  // A listed catalog is the answer, also when it leaves no model this account can run.
  return models;
}

export const buildInitialVibeProviderSnapshot = Effect.fn(
  "VibeStatus.buildInitialVibeProviderSnapshot",
)(function* (settings: VibeSettings) {
  const checkedAt = yield* Effect.map(DateTime.now, DateTime.formatIso);
  const models = providerModelsFromSettings(
    fallbackModelsFor(settings),
    settings.customModels,
    EMPTY_CAPABILITIES,
  );
  return buildServerProvider({
    presentation: VIBE_PRESENTATION,
    enabled: settings.enabled,
    checkedAt,
    models,
    slashCommands: VIBE_BUILTIN_COMMANDS,
    probe: {
      installed: false,
      version: null,
      status: "warning",
      auth: { status: "unknown" },
      message: settings.enabled
        ? "Checking Mistral Vibe availability..."
        : "Vibe is disabled in T3 Code settings.",
    },
  });
});

const readVibeAllowanceFingerprint = Effect.fn("VibeStatus.readAllowanceFingerprint")(function* (
  client: VibeAppServerClient,
  sessionId: string,
) {
  // Identity/read fetches over the network on a cold start like account/read. Legacy identity
  // errors still degrade to no fingerprint, but a timeout fails the whole account sample so the
  // enclosing read budgets drop it and keep the last known status instead of publishing fresh
  // limits without a fingerprint, which split one account into rows per environment.
  const identity = yield* client.identityRead(sessionId).pipe(
    Effect.orElseSucceed(() => null),
    Effect.timeout("10 seconds"),
  );
  const accountId = identity?.id.trim();
  if (!accountId) return undefined;
  const hash = yield* Digest.Digest;
  // Use provider-issued IDs so linked environments match without sending an e-mail or raw IDs.
  const key = yield* encodeVibeAllowanceFingerprintKey([
    "vibe-allowance",
    accountId,
    identity?.workspace?.id.trim() || null,
    identity?.organization?.id.trim() || null,
  ]);
  return yield* hash.digestHex(Digest.sha256, new TextEncoder().encode(key));
});

interface VibeProbeResult {
  /** Absent when Vibe gave no answer, which says nothing about whether Auto still works. */
  readonly smartApprove?: boolean | undefined;
  readonly version: string | null;
  readonly models: ReadonlyArray<ServerProviderModel>;
  /** The context window each model advertises, keyed by the slug the picker uses. */
  readonly contextWindows?: ReadonlyMap<string, number>;
  readonly installed: boolean;
  readonly message?: string;
  readonly account?: VibeAccountStatus | undefined;
}

export interface VibeAccountStatus {
  readonly auth: ServerProviderAuth;
  readonly usageLimits: ServerProviderUsageLimits | undefined;
}

export const readVibeAccountStatus = Effect.fn("VibeStatus.readAccountStatus")(function* (
  client: VibeAppServerClient,
  sessionId: string,
) {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  const account = yield* client.accountRead(sessionId).pipe(
    Effect.catchTags({
      VibeAppServerRequestError: (error) =>
        error.code === "unauthorized"
          ? Effect.succeed({ status: "unauthorized" as const })
          : Effect.fail(error),
    }),
  );
  const usageLimits = accountViewToUsageLimits(account, checkedAt);
  const credentialFingerprint =
    account.status === "ready"
      ? yield* readVibeAllowanceFingerprint(client, sessionId).pipe(
          Effect.provide(Digest.layerWebCrypto),
        )
      : undefined;
  return {
    auth: authFromAccount(account),
    usageLimits: credentialFingerprint ? { ...usageLimits, credentialFingerprint } : usageLimits,
  } satisfies VibeAccountStatus;
});

/** Decides which of the last sample and a new answer to publish. */
export const keepVibeAllowance = (
  previous: VibeAccountStatus | undefined,
  next: VibeAccountStatus,
): VibeAccountStatus => {
  const last = previous?.usageLimits;
  if (next.auth.status !== "authenticated" || !previous || !last?.credentialFingerprint)
    return next;
  const fingerprint = next.usageLimits?.credentialFingerprint;
  // Vibe answers without an identity when its lookup fails. Published without a fingerprint, the
  // same account would show up as a second usage counter.
  if (!fingerprint) return previous;
  // An answer without a budget does not withdraw the last allowance read for the same account.
  return next.usageLimits?.unavailable?.reason === "unsupported" &&
    fingerprint === last.credentialFingerprint &&
    last.windows.length > 0
    ? { ...next, usageLimits: last }
    : next;
};

const probeVibeAppServer = Effect.fn("VibeStatus.probeVibeAppServer")(function* (
  settings: VibeSettings,
  environment: NodeJS.ProcessEnv,
  probeCwd: string,
): Effect.fn.Return<VibeProbeResult, never, ChildProcessSpawner.ChildProcessSpawner> {
  let version: string | null = null;
  const fallbackModels = fallbackModelsFor(settings);
  const fallback = (message: string, installed = true): VibeProbeResult => ({
    version,
    models: fallbackModels,
    installed,
    message,
  });
  return yield* Effect.scoped(
    withVibeAppServerClient(
      {
        settings,
        cwd: probeCwd,
        environment: withoutVibeServers(environment),
        clientName: "t3-code-provider-probe",
      },
      (client, serverInfo) =>
        Effect.gen(function* () {
          version = serverInfo.version;
          let config = yield* client.configRead();
          let account: VibeAccountStatus | undefined;
          let smartApprove: boolean | undefined;
          // `account/read` only answers for a session; an ephemeral one is deleted right after.
          yield* client.sessionStart(vibeEphemeralSession(probeCwd, "none")).pipe(
            Effect.flatMap(({ state }) =>
              Effect.gen(function* () {
                account = yield* readVibeAccountStatus(client, state.session.id).pipe(
                  Effect.orElseSucceed(() => undefined),
                );
                // Vibe fetches its model catalog for a session; before that it lists only its built-in model.
                yield* client.sessionReadyWait(state.session.id).pipe(Effect.ignore);
                config = yield* client.configRead();
                // Vibe rejects this method when it names a session.
                const policies = yield* client.request("agents/list", {}).pipe(
                  Effect.flatMap(
                    Schema.decodeUnknownEffect(
                      Schema.Struct({
                        approvalPolicies: Schema.Array(Schema.Struct({ name: Schema.String })),
                      }),
                    ),
                  ),
                  Effect.timeoutOption("2 seconds"),
                  Effect.orElseSucceed(Option.none),
                );
                if (Option.isSome(policies))
                  smartApprove = policies.value.approvalPolicies.some(
                    (policy) => policy.name === "smart-approve",
                  );
              }).pipe(
                Effect.ensuring(
                  client
                    .sessionDelete(state.session.id)
                    .pipe(Effect.timeoutOption("2 seconds"), Effect.ignore),
                ),
              ),
            ),
            // Vibe starts no session without credentials, so the refusal is the account's answer.
            Effect.catchIf(
              (error) =>
                error._tag === "VibeAppServerRequestError" && error.code === "unauthorized",
              () =>
                Effect.sync(() => {
                  account = {
                    auth: authFromAccount({ status: "unauthorized" }),
                    usageLimits: undefined,
                  };
                }),
            ),
            // A cold start fetches the account and catalog; within the 30-second probe limit.
            Effect.timeoutOption("20 seconds"),
            Effect.ignore,
          );
          return {
            version,
            smartApprove,
            models: vibeModelsFromConfig(
              // Vibe's own default needs a Mistral key, which a local setup may not have.
              settings.localModelEnabled ? { ...config, defaultModelAlias: "local" } : config,
              fallbackModels,
            ),
            installed: true,
            account,
            contextWindows: vibeContextWindows(config),
          } satisfies VibeProbeResult;
        }),
    ),
  ).pipe(
    Effect.timeoutOption(resolveProviderProbeTimeoutMs("vibe", PROBE_TIMEOUT_MS, environment)),
    Effect.map((option) =>
      Option.getOrElse(option, () => fallback("Vibe app server timed out while probing.")),
    ),
    Effect.catchCause((cause) => {
      const failure = Option.getOrUndefined(Cause.findErrorOption(cause));
      const missing =
        failure?._tag === "VibeAppServerProtocolError" && isCommandMissingCause(failure.cause);
      const message = missing
        ? `Mistral Vibe (\`${settings.binaryPath || VIBE_DEFAULT_BINARY}\`) is not installed or not on PATH.`
        : version === null &&
            failure?._tag === "VibeAppServerRequestError" &&
            failure.code === "terminated"
          ? "The Vibe app server exited while starting. Reinstalling Mistral Vibe may fix it."
          : "Vibe app server probe failed.";
      return Effect.logWarning("Vibe app server probe failed").pipe(
        Effect.annotateLogs({ failure: failure?._tag ?? "unexpected" }),
        Effect.map(() => fallback(message, !missing)),
      );
    }),
  );
});

export const checkVibeProviderStatus = Effect.fn("VibeStatus.checkVibeProviderStatus")(function* (
  settings: VibeSettings,
  environment: NodeJS.ProcessEnv,
  probeCwd: string,
  accountCache?: Ref.Ref<VibeAccountStatus | undefined>,
  smartApproveCache?: Ref.Ref<boolean>,
  contextWindows?: Ref.Ref<ReadonlyMap<string, number>>,
): Effect.fn.Return<ServerProviderDraft, never, ChildProcessSpawner.ChildProcessSpawner> {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  if (!settings.enabled) {
    return yield* buildInitialVibeProviderSnapshot(settings);
  }
  const cache = accountCache ?? (yield* Ref.make<VibeAccountStatus | undefined>(undefined));
  const cachedBefore = yield* Ref.get(cache);
  const probe = yield* probeVibeAppServer(settings, environment, probeCwd);
  // The adapter answers a model's context window before its first turn, so keep the catalog's.
  if (contextWindows && probe.contextWindows) yield* Ref.set(contextWindows, probe.contextWindows);
  // A live update published while the probe ran is newer; otherwise the probe's own read wins.
  const account = yield* Ref.updateAndGet(cache, (cached) =>
    cached !== cachedBefore || !probe.account || (cached && probe.account.auth.status === "unknown")
      ? cached
      : keepVibeAllowance(cached, probe.account),
  );
  // One slow answer must not take Auto away from threads that use it.
  const smartApprove = smartApproveCache
    ? yield* Ref.updateAndGet(smartApproveCache, (last) => probe.smartApprove ?? last)
    : probe.smartApprove;
  const models = providerModelsFromSettings(
    probe.models,
    settings.customModels,
    EMPTY_CAPABILITIES,
  );
  return buildServerProvider({
    presentation: smartApprove
      ? {
          ...VIBE_PRESENTATION,
          supportedRuntimeModes: ["approval-required", "auto-accept-edits", "auto", "full-access"],
        }
      : VIBE_PRESENTATION,
    enabled: true,
    checkedAt,
    models,
    slashCommands: VIBE_BUILTIN_COMMANDS,
    probe: {
      installed: probe.installed,
      version: probe.version,
      // Only a live session can check sign-in, so Vibe stays selectable once its handshake completes.
      status: probe.version === null ? "error" : probe.message ? "warning" : "ready",
      auth: account?.auth ?? { status: "unknown" },
      ...(probe.message ? { message: probe.message } : {}),
      ...(account?.usageLimits ? { usageLimits: account.usageLimits } : {}),
    },
  });
});
