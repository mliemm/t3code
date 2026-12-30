import { VIBE_DEFAULT_BINARY, VibeSettings } from "../settings.ts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import type * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as FileSystem from "effect/FileSystem";
import * as HttpClient from "effect/http/HttpClient";
import * as Path from "effect/Path";
import type * as Cause from "effect/Cause";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import type { VibeAppServerClient } from "@t3tools/vibe-app-server/client";

import * as ProviderHost from "@t3tools/provider-core/server/ProviderHost";
import * as ProviderLatestVersions from "@t3tools/provider-core/server/ProviderLatestVersions";
import { makeVibeAuth } from "./auth.ts";
import { makeVibeTextGeneration } from "./textGeneration.ts";
import { makeLazyProviderAdapter } from "@t3tools/provider-core/server/lazyAdapter";
import { turnScopedSelectionTransition } from "@t3tools/provider-core/server/selectionTransition";
import type { VibeAdapterEnv } from "./adapter.ts";
import { VibeProviderCapabilities } from "./capabilities.ts";
import { ProviderDriverError } from "@t3tools/provider-core/server/errors";
import {
  buildInitialVibeProviderSnapshot,
  checkVibeProviderStatus,
  keepVibeAllowance,
  readVibeAccountStatus,
  type VibeAccountStatus,
} from "./status.ts";
import { makeManagedServerProvider } from "@t3tools/provider-core/server/managedProvider";
import {
  defaultProviderContinuationIdentity,
  type ProviderDriver,
  type ProviderInstance,
} from "@t3tools/provider-core/server/driver";
import { withInstanceIdentity } from "@t3tools/provider-core/server/instanceIdentity";
import {
  enrichProviderSnapshotWithVersionAdvisory,
  makeCachedProviderMaintenanceResolution,
  resolveProviderMaintenanceCapabilitiesEffect,
} from "@t3tools/provider-core/server/maintenanceResolver";
import { fetchLatestVibeVersionFromPypi, makeVibeMaintenanceResolver } from "./maintenance.ts";
import {
  haveProviderSnapshotSettingsChanged,
  makeProviderSnapshotSettingsSource,
  type ProviderSnapshotSettings,
} from "@t3tools/provider-core/server/snapshotSettings";
import { VIBE_PROVIDER, resolveVibeInstanceEnvironment } from "./appServerSupport.ts";
import { discoverVibeWorkspaceSlashCommands } from "./catalog.ts";
import { vibeUsageReader, type VibeUsageEnv } from "./usage.ts";

const decodeVibeSettings = Schema.decodeSync(VibeSettings);

export type VibeDriverEnv =
  | VibeAdapterEnv
  | ChildProcessSpawner.ChildProcessSpawner
  | SecureRandom.SecureRandom
  | FileSystem.FileSystem
  | HttpClient.HttpClient
  | ProviderLatestVersions.ProviderLatestVersions
  | Path.Path
  | ProviderHost.ProviderHost;

export const VibeDriver: ProviderDriver<VibeSettings, VibeDriverEnv, VibeUsageEnv> = {
  driverKind: VIBE_PROVIDER,
  usage: vibeUsageReader,
  metadata: {
    displayName: "Vibe",
    supportsMultipleInstances: true,
  },
  configSchema: VibeSettings,
  defaultConfig: (): VibeSettings => decodeVibeSettings({}),
  create: Effect.fn("VibeDriver.create")(function* ({
    instanceId,
    displayName,
    accentColor,
    environment,
    enabled,
    config,
  }) {
    const provideSpawner = Effect.provideService(
      ChildProcessSpawner.ChildProcessSpawner,
      yield* ChildProcessSpawner.ChildProcessSpawner,
    );
    const driverError = (detail: string) =>
      Effect.mapError(
        (cause: unknown) =>
          new ProviderDriverError({ driver: VIBE_PROVIDER, instanceId, detail, cause }),
      );
    const fileSystem = yield* FileSystem.FileSystem;
    const httpClient = yield* HttpClient.HttpClient;
    const latestVersions = yield* ProviderLatestVersions.ProviderLatestVersions;
    const path = yield* Path.Path;
    const host = yield* ProviderHost.ProviderHost;
    const { cwd } = host.paths;
    const hostEnvironment = yield* HostProcess.Environment;
    const processEnv = yield* resolveVibeInstanceEnvironment(environment, hostEnvironment);
    const continuationIdentity = defaultProviderContinuationIdentity({
      driverKind: VIBE_PROVIDER,
      instanceId,
    });
    const stampInstance = withInstanceIdentity({
      instanceId,
      driverKind: VIBE_PROVIDER,
      displayName,
      accentColor,
      continuationGroupKey: continuationIdentity.continuationKey,
    });
    const effectiveConfig = { ...config, enabled } satisfies VibeSettings;
    const canInstall = ["", VIBE_DEFAULT_BINARY].includes(config.binaryPath.trim());
    // Vibe ships as the PyPI package `mistral-vibe`; only an installer proven to own the effective
    // `vibe-app-server` binary (uv's receipt, Homebrew's keg) gets an executable update command.
    const resolveMaintenance = yield* makeCachedProviderMaintenanceResolution(
      resolveProviderMaintenanceCapabilitiesEffect(
        makeVibeMaintenanceResolver(
          fetchLatestVibeVersionFromPypi().pipe(
            Effect.provideService(HttpClient.HttpClient, httpClient),
          ),
        ),
        {
          binaryPath: effectiveConfig.binaryPath,
          env: processEnv,
        },
      ).pipe(
        provideSpawner,
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
      ),
    );
    const textGeneration = yield* makeVibeTextGeneration(effectiveConfig, processEnv);

    const account = yield* Ref.make<VibeAccountStatus | undefined>(undefined);
    const smartApprove = yield* Ref.make(false);
    const rescans = yield* Queue.unbounded<string, Cause.Done>();
    yield* Effect.addFinalizer(() => Queue.end(rescans));
    const providerScope = yield* Effect.scope;
    const attachedSessions = new Map<VibeAppServerClient, () => string | undefined>();
    const accountReadLock = yield* Semaphore.make(1);
    const readLiveAccount = Effect.fn("VibeDriver.readLiveAccount")(function* () {
      for (const [client, getSessionId] of Array.from(attachedSessions).reverse()) {
        const sessionId = getSessionId();
        if (sessionId === undefined) continue;
        const status = yield* readVibeAccountStatus(client, sessionId).pipe(
          Effect.timeoutOption("5 seconds"),
          Effect.orElseSucceed(() => undefined),
        );
        if (status?._tag !== "Some" || status.value.auth.status === "unknown") continue;
        if (attachedSessions.get(client) !== getSessionId || getSessionId() !== sessionId) {
          return undefined;
        }
        const sample = keepVibeAllowance(yield* Ref.get(account), status.value);
        yield* Ref.set(account, sample);
        return sample;
      }
      return undefined;
    }, accountReadLock.withPermits(1));
    const auth = yield* makeVibeAuth({
      instanceId,
      settings: effectiveConfig,
      environment: processEnv,
      cwd,
      onChanged: Ref.set(account, undefined).pipe(
        Effect.andThen(Effect.suspend(() => snapshot.refresh)),
        Effect.ignore,
      ),
    });

    const stampIdentity: typeof stampInstance = (draft) =>
      stampInstance({
        ...draft,
        setup: { canAuthenticate: auth !== undefined, canInstall },
      });
    // The catalog's context windows, so a handoff knows a model's window before its first turn.
    const contextWindows = yield* Ref.make<ReadonlyMap<string, number>>(new Map());
    const checkProvider = readLiveAccount().pipe(
      Effect.andThen(
        checkVibeProviderStatus(
          effectiveConfig,
          processEnv,
          cwd,
          account,
          smartApprove,
          contextWindows,
        ),
      ),
      Effect.map(stampIdentity),
      provideSpawner,
    );

    const snapshotSettings = yield* makeProviderSnapshotSettingsSource(effectiveConfig);
    const snapshot = yield* makeManagedServerProvider<ProviderSnapshotSettings<VibeSettings>>({
      resolveMaintenance,
      getSettings: snapshotSettings.getSettings,
      streamSettings: snapshotSettings.streamSettings,
      haveSettingsChanged: haveProviderSnapshotSettingsChanged,
      initialSnapshot: (settings) =>
        buildInitialVibeProviderSnapshot(settings.provider).pipe(Effect.map(stampIdentity)),
      checkProvider,
      checkUsageLimits: readLiveAccount().pipe(
        Effect.map((status) => status && { usageLimits: status.usageLimits, auth: status.auth }),
      ),
      enrichSnapshot: ({ settings, snapshot: currentSnapshot, publishSnapshot }) =>
        resolveMaintenance().pipe(
          Effect.flatMap((maintenanceCapabilities) =>
            enrichProviderSnapshotWithVersionAdvisory(currentSnapshot, maintenanceCapabilities, {
              enableProviderUpdateChecks: settings.enableProviderUpdateChecks,
            }),
          ),
          Effect.flatMap(publishSnapshot),
          Effect.provideService(HttpClient.HttpClient, httpClient),
          Effect.provideService(ProviderLatestVersions.ProviderLatestVersions, latestVersions),
        ),
    }).pipe(driverError("Failed to build Mistral Vibe snapshot."));

    const refreshAttachedAccount = Effect.gen(function* () {
      const current = yield* snapshot.getSnapshot;
      if (current.auth.status === "unauthenticated") yield* readLiveAccount();
      else yield* snapshot.refreshUsage!();
      const latest = yield* Ref.get(account);
      if (latest && !Equal.equals(latest.auth, current.auth)) yield* snapshot.refresh;
    });

    const orchestrationAdapter = yield* makeLazyProviderAdapter({
      instanceId,
      driver: VIBE_PROVIDER,
      // Windows cannot replace the app server's files while a session runs it.
      requiresInstallationWhileRunning: true,
      getCapabilities: () => Effect.succeed(VibeProviderCapabilities),
      planSelectionTransition: () => Effect.succeed(turnScopedSelectionTransition()),
      loadModule: () => import("./adapter.ts"),
      create: ({ makeVibeAdapter }) =>
        makeVibeAdapter({
          instanceId,
          settings: effectiveConfig,
          environment: processEnv,
          refreshLimits: snapshot.refreshUsage!().pipe(
            Effect.timeoutOption("3 seconds"),
            Effect.ignore,
            Effect.andThen(Ref.get(account)),
            Effect.map((sample) => sample?.usageLimits),
          ),
          onWorkspaceRescan: (cwd) => Queue.offer(rescans, cwd).pipe(Effect.asVoid),
          getContextWindow: (model) => Ref.getUnsafe(contextWindows).get(model),
          onSessionAuthenticationRequired: Ref.set(account, {
            auth: { status: "unauthenticated", type: "vibe", label: "Vibe" },
            usageLimits: undefined,
          }).pipe(
            accountReadLock.withPermits(1),
            Effect.andThen(snapshot.refresh.pipe(Effect.forkIn(providerScope))),
            Effect.asVoid,
          ),
          onSessionAttached: Effect.fn("VibeDriver.onSessionAttached")(
            function* (client, getSessionId) {
              if (attachedSessions.has(client)) {
                attachedSessions.delete(client);
                attachedSessions.set(client, getSessionId);
              } else {
                yield* Effect.acquireRelease(
                  Effect.sync(() => attachedSessions.set(client, getSessionId)),
                  () => Effect.sync(() => void attachedSessions.delete(client)),
                );
              }
              yield* refreshAttachedAccount.pipe(Effect.forkScoped);
            },
          ),
        }),
    });

    return {
      instanceId,
      driverKind: VIBE_PROVIDER,
      continuationIdentity,
      displayName,
      accentColor,
      enabled,
      snapshot: {
        ...snapshot,
        refreshUsage: Effect.fn("VibeDriver.refreshUsage")(function* () {
          if ((yield* snapshot.getSnapshot).auth.status === "unauthenticated") {
            yield* snapshot.refresh;
            return;
          }
          yield* snapshot.refreshUsage!();
          const sample = yield* Ref.get(account);
          if (sample?.auth.status !== "unauthenticated") return;
          if ((yield* snapshot.getSnapshot).auth.status !== "unauthenticated") {
            yield* snapshot.refresh;
          }
        }),
      },
      ...(auth ? { auth } : {}),
      workspaceRescans: Stream.fromQueue(rescans),
      snapshotForCwd: (workspaceCwd) =>
        !effectiveConfig.enabled
          ? snapshot.getSnapshot
          : Effect.all([
              snapshot.getSnapshot,
              discoverVibeWorkspaceSlashCommands(effectiveConfig, processEnv, workspaceCwd).pipe(
                provideSpawner,
                driverError("Failed to discover Vibe workspace skills."),
              ),
            ]).pipe(
              Effect.map(([machineSnapshot, slashCommands]) => ({
                ...machineSnapshot,
                slashCommands,
                slashCommandsPending: false,
              })),
            ),
      orchestrationAdapter,
      textGeneration,
      investigatesCheckout: true,
    } satisfies ProviderInstance;
  }),
};
