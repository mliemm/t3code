import { isProviderNativeImageAttachment } from "@t3tools/provider-core/server/attachmentPrompt";
import { ProviderAdapterProtocolError } from "@t3tools/provider-core/server/ProviderAdapter";
import type { ChatAttachment } from "@t3tools/contracts/chatAttachment";
import {
  type ProviderInstanceEnvironment,
  ProviderDriverKind,
} from "@t3tools/contracts/providerInstance";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import {
  DEFAULT_VIBE_LOCAL_MODEL_ID,
  VIBE_DEFAULT_BINARY,
  vibeModelEnvironmentVariableKey,
  type VibeSettings,
} from "../settings.ts";
import {
  mergeProviderInstanceEnvironment,
  withVendorCliInstallPath,
} from "@t3tools/provider-core/server/instanceEnvironment";
import { vibeApprovalResult, vibeCallback, vibeQuestionResult } from "./callbacks.ts";
import { asRecord, nonEmpty } from "./record.ts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as VibeAppServer from "@t3tools/vibe-app-server/client";
import * as VibeError from "@t3tools/vibe-app-server/errors";

export const VIBE_PROVIDER = ProviderDriverKind.make("vibe");

/**
 * Applies a `history/entryUpdated` patch: RFC 6902 add/replace/remove plus Vibe's non-standard
 * `append`, which streams assistant text by concatenating onto an existing string.
 */
export function applyVibeHistoryPatch(
  target: Record<string, unknown>,
  patch: ReadonlyArray<unknown>,
): Record<string, unknown> {
  // Copies only the containers a patch touches: cloning the entry would recopy all streamed text
  // on every delta.
  const copies = new Set<object>();
  const copyOnce = <T extends object>(value: T): T => {
    if (copies.has(value)) return value;
    const copy = (Array.isArray(value) ? [...value] : { ...value }) as T;
    copies.add(copy);
    return copy;
  };
  const result = copyOnce(target);
  for (const operation of patch) {
    const op = asRecord(operation);
    const segments = (nonEmpty(op?.["path"]) ?? "")
      .split("/")
      .slice(1)
      .map((segment) => segment.replaceAll("~1", "/").replaceAll("~0", "~"));
    if (!op || segments.length === 0) continue;
    let cursor: unknown = result;
    for (const segment of segments.slice(0, -1)) {
      if (typeof cursor !== "object" || cursor === null || !Object.hasOwn(cursor, segment)) {
        cursor = undefined;
        break;
      }
      const parent = cursor as Record<string, unknown>;
      const child = parent[segment];
      cursor = typeof child === "object" && child !== null ? copyOnce(child) : child;
      parent[segment] = cursor;
    }
    if (typeof cursor !== "object" || cursor === null) continue;
    const key = segments[segments.length - 1]!;
    const value = op["value"];
    if (Array.isArray(cursor)) {
      const index = key === "-" ? cursor.length : Number(key);
      if (!Number.isInteger(index) || index < 0 || index > cursor.length) continue;
      if (op["op"] === "remove") cursor.splice(index, 1);
      else if (op["op"] === "add") cursor.splice(index, 0, value);
      else if (op["op"] === "append" && typeof cursor[index] === "string")
        cursor[index] = `${cursor[index]}${typeof value === "string" ? value : ""}`;
      else cursor[index] = value;
      continue;
    }
    const record = cursor as Record<string, unknown>;
    if (op["op"] === "remove") {
      delete record[key];
    } else if (op["op"] === "append" || op["op"] === "add" || op["op"] === "replace") {
      const current = Object.hasOwn(record, key) ? record[key] : undefined;
      Object.defineProperty(record, key, {
        value:
          op["op"] === "append"
            ? `${typeof current === "string" ? current : ""}${typeof value === "string" ? value : ""}`
            : value,
        writable: true,
        enumerable: true,
        configurable: true,
      });
    }
  }
  return result;
}

export const DEFAULT_VIBE_MODEL = "mistral-large-4-0";

export class VibeSignInRequiredError extends Schema.TaggedError<VibeSignInRequiredError>()(
  "VibeSignInRequiredError",
  {},
) {
  override get message(): string {
    return "Sign in to Mistral Vibe on the T3 Code host, then try again.";
  }
}

class VibeFullAccessUnavailableError extends Schema.TaggedError<VibeFullAccessUnavailableError>()(
  "VibeFullAccessUnavailableError",
  {},
) {
  override get message(): string {
    return "Vibe kept its approval prompts enabled. Choose another permission mode to continue.";
  }
}

/** Vibe may have taken the request, so T3 never sends it again after this. */
export class VibeRequestUnconfirmedError extends Schema.TaggedError<VibeRequestUnconfirmedError>()(
  "VibeRequestUnconfirmedError",
  { cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return "Vibe did not confirm the request. It may still have acted on it.";
  }
}

/** T3's own words for why a mode can't be used, so they may be shown. */
export class VibeModeUnavailableError extends Schema.TaggedError<VibeModeUnavailableError>()(
  "VibeModeUnavailableError",
  { detail: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

class VibeModelUnavailableError extends Schema.TaggedError<VibeModelUnavailableError>()(
  "VibeModelUnavailableError",
  {
    model: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Vibe can't run the model "${this.model}" on your Mistral account right now. Choose another Vibe model, then retry.`;
  }
}

const isVibeRequestError = Schema.is(VibeError.VibeAppServerRequestError);

// Vibe gives a model the account cannot run no error code of its own, only these sentences.
const VIBE_MODEL_REJECTIONS = ["Unknown model:", "This configuration runs "];

/** Vibe's rejection of a model pick, in `session/start` or `config/model/write`. */
export const vibeModelPickError = (model: string, cause: unknown): unknown => {
  if (!isVibeRequestError(cause) || cause.code !== "invalid_params") return cause;
  const message = nonEmpty(asRecord(cause.cause)?.["message"]);
  return VIBE_MODEL_REJECTIONS.some((rejection) => message?.startsWith(rejection))
    ? new VibeModelUnavailableError({ model, cause })
    : cause;
};

type VibeAppServerSettings = Pick<
  VibeSettings,
  "binaryPath" | "localModelEnabled" | "localModelBaseUrl" | "localModelId"
>;

export const resolveVibeInstanceEnvironment: typeof mergeProviderInstanceEnvironment = (
  environment: ProviderInstanceEnvironment | undefined,
  hostEnvironment = process.env,
) =>
  mergeProviderInstanceEnvironment(
    environment?.map((variable) => ({
      ...variable,
      name: vibeModelEnvironmentVariableKey(variable.name),
    })),
    Object.fromEntries(
      Object.entries(hostEnvironment)
        // A key or home inherited from the server would override the instance's own login and
        // settings, so only the instance's variables reach Vibe.
        .filter(([name]) => !/^(?:MISTRAL_API_KEY$|VIBE_)/iu.test(name))
        .map(([name, value]) => [vibeModelEnvironmentVariableKey(name), value]),
    ),
  ).pipe(Effect.flatMap((merged) => withVendorCliInstallPath(merged)));

function buildVibeEnvironment(
  settings: VibeAppServerSettings | null | undefined,
  environment?: NodeJS.ProcessEnv,
): NodeJS.ProcessEnv | undefined {
  if (!settings?.localModelEnabled) return environment;
  const apiBase = settings.localModelBaseUrl.trim() || "http://127.0.0.1:11434/v1";
  const model = settings.localModelId.trim() || DEFAULT_VIBE_LOCAL_MODEL_ID;
  return {
    ...environment,
    VIBE_PROVIDERS: JSON.stringify([
      {
        name: "local",
        api_base: apiBase,
        api_style: "openai",
        backend: "generic",
        api_key_env_var: "",
      },
    ]),
    VIBE_MODELS: JSON.stringify([
      {
        name: model,
        provider: "local",
        alias: "local",
        input_price: 0,
        output_price: 0,
      },
    ]),
    // Without a Mistral key, Vibe refuses to open a session on its own default model.
    VIBE_ACTIVE_MODEL: "local",
  };
}

export function resolveVibeModelId(model: string | null | undefined): string {
  return model?.trim() || DEFAULT_VIBE_MODEL;
}

export const readVibeImageAttachments = Effect.fn("VibeAppServer.readImageAttachments")(function* (
  attachments: ReadonlyArray<ChatAttachment>,
  resolveAttachmentPath: (attachment: ChatAttachment) => string | null,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  return yield* Effect.forEach(attachments.filter(isProviderNativeImageAttachment), (attachment) =>
    Effect.gen(function* () {
      const path = resolveAttachmentPath(attachment);
      if (path === null) {
        return yield* new ProviderAdapterProtocolError({
          driver: VIBE_PROVIDER,
          detail: "Vibe could not resolve the attached image.",
          reason: "attachment_unreadable",
        });
      }
      const bytes = yield* fileSystem.readFile(path).pipe(
        Effect.mapError(
          (cause) =>
            new ProviderAdapterProtocolError({
              driver: VIBE_PROVIDER,
              detail: "Vibe could not read the attached image.",
              reason: "attachment_unreadable",
              cause,
            }),
        ),
      );
      return {
        type: "image",
        attachment: {
          source: { kind: "inline", data: Buffer.from(bytes).toString("base64") },
          alias: attachment.name,
          mimeType: attachment.mimeType,
        },
      };
    }),
  );
});

export const isUntrustedVibeFolder = Effect.fn("VibeAppServer.isUntrustedFolder")(function* (
  client: VibeAppServer.VibeAppServerClient,
  cwd: string,
) {
  const result = yield* client
    .request("workspace/trust/status", { cwd })
    .pipe(Effect.timeout("5 seconds"));
  return asRecord(result)?.["status"] === "untrusted";
});

const VIBE_REVIEW_TOOLS = ["read_file", "grep"];

export const vibeEphemeralSession = (cwd: string, tools: "none" | "review") => ({
  kind: "ephemeral",
  agentConfig: {
    cwd,
    headless: true,
    agent: "ask",
    autoApprove: false,
    ...(tools === "review" ? { enabledTools: VIBE_REVIEW_TOOLS } : { disabledTools: ["*"] }),
    trustWorkspace: false,
  },
  sessionOnly: true,
});

export const confirmVibeReadOnly = Effect.fn("VibeAppServer.confirmReadOnly")(function* (
  client: VibeAppServer.VibeAppServerClient,
  sessionId: string,
) {
  const result = yield* client
    .request("runtime/read", { sessionId })
    .pipe(Effect.timeout("5 seconds"));
  const runtime = asRecord(asRecord(result)?.["runtime"]);
  const tools = runtime?.["tools"];
  return (
    runtime?.["bypassToolPermissions"] === false &&
    Array.isArray(tools) &&
    tools.some((tool) => asRecord(tool)?.["name"] === "read_file") &&
    tools.every((tool) => VIBE_REVIEW_TOOLS.includes(nonEmpty(asRecord(tool)?.["name"]) ?? ""))
  );
});

/** Vibe's agent, its permission mode. Vibe's managed configuration can keep approvals on. */
export function vibeAgentForRuntimeMode(runtimeMode: RuntimeMode): {
  readonly agent: string;
  readonly autoApprove: boolean;
} {
  switch (runtimeMode) {
    case "auto":
      return { agent: "smart-approve", autoApprove: false };
    case "approval-required":
      return { agent: "ask", autoApprove: false };
    case "auto-accept-edits":
      return { agent: "accept-edits", autoApprove: false };
    case "full-access":
      return { agent: "accept-edits", autoApprove: true };
  }
}

/** Why a Vibe runtime reply does not prove the permission mode T3 asked for. */
export function vibePermissionProblem(
  agent: ReturnType<typeof vibeAgentForRuntimeMode>,
  response: unknown,
): VibeFullAccessUnavailableError | VibeModeUnavailableError | undefined {
  const runtime = asRecord(asRecord(response)?.["runtime"]);
  const bypasses = runtime?.["bypassToolPermissions"];
  const policy = asRecord(runtime?.["activeApprovalPolicy"])?.["name"];
  if (agent.autoApprove)
    return bypasses === true ? undefined : new VibeFullAccessUnavailableError();
  if (bypasses === true)
    return new VibeModeUnavailableError({
      detail:
        "Your Vibe settings skip all approvals. Turn off bypass_tool_permissions in Vibe, or choose Full access.",
    });
  return bypasses === false && (policy === undefined || policy === agent.agent)
    ? undefined
    : new VibeModeUnavailableError({
        detail: "Vibe did not confirm the permission mode. Try again.",
      });
}

export const unsupportedRequest = (method: string) =>
  new VibeError.VibeAppServerRequestError({
    method,
    code: "method_not_found",
    detail: "Unsupported vibe-app-server request.",
  });

/** `disabledTools` hides MCP tools, but Vibe would still start the user's MCP servers. */
export const withoutVibeServers = (environment: NodeJS.ProcessEnv): NodeJS.ProcessEnv => ({
  ...environment,
  VIBE_ENABLE_MCP: "false",
  VIBE_ENABLE_CONNECTORS: "false",
});

interface VibeAppServerSpawnInput {
  readonly settings: VibeAppServerSettings | null | undefined;
  /** The session's cwd: the thread's checkout when it owns a worktree. */
  readonly cwd: string;
  readonly environment: NodeJS.ProcessEnv | undefined;
  readonly clientName: string;
  readonly capabilities: unknown;
}

/**
 * Spawns `vibe-app-server` in `cwd` and completes the initialize handshake.
 * Scoped: closing the scope kills the process.
 */
export const spawnVibeAppServer = Effect.fn("VibeAppServerSupport.spawnVibeAppServer")(function* (
  input: VibeAppServerSpawnInput,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const command = input.settings?.binaryPath || VIBE_DEFAULT_BINARY;
  const env = buildVibeEnvironment(input.settings, input.environment);
  const child = yield* spawner
    .spawn(
      ChildProcess.make(command, [], {
        // A server that ignores SIGTERM must not block scope close (and the request timeout).
        forceKillAfter: "1 second",
        cwd: input.cwd,
        ...(env !== undefined ? { env, extendEnv: false } : {}),
      }),
    )
    .pipe(
      Effect.mapError(
        (cause): VibeError.VibeAppServerError =>
          new VibeError.VibeAppServerProtocolError({
            detail: `Failed to spawn ${command}.`,
            cause,
          }),
      ),
    );
  const client = yield* VibeAppServer.makeChildProcessClient(child);
  // Vibe exits at once on SIGTERM, dropping a sign-in renewal Mistral has already accepted, which
  // signs the user out. It finishes the renewal when its input ends.
  yield* Effect.addFinalizer(() =>
    Stream.run(Stream.empty, child.stdin).pipe(
      Effect.andThen(child.exitCode),
      Effect.timeoutOption("5 seconds"),
      Effect.ignore,
      Effect.andThen(child.kill({ forceKillAfter: "1 second" }).pipe(Effect.ignore)),
    ),
  );
  const initialized = yield* client.initialize({
    clientName: input.clientName,
    clientVersion: "0.0.0",
    capabilities: input.capabilities,
  });
  yield* client.initialized();
  return { client, ...initialized };
});

/** Runs `use` against a non-interactive `vibe-app-server` client. */
export const withVibeAppServerClient = Effect.fn("VibeAppServerSupport.withVibeAppServerClient")(
  function* <A, E, R>(
    input: Pick<VibeAppServerSpawnInput, "cwd"> &
      Partial<Pick<VibeAppServerSpawnInput, "settings" | "environment" | "clientName">>,
    use: (
      client: VibeAppServer.VibeAppServerClient,
      serverInfo: VibeAppServer.ServerInfo,
    ) => Effect.Effect<A, E, R>,
  ): Effect.fn.Return<
    A,
    E | VibeError.VibeAppServerError,
    R | ChildProcessSpawner.ChildProcessSpawner | Scope.Scope
  > {
    const scope = yield* Scope.Scope;
    const { client, serverInfo } = yield* spawnVibeAppServer({
      settings: input.settings,
      cwd: input.cwd,
      environment: input.environment,
      clientName: input.clientName ?? "t3-code",
      // Non-interactive contexts (probe, text generation) cannot answer prompts: advertise
      // callbacks so delivery is accepted, then resolve them immediately as declined.
      capabilities: { callbackKinds: ["approval", "user_input"] },
    });
    const settlementFailed = yield* Deferred.make<never, VibeError.VibeAppServerProtocolError>();
    yield* client.handleUnknownServerRequest((method, params) => {
      if (method !== "callback/call") {
        return Effect.fail(unsupportedRequest(method));
      }
      const { callbackId, sessionId, kind } = vibeCallback(params) ?? {};
      if (!callbackId || !sessionId) return Effect.succeed({ accepted: false });
      return client
        .callbackResult({
          sessionId,
          callbackId,
          result:
            kind === "user_input"
              ? vibeQuestionResult([], {}, true)
              : vibeApprovalResult("decline"),
        })
        .pipe(
          Effect.timeout("5 seconds"),
          Effect.catch((cause) =>
            Deferred.fail(
              settlementFailed,
              new VibeError.VibeAppServerProtocolError({
                detail: "Could not settle a Vibe callback in a non-interactive operation.",
                cause,
              }),
            ),
          ),
          Effect.forkIn(scope),
          Effect.as({ callbackId, accepted: true }),
        );
    });
    return yield* Effect.raceFirst(use(client, serverInfo), Deferred.await(settlementFailed));
  },
);
