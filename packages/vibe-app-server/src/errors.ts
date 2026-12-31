import * as Schema from "effect/Schema";

export class VibeAppServerRequestError extends Schema.TaggedError<VibeAppServerRequestError>()(
  "VibeAppServerRequestError",
  {
    method: Schema.String,
    code: Schema.String,
    detail: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return "Vibe app-server request failed.";
  }
}

export class VibeAppServerProtocolError extends Schema.TaggedError<VibeAppServerProtocolError>()(
  "VibeAppServerProtocolError",
  {
    detail: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return "Vibe app-server protocol error.";
  }
}

export class VibeAppServerTerminatedError extends Schema.TaggedError<VibeAppServerTerminatedError>()(
  "VibeAppServerTerminatedError",
  {
    exitCode: Schema.NullOr(Schema.Number),
    /** Set when a signal ended the process, which an out-of-memory kill does. */
    signal: Schema.optional(Schema.String),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.signal
      ? `vibe-app-server was killed by ${this.signal}.`
      : `vibe-app-server exited (code ${this.exitCode ?? "unknown"}).`;
  }
}

export type VibeAppServerError =
  | VibeAppServerRequestError
  | VibeAppServerProtocolError
  | VibeAppServerTerminatedError;
