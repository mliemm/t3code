import { describe, expect, it } from "@effect/vitest";

import type { ConfigView } from "@t3tools/vibe-app-server/client";

import { authFromAccount, buildVibeCapabilities, vibeModelsFromConfig } from "./status.ts";
import { vibeTurnFailure } from "./adapter.ts";

describe("vibeModelsFromConfig", () => {
  it("maps config models to provider models with the default flagged", () => {
    const config = {
      defaultModelAlias: "mistral-large-4-0-3",
      models: [
        {
          name: "mistral-large-4-0",
          alias: "mistral-large-4-0-3",
          displayName: "Mistral Large 4",
          thinkingLevels: ["low", "medium", "high"],
          thinking: "high",
        },
        { name: "devstral-small", alias: "devstral-small-2", displayName: "Devstral Small" },
      ],
    } as unknown as ConfigView;
    const models = vibeModelsFromConfig(config);
    expect(models.map((m) => m.slug)).toEqual(["mistral-large-4-0-3", "devstral-small-2"]);
    expect(models[0]?.isDefault).toBe(true);
    expect(models[0]?.name).toBe("Mistral Large 4");
    expect(models[1]?.isDefault).toBeUndefined();
  });

  it("falls back when the server lists no models", () => {
    const models = vibeModelsFromConfig({ models: [] } as unknown as ConfigView);
    expect(models.length).toBeGreaterThan(0);
    expect(models.some((m) => m.isDefault === true)).toBe(true);
  });
});

describe("buildVibeCapabilities", () => {
  it("exposes thinking levels as a select option", () => {
    const capabilities = buildVibeCapabilities({
      thinkingLevels: ["low", "high"],
      thinking: "high",
    });
    const descriptor = capabilities.optionDescriptors?.[0];
    expect(descriptor?.type).toBe("select");
    expect(
      descriptor && "options" in descriptor ? descriptor.options.map((o) => o.id) : [],
    ).toEqual(["low", "high"]);
  });

  it("returns empty capabilities without thinking levels", () => {
    expect(buildVibeCapabilities({}).optionDescriptors).toEqual([]);
  });
});

describe("vibeTurnFailure", () => {
  it.each([-31001, "rate_limit"])("classifies Vibe's %s rate-limit code as usage_limit", (code) => {
    const failure = vibeTurnFailure({ code, message: "raw provider error" });
    expect(failure).toMatchObject({
      class: "usage_limit",
      code: String(code),
      message: "Vibe usage limit reached.",
    });
  });

  it.each(["usage_limit", "model_billing_denied"])(
    "classifies a refused payment (%s) as usage_limit and keeps the provider's reason",
    (code) => {
      expect(vibeTurnFailure({ code, message: "No credit left." })).toMatchObject({
        class: "usage_limit",
        code,
        message: "Vibe usage limit reached: No credit left.",
      });
    },
  );

  it("classifies other errors as provider_error and keeps the app server's message", () => {
    const failure = vibeTurnFailure({ code: -32603, message: "boom" });
    expect(failure?.class).toBe("provider_error");
    expect(failure?.message).toBe("Vibe turn failed: boom");
  });

  it("tells the user what to do when the session store is full", () => {
    const failure = vibeTurnFailure({
      code: "HarnessStoreCapacityError",
      message: "recovery journal is at capacity",
    });
    expect(failure).toMatchObject({
      class: "provider_error",
      code: "HarnessStoreCapacityError",
      message:
        "Vibe's session store for this thread is full. Retry the turn, or start a new thread if it fails again.",
    });
  });

  it("falls back to a generic message when the app server sends none", () => {
    expect(vibeTurnFailure({ code: -32603 })?.message).toBe("Vibe turn failed.");
    expect(vibeTurnFailure({ code: -32603, message: "" })?.message).toBe("Vibe turn failed.");
  });

  it("reads the upstream status out of an unmarshalled mid-stream error and marks it retryable", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message:
        "Response validation failed: 3 validation errors for Unmarshaller\n" +
        "body.data.id\n" +
        "  Field required [type=missing, input_value={'error': {'object': 'err...'raw_status_code': 502}}, input_type=dict]\n" +
        "body.data.model\n" +
        "  Field required [type=missing, input_value={'error': {'object': 'err...'raw_status_code': 502}}, input_type=dict]\n" +
        "body.data.choices\n" +
        "  Field required [type=missing, input_value={'error': {'object': 'err...'raw_status_code': 502}}, input_type=dict]",
    });
    expect(failure).toMatchObject({
      class: "provider_error",
      code: "backend_error",
      retryable: true,
      message:
        "Vibe's model request was cut mid-response by an HTTP 502 from the model server. Retry the turn, or try another model if it keeps failing.",
    });
  });

  it("marks an unmarshalled error without a readable status retryable too", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message:
        "Response validation failed: 1 validation error for Unmarshaller\n" +
        "body.data.id\n" +
        "  Field required [type=missing, input_value={'error': {'object': 'error'}}, input_type=dict]",
    });
    expect(failure).toMatchObject({ class: "provider_error", retryable: true });
    expect(failure?.message).not.toContain("Unmarshaller");
  });

  it("does not mark an unmarshalled client error retryable", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message:
        "Response validation failed: 1 validation error for Unmarshaller\n" +
        "body.data.id\n" +
        "  Field required [type=missing, input_value={'error': {'object': 'err...'raw_status_code': 401}}, input_type=dict]",
    });
    expect(failure).toMatchObject({
      class: "provider_error",
      retryable: null,
      message:
        "Vibe's model request was cut mid-response by an HTTP 401 from the model server. Retry the turn, or try another model if it keeps failing.",
    });
  });

  it("keeps a plain backend error's message and leaves it unmarked", () => {
    const failure = vibeTurnFailure({ code: "backend_error", message: "The model is gone." });
    expect(failure).toMatchObject({
      class: "provider_error",
      retryable: null,
      message: "Vibe turn failed: The model is gone.",
    });
  });

  it("marks Vibe's wrapped mid-stream error retryable", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message: "Mistral stream error (1110): The model stream was interrupted before it completed.",
    });
    expect(failure).toMatchObject({
      class: "provider_error",
      code: "backend_error",
      retryable: true,
      message:
        "Vibe turn failed: Mistral stream error (1110): The model stream was interrupted before it completed.",
    });
  });

  it("leaves a stream error with another message unmarked", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message: "Mistral stream error (1000): Invalid request.",
    });
    expect(failure).toMatchObject({ class: "provider_error", retryable: null });
  });

  it("marks an API error with a 5xx status retryable", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message:
        'API error occurred: Status 520 Content-Type "text/html; charset=UTF-8". ' +
        "Body: <!DOCTYPE html><html><head><title>mistral.ai | 520: Web server is returning an unknown error</title></head></html>",
    });
    expect(failure).toMatchObject({
      class: "provider_error",
      retryable: true,
      message:
        "Vibe's model request failed with an HTTP 520 from the model server. Retry the turn, or try another model if it keeps failing.",
    });
  });

  it("marks an API error with a 429 status retryable", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message: 'API error occurred: Status 429 Content-Type "application/json".',
    });
    expect(failure).toMatchObject({ class: "provider_error", retryable: true });
  });

  it("keeps an API error with a client status readable and unmarked", () => {
    const failure = vibeTurnFailure({
      code: "backend_error",
      message: 'API error occurred: Status 400 Content-Type "application/json". Body: bad request',
    });
    expect(failure).toMatchObject({
      class: "provider_error",
      retryable: null,
      message:
        'Vibe turn failed: API error occurred: Status 400 Content-Type "application/json". Body: bad request',
    });
  });
});

describe("authFromAccount", () => {
  it("shows the subscription label for a signed-in account", () => {
    const auth = authFromAccount({
      status: "ready",
      plan: { kind: "chat", name: "Pro", title: "Pro" },
    });
    expect(auth).toEqual({
      status: "authenticated",
      type: "vibe",
      label: "Pro",
    });
  });
});
