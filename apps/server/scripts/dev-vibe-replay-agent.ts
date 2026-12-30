#!/usr/bin/env node
// oxlint-disable effecttsgo/global-date
/**
 * A free vibe-app-server for dev servers and e2e scenarios. It answers the requests the Vibe
 * adapter makes and plays one fixed turn, so the real adapter, orchestration, and UI run without
 * a Mistral account. The request handling follows fakeVibeAppServer.ts, which the adapter's unit
 * tests pin; the notifications are the ones those tests send by hand.
 */
import * as NodeReadline from "node:readline";

const SESSION_ID = "replay-session";
const REPLY = "VIBE_REPLAY_OK";

interface JsonRpcMessage {
  readonly id?: string | number | null;
  readonly method?: string;
  readonly params?: Record<string, unknown>;
}

interface AgentConfig {
  readonly agent?: string;
  readonly autoApprove?: boolean;
  readonly cwd?: string;
}

const send = (message: Record<string, unknown>) =>
  process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", ...message })}\n`);

const turn = (id: string, status: string) => ({ id, sessionId: SESSION_ID, status });

function runAgent() {
  let agentConfig: AgentConfig = {};
  // The settings this process runs, which `config/model/write` reports back.
  let activeModel = { alias: "replay-model", thinking: "off" };
  let turns = 0;
  let eventId = 0;

  // The adapter settles a turn on these three, in this order: the turn opens, its reply lands,
  // then the turn closes.
  const playTurn = (turnId: string) => {
    send({
      method: "turn/started",
      params: { sessionId: SESSION_ID, turn: turn(turnId, "in_progress") },
    });
    // projectHistoryEntry reads epoch millis for these two, not ISO strings.
    const now = Date.now();
    send({
      method: "history/entryAdded",
      params: {
        sessionId: SESSION_ID,
        eventId: ++eventId,
        entry: {
          id: `entry-${turnId}`,
          sessionId: SESSION_ID,
          turnId,
          type: "message",
          role: "assistant",
          generationStatus: "completed",
          content: [{ type: "text", text: REPLY }],
          createdAt: now,
          updatedAt: now,
        },
      },
    });
    send({
      method: "turn/completed",
      params: { sessionId: SESSION_ID, turn: turn(turnId, "completed") },
    });
  };

  const answer = (
    method: string,
    params: Record<string, unknown>,
  ): Record<string, unknown> | undefined => {
    switch (method) {
      case "initialize":
        return {
          serverInfo: { name: "vibe-app-server", version: "3.2.9" },
          // Vibe 3.2 reports protocol 1, which is what unlocks native fork.
          protocolVersion: 1,
        };
      case "runtime/read": {
        const bypassToolPermissions = agentConfig.autoApprove === true;
        return {
          runtime: {
            bypassToolPermissions,
            activeApprovalPolicy: {
              name: bypassToolPermissions ? "auto-approve" : agentConfig.agent,
            },
          },
        };
      }
      case "config/read":
        return {
          config: {
            models: [
              {
                alias: "replay-model",
                name: "replay-model",
                displayName: "Replay Model",
                maxContextLength: 131_072,
              },
            ],
            defaultModelAlias: "replay-model",
          },
        };
      case "config/effective/read":
        return { config: { tools: {} } };
      case "config/reload":
        return { status: "applied" };
      // The adapter writes the thread's model before every turn, and a refusal fails the turn.
      case "config/model/write":
        activeModel = {
          alias: (params["modelAlias"] as string | undefined) ?? activeModel.alias,
          thinking: (params["reasoningEffort"] as string | undefined) ?? activeModel.thinking,
        };
        return { status: "applied", runtime: { config: { activeModel } } };
      case "account/read":
        return { account: { status: "ready", plan: { kind: "replay", name: "Replay" } } };
      case "session/start":
      case "session/resume":
        agentConfig = (params["agentConfig"] ?? {}) as AgentConfig;
        return { state: { session: { id: SESSION_ID, cwd: agentConfig.cwd } } };
      case "session/ready/wait":
      case "session/delete":
        return {};
      case "session/history/list":
        return { items: [] };
      case "agents/list":
        return { approvalPolicies: [{ name: "ask" }, { name: "auto-approve" }] };
      case "turn/steer":
        return { accepted: true };
      default:
        return undefined;
    }
  };

  const handle = (message: JsonRpcMessage) => {
    const id = message.id;
    const method = message.method ?? "";
    const params = message.params ?? {};
    if (method === "session/stop") {
      // Answer, then exit: the adapter closes the connection once this reply lands.
      process.stdout.write(`${JSON.stringify({ jsonrpc: "2.0", id, result: {} })}\n`, () =>
        process.exit(0),
      );
      return;
    }
    if (method === "turn/start") {
      const turnId = `turn-${++turns}`;
      send({ id, result: { turn: turn(turnId, "in_progress") } });
      playTurn(turnId);
      return;
    }
    const result = answer(method, params);
    if (result === undefined) {
      send({ id, error: { code: -32601, message: "Method not found" } });
      return;
    }
    send({ id, result });
  };

  const input = NodeReadline.createInterface({ input: process.stdin, crlfDelay: Infinity });
  input.on("line", (line) => {
    if (line.trim().length === 0) return;
    let message: JsonRpcMessage;
    try {
      message = JSON.parse(line) as JsonRpcMessage;
    } catch {
      process.stderr.write("dev vibe replay agent ignored a line that is not JSON\n");
      return;
    }
    // A notification carries no id and takes no answer.
    if (message.id === undefined || message.id === null) return;
    handle(message);
  });
}

if (import.meta.main) runAgent();
