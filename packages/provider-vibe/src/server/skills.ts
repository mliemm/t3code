import type { ServerProviderSkill } from "@t3tools/contracts/server";
import type { VibeSkill } from "@t3tools/vibe-app-server/client";
import { resolveProviderProbeTimeoutMs } from "@t3tools/provider-core/server/snapshotProbe";
import { matchInlineSkills } from "@t3tools/shared/inlineSkills";
import * as Effect from "effect/Effect";

import type { VibeSettings } from "../settings.ts";
import { withVibeAppServerClient } from "./appServerSupport.ts";

const SKILLS_TIMEOUT_MS = 30_000;
// Vibe's scope names, as the composer's source labels know them.
const SCOPES: Readonly<Record<string, string>> = { builtin: "system", global: "user" };

export function vibeProviderSkills(
  skills: ReadonlyArray<VibeSkill>,
): ReadonlyArray<ServerProviderSkill> {
  return skills.flatMap((skill) => {
    const name = skill.name.trim();
    if (!name) return [];
    const description = skill.description?.trim();
    const scope = skill.scope?.trim();
    return [
      {
        name,
        // `skills/list` names no file.
        path: `vibe:skill:${name}`,
        enabled: skill.enabled !== false,
        ...(description ? { description } : {}),
        ...(scope ? { scope: SCOPES[scope] ?? scope } : {}),
        ...(skill.userInvocable === false ? { userInvocable: false } : {}),
      },
    ];
  });
}

// As Vibe's `_skill_invocation.py` finds code, where a mention invokes nothing.
const FENCED_CODE = /^[ \t]*(`{3,}|~{3,})[\s\S]*?(?:^[ \t]*\1|(?![\s\S]))/gm;
const INLINE_CODE = /(`+)[^`\n]*?\1/g;
// Same length, so match offsets still index the original, and not a space.
const blank = (code: string) => "\0".repeat(code.length);

/** The composer writes `$name`; Vibe invokes a skill on `/name`. Code and other `$` text stay. */
export function vibeSkillPrompt(text: string, skills: ReadonlyArray<ServerProviderSkill>): string {
  const invocable = skills.filter((skill) => skill.enabled && skill.userInvocable !== false);
  let prompt = "";
  let end = 0;
  const prose = text.replace(FENCED_CODE, blank).replace(INLINE_CODE, blank);
  for (const match of matchInlineSkills(prose, invocable)) {
    prompt += `${text.slice(end, match.start)}/${match.skill.name}`;
    end = match.end;
  }
  return prompt + text.slice(end);
}

/** What a thread opened in `cwd` can invoke, read from a short-lived app server. */
export const discoverVibeSkills = Effect.fn("discoverVibeSkills")(function* (
  settings: VibeSettings,
  environment: NodeJS.ProcessEnv,
  cwd: string,
) {
  const { skills } = yield* withVibeAppServerClient(
    { settings, cwd, environment, clientInfo: { name: "t3-code-skills", version: "0.0.0" } },
    (client) => client.skillsList({ cwd }),
  ).pipe(
    Effect.scoped,
    Effect.timeout(resolveProviderProbeTimeoutMs("vibe", SKILLS_TIMEOUT_MS, environment)),
  );
  return vibeProviderSkills(skills);
});
