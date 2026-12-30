/** Tools Vibe may run unasked under every policy, so `permission = "always"` on them is safe. */
const ALWAYS_ALLOWED_TOOLS: ReadonlySet<string> = new Set([
  "read_file",
  "grep",
  "search",
  "todo",
  "skill",
  "web_search",
  "ask_user_question",
]);
const FILE_TOOLS: ReadonlySet<string> = new Set(["read_file", "grep", "write_file", "edit"]);
const SHELL_TOOLS: ReadonlySet<string> = new Set(["bash", "git_bash", "powershell"]);

type ToolRule = {
  readonly permission?: string | undefined;
  readonly allowlist?: ReadonlyArray<unknown> | undefined;
  readonly allowlist_extra?: ReadonlyArray<unknown> | undefined;
};

/**
 * A rule must start with something literal: a command, or a path's first directory. Vibe matches
 * relative file globs against absolute paths, so "*.md" covers the whole disk.
 */
export function isBoundedToolRule(rule: string, tool: string) {
  // Vibe saves these when the user always allows a path, and compares them literally.
  const [grant, scope] = /^vibe-path(?:-read)?:([a-z_]+):/.exec(rule) ?? [];
  if (scope === "exact") return true;
  if (!grant && !/^(?:[A-Za-z]:|[/\\])/.test(rule)) {
    if (FILE_TOOLS.has(tool)) return !/^[A-Za-z]?[*?[]/.test(rule);
    // In a shell, "[ ... ]" and "[[ ... ]]" are tests, not character classes.
    if (SHELL_TOOLS.has(tool) && /^\[\[? .* \]/.test(rule)) return true;
    return !/^(?:[*?]|\[.+\])/.test(rule);
  }
  const path = rule.slice(grant?.length ?? 0).replace(/^[A-Za-z]:/, "");
  const segments: string[] = [];
  // Vibe resolves ".." before matching.
  for (const segment of path.split(/[/\\]+/)) {
    if (segment === "..") segments.pop();
    else if (segment && segment !== ".") segments.push(segment);
  }
  return segments[0] !== undefined && (grant !== undefined || !/[*?[]/.test(segments[0]));
}

/**
 * The first tool rule that would skip approvals outside Full access, named as the setting to
 * change. Vibe applies these before the session's ask policy, so the policy alone proves nothing.
 */
export function unsafeToolRule(
  tools: Readonly<Record<string, ToolRule>> | undefined,
  agent: string,
): string | undefined {
  for (const [name, tool] of Object.entries(tools ?? {})) {
    const { permission } = tool;
    const allowed =
      ALWAYS_ALLOWED_TOOLS.has(name) ||
      (agent === "accept-edits" && (name === "write_file" || name === "edit"));
    if (
      permission !== undefined &&
      permission !== "ask" &&
      permission !== "never" &&
      !(allowed && permission === "always")
    ) {
      return `tools.${name}.permission`;
    }
    // Web fetch rules are literal origins. Vibe applies path grants before "never", the project
    // boundary and its check for sensitive files.
    if (
      name === "web_fetch" ||
      (permission === "never" && !FILE_TOOLS.has(name) && !SHELL_TOOLS.has(name))
    ) {
      continue;
    }
    for (const field of ["allowlist", "allowlist_extra"] as const) {
      if (
        tool[field]?.some(
          (rule) => typeof rule === "string" && !isBoundedToolRule(rule.trim(), name),
        )
      ) {
        return `tools.${name}.${field}`;
      }
    }
  }
  return undefined;
}
