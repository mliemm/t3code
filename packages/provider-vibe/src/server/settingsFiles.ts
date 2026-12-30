import { expandHomePath } from "@t3tools/provider-core/server/pathExpansion";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

/**
 * The host environment without the variables that would override an instance's own login and
 * settings. A key or home inherited from the server would silently win over the instance's.
 */
export function withoutInheritedVibeEnvironment(environment: NodeJS.ProcessEnv): NodeJS.ProcessEnv {
  const next = { ...environment };
  for (const key of Object.keys(next)) {
    if (/^(?:MISTRAL_API_KEY$|VIBE_)/iu.test(key)) delete next[key];
  }
  return next;
}

export const resolveVibeHome = Effect.fnUntraced(function* (environment: NodeJS.ProcessEnv) {
  const path = yield* Path.Path;
  // Python's Path.home() ignores HOME on Windows.
  const windows = (yield* HostProcess.Platform) === "win32";
  const userHome =
    (windows ? environment.USERPROFILE : environment.HOME) || (yield* HostProcess.HomeDirectory);
  const vibeHome = environment.VIBE_HOME?.trim();
  return path.resolve(vibeHome ? expandHomePath(vibeHome, userHome) : path.join(userHome, ".vibe"));
});

/**
 * The user and project files Vibe takes tool rules from, as they are now. Vibe uses the nearest
 * project file it trusts, so this reads every parent. It does not cover organization policies.
 */
export const readVibeSettings = Effect.fn("readVibeSettings")(function* (
  environment: NodeJS.ProcessEnv,
  cwd: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* resolveVibeHome(environment);
  const fragments = path.join(home, "config.d");
  const names = yield* fs.readDirectory(fragments).pipe(Effect.orElseSucceed(() => []));
  const files = [
    path.join(home, "config.toml"),
    ...names
      .filter((name) => name.endsWith(".toml") && !name.startsWith("."))
      .toSorted()
      .map((name) => path.join(fragments, name)),
  ];
  // Vibe looks above the folder a symlink points to.
  const root = yield* fs.realPath(cwd).pipe(Effect.orElseSucceed(() => path.resolve(cwd)));
  for (let dir = root, child = ""; dir !== child; dir = path.dirname(dir)) {
    files.push(path.join(dir, ".vibe", "config.toml"));
    child = dir;
  }
  const contents = yield* Effect.forEach(files, (file) =>
    fs.readFileString(file).pipe(
      Effect.map((text) => `${file}\0${text}`),
      Effect.orElseSucceed(() => file),
    ),
  );
  return contents.join("\0");
});
