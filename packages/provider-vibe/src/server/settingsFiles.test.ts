import { describe, expect, it } from "@effect/vitest";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { readVibeSettings, withoutInheritedVibeEnvironment } from "./settingsFiles.ts";

describe("withoutInheritedVibeEnvironment", () => {
  it("drops the key and home the server would pass down", () => {
    expect(
      withoutInheritedVibeEnvironment({
        PATH: "/usr/bin",
        HOME: "/home/me",
        MISTRAL_API_KEY: "sk-server",
        VIBE_HOME: "/server/vibe",
        VIBE_PROFILE: "work",
      }),
    ).toEqual({ PATH: "/usr/bin", HOME: "/home/me" });
  });

  it("keeps a name that only starts with the prefix", () => {
    expect(withoutInheritedVibeEnvironment({ VIBES: "1", MISTRAL_API_KEYS: "2" })).toEqual({
      VIBES: "1",
      MISTRAL_API_KEYS: "2",
    });
  });
});

describe("readVibeSettings", () => {
  it.effect("reads the home file, its fragments and every project file above the folder", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
        const home = path.join(root, "home");
        const project = path.join(root, "work", "repo");
        yield* fs.makeDirectory(path.join(home, "config.d"), { recursive: true });
        yield* fs.makeDirectory(path.join(project, "src"), { recursive: true });
        yield* fs.makeDirectory(path.join(root, "work", ".vibe"), { recursive: true });
        yield* fs.writeFileString(path.join(home, "config.toml"), "home-rules");
        yield* fs.writeFileString(path.join(home, "config.d", "10-work.toml"), "fragment-rules");
        yield* fs.writeFileString(path.join(home, "config.d", ".hidden.toml"), "hidden-rules");
        yield* fs.writeFileString(path.join(home, "config.d", "notes.txt"), "not-a-fragment");
        yield* fs.writeFileString(path.join(root, "work", ".vibe", "config.toml"), "parent-rules");

        const environment = { VIBE_HOME: home };
        const settings = yield* readVibeSettings(environment, project);
        expect(settings).toContain("home-rules");
        expect(settings).toContain("fragment-rules");
        expect(settings).toContain("parent-rules");
        expect(settings).not.toContain("hidden-rules");
        expect(settings).not.toContain("not-a-fragment");

        // An edit is what makes T3 reload, so the fingerprint has to move with the file.
        yield* fs.writeFileString(path.join(home, "config.toml"), "home-rules-edited");
        expect(yield* readVibeSettings(environment, project)).not.toBe(settings);

        // A file that did not exist yet still counts, so creating it is an edit too.
        const before = yield* readVibeSettings(environment, project);
        yield* fs.makeDirectory(path.join(root, ".vibe"), { recursive: true });
        yield* fs.writeFileString(path.join(root, ".vibe", "config.toml"), "root-rules");
        const after = yield* readVibeSettings(environment, project);
        expect(after).not.toBe(before);
        expect(after).toContain("root-rules");
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("reads the same files twice when nothing changed", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
        const home = path.join(root, "home");
        yield* fs.makeDirectory(home, { recursive: true });
        yield* fs.writeFileString(path.join(home, "config.toml"), "home-rules");
        const environment = { VIBE_HOME: home };
        expect(yield* readVibeSettings(environment, root)).toBe(
          yield* readVibeSettings(environment, root),
        );
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
  );
});
