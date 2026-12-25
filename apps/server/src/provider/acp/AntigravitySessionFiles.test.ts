import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import {
  antigravitySessionBelongsToOtherWorkspace,
  removeAntigravitySessionFiles,
  retireAntigravityRuntimeTempDirs,
} from "./AntigravitySessionFiles.ts";

const SESSION_ID = "047c62f6-607b-44db-bfbe-f83b67e9e8b1";

const varint = (value: number): number[] => {
  const bytes: number[] = [];
  while (value >= 0x80) {
    bytes.push((value & 0x7f) | 0x80);
    value = Math.floor(value / 0x80);
  }
  return [...bytes, value];
};
const protoField = (number: number, value: string | Uint8Array) => {
  const bytes = typeof value === "string" ? new TextEncoder().encode(value) : value;
  return [...varint(number * 8 + 2), ...varint(bytes.length), ...bytes];
};
const proto = (...parts: number[][]) => Uint8Array.from(parts.flat());

function encodeTrajectoryMetadata(input: {
  readonly sessionId?: string;
  readonly workspaceUris: ReadonlyArray<string>;
}) {
  return proto(
    ...input.workspaceUris.map((uri) => protoField(1, proto(protoField(1, uri)))),
    ...(input.sessionId === undefined ? [] : [protoField(6, input.sessionId)]),
    ...input.workspaceUris.map((uri) => protoField(7, uri)),
  );
}

function writeNativeSessionDb(dbPath: string, blob?: Uint8Array) {
  const database = new NodeSqlite.DatabaseSync(dbPath);
  try {
    database.exec("CREATE TABLE trajectory_metadata_blob (id TEXT PRIMARY KEY, data BLOB)");
    if (blob !== undefined)
      database.prepare("INSERT INTO trajectory_metadata_blob VALUES (?, ?)").run("main", blob);
  } finally {
    database.close();
  }
}

const makeNativeSessionFixture = Effect.fn("makeNativeSessionFixture")(function* (input: {
  readonly sessionId?: string;
  readonly workspacePaths: ReadonlyArray<string>;
  readonly metadataSessionId?: string;
  readonly corruptBlob?: boolean;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-session-files-" });
  const profileDirectory = path.join(root, "profile");
  const acpDirectory = path.join(profileDirectory, "antigravity-acp");
  const conversations = path.join(acpDirectory, "conversations");
  const annotations = path.join(acpDirectory, "annotations");
  const sessionId = input.sessionId ?? SESSION_ID;
  const brain = path.join(acpDirectory, "brain", sessionId);
  const base = path.join(conversations, sessionId);
  const annotationFile = path.join(annotations, `${sessionId}.pbtxt`);

  for (const dir of [conversations, annotations, brain])
    yield* fs.makeDirectory(dir, { recursive: true });

  const blob = input.corruptBlob
    ? Uint8Array.from([0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff])
    : encodeTrajectoryMetadata({
        sessionId: input.metadataSessionId ?? sessionId,
        workspaceUris: input.workspacePaths.map((entry) => NodeURL.pathToFileURL(entry).href),
      });
  writeNativeSessionDb(`${base}.db`, blob);
  for (const [file, contents] of [
    [`${base}.db-wal`, "wal"],
    [`${base}.db-shm`, "shm"],
    [path.join(brain, "output.txt"), "artifact"],
    [annotationFile, "annotation"],
  ] as const)
    yield* fs.writeFileString(file, contents);

  return { root, profileDirectory, base, brain, annotationFile, sessionId };
});

type Fixture = Effect.Success<ReturnType<typeof makeNativeSessionFixture>>;
const sessionFiles = (fixture: Fixture) => [
  `${fixture.base}.db`,
  fixture.brain,
  fixture.annotationFile,
];
const expectExists = Effect.fn(function* (entries: ReadonlyArray<readonly [string, boolean]>) {
  const fs = yield* FileSystem.FileSystem;
  for (const [entry, exists] of entries) expect(yield* fs.exists(entry)).toBe(exists);
});
const expectSessionKept = (fixture: Fixture) =>
  expectExists(sessionFiles(fixture).map((file) => [file, true] as const));
const removeSession = (fixture: Fixture, cwd: string) =>
  removeAntigravitySessionFiles({
    profileDirectory: fixture.profileDirectory,
    sessionId: fixture.sessionId,
    cwd,
  });
const belongsElsewhere = (fixture: Fixture, cwd: string, sessionId = fixture.sessionId) =>
  antigravitySessionBelongsToOtherWorkspace({
    profileDirectory: fixture.profileDirectory,
    sessionId,
    cwd,
  });

it.layer(NodeServices.layer)("removeAntigravitySessionFiles", (it) => {
  it.effect(
    "removes Antigravity 1.5+ session files without a .meta sidecar when the DB matches cwd",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const cwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-antigravity-setup-" });
        const realCwd = yield* fs.realPath(cwd);
        const fixture = yield* makeNativeSessionFixture({
          workspacePaths: [realCwd, cwd],
        });

        yield* removeSession(fixture, cwd);

        yield* expectExists([
          [`${fixture.base}.db`, false],
          [`${fixture.base}.db-wal`, false],
          [`${fixture.base}.db-shm`, false],
          [fixture.brain, false],
          [fixture.annotationFile, false],
          [path.dirname(fixture.base), true],
        ]);
      }),
  );

  it.effect("keeps a 1.5+ session DB whose metadata belongs to a different workspace", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const projectCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-project-" });
      const helperCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-helper-" });
      const fixture = yield* makeNativeSessionFixture({ workspacePaths: [projectCwd] });

      yield* removeSession(fixture, helperCwd);
      yield* expectSessionKept(fixture);
    }),
  );

  it.effect("keeps a 1.5+ session DB that also includes an additional workspace", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const helperCwd = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-helper-" });
      const attachmentsDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-attachments-" });
      const fixture = yield* makeNativeSessionFixture({
        workspacePaths: [helperCwd, attachmentsDir],
      });

      yield* removeSession(fixture, helperCwd);
      yield* expectSessionKept(fixture);
    }),
  );
});

it.layer(NodeServices.layer)("antigravitySessionBelongsToOtherWorkspace", (it) => {
  it.effect("is true only when cwd is none of the session's recorded workspaces", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const checkout = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-checkout-" });
      const worktree = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-worktree-" });
      const attachmentsDir = yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-attachments-" });
      const fixture = yield* makeNativeSessionFixture({
        workspacePaths: [checkout, attachmentsDir],
      });
      expect(yield* belongsElsewhere(fixture, checkout)).toBe(false);
      expect(yield* belongsElsewhere(fixture, worktree)).toBe(true);

      // Either id casing must match (copied metadata vs installed name),
      // and any UUID version gets the check: a v7 id recorded for
      // another workspace is not silently treated as ours.
      const version7Id = "047c62f6-607b-74db-bfbe-f83b67e9e8b1";
      const cases = [
        {
          fixture: yield* makeNativeSessionFixture({
            workspacePaths: [checkout],
            metadataSessionId: SESSION_ID.toUpperCase(),
          }),
          sessionId: SESSION_ID,
          cwd: worktree,
          expected: true,
        },
        {
          fixture: yield* makeNativeSessionFixture({
            sessionId: SESSION_ID.toUpperCase(),
            workspacePaths: [checkout],
            metadataSessionId: SESSION_ID,
          }),
          sessionId: SESSION_ID.toUpperCase(),
          cwd: worktree,
          expected: true,
        },
        {
          fixture: yield* makeNativeSessionFixture({
            sessionId: version7Id,
            workspacePaths: [checkout],
          }),
          sessionId: version7Id,
          cwd: worktree,
          expected: true,
        },
      ];
      for (const { fixture: entry, sessionId, cwd, expected } of cases)
        expect(yield* belongsElsewhere(entry, cwd, sessionId)).toBe(expected);
      const version7 = cases[2]!.fixture;
      expect(yield* belongsElsewhere(version7, checkout, version7Id)).toBe(false);
    }),
  );
});

it.layer(NodeServices.layer)("retireAntigravityRuntimeTempDirs", (it) => {
  it.effect("moves leftovers aside at once and deletes them, plus older retirees, later", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const parent = yield* fs.makeTempDirectoryScoped();
      const runtimeTemp = path.join(parent, "abc123");
      const orphan = path.join(runtimeTemp, "run-orphan", "_MEI123");
      yield* fs.makeDirectory(orphan, { recursive: true });
      yield* fs.writeFileString(path.join(orphan, "payload.bin"), "stale");
      yield* fs.makeDirectory(path.join(parent, "abc123.old-unfinished", "runtime"), {
        recursive: true,
      });
      yield* fs.makeDirectory(path.join(parent, "other-instance"));

      const removeRetired = yield* retireAntigravityRuntimeTempDirs(runtimeTemp);
      expect(yield* fs.exists(runtimeTemp)).toBe(false);
      const retired = (yield* fs.readDirectory(parent)).filter((entry) =>
        entry.startsWith("abc123.old-"),
      );
      expect(retired).toHaveLength(2);

      yield* removeRetired;
      expect((yield* fs.readDirectory(parent)).toSorted()).toEqual(["other-instance"]);
    }),
  );
});
