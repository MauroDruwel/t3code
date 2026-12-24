import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqlite from "node:sqlite";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";

import { resolveAntigravityInstanceDirectories } from "../antigravityAuthSupport.ts";
import {
  AntigravitySessionImportError,
  importAntigravitySessionState,
} from "./AntigravitySessionImport.ts";

const isImportError = Schema.is(AntigravitySessionImportError);
const conversationId = "047c62f6-607b-44db-bfbe-f83b67e9e8b1";
const providerInstanceId = ProviderInstanceId.make("antigravity");

const writeNativeState = (databasePath: string, value: string) =>
  Effect.sync(() => {
    const database = new NodeSqlite.DatabaseSync(databasePath);
    try {
      database.exec(
        "CREATE TABLE IF NOT EXISTS native_state (value TEXT NOT NULL); DELETE FROM native_state;",
      );
      database.prepare("INSERT INTO native_state VALUES (?)").run(value);
    } finally {
      database.close();
    }
  });

const readNativeState = (databasePath: string) =>
  Effect.sync(() => {
    const database = new NodeSqlite.DatabaseSync(databasePath, { readOnly: true });
    try {
      const row = database.prepare("SELECT value FROM native_state").get() as
        | { value: string }
        | undefined;
      return row?.value;
    } finally {
      database.close();
    }
  });

const makeFixture = Effect.fn(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-import-" }));
  const sourceStore = path.join(root, "source");
  const transcriptPath = path.join(
    sourceStore,
    "brain",
    conversationId,
    ".system_generated",
    "logs",
    "transcript.jsonl",
  );
  const sourceDatabase = path.join(sourceStore, "conversations", `${conversationId}.db`);
  yield* fs.makeDirectory(path.dirname(transcriptPath), { recursive: true });
  yield* fs.writeFileString(transcriptPath, "{}\n");
  yield* fs.makeDirectory(path.dirname(sourceDatabase), { recursive: true });
  yield* writeNativeState(sourceDatabase, "previous snapshot");
  const sourceMetadata = path.join(sourceStore, "conversations", `${conversationId}.meta`);
  yield* fs.writeFileString(
    sourceMetadata,
    JSON.stringify({ cwd: path.join(root, "workspace", "subdir"), title: "kept" }),
  );
  const sourceBrainNote = path.join(sourceStore, "brain", conversationId, "notes", "note.txt");
  yield* fs.makeDirectory(path.dirname(sourceBrainNote), { recursive: true });
  yield* fs.writeFileString(sourceBrainNote, "previous brain");

  const stateDir = path.join(root, "state");
  yield* fs.makeDirectory(stateDir, { recursive: true });
  const directories = yield* resolveAntigravityInstanceDirectories(stateDir, providerInstanceId);
  const acpDirectory = path.join(directories.profile, "antigravity-acp");
  const destinationDatabase = path.join(acpDirectory, "conversations", `${conversationId}.db`);
  const destinationBrain = path.join(acpDirectory, "brain", conversationId);
  const destinationMetadata = path.join(acpDirectory, "conversations", `${conversationId}.meta`);
  const destinationCwd = path.join(root, "workspace");
  const importState = (refreshExisting: boolean) =>
    importAntigravitySessionState({
      stateDir,
      providerInstanceId,
      conversationId,
      sourceFilePath: transcriptPath,
      destinationCwd,
      refreshExisting,
    });

  expect(yield* importState(false)).toBe(true);
  expect(yield* readNativeState(destinationDatabase)).toBe("previous snapshot");
  yield* writeNativeState(sourceDatabase, "refreshed snapshot");
  yield* fs.writeFileString(sourceBrainNote, "refreshed brain");
  yield* fs.writeFileString(
    sourceMetadata,
    JSON.stringify({ cwd: path.join(root, "workspace", "subdir"), title: "refreshed" }),
  );

  return {
    acpDirectory,
    destinationBrain,
    destinationCwd,
    destinationDatabase,
    destinationMetadata,
    importState,
    sourceBrainNote,
    sourceDatabase,
    sourceMetadata,
    stateDir,
    transcriptPath,
  };
});

it.effect("refresh replaces the snapshot and leaves no previous copy behind", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toEqual([]);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a failed install deletes its partial state and a retry copies again", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    // Fail installing the brain, after the database and metadata links:
    // the partial install is removed, nothing of the previous snapshot
    // is preserved, and the error is retryable so the importer leaves
    // the transcript unrecorded for a later pass.
    let failBrainInstall = true;
    const failingFs = {
      ...fs,
      rename: (from: string, to: string) => {
        const installBrain =
          from.includes(`${path.sep}.import-${conversationId}-`) &&
          from.endsWith(path.join("brain", conversationId)) &&
          to === fixture.destinationBrain;
        if (installBrain && failBrainInstall) {
          failBrainInstall = false;
          return Effect.fail(
            PlatformError.systemError({
              _tag: "PermissionDenied",
              module: "FileSystem",
              method: "rename",
              pathOrDescriptor: from,
            }),
          );
        }
        return fs.rename(from, to);
      },
    };
    const exit = yield* fixture
      .importState(true)
      .pipe(Effect.provideService(FileSystem.FileSystem, failingFs), Effect.exit);
    expect(exit._tag).toBe("Failure");
    if (exit._tag !== "Failure") return;
    const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
    expect(isImportError(error)).toBe(true);
    if (isImportError(error)) expect(error.retryable).toBe(true);
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
    expect(yield* fs.exists(fixture.destinationBrain)).toBe(false);
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toEqual([]);

    // The source store is untouched, so the retry installs the refresh.
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "refreshed brain",
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("refresh rewrites the metadata cwd and replaces brain contents", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    // The source recorded a subdirectory of the destination workspace;
    // resume matching compares the sidecar cwd exactly, so the staged
    // copy must name the destination workspace and keep other fields.
    expect(JSON.parse(yield* fs.readFileString(fixture.destinationMetadata))).toEqual({
      cwd: fixture.destinationCwd,
      title: "kept",
    });
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );

    expect(yield* fixture.importState(true)).toBe(true);
    expect(JSON.parse(yield* fs.readFileString(fixture.destinationMetadata))).toEqual({
      cwd: fixture.destinationCwd,
      title: "refreshed",
    });
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "refreshed brain",
    );
    if (path.sep !== "\\") {
      expect((yield* fs.lstat(fixture.destinationDatabase)).mode & 0o777).toBe(0o600);
      expect((yield* fs.lstat(fixture.destinationMetadata)).mode & 0o777).toBe(0o600);
      expect(
        (yield* fs.lstat(path.join(fixture.destinationBrain, "notes", "note.txt"))).mode & 0o777,
      ).toBe(0o600);
      expect((yield* fs.lstat(fixture.destinationBrain)).mode & 0o777).toBe(0o700);
      expect((yield* fs.lstat(fixture.acpDirectory)).mode & 0o777).toBe(0o700);
    }
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a partial destination is completed instead of kept as existing", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    // Annotation, metadata, and brain without a database: not resumable.
    yield* fs.remove(fixture.destinationDatabase, { force: true });
    const annotation = path.join(fixture.acpDirectory, "annotations", `${conversationId}.pbtxt`);
    yield* fs.makeDirectory(path.dirname(annotation), { recursive: true });
    yield* fs.writeFileString(annotation, "kept annotation");
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.readFileString(annotation)).toBe("kept annotation");

    // A database without its brain is partial too when the source has one.
    yield* fs.remove(fixture.destinationBrain, { recursive: true, force: true });
    yield* writeNativeState(fixture.destinationDatabase, "partial snapshot");
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "refreshed brain",
    );

    // Complete now: a non-refresh import keeps it.
    yield* writeNativeState(fixture.destinationDatabase, "advanced snapshot");
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("advanced snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("an over-budget brain aborts the copy and cleans up staging", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const huge = path.join(path.dirname(fixture.sourceBrainNote), "huge.bin");
    yield* fs.writeFileString(huge, "");
    // Sparse: the size check must refuse before any bytes are copied.
    yield* fs.truncate(huge, 600 * 1024 * 1024);

    const exit = yield* fixture.importState(true).pipe(Effect.exit);
    expect(exit._tag).toBe("Failure");
    if (exit._tag !== "Failure") return;
    const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
    expect(isImportError(error)).toBe(true);
    if (isImportError(error)) expect(error.retryable).toBe(false);
    // Previous snapshot untouched, no staging left behind.
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toEqual([]);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("concurrent imports of one conversation serialize", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    yield* fs.remove(fixture.destinationDatabase, { force: true });
    yield* fs.remove(fixture.destinationBrain, { recursive: true, force: true });
    yield* fs.remove(fixture.destinationMetadata, { force: true });

    const results = yield* Effect.all([fixture.importState(false), fixture.importState(false)], {
      concurrency: 2,
    });
    expect(results).toEqual([true, true]);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toEqual([]);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a symlinked brain entry is a permanent refusal", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    yield* fs.symlink(
      fixture.sourceDatabase,
      path.join(path.dirname(fixture.sourceBrainNote), "linked.db"),
    );

    const exit = yield* fixture.importState(true).pipe(Effect.exit);
    expect(exit._tag).toBe("Failure");
    if (exit._tag !== "Failure") return;
    const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
    expect(isImportError(error)).toBe(true);
    if (isImportError(error)) expect(error.retryable).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);
