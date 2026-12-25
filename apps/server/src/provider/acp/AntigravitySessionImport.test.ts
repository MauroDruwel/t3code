import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqlite from "node:sqlite";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as ByteSize from "effect/ByteSize";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as TestClock from "effect/testing/TestClock";

import { resolveAntigravityInstanceDirectories } from "../antigravityAuthSupport.ts";
import {
  importAntigravitySessionState,
  isAntigravitySessionImportError as isImportError,
} from "./AntigravitySessionImport.ts";

const failureOf = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    Effect.exit,
    Effect.map((exit) => {
      expect(exit._tag).toBe("Failure");
      if (exit._tag !== "Failure") return undefined;
      const error = Option.getOrUndefined(Cause.findErrorOption(exit.cause));
      expect(isImportError(error)).toBe(true);
      return isImportError(error) ? error : undefined;
    }),
  );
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
    root,
    sourceStore,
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

it.effect("a failed install restores the previous snapshot and a retry copies again", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    // Fail installing the brain, after the database and metadata renames:
    // the partial install is removed, the previous snapshot is renamed
    // back, and the error is retryable so the importer leaves the
    // transcript unrecorded for a later pass.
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
    if (isImportError(error)) {
      expect(error.retryable).toBe(true);
      expect(error.side).toBe("destination");
      // The failing rename named the staged brain, not the database.
      expect(error.path).toContain(`.import-${conversationId}-`);
      expect(error.path.endsWith(path.join("brain", conversationId))).toBe(true);
    }
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(JSON.parse(yield* fs.readFileString(fixture.destinationMetadata))).toEqual({
      cwd: fixture.destinationCwd,
      title: "kept",
    });
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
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

it.effect("a destination symlink is refused before completeness, stale sidecars untouched", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    // Broken link: stat reports it missing, but installing over it would
    // fail retryably forever. It is a deterministic refusal instead.
    yield* fs.remove(fixture.destinationDatabase, { force: true });
    yield* fs.symlink(path.join(fixture.root, "missing-target.db"), fixture.destinationDatabase);
    yield* fs.writeFileString(`${fixture.destinationDatabase}-wal`, "stale wal");
    const broken = yield* failureOf(fixture.importState(false));
    expect(broken?.retryable).toBe(false);
    expect((yield* fs.lstat(fixture.destinationDatabase)).type).toBe("SymbolicLink");
    expect(yield* fs.readFileString(`${fixture.destinationDatabase}-wal`)).toBe("stale wal");

    // A link to a complete-looking database is not a resumable snapshot.
    yield* fs.remove(fixture.destinationDatabase, { force: true });
    yield* fs.symlink(fixture.sourceDatabase, fixture.destinationDatabase);
    const linked = yield* failureOf(fixture.importState(false));
    expect(linked?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.sourceDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("refresh removes stale destination sidecars the source no longer has", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    for (const suffix of ["-wal", "-shm", "-journal"] as const) {
      yield* fs.writeFileString(`${fixture.destinationDatabase}${suffix}`, "stale");
    }
    yield* fs.remove(fixture.sourceMetadata, { force: true });

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    for (const suffix of ["-wal", "-shm", "-journal"] as const) {
      expect(yield* fs.exists(`${fixture.destinationDatabase}${suffix}`)).toBe(false);
    }
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a later store copy is tried when the first database cannot be copied", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

    const secondStore = path.join(fixture.root, "second-store");
    const secondTranscript = path.join(
      secondStore,
      "brain",
      conversationId,
      ".system_generated",
      "logs",
      "transcript.jsonl",
    );
    yield* fs.makeDirectory(path.dirname(secondTranscript), { recursive: true });
    yield* fs.writeFileString(secondTranscript, "{}\n");
    const secondDatabase = path.join(secondStore, "conversations", `${conversationId}.db`);
    yield* fs.makeDirectory(path.dirname(secondDatabase), { recursive: true });
    yield* writeNativeState(secondDatabase, "second snapshot");
    const secondNote = path.join(secondStore, "brain", conversationId, "notes", "note.txt");
    yield* fs.makeDirectory(path.dirname(secondNote), { recursive: true });
    yield* fs.writeFileString(secondNote, "second brain");

    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.transcriptPath, secondTranscript],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }),
    ).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("second snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "second brain",
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("an empty database retries even with a WAL beside it, layout refuses", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    const layout = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [path.join(fixture.root, "elsewhere", "transcript.jsonl")],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }),
    );
    expect(layout?.retryable).toBe(false);

    yield* fs.truncate(fixture.sourceDatabase, 0);
    const empty = yield* failureOf(fixture.importState(true));
    expect(empty?.retryable).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    // A nonempty but unrecoverable WAL beside the 0-byte database
    // still retries, and the source WAL is left untouched: opening
    // the source would make SQLite delete it unread.
    yield* fs.writeFileString(`${fixture.sourceDatabase}-wal`, "not a wal");
    const garbageWal = yield* failureOf(fixture.importState(true));
    expect(garbageWal?.retryable).toBe(true);
    expect(yield* fs.readFileString(`${fixture.sourceDatabase}-wal`)).toBe("not a wal");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    // Even a clean WAL holding the whole conversation is not
    // grafted or recovered in staging: a 0-byte database is a
    // retryable empty refusal until the runtime checkpoints the
    // WAL into it, and the source files stay untouched.
    const walSource = path.join(fixture.root, "wal-source.db");
    let walDatabase: NodeSqlite.DatabaseSync | undefined;
    yield* Effect.sync(() => {
      walDatabase = new NodeSqlite.DatabaseSync(walSource);
      walDatabase.exec(
        "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; " +
          "CREATE TABLE native_state (value TEXT NOT NULL); " +
          "INSERT INTO native_state VALUES ('wal snapshot');",
      );
    });
    yield* fs.copyFile(`${walSource}-wal`, `${fixture.sourceDatabase}-wal`);
    yield* Effect.sync(() => walDatabase?.close());
    const walOnly = yield* failureOf(fixture.importState(true));
    expect(walOnly?.retryable).toBe(true);
    expect(walOnly?.detail).toContain("database is empty");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(Number((yield* fs.stat(fixture.sourceDatabase)).size)).toBe(0);
    expect(Number((yield* fs.stat(`${fixture.sourceDatabase}-wal`)).size)).toBeGreaterThan(0);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a symlinked source database charges the target size", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const huge = path.join(fixture.root, "huge.db");
    yield* fs.writeFileString(huge, "");
    yield* fs.truncate(huge, 300 * 1024 * 1024);
    yield* fs.remove(fixture.sourceDatabase, { force: true });
    yield* fs.symlink(huge, fixture.sourceDatabase);

    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("an oversized metadata sidecar is dropped instead of charged or read", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    // Sparse 300 MiB: over the per-file copy cap, so charging the
    // dispensable sidecar would refuse the whole copy before the
    // staging drop could discard it.
    yield* fs.writeFileString(fixture.sourceMetadata, "");
    yield* fs.truncate(fixture.sourceMetadata, 300 * 1024 * 1024);

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);

    // Without a destination cwd the sidecar is dropped too, never
    // copied verbatim past the staging cap.
    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        refreshExisting: true,
      }),
    ).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("backup growth is charged against the budget the brain copy spends", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Two brain files that fit the 512 MiB budget on their own, but not
    // once a backup that grew to 250 MiB is charged for its growth.
    for (const name of ["a.bin", "b.bin"]) {
      const file = path.join(path.dirname(fixture.sourceBrainNote), name);
      yield* fs.writeFileString(file, "");
      yield* fs.truncate(file, 140 * 1024 * 1024);
    }
    // A real backup rarely outgrows its source by a set amount, so report
    // the staged database at the grown size the budget must account for.
    const grownFs = {
      ...fs,
      stat: (target: string) =>
        fs
          .stat(target)
          .pipe(
            Effect.map((info) =>
              target.includes(`${path.sep}.import-${conversationId}-`) &&
              target.endsWith(path.join("conversations", `${conversationId}.db`))
                ? { ...info, size: ByteSize.bytes(250 * 1024 * 1024) }
                : info,
            ),
          ),
    };
    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, grownFs)),
    );
    expect(error?.retryable).toBe(false);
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

it.effect("a symlinked source database charges its real sidecars", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // SQLite reads the WAL beside the real database, not beside the link,
    // so that is the sidecar the copy budget must charge.
    const realDatabase = path.join(fixture.root, "real", `${conversationId}.db`);
    yield* fs.makeDirectory(path.dirname(realDatabase), { recursive: true });
    yield* writeNativeState(realDatabase, "linked snapshot");
    yield* fs.writeFileString(`${realDatabase}-wal`, "");
    yield* fs.truncate(`${realDatabase}-wal`, 300 * 1024 * 1024);
    yield* fs.remove(fixture.sourceDatabase, { force: true });
    yield* fs.symlink(realDatabase, fixture.sourceDatabase);

    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a missing fallback database does not mask a permanent refusal", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const secondStore = path.join(fixture.root, "second-store");
    const secondTranscript = path.join(
      secondStore,
      "brain",
      conversationId,
      ".system_generated",
      "logs",
      "transcript.jsonl",
    );
    yield* fs.makeDirectory(path.dirname(secondTranscript), { recursive: true });
    yield* fs.writeFileString(secondTranscript, "{}\n");
    const importFrom = (sourceFilePaths: ReadonlyArray<string>) =>
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: sourceFilePaths[0]!,
        sourceFilePaths,
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      });

    // Preferred copy refuses permanently (brain symlink); the fallback
    // store has no database. Waiting for it would retry forever.
    const linked = path.join(path.dirname(fixture.sourceBrainNote), "linked.db");
    yield* fs.symlink(fixture.sourceDatabase, linked);
    const refused = yield* failureOf(importFrom([fixture.transcriptPath, secondTranscript]));
    expect(refused?.retryable).toBe(false);

    // Reversed: the preferred copy has no database yet, so its later
    // appearance is still worth retrying for.
    yield* fs.remove(linked, { force: true });
    yield* fs.remove(fixture.sourceDatabase, { force: true });
    const secondDatabase = path.join(secondStore, "conversations", `${conversationId}.db`);
    yield* fs.makeDirectory(path.dirname(secondDatabase), { recursive: true });
    yield* writeNativeState(secondDatabase, "second snapshot");
    yield* fs.symlink(secondDatabase, path.join(secondStore, "brain", conversationId, "linked.db"));
    const transcriptMtimeMs = Option.match((yield* fs.stat(fixture.transcriptPath)).mtime, {
      onNone: () => 0,
      onSome: (mtime) => mtime.getTime(),
    });
    yield* TestClock.setTime(transcriptMtimeMs);
    expect(yield* importFrom([fixture.transcriptPath, secondTranscript])).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    // Once the preferred transcript is older than the wait bound, its
    // missing database is not coming: the fallback's deterministic
    // refusal surfaces instead of retrying behind it forever.
    const oldSeconds = (transcriptMtimeMs - 8 * 24 * 60 * 60 * 1000) / 1000;
    yield* fs.utimes(fixture.transcriptPath, oldSeconds, oldSeconds);
    const aged = yield* failureOf(importFrom([fixture.transcriptPath, secondTranscript]));
    expect(aged?.retryable).toBe(false);
    expect(aged?.detail).toContain("symbolic link");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    // With no fallback candidate either, the aged missing database is
    // itself the deterministic refusal.
    yield* fs.remove(path.join(secondStore, "brain", conversationId, "linked.db"), {
      force: true,
    });
    yield* fs.remove(secondDatabase, { force: true });
    const missing = yield* failureOf(importFrom([fixture.transcriptPath]));
    expect(missing?.retryable).toBe(false);
    expect(missing?.detail).toContain("database is missing");
    expect(missing?.path).toBe(fixture.sourceDatabase);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a vanished preferred transcript does not stay pending forever", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    yield* fs.remove(fixture.sourceDatabase, { force: true });
    // The transcript exists when its store resolves, then vanishes
    // before the missing-database wait checks it: that copy will
    // not gain a database, so the refusal is deterministic instead
    // of a pending retry that masks every later outcome.
    let transcriptStats = 0;
    const vanishingFs = {
      ...fs,
      stat: (target: string) => {
        if (target === fixture.transcriptPath) {
          transcriptStats += 1;
          if (transcriptStats >= 2) {
            return Effect.fail(
              PlatformError.systemError({
                _tag: "NotFound",
                module: "FileSystem",
                method: "stat",
                pathOrDescriptor: target,
              }),
            );
          }
        }
        return fs.stat(target);
      },
    };
    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, vanishingFs)),
    );
    expect(error?.retryable).toBe(false);
    expect(error?.detail).toContain("database is missing");
    expect(error?.path).toBe(fixture.sourceDatabase);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a complete destination wins before corrupt, empty, or over-budget source refusals", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    // The destination snapshot is already resumable, so a source copy
    // that can no longer be copied must not un-record or replace it.
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    yield* fs.truncate(fixture.sourceDatabase, 0);
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    // Sparse 300 MiB: over the per-file copy cap if it were charged.
    yield* fs.truncate(fixture.sourceDatabase, 300 * 1024 * 1024);
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a 0-byte destination database is partial and a copy replaces it", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();

    // Database file plus brain, but the database is an empty
    // placeholder: existence alone must not count as resumable.
    yield* fs.truncate(fixture.destinationDatabase, 0);
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "refreshed brain",
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a corrupt sole database refuses permanently instead of retrying forever", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

    // Refresh forces the copy attempt; the same bytes would fail the
    // same way on every retry, so the importer records history only.
    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toEqual([]);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a brain wider than the entry budget refuses before queueing its directories", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const sourceBrain = path.join(fixture.sourceStore, "brain", conversationId);
    // Report a brain root wider than the whole entry budget without
    // creating ten thousand directories: the copy must charge the
    // width up front instead of queueing every subdirectory first and
    // creating staged directories until the budget runs out.
    let stagedBrainDirectories = 0;
    const wideFs = {
      ...fs,
      readDirectoryEntries: (directory: string) =>
        directory === sourceBrain
          ? Effect.succeed(
              Array.from({ length: 10_001 }, (_, index) => ({
                name: `dir-${index}`,
                type: "Directory" as const,
              })),
            )
          : fs.readDirectoryEntries(directory),
      makeDirectory: (
        directory: string,
        options?: { readonly recursive?: boolean; readonly mode?: number | undefined },
      ) => {
        if (
          directory.includes(`${path.sep}.import-${conversationId}-`) &&
          directory.includes(path.join("brain", conversationId))
        ) {
          stagedBrainDirectories += 1;
        }
        return fs.makeDirectory(directory, options);
      },
    };
    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, wideFs)),
    );
    expect(error?.retryable).toBe(false);
    expect(error?.detail).toContain("entry budget");
    // Only the staged brain root was created; none of the queued
    // subdirectories was.
    expect(stagedBrainDirectories).toBe(1);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("brain nesting fits exactly 32 levels and refuses the 33rd", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // The brain root is level 1, so 31 nested directories reach
    // exactly the documented 32 levels.
    let nested = path.join(fixture.sourceStore, "brain", conversationId);
    for (let level = 0; level < 31; level += 1) {
      nested = path.join(nested, "nested");
      yield* fs.makeDirectory(nested);
    }
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");

    yield* fs.makeDirectory(path.join(nested, "nested"));
    yield* writeNativeState(fixture.sourceDatabase, "too deep snapshot");
    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(error?.detail).toContain("depth budget");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a destination symlink appearing during staging refuses the install", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const staleWal = `${fixture.destinationDatabase}-wal`;
    // Plant a broken destination link while the brain is staging,
    // after the up-front symlink check: the install must re-check
    // every leaf before moving the previous snapshot aside.
    let planted = false;
    const plantingFs = {
      ...fs,
      open: (target: string, options?: Parameters<typeof fs.open>[1]) => {
        if (
          !planted &&
          options?.flag === "w" &&
          target.includes(`${path.sep}.import-${conversationId}-`)
        ) {
          planted = true;
          return fs
            .symlink(path.join(fixture.root, "missing-wal-target"), staleWal)
            .pipe(Effect.andThen(fs.open(target, options)));
        }
        return fs.open(target, options);
      },
    };
    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, plantingFs)),
    );
    expect(planted).toBe(true);
    expect(error?.retryable).toBe(false);
    expect((yield* fs.lstat(staleWal)).type).toBe("SymbolicLink");
    // Nothing was moved aside or installed over the previous snapshot.
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toEqual([]);

    yield* fs.remove(staleWal, { force: true });
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("crash recovery restores the previous snapshot when the live database is absent", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Simulate a crash after the previous snapshot was renamed into
    // staging and before the staged copy was installed.
    const staging = path.join(fixture.acpDirectory, `.import-${conversationId}-crash`);
    yield* fs.makeDirectory(path.join(staging, "conversations"), { recursive: true });
    yield* fs.writeFileString(
      path.join(staging, "conversations", `${conversationId}.db`),
      "partial",
    );
    yield* fs.rename(
      fixture.destinationDatabase,
      path.join(staging, `previous-0-${conversationId}.db`),
    );
    yield* fs.rename(
      fixture.destinationMetadata,
      path.join(staging, `previous-1-${conversationId}.meta`),
    );
    yield* fs.rename(fixture.destinationBrain, path.join(staging, `previous-2-${conversationId}`));
    // The source can no longer be copied, so only the sweep can put
    // the previous snapshot back.
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(JSON.parse(yield* fs.readFileString(fixture.destinationMetadata))).toEqual({
      cwd: fixture.destinationCwd,
      title: "kept",
    });
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
    expect(yield* fs.exists(staging)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("stale staging never overwrites a live snapshot and unknown entries are kept", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // A superseded previous copy beside a complete live snapshot is
    // swept; an unrecognized previous entry is not deleted blindly.
    const superseded = path.join(fixture.acpDirectory, `.import-${conversationId}-old`);
    yield* fs.makeDirectory(superseded, { recursive: true });
    yield* fs.writeFileString(path.join(superseded, `previous-0-${conversationId}.db`), "stale");
    const unknown = path.join(fixture.acpDirectory, `.import-${conversationId}-unknown`);
    yield* fs.makeDirectory(unknown, { recursive: true });
    yield* fs.writeFileString(path.join(unknown, "previous-0-mystery.txt"), "keep me");

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.exists(superseded)).toBe(false);
    expect(yield* fs.readFileString(path.join(unknown, "previous-0-mystery.txt"))).toBe("keep me");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("staging holding a missing brain piece is kept until the live snapshot completes", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Live database present but its brain is gone, and staging holds
    // the previous brain: sweeping it away before the copy completes
    // the live snapshot would delete the only brain copy blindly.
    const staging = path.join(fixture.acpDirectory, `.import-${conversationId}-partial`);
    yield* fs.makeDirectory(staging, { recursive: true });
    yield* fs.rename(fixture.destinationBrain, path.join(staging, `previous-0-${conversationId}`));

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "refreshed brain",
    );
    expect(yield* fs.exists(staging)).toBe(true);

    // Complete now: the next import sweeps the superseded staging.
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* fs.exists(staging)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect(
  "crash recovery preserves staging beside a live brain or WAL instead of mixing snapshots",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const fixture = yield* makeFixture();
      // Previous snapshot in staging, live database absent, but a live
      // brain is present: restoring the database and metadata beside it
      // would mix two snapshots, so nothing is restored.
      const staging = path.join(fixture.acpDirectory, `.import-${conversationId}-crash`);
      yield* fs.makeDirectory(staging, { recursive: true });
      yield* fs.rename(
        fixture.destinationDatabase,
        path.join(staging, `previous-0-${conversationId}.db`),
      );
      yield* fs.rename(
        fixture.destinationMetadata,
        path.join(staging, `previous-1-${conversationId}.meta`),
      );
      yield* fs.rename(
        fixture.destinationBrain,
        path.join(staging, `previous-2-${conversationId}`),
      );
      yield* fs.makeDirectory(fixture.destinationBrain, { recursive: true });
      yield* fs.writeFileString(path.join(fixture.destinationBrain, "live.txt"), "live brain");
      // The source can no longer be copied, so only the sweep could
      // restore, and it must refuse to mix snapshots.
      yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

      const besideBrain = yield* failureOf(fixture.importState(true));
      expect(besideBrain?.retryable).toBe(false);
      expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
      expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
      expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "live.txt"))).toBe(
        "live brain",
      );
      expect(yield* readNativeState(path.join(staging, `previous-0-${conversationId}.db`))).toBe(
        "previous snapshot",
      );
      expect(yield* fs.exists(staging)).toBe(true);

      // Same with a live WAL sidecar instead of a live brain: every
      // previous target is absent, but the sidecar blocks the restore.
      yield* fs.remove(fixture.destinationBrain, { recursive: true, force: true });
      yield* fs.writeFileString(`${fixture.destinationDatabase}-wal`, "live wal");
      const besideWal = yield* failureOf(fixture.importState(true));
      expect(besideWal?.retryable).toBe(false);
      expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
      expect(yield* fs.readFileString(`${fixture.destinationDatabase}-wal`)).toBe("live wal");
      expect(yield* fs.exists(staging)).toBe(true);

      // With the sidecar gone, the whole previous snapshot restores.
      yield* fs.remove(`${fixture.destinationDatabase}-wal`, { force: true });
      const restored = yield* failureOf(fixture.importState(true));
      expect(restored?.retryable).toBe(false);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
      expect(
        yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt")),
      ).toBe("previous brain");
      expect(yield* fs.exists(staging)).toBe(false);
    }).pipe(
      Effect.scoped,
      Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
    ),
);

it.effect("crash recovery restores the previous snapshot even when the source was deleted", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Staging left by a crash, named with the uppercased id as older
    // staging was: a lowercased import must still sweep it.
    const staging = path.join(
      fixture.acpDirectory,
      `.import-${conversationId.toUpperCase()}-crash`,
    );
    yield* fs.makeDirectory(staging, { recursive: true });
    yield* fs.rename(
      fixture.destinationDatabase,
      path.join(staging, `previous-0-${conversationId}.db`),
    );
    yield* fs.rename(
      fixture.destinationMetadata,
      path.join(staging, `previous-1-${conversationId}.meta`),
    );
    yield* fs.rename(fixture.destinationBrain, path.join(staging, `previous-2-${conversationId}`));
    // The whole source copy is gone, so there is no candidate to copy;
    // recovery must still run once the profile is resolved.
    yield* fs.remove(fixture.transcriptPath, { force: true });
    yield* fs.remove(fixture.sourceDatabase, { force: true });

    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(JSON.parse(yield* fs.readFileString(fixture.destinationMetadata))).toEqual({
      cwd: fixture.destinationCwd,
      title: "kept",
    });
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
    expect(yield* fs.exists(staging)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("staging holding the only database copy is kept beside a non-file live database", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const staging = path.join(fixture.acpDirectory, `.import-${conversationId}-partial`);
    yield* fs.makeDirectory(staging, { recursive: true });
    yield* fs.writeFileString(path.join(staging, `previous-0-${conversationId}.db`), "only copy");
    // The live database path is a directory, not a snapshot file: the
    // previous copy is still the only usable database.
    yield* fs.remove(fixture.destinationDatabase, { force: true });
    yield* fs.makeDirectory(fixture.destinationDatabase, { recursive: true });

    const error = yield* failureOf(fixture.importState(false));
    expect(error?.retryable).toBe(false);
    expect(error?.side).toBe("destination");
    expect(yield* fs.readFileString(path.join(staging, `previous-0-${conversationId}.db`))).toBe(
      "only copy",
    );
    expect(yield* fs.exists(staging)).toBe(true);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a destination refusal stops the candidate loop instead of trying every copy", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const secondStore = path.join(fixture.root, "second-store");
    const secondTranscript = path.join(
      secondStore,
      "brain",
      conversationId,
      ".system_generated",
      "logs",
      "transcript.jsonl",
    );
    yield* fs.makeDirectory(path.dirname(secondTranscript), { recursive: true });
    yield* fs.writeFileString(secondTranscript, "{}\n");
    const secondDatabase = path.join(secondStore, "conversations", `${conversationId}.db`);
    yield* fs.makeDirectory(path.dirname(secondDatabase), { recursive: true });
    yield* writeNativeState(secondDatabase, "second snapshot");
    // The destination database leaf is a directory: every candidate
    // would refuse on the destination, so only the first is attempted.
    yield* fs.remove(fixture.destinationDatabase, { force: true });
    yield* fs.makeDirectory(fixture.destinationDatabase, { recursive: true });
    let destinationStats = 0;
    const countingFs = {
      ...fs,
      stat: (target: string) => {
        if (target === fixture.destinationDatabase) destinationStats += 1;
        return fs.stat(target);
      },
    };

    const error = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.transcriptPath, secondTranscript],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: false,
      }).pipe(Effect.provideService(FileSystem.FileSystem, countingFs)),
    );
    expect(error?.retryable).toBe(false);
    expect(error?.side).toBe("destination");
    expect(destinationStats).toBe(1);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("an uppercase source installs lowercased destination names", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const upperId = conversationId.toUpperCase();
    // A second store whose directories and files use the uppercased id:
    // source reads keep that casing, installed names are lowercased.
    const upperStore = path.join(fixture.root, "upper-store");
    const upperTranscript = path.join(
      upperStore,
      "brain",
      upperId,
      ".system_generated",
      "logs",
      "transcript.jsonl",
    );
    yield* fs.makeDirectory(path.dirname(upperTranscript), { recursive: true });
    yield* fs.writeFileString(upperTranscript, "{}\n");
    const upperDatabase = path.join(upperStore, "conversations", `${upperId}.db`);
    yield* fs.makeDirectory(path.dirname(upperDatabase), { recursive: true });
    yield* writeNativeState(upperDatabase, "uppercase snapshot");
    yield* fs.writeFileString(
      path.join(upperStore, "conversations", `${upperId}.meta`),
      JSON.stringify({ cwd: fixture.destinationCwd, title: "uppercase" }),
    );
    yield* fs.writeFileString(
      path.join(upperStore, "brain", upperId, "upper.txt"),
      "uppercase brain",
    );
    const prefixes: Array<string> = [];
    const capturingFs = {
      ...fs,
      makeTempDirectory: (options?: {
        readonly directory?: string | undefined;
        readonly prefix?: string | undefined;
      }) => {
        prefixes.push(options?.prefix ?? "");
        return fs.makeTempDirectory(options);
      },
    };

    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId: upperId,
        sourceFilePath: upperTranscript,
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }).pipe(Effect.provideService(FileSystem.FileSystem, capturingFs)),
    ).toBe(true);
    expect(prefixes).toEqual([`.import-${conversationId}-`]);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("uppercase snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "upper.txt"))).toBe(
      "uppercase brain",
    );
    const conversations = yield* fs.readDirectory(path.join(fixture.acpDirectory, "conversations"));
    const brains = yield* fs.readDirectory(path.join(fixture.acpDirectory, "brain"));
    expect(conversations.some((name) => name.includes(upperId))).toBe(false);
    expect(brains).toEqual([conversationId]);

    // A lowercased refresh replaces the same files; no uppercased
    // orphan is left beside them.
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(
      (yield* fs.readDirectory(path.join(fixture.acpDirectory, "conversations"))).some((name) =>
        name.includes(upperId),
      ),
    ).toBe(false);
    expect(yield* fs.readDirectory(path.join(fixture.acpDirectory, "brain"))).toEqual([
      conversationId,
    ]);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a rollback rename failure preserves staging for the next sweep", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Fail the brain install, then fail restoring the previous
    // database: staging must survive with the whole previous
    // snapshot (restored pieces move back), not be cleaned up.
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
        const restoreDatabase =
          from.includes(`${path.sep}previous-`) &&
          from.endsWith(`${conversationId}.db`) &&
          to === fixture.destinationDatabase;
        if (restoreDatabase) {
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
    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
    );
    expect(error?.retryable).toBe(true);
    expect(error?.side).toBe("destination");
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toHaveLength(1);
    const staging = path.join(fixture.acpDirectory, leftovers[0]!);
    const stagedPrevious = (yield* fs.readDirectory(staging)).filter((entry) =>
      entry.startsWith("previous-"),
    );
    expect(stagedPrevious).toHaveLength(3);
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
    expect(yield* fs.exists(fixture.destinationBrain)).toBe(false);

    // The next pass sweeps the preserved staging back into place,
    // even though the source can no longer be copied.
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
    const swept = yield* failureOf(fixture.importState(true));
    expect(swept?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
    expect(yield* fs.exists(staging)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("brain-less previous staging is preserved beside a live brain", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Previous database and metadata in staging, no previous brain,
    // and the live brain is still present: restoring beside it would
    // mix snapshots, so nothing is restored.
    const staging = path.join(fixture.acpDirectory, `.import-${conversationId}-crash`);
    yield* fs.makeDirectory(staging, { recursive: true });
    yield* fs.rename(
      fixture.destinationDatabase,
      path.join(staging, `previous-0-${conversationId}.db`),
    );
    yield* fs.rename(
      fixture.destinationMetadata,
      path.join(staging, `previous-1-${conversationId}.meta`),
    );
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

    const besideBrain = yield* failureOf(fixture.importState(true));
    expect(besideBrain?.retryable).toBe(false);
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
    expect(yield* fs.exists(staging)).toBe(true);

    // With the live brain gone, the previous pieces restore.
    yield* fs.remove(fixture.destinationBrain, { recursive: true, force: true });
    const restored = yield* failureOf(fixture.importState(true));
    expect(restored?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* fs.exists(staging)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a partial sweep restore rolls back into staging and preserves it", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    const staging = path.join(fixture.acpDirectory, `.import-${conversationId}-crash`);
    yield* fs.makeDirectory(staging, { recursive: true });
    yield* fs.rename(
      fixture.destinationDatabase,
      path.join(staging, `previous-0-${conversationId}.db`),
    );
    yield* fs.rename(
      fixture.destinationMetadata,
      path.join(staging, `previous-1-${conversationId}.meta`),
    );
    yield* fs.rename(fixture.destinationBrain, path.join(staging, `previous-2-${conversationId}`));
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
    // Fail restoring the metadata mid-sweep: pieces already restored
    // roll back into staging and the staging directory is preserved.
    let failMetaRestore = true;
    const failingFs = {
      ...fs,
      rename: (from: string, to: string) => {
        if (
          failMetaRestore &&
          from === path.join(staging, `previous-1-${conversationId}.meta`) &&
          to === fixture.destinationMetadata
        ) {
          failMetaRestore = false;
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

    const partial = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
    );
    expect(partial?.retryable).toBe(false);
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
    expect(yield* fs.exists(fixture.destinationBrain)).toBe(false);
    expect(
      (yield* fs.readDirectory(staging)).filter((entry) => entry.startsWith("previous-")),
    ).toHaveLength(3);

    // The next sweep restores the whole previous snapshot.
    const restored = yield* failureOf(fixture.importState(true));
    expect(restored?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* fs.readFileString(path.join(fixture.destinationBrain, "notes", "note.txt"))).toBe(
      "previous brain",
    );
    expect(yield* fs.exists(staging)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a brain file that grows during copy is refused by the bounded stream", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // The note grew past the per-file cap after its stat charged only
    // the small size: the streaming copy must refuse at the cap
    // instead of staging the growth for a later recheck. Sparse, and
    // destination writes are discarded so the test stages no bytes.
    yield* fs.truncate(fixture.sourceBrainNote, 257 * 1024 * 1024);
    const growingFs = {
      ...fs,
      lstat: (target: string) =>
        fs
          .lstat(target)
          .pipe(
            Effect.map((info) =>
              target === fixture.sourceBrainNote ? { ...info, size: ByteSize.bytes(100) } : info,
            ),
          ),
      open: (target: string, options?: Parameters<typeof fs.open>[1]) =>
        fs
          .open(target, options)
          .pipe(
            Effect.map((file) =>
              target.includes(`${path.sep}.import-${conversationId}-`) &&
              target.endsWith(path.join("notes", "note.txt"))
                ? { ...file, writeAll: () => Effect.void }
                : file,
            ),
          ),
    };

    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, growingFs)),
    );
    expect(error?.retryable).toBe(false);
    expect(error?.detail).toContain("size budget");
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

it.effect("a metadata sidecar that grows past the cap is dropped without a cwd rewrite too", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    // No destinationCwd, so the sidecar stages verbatim. It grew past
    // the cap after its stat (which still reports a small size): the
    // bounded read must drop it instead of staging an unbounded copy
    // for the size recheck to remove afterwards.
    yield* fs.writeFileString(
      fixture.sourceMetadata,
      JSON.stringify({ cwd: fixture.destinationCwd, pad: "x".repeat(2 * 1024 * 1024) }),
    );
    const grownFs = {
      ...fs,
      stat: (target: string) =>
        fs
          .stat(target)
          .pipe(
            Effect.map((info) =>
              target === fixture.sourceMetadata ? { ...info, size: ByteSize.bytes(100) } : info,
            ),
          ),
    };
    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        refreshExisting: true,
      }).pipe(Effect.provideService(FileSystem.FileSystem, grownFs)),
    ).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a destination staging failure stops the candidate loop", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    let stagingAttempts = 0;
    const failingFs = {
      ...fs,
      makeTempDirectory: () => {
        stagingAttempts += 1;
        return Effect.fail(
          PlatformError.systemError({
            _tag: "PermissionDenied",
            module: "FileSystem",
            method: "makeTempDirectory",
            pathOrDescriptor: fixture.acpDirectory,
          }),
        );
      },
    };

    const error = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.transcriptPath, fixture.transcriptPath],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
    );
    expect(error?.retryable).toBe(true);
    expect(error?.side).toBe("destination");
    expect(stagingAttempts).toBe(1);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a metadata staging failure reports the side that actually failed", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // No destinationCwd, so the sidecar stages verbatim through the
    // bounded read. Reading can fail on the source and writing on
    // the staging target; the side must follow the failure, and a
    // source failure must not stop the candidate loop as destination.
    const importWithoutCwd = (failingFs: typeof fs) =>
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        refreshExisting: true,
      }).pipe(Effect.provideService(FileSystem.FileSystem, failingFs));

    const sourceError = yield* failureOf(
      importWithoutCwd({
        ...fs,
        open: (target: string, options?: Parameters<typeof fs.open>[1]) =>
          target === fixture.sourceMetadata
            ? Effect.fail(
                PlatformError.systemError({
                  _tag: "PermissionDenied",
                  module: "FileSystem",
                  method: "open",
                  pathOrDescriptor: target,
                }),
              )
            : fs.open(target, options),
      }),
    );
    expect(sourceError?.retryable).toBe(true);
    expect(sourceError?.side).toBe("source");
    expect(sourceError?.path).toBe(fixture.sourceMetadata);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    const destinationError = yield* failureOf(
      importWithoutCwd({
        ...fs,
        writeFile: (target: string, data: Uint8Array) =>
          target.includes(`${path.sep}.import-${conversationId}-`) && target.endsWith(".meta")
            ? Effect.fail(
                PlatformError.systemError({
                  _tag: "PermissionDenied",
                  module: "FileSystem",
                  method: "writeFile",
                  pathOrDescriptor: target,
                }),
              )
            : fs.writeFile(target, data),
      }),
    );
    expect(destinationError?.retryable).toBe(true);
    expect(destinationError?.side).toBe("destination");
    expect(destinationError?.path).toContain(`.import-${conversationId}-`);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a complete-session database stat failure is a destination failure", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    // The destination already holds a complete snapshot, so the copy
    // short-circuits on its database size. Fail that stat (the second
    // stat of the destination database; the first only checks it
    // exists) and the failure must be destination-side, not source.
    let destinationStats = 0;
    const failingFs = {
      ...fs,
      stat: (target: string) => {
        if (target === fixture.destinationDatabase) {
          destinationStats += 1;
          if (destinationStats === 2) {
            return Effect.fail(
              PlatformError.systemError({
                _tag: "PermissionDenied",
                module: "FileSystem",
                method: "stat",
                pathOrDescriptor: target,
              }),
            );
          }
        }
        return fs.stat(target);
      },
    };
    const error = yield* failureOf(
      fixture.importState(false).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
    );
    expect(error?.retryable).toBe(true);
    expect(error?.side).toBe("destination");
    expect(error?.path).toBe(fixture.destinationDatabase);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("a metadata sidecar that grows past the cap before its read is dropped", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeFixture();
    // Valid JSON over the 1 MiB read cap, but its stat reports a small
    // size, as if it grew after being charged. The bounded read must
    // drop it instead of reading it unbounded and installing it.
    yield* fs.writeFileString(
      fixture.sourceMetadata,
      JSON.stringify({ cwd: fixture.destinationCwd, pad: "x".repeat(2 * 1024 * 1024) }),
    );
    const grownFs = {
      ...fs,
      stat: (target: string) =>
        fs
          .stat(target)
          .pipe(
            Effect.map((info) =>
              target === fixture.sourceMetadata ? { ...info, size: ByteSize.bytes(100) } : info,
            ),
          ),
    };
    expect(
      yield* fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, grownFs)),
    ).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);

    // A cwd rewrite that pushes the staged sidecar past the cap drops
    // it too, exactly like a copied sidecar that grew.
    yield* fs.writeFileString(
      fixture.sourceMetadata,
      JSON.stringify({ cwd: fixture.destinationCwd, pad: "x".repeat(900 * 1024) }),
    );
    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        destinationCwd: `/${"x".repeat(200 * 1024)}`,
        refreshExisting: true,
      }),
    ).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.exists(fixture.destinationMetadata)).toBe(false);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect.skipIf(HostProcess.Platform.defaultValue() === "win32" || process.getuid?.() === 0)(
  "a read-only WAL source is source-side and the fallback copy still installs",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const fixture = yield* makeFixture();
      const secondStore = path.join(fixture.root, "second-store");
      const secondTranscript = path.join(
        secondStore,
        "brain",
        conversationId,
        ".system_generated",
        "logs",
        "transcript.jsonl",
      );
      yield* fs.makeDirectory(path.dirname(secondTranscript), { recursive: true });
      yield* fs.writeFileString(secondTranscript, "{}\n");
      const secondDatabase = path.join(secondStore, "conversations", `${conversationId}.db`);
      yield* fs.makeDirectory(path.dirname(secondDatabase), { recursive: true });
      yield* writeNativeState(secondDatabase, "fallback snapshot");

      // Preferred database in WAL mode, newest row only in -wal, no
      // -shm, source read-only: WAL recovery cannot create the -shm.
      // That is a source failure, so the fallback must still be tried.
      let walDatabase: NodeSqlite.DatabaseSync | undefined;
      yield* Effect.sync(() => {
        walDatabase = new NodeSqlite.DatabaseSync(fixture.sourceDatabase);
        walDatabase.exec(
          "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; " +
            "PRAGMA wal_checkpoint(TRUNCATE); DELETE FROM native_state; " +
            "INSERT INTO native_state VALUES ('wal snapshot');",
        );
      });
      const walCopy = path.join(fixture.root, "wal-copy.db");
      yield* fs.copyFile(fixture.sourceDatabase, walCopy);
      yield* fs.copyFile(`${fixture.sourceDatabase}-wal`, `${walCopy}-wal`);
      yield* Effect.sync(() => walDatabase?.close());
      yield* fs.remove(fixture.sourceDatabase, { force: true });
      yield* fs.remove(`${fixture.sourceDatabase}-wal`, { force: true });
      yield* fs.remove(`${fixture.sourceDatabase}-shm`, { force: true });
      yield* fs.rename(walCopy, fixture.sourceDatabase);
      yield* fs.rename(`${walCopy}-wal`, `${fixture.sourceDatabase}-wal`);
      const sourceConversations = path.dirname(fixture.sourceDatabase);
      yield* fs.chmod(fixture.sourceDatabase, 0o444);
      yield* fs.chmod(`${fixture.sourceDatabase}-wal`, 0o444);
      yield* fs.chmod(sourceConversations, 0o555);
      const exit = yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.transcriptPath, secondTranscript],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }).pipe(Effect.exit);
      yield* fs.chmod(sourceConversations, 0o755);
      yield* fs.chmod(fixture.sourceDatabase, 0o644);
      yield* fs.chmod(`${fixture.sourceDatabase}-wal`, 0o644);
      expect(exit._tag).toBe("Success");
      if (exit._tag === "Success") expect(exit.value).toBe(true);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("fallback snapshot");
    }).pipe(
      Effect.scoped,
      Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
    ),
);

it.effect.skipIf(HostProcess.Platform.defaultValue() === "win32" || process.getuid?.() === 0)(
  "a brain copy into a read-only staging directory is a destination failure",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const fixture = yield* makeFixture();
      // The streaming copy opens the staged destination itself, so a
      // destination EACCES is tagged by that open, not by a copy
      // error naming the source path.
      const notesSuffix = path.join("brain", conversationId, "notes");
      const readonlyFs = {
        ...fs,
        chmod: (target: string, mode: number) =>
          target.includes(`${path.sep}.import-${conversationId}-`) && target.endsWith(notesSuffix)
            ? fs.chmod(target, 0o500)
            : fs.chmod(target, mode),
        makeDirectory: (target: string, options?: Parameters<typeof fs.makeDirectory>[1]) =>
          fs
            .makeDirectory(target, options)
            .pipe(
              Effect.andThen(
                target.includes(`${path.sep}.import-${conversationId}-`) &&
                  target.endsWith(notesSuffix)
                  ? fs.chmod(target, 0o500)
                  : Effect.void,
              ),
            ),
      };
      const error = yield* failureOf(
        fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, readonlyFs)),
      );
      expect(error?.retryable).toBe(true);
      expect(error?.side).toBe("destination");
      expect(error?.path).toContain(`.import-${conversationId}-`);
      expect(error?.path.endsWith(path.join("notes", "note.txt"))).toBe(true);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    }).pipe(
      Effect.scoped,
      Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
    ),
);

it.effect("a brain copy failing ENOSPC is a destination failure", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // The streaming copy writes the destination itself, so a
    // full destination (ENOSPC on write) is destination-side
    // and stops the candidate loop.
    {
      const code = "ENOSPC";
      const fullFs = {
        ...fs,
        open: (target: string, options?: Parameters<typeof fs.open>[1]) =>
          fs.open(target, options).pipe(
            Effect.map((file) =>
              target.includes(`${path.sep}.import-${conversationId}-`) &&
              target.endsWith(path.join("notes", "note.txt"))
                ? {
                    ...file,
                    writeAll: () =>
                      Effect.fail(
                        PlatformError.systemError({
                          _tag: "Unknown",
                          module: "FileSystem",
                          method: "writeAll",
                          pathOrDescriptor: target,
                          cause: Object.assign(new Error(`${code}: no space left on device`), {
                            code,
                          }),
                        }),
                      ),
                  }
                : file,
            ),
          ),
      };
      const error = yield* failureOf(
        fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, fullFs)),
      );
      expect(error?.retryable).toBe(true);
      expect(error?.side).toBe("destination");
      expect(error?.path).toContain(`.import-${conversationId}-`);
      expect(error?.path.endsWith(path.join("notes", "note.txt"))).toBe(true);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    }
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect("crash recovery breaks staging mtime ties by name", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Two staging directories with the same mtime, created newest-name
    // first: directory order must not decide which previous snapshot
    // restores; the name tie-break restores "-a" and sweeps "-b".
    for (const [suffix, value] of [
      ["b", "second snapshot"],
      ["a", "first snapshot"],
    ] as const) {
      const staging = path.join(fixture.acpDirectory, `.import-${conversationId}-${suffix}`);
      yield* fs.makeDirectory(staging, { recursive: true });
      yield* writeNativeState(path.join(staging, `previous-0-${conversationId}.db`), value);
    }
    const tieSeconds = 1_767_225_600; // 2026-01-01T00:00:00Z
    for (const suffix of ["a", "b"] as const) {
      yield* fs.utimes(
        path.join(fixture.acpDirectory, `.import-${conversationId}-${suffix}`),
        tieSeconds,
        tieSeconds,
      );
    }
    yield* fs.remove(fixture.destinationDatabase, { force: true });
    yield* fs.remove(fixture.destinationMetadata, { force: true });
    yield* fs.remove(fixture.destinationBrain, { recursive: true, force: true });
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("first snapshot");
    const leftovers = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(leftovers).toEqual([]);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);

it.effect.skipIf(HostProcess.Platform.defaultValue() === "win32" || process.getuid?.() === 0)(
  "a backup that cannot create the staged database is a destination failure",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const fixture = yield* makeFixture();
      // Make the staging conversations directory read-only once it
      // exists, so SQLite backup cannot create the staged database
      // there (CANTOPEN/READONLY). The source opens fine, so this is
      // a destination failure and must stop the candidate loop.
      const readonlyFs = {
        ...fs,
        // chmodPrivate would tighten it back to 0700; keep it read-only.
        chmod: (target: string, mode: number) =>
          target.includes(`${path.sep}.import-${conversationId}-`) &&
          target.endsWith(`${path.sep}conversations`)
            ? fs.chmod(target, 0o500)
            : fs.chmod(target, mode),
        makeDirectory: (target: string, options?: Parameters<typeof fs.makeDirectory>[1]) =>
          fs
            .makeDirectory(target, options)
            .pipe(
              Effect.andThen(
                target.includes(`${path.sep}.import-${conversationId}-`) &&
                  target.endsWith(`${path.sep}conversations`)
                  ? fs.chmod(target, 0o500)
                  : Effect.void,
              ),
            ),
      };
      const error = yield* failureOf(
        fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, readonlyFs)),
      );
      expect(error?.retryable).toBe(true);
      expect(error?.side).toBe("destination");
      expect(error?.path).toContain(`.import-${conversationId}-`);
      expect(error?.path.endsWith(`${conversationId}.db`)).toBe(true);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    }).pipe(
      Effect.scoped,
      Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
    ),
);

it.effect("a partial install that cannot be removed keeps the previous snapshot in staging", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const fixture = yield* makeFixture();
    // Fail installing the brain, then fail removing the partially
    // installed database. Restoring the previous snapshot beside
    // that live partial install would mix snapshots, so the
    // previous copy must stay in preserved staging instead.
    const failingFs = {
      ...fs,
      rename: (from: string, to: string) =>
        from.includes(`${path.sep}.import-${conversationId}-`) &&
        from.endsWith(path.join("brain", conversationId)) &&
        to === fixture.destinationBrain
          ? Effect.fail(
              PlatformError.systemError({
                _tag: "PermissionDenied",
                module: "FileSystem",
                method: "rename",
                pathOrDescriptor: from,
              }),
            )
          : fs.rename(from, to),
      remove: (target: string, options?: Parameters<typeof fs.remove>[1]) =>
        target === fixture.destinationDatabase
          ? Effect.fail(
              PlatformError.systemError({
                _tag: "PermissionDenied",
                module: "FileSystem",
                method: "remove",
                pathOrDescriptor: target,
              }),
            )
          : fs.remove(target, options),
    };
    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
    );
    expect(error?.retryable).toBe(true);
    expect(error?.side).toBe("destination");
    // The refreshed database is the live partial install; the
    // previous brain was not restored beside it.
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fs.exists(fixture.destinationBrain)).toBe(false);
    const staging = (yield* fs.readDirectory(fixture.acpDirectory)).filter((entry) =>
      entry.startsWith(".import-"),
    );
    expect(staging).toHaveLength(1);
    const previous = (yield* fs.readDirectory(path.join(fixture.acpDirectory, staging[0]!))).filter(
      (entry) => entry.startsWith("previous-"),
    );
    const previousDatabase = previous.find((entry) => entry.endsWith(`${conversationId}.db`));
    expect(previousDatabase).toBeDefined();
    expect(
      yield* readNativeState(path.join(fixture.acpDirectory, staging[0]!, previousDatabase!)),
    ).toBe("previous snapshot");
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest)),
  ),
);
