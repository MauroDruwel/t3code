import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqlite from "node:sqlite";
import { expect, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as ByteSize from "effect/ByteSize";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import type * as Scope from "effect/Scope";
import * as TestClock from "effect/testing/TestClock";

import { resolveAntigravityInstanceDirectories } from "../antigravityAuthSupport.ts";
import {
  hasAntigravityDestinationSnapshot,
  importAntigravitySessionState,
  isAntigravitySessionImportError as isImportError,
} from "./AntigravitySessionImport.ts";

const testLayer = Layer.mergeAll(NodeServices.layer, NodeCrypto.layerDigest);
const isUnixNonRoot = !(
  HostProcess.Platform.defaultValue() === "win32" || process.getuid?.() === 0
);

type TestEnv = Layer.Success<typeof testLayer> | Scope.Scope;
const testCase = <A, E>(name: string, body: () => Effect.Effect<A, E, TestEnv>) =>
  it.effect(name, () => body().pipe(Effect.scoped, Effect.provide(testLayer)));
const testCaseUnix = <A, E>(name: string, body: () => Effect.Effect<A, E, TestEnv>) =>
  it.effect.skipIf(!isUnixNonRoot)(name, () =>
    body().pipe(Effect.scoped, Effect.provide(testLayer)),
  );

const conversationId = "047c62f6-607b-44db-bfbe-f83b67e9e8b1";
const providerInstanceId = ProviderInstanceId.make("antigravity");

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

const denied = (
  method: string,
  pathOrDescriptor: string,
  _tag: "PermissionDenied" | "NotFound" = "PermissionDenied",
) => PlatformError.systemError({ _tag, module: "FileSystem", method, pathOrDescriptor });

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
      return (
        database.prepare("SELECT value FROM native_state").get() as { value: string } | undefined
      )?.value;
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
  const nativeCopyLock = yield* KeyedLock.make<string>();
  const importState = (refreshExisting: boolean) =>
    importAntigravitySessionState(
      {
        stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: transcriptPath,
        destinationCwd,
        refreshExisting,
      },
      nativeCopyLock,
    );

  expect(yield* importState(false)).toBe(true);
  expect(yield* readNativeState(destinationDatabase)).toBe("previous snapshot");
  yield* writeNativeState(sourceDatabase, "refreshed snapshot");
  yield* fs.writeFileString(sourceBrainNote, "refreshed brain");
  yield* fs.writeFileString(
    sourceMetadata,
    JSON.stringify({ cwd: path.join(root, "workspace", "subdir"), title: "refreshed" }),
  );

  return {
    fs,
    path,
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

type Fixture = Effect.Success<ReturnType<typeof makeFixture>>;

const importDirs = (fixture: Fixture) =>
  fixture.fs
    .readDirectory(fixture.acpDirectory)
    .pipe(Effect.map((entries) => entries.filter((entry) => entry.startsWith(".import-"))));

const expectNoStaging = (fixture: Fixture) =>
  Effect.gen(function* () {
    expect(yield* importDirs(fixture)).toEqual([]);
  });

const readNote = (fixture: Fixture) =>
  fixture.fs.readFileString(fixture.path.join(fixture.destinationBrain, "notes", "note.txt"));

const readMeta = (fixture: Fixture) =>
  fixture.fs
    .readFileString(fixture.destinationMetadata)
    .pipe(Effect.map((text) => JSON.parse(text) as unknown));

const addStore = (
  fixture: Fixture,
  name: string,
  options?: { readonly id?: string; readonly dbValue?: string; readonly note?: string },
) =>
  Effect.gen(function* () {
    const id = options?.id ?? conversationId;
    const store = fixture.path.join(fixture.root, name);
    const transcript = fixture.path.join(
      store,
      "brain",
      id,
      ".system_generated",
      "logs",
      "transcript.jsonl",
    );
    yield* fixture.fs.makeDirectory(fixture.path.dirname(transcript), { recursive: true });
    yield* fixture.fs.writeFileString(transcript, "{}\n");
    const database = fixture.path.join(store, "conversations", `${id}.db`);
    if (options?.dbValue !== undefined) {
      yield* fixture.fs.makeDirectory(fixture.path.dirname(database), { recursive: true });
      yield* writeNativeState(database, options.dbValue);
    }
    if (options?.note !== undefined) {
      const notePath = fixture.path.join(store, "brain", id, "notes", "note.txt");
      yield* fixture.fs.makeDirectory(fixture.path.dirname(notePath), { recursive: true });
      yield* fixture.fs.writeFileString(notePath, options.note);
    }
    return { store, transcript, database };
  });

const moveSnapshotToStaging = (
  fixture: Fixture,
  name: string,
  options?: { includeBrain?: boolean },
) =>
  Effect.gen(function* () {
    const staging = fixture.path.join(fixture.acpDirectory, name);
    yield* fixture.fs.makeDirectory(staging, { recursive: true });
    yield* fixture.fs.rename(
      fixture.destinationDatabase,
      fixture.path.join(staging, `previous-0-${conversationId}.db`),
    );
    yield* fixture.fs.rename(
      fixture.destinationMetadata,
      fixture.path.join(staging, `previous-1-${conversationId}.meta`),
    );
    if (options?.includeBrain !== false) {
      yield* fixture.fs.rename(
        fixture.destinationBrain,
        fixture.path.join(staging, `previous-2-${conversationId}`),
      );
    }
    return staging;
  });

const makeReadonlyStagingFs = (fixture: Fixture, dirSuffix: string) => {
  const isTarget = (target: string) =>
    target.includes(`${fixture.path.sep}.import-${conversationId}-`) && target.endsWith(dirSuffix);
  return {
    ...fixture.fs,
    chmod: (target: string, mode: number) =>
      fixture.fs.chmod(target, isTarget(target) ? 0o500 : mode),
    makeDirectory: (target: string, options?: Parameters<typeof fixture.fs.makeDirectory>[1]) =>
      fixture.fs
        .makeDirectory(target, options)
        .pipe(Effect.andThen(isTarget(target) ? fixture.fs.chmod(target, 0o500) : Effect.void)),
  };
};

testCase("refresh replaces snapshot, rewrites metadata cwd, and sets private modes", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    expect(yield* readMeta(fixture)).toEqual({ cwd: fixture.destinationCwd, title: "kept" });
    expect(yield* readNote(fixture)).toBe("previous brain");

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* readMeta(fixture)).toEqual({ cwd: fixture.destinationCwd, title: "refreshed" });
    expect(yield* readNote(fixture)).toBe("refreshed brain");
    yield* expectNoStaging(fixture);
    if (fixture.path.sep !== "\\") {
      expect((yield* fixture.fs.lstat(fixture.destinationDatabase)).mode & 0o777).toBe(0o600);
      expect((yield* fixture.fs.lstat(fixture.destinationMetadata)).mode & 0o777).toBe(0o600);
      expect(
        (yield* fixture.fs.lstat(fixture.path.join(fixture.destinationBrain, "notes", "note.txt")))
          .mode & 0o777,
      ).toBe(0o600);
      expect((yield* fixture.fs.lstat(fixture.destinationBrain)).mode & 0o777).toBe(0o700);
      expect((yield* fixture.fs.lstat(fixture.acpDirectory)).mode & 0o777).toBe(0o700);
    }
  }),
);

testCase("a failed install restores the previous snapshot and a retry copies again", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    let failBrainInstall = true;
    const failingFs = {
      ...fixture.fs,
      rename: (from: string, to: string) => {
        const installBrain =
          from.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
          from.endsWith(fixture.path.join("brain", conversationId)) &&
          to === fixture.destinationBrain;
        if (installBrain && failBrainInstall) {
          failBrainInstall = false;
          return Effect.fail(denied("rename", from));
        }
        return fixture.fs.rename(from, to);
      },
    };
    const error = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
    );
    expect(error?.retryable).toBe(true);
    expect(error?.side).toBe("destination");
    expect(error?.path).toContain(`.import-${conversationId}-`);
    expect(error?.path.endsWith(fixture.path.join("brain", conversationId))).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* readMeta(fixture)).toEqual({ cwd: fixture.destinationCwd, title: "kept" });
    expect(yield* readNote(fixture)).toBe("previous brain");
    yield* expectNoStaging(fixture);

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* readNote(fixture)).toBe("refreshed brain");
  }),
);

testCase("partial and 0-byte destinations are completed; complete ones are kept", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
    const annotation = fixture.path.join(
      fixture.acpDirectory,
      "annotations",
      `${conversationId}.pbtxt`,
    );
    yield* fixture.fs.makeDirectory(fixture.path.dirname(annotation), { recursive: true });
    yield* fixture.fs.writeFileString(annotation, "kept annotation");
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* fixture.fs.readFileString(annotation)).toBe("kept annotation");

    yield* fixture.fs.remove(fixture.destinationBrain, { recursive: true, force: true });
    yield* writeNativeState(fixture.destinationDatabase, "partial snapshot");
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* readNote(fixture)).toBe("refreshed brain");

    yield* fixture.fs.truncate(fixture.destinationDatabase, 0);
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(yield* readNote(fixture)).toBe("refreshed brain");

    yield* writeNativeState(fixture.destinationDatabase, "advanced snapshot");
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("advanced snapshot");
  }),
);

testCase("an over-budget brain aborts the copy and cleans up staging", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const huge = fixture.path.join(fixture.path.dirname(fixture.sourceBrainNote), "huge.bin");
    yield* fixture.fs.writeFileString(huge, "");
    yield* fixture.fs.truncate(huge, 600 * 1024 * 1024);

    const error = yield* failureOf(fixture.importState(true));
    expect(error?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    yield* expectNoStaging(fixture);
  }),
);

testCase("concurrent imports of one conversation serialize", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
    yield* fixture.fs.remove(fixture.destinationBrain, { recursive: true, force: true });
    yield* fixture.fs.remove(fixture.destinationMetadata, { force: true });

    expect(
      yield* Effect.all([fixture.importState(false), fixture.importState(false)], {
        concurrency: 2,
      }),
    ).toEqual([true, true]);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    yield* expectNoStaging(fixture);
  }),
);

testCase("symlink refusals cover brain entries, destination leaves, and staging races", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const linkedBrain = fixture.path.join(
      fixture.path.dirname(fixture.sourceBrainNote),
      "linked.db",
    );
    yield* fixture.fs.symlink(fixture.sourceDatabase, linkedBrain);
    expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
    yield* fixture.fs.remove(linkedBrain, { force: true });

    // Broken destination link and link to a complete-looking DB both refuse before completeness.
    yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
    yield* fixture.fs.symlink(
      fixture.path.join(fixture.root, "missing-target.db"),
      fixture.destinationDatabase,
    );
    yield* fixture.fs.writeFileString(`${fixture.destinationDatabase}-wal`, "stale wal");
    expect((yield* failureOf(fixture.importState(false)))?.retryable).toBe(false);
    expect((yield* fixture.fs.lstat(fixture.destinationDatabase)).type).toBe("SymbolicLink");
    expect(yield* fixture.fs.readFileString(`${fixture.destinationDatabase}-wal`)).toBe(
      "stale wal",
    );

    yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
    yield* fixture.fs.symlink(fixture.sourceDatabase, fixture.destinationDatabase);
    expect((yield* failureOf(fixture.importState(false)))?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.sourceDatabase)).toBe("refreshed snapshot");
    expect(yield* readNote(fixture)).toBe("previous brain");

    // Re-check inside install catches a link planted while staging.
    yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
    yield* fixture.fs.remove(`${fixture.destinationDatabase}-wal`, { force: true });
    yield* writeNativeState(fixture.destinationDatabase, "previous snapshot");
    const staleWal = `${fixture.destinationDatabase}-wal`;
    let planted = false;
    const plantingFs = {
      ...fixture.fs,
      open: (target: string, options?: Parameters<typeof fixture.fs.open>[1]) => {
        if (
          !planted &&
          options?.flag === "w" &&
          target.includes(`${fixture.path.sep}.import-${conversationId}-`)
        ) {
          planted = true;
          return fixture.fs
            .symlink(fixture.path.join(fixture.root, "missing-wal-target"), staleWal)
            .pipe(Effect.andThen(fixture.fs.open(target, options)));
        }
        return fixture.fs.open(target, options);
      },
    };
    const raced = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, plantingFs)),
    );
    expect(planted).toBe(true);
    expect(raced?.retryable).toBe(false);
    expect((yield* fixture.fs.lstat(staleWal)).type).toBe("SymbolicLink");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    yield* expectNoStaging(fixture);

    yield* fixture.fs.remove(staleWal, { force: true });
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");

    // Symlinked source .meta (live, broken, and swapped before open) refuses deterministically.
    const metaTarget = fixture.path.join(fixture.root, "external-meta.json");
    yield* fixture.fs.writeFileString(
      metaTarget,
      JSON.stringify({ cwd: fixture.destinationCwd, title: "external" }),
    );
    yield* fixture.fs.remove(fixture.sourceMetadata, { force: true });
    yield* fixture.fs.symlink(metaTarget, fixture.sourceMetadata);
    const linkedMeta = yield* failureOf(fixture.importState(true));
    expect(linkedMeta?.retryable).toBe(false);
    expect(linkedMeta?.side).toBe("source");
    expect(linkedMeta?.detail).toContain("symbolic link");

    yield* fixture.fs.remove(fixture.sourceMetadata, { force: true });
    yield* fixture.fs.symlink(
      fixture.path.join(fixture.root, "missing-meta.json"),
      fixture.sourceMetadata,
    );
    expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);

    yield* fixture.fs.remove(fixture.sourceMetadata, { force: true });
    yield* fixture.fs.writeFileString(
      fixture.sourceMetadata,
      JSON.stringify({ cwd: fixture.destinationCwd, title: "real" }),
    );
    let swappedMeta = false;
    const swapMetaFs = {
      ...fixture.fs,
      chmod: (target: string, mode: number) => {
        if (
          !swappedMeta &&
          target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
          target.endsWith(`${conversationId}.db`)
        ) {
          swappedMeta = true;
          return fixture.fs
            .remove(fixture.sourceMetadata, { force: true })
            .pipe(
              Effect.andThen(fixture.fs.symlink(metaTarget, fixture.sourceMetadata)),
              Effect.andThen(fixture.fs.chmod(target, mode)),
            );
        }
        return fixture.fs.chmod(target, mode);
      },
    };
    const racedMeta = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, swapMetaFs)),
    );
    expect(swappedMeta).toBe(true);
    expect(racedMeta?.retryable).toBe(false);
    expect(racedMeta?.side).toBe("source");
    expect(racedMeta?.detail).toContain("symbolic link");
    yield* fixture.fs.remove(fixture.sourceMetadata, { force: true });
    yield* fixture.fs.writeFileString(
      fixture.sourceMetadata,
      JSON.stringify({ cwd: fixture.destinationCwd, title: "refreshed" }),
    );

    // Symlinked source brain/<id> root (existing and swapped before copyBrainDirectory) refuses.
    const sourceBrainRoot = fixture.path.join(fixture.sourceStore, "brain", conversationId);
    const externalBrainRoot = fixture.path.join(fixture.root, "external-brain");
    yield* fixture.fs.rename(sourceBrainRoot, externalBrainRoot);
    yield* fixture.fs.symlink(externalBrainRoot, sourceBrainRoot);
    const linkedBrainRoot = yield* failureOf(fixture.importState(true));
    expect(linkedBrainRoot?.retryable).toBe(false);
    expect(linkedBrainRoot?.side).toBe("source");
    expect(linkedBrainRoot?.detail).toContain("symbolic link");

    yield* fixture.fs.remove(sourceBrainRoot, { force: true });
    yield* fixture.fs.rename(externalBrainRoot, sourceBrainRoot);
    let swappedBrain = false;
    const swapBrainFs = {
      ...fixture.fs,
      makeDirectory: (target: string, options?: Parameters<typeof fixture.fs.makeDirectory>[1]) => {
        if (
          !swappedBrain &&
          target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
          target.endsWith(`${fixture.path.sep}brain`)
        ) {
          swappedBrain = true;
          return fixture.fs
            .rename(sourceBrainRoot, externalBrainRoot)
            .pipe(
              Effect.andThen(fixture.fs.symlink(externalBrainRoot, sourceBrainRoot)),
              Effect.andThen(fixture.fs.makeDirectory(target, options)),
            );
        }
        return fixture.fs.makeDirectory(target, options);
      },
    };
    const racedBrain = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, swapBrainFs)),
    );
    expect(swappedBrain).toBe(true);
    expect(racedBrain?.retryable).toBe(false);
    expect(racedBrain?.side).toBe("source");
    expect(racedBrain?.detail).toContain("symbolic link");
  }),
);

testCase(
  "hasAntigravityDestinationSnapshot distinguishes present, absent, and unknown states",
  () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture();
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("present");

      const unreadableFs = {
        ...fixture.fs,
        lstat: (target: string) =>
          target === fixture.destinationDatabase
            ? Effect.fail(denied("lstat", target, "PermissionDenied"))
            : fixture.fs.lstat(target),
      };
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }).pipe(Effect.provideService(FileSystem.FileSystem, unreadableFs)),
      ).toBe("unknown");

      const external = fixture.path.join(fixture.root, "external-conversations");
      yield* fixture.fs.makeDirectory(external, { recursive: true });
      const conversationsDir = fixture.path.join(fixture.acpDirectory, "conversations");
      yield* fixture.fs.rename(
        fixture.destinationDatabase,
        fixture.path.join(external, `${conversationId}.db`),
      );
      yield* fixture.fs.remove(conversationsDir, { recursive: true, force: true });
      yield* fixture.fs.symlink(external, conversationsDir);

      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("unknown");
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId: "../escape",
        }),
      ).toBe("unknown");

      yield* fixture.fs.remove(conversationsDir, { force: true });
      yield* fixture.fs.makeDirectory(conversationsDir, { recursive: true });
      // brain/<id> still exists with no .db, so the snapshot is partial/unknown.
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("unknown");
      yield* fixture.fs.remove(fixture.destinationBrain, { recursive: true, force: true });
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("absent");

      // Partial state (wal/shm/journal/meta/brain/staging) returns "unknown"
      // when .db is missing or 0-byte; a lone 0-byte .db stays "absent".
      const checkSnapshot = () =>
        hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        });
      const brainDir = fixture.path.join(fixture.acpDirectory, "brain");
      yield* fixture.fs.writeFileString(fixture.destinationDatabase, "");
      expect(yield* checkSnapshot()).toBe("absent");
      yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });

      for (const withEmptyDb of [false, true]) {
        if (withEmptyDb) yield* fixture.fs.writeFileString(fixture.destinationDatabase, "");
        else yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });

        for (const sidecarPath of [
          `${fixture.destinationDatabase}-wal`,
          `${fixture.destinationDatabase}-shm`,
          `${fixture.destinationDatabase}-journal`,
          fixture.destinationMetadata,
        ] as const) {
          yield* fixture.fs.writeFileString(sidecarPath, "partial");
          expect(yield* checkSnapshot()).toBe("unknown");
          yield* fixture.fs.remove(sidecarPath, { force: true });
        }

        yield* fixture.fs.makeDirectory(fixture.destinationBrain, { recursive: true });
        expect(yield* checkSnapshot()).toBe("unknown");
        yield* fixture.fs.remove(fixture.destinationBrain, { recursive: true, force: true });

        const stagingDir = fixture.path.join(
          fixture.acpDirectory,
          `.import-${conversationId.toUpperCase()}-stale`,
        );
        yield* fixture.fs.makeDirectory(stagingDir, { recursive: true });
        expect(yield* checkSnapshot()).toBe("unknown");
        yield* fixture.fs.remove(stagingDir, { recursive: true, force: true });
      }
      yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });

      // Stale staging also returns "unknown" when a non-empty .db exists.
      yield* writeNativeState(fixture.destinationDatabase, "present snapshot");
      const stagingFile = fixture.path.join(fixture.acpDirectory, `.import-${conversationId}-file`);
      yield* fixture.fs.writeFileString(stagingFile, "stale");
      expect(yield* checkSnapshot()).toBe("unknown");
      yield* fixture.fs.remove(stagingFile, { force: true });
      expect(yield* checkSnapshot()).toBe("present");

      const unreadableDirFs = {
        ...fixture.fs,
        readDirectory: (target: string) =>
          target === fixture.acpDirectory
            ? Effect.fail(denied("readDirectory", target, "PermissionDenied"))
            : fixture.fs.readDirectory(target),
      };
      expect(
        yield* checkSnapshot().pipe(Effect.provideService(FileSystem.FileSystem, unreadableDirFs)),
      ).toBe("unknown");

      // Non-.db destination symlinks (.meta, -wal, brain, brain/<id>) return "unknown"
      // whether the .db is absent or present.
      const externalFile = fixture.path.join(fixture.root, "external-sidecar");
      yield* fixture.fs.writeFileString(externalFile, "sidecar");
      const externalBrainDir = fixture.path.join(fixture.root, "external-brain");
      yield* fixture.fs.makeDirectory(externalBrainDir, { recursive: true });
      const checkUnknown = checkSnapshot;
      for (const withDb of [false, true]) {
        if (withDb) yield* writeNativeState(fixture.destinationDatabase, "present snapshot");
        else yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
        for (const [linkPath, target] of [
          [fixture.destinationMetadata, externalFile],
          [`${fixture.destinationDatabase}-wal`, externalFile],
          [fixture.destinationBrain, externalBrainDir],
        ] as const) {
          yield* fixture.fs.remove(linkPath, { recursive: true, force: true });
          yield* fixture.fs.symlink(target, linkPath);
          expect(yield* checkUnknown()).toBe("unknown");
          yield* fixture.fs.remove(linkPath, { force: true });
        }
        for (const dirPath of [
          fixture.destinationMetadata,
          `${fixture.destinationDatabase}-wal`,
        ] as const) {
          yield* fixture.fs.remove(dirPath, { recursive: true, force: true });
          yield* fixture.fs.makeDirectory(dirPath, { recursive: true });
          expect(yield* checkUnknown()).toBe("unknown");
          yield* fixture.fs.remove(dirPath, { recursive: true, force: true });
        }
        yield* fixture.fs.remove(fixture.destinationBrain, { recursive: true, force: true });
        yield* fixture.fs.makeDirectory(brainDir, { recursive: true });
        yield* fixture.fs.writeFileString(fixture.destinationBrain, "not a directory");
        expect(yield* checkUnknown()).toBe("unknown");
        yield* fixture.fs.remove(fixture.destinationBrain, { force: true });
        const savedBrain = fixture.path.join(fixture.root, "saved-brain-dir");
        yield* fixture.fs.rename(brainDir, savedBrain);
        yield* fixture.fs.symlink(externalBrainDir, brainDir);
        expect(yield* checkUnknown()).toBe("unknown");
        yield* fixture.fs.remove(brainDir, { force: true });
        yield* fixture.fs.rename(savedBrain, brainDir);
      }
    }),
);

testCase("refresh removes stale destination sidecars the source no longer has", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    for (const suffix of ["-wal", "-shm", "-journal"] as const) {
      yield* fixture.fs.writeFileString(`${fixture.destinationDatabase}${suffix}`, "stale");
    }
    yield* fixture.fs.remove(fixture.sourceMetadata, { force: true });

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    for (const suffix of ["-wal", "-shm", "-journal"] as const) {
      expect(yield* fixture.fs.exists(`${fixture.destinationDatabase}${suffix}`)).toBe(false);
    }
    expect(yield* fixture.fs.exists(fixture.destinationMetadata)).toBe(false);
  }),
);

testCase("a later store copy is tried when the first database cannot be copied", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* fixture.fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
    const second = yield* addStore(fixture, "second-store", {
      dbValue: "second snapshot",
      note: "second brain",
    });

    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.transcriptPath, second.transcript],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }),
    ).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("second snapshot");
    expect(yield* readNote(fixture)).toBe("second brain");
  }),
);

testCase("empty DB retries even with WAL beside it; layout mismatch and corrupt DB refuse", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const layout = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.path.join(fixture.root, "elsewhere", "transcript.jsonl")],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }),
    );
    expect(layout?.retryable).toBe(false);

    yield* fixture.fs.truncate(fixture.sourceDatabase, 0);
    expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");

    // Unrecoverable and valid WALs beside a 0-byte DB stay untouched and retry.
    yield* fixture.fs.writeFileString(`${fixture.sourceDatabase}-wal`, "not a wal");
    expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(true);
    expect(yield* fixture.fs.readFileString(`${fixture.sourceDatabase}-wal`)).toBe("not a wal");

    const walSource = fixture.path.join(fixture.root, "wal-source.db");
    let walDatabase: NodeSqlite.DatabaseSync | undefined;
    yield* Effect.sync(() => {
      walDatabase = new NodeSqlite.DatabaseSync(walSource);
      walDatabase.exec(
        "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; " +
          "CREATE TABLE native_state (value TEXT NOT NULL); INSERT INTO native_state VALUES ('wal snapshot');",
      );
    });
    yield* fixture.fs.copyFile(`${walSource}-wal`, `${fixture.sourceDatabase}-wal`);
    yield* Effect.sync(() => walDatabase?.close());
    const walOnly = yield* failureOf(fixture.importState(true));
    expect(walOnly?.retryable).toBe(true);
    expect(walOnly?.detail).toContain("database is empty");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(Number((yield* fixture.fs.stat(fixture.sourceDatabase)).size)).toBe(0);
    expect(Number((yield* fixture.fs.stat(`${fixture.sourceDatabase}-wal`)).size)).toBeGreaterThan(
      0,
    );

    // Corrupt sole database refuses deterministically with staging cleaned up.
    yield* fixture.fs.remove(`${fixture.sourceDatabase}-wal`, { force: true });
    yield* fixture.fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
    expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* readNote(fixture)).toBe("previous brain");
    yield* expectNoStaging(fixture);
  }),
);

testCase("aged 0-byte DB refuses deterministically after the wait bound", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const dbMtimeMs = Option.match((yield* fixture.fs.stat(fixture.sourceDatabase)).mtime, {
      onNone: () => 0,
      onSome: (mtime) => mtime.getTime(),
    });
    const oldSeconds = (dbMtimeMs - 8 * 24 * 60 * 60 * 1000) / 1000;
    yield* TestClock.setTime(dbMtimeMs);

    // Post-backup 0-byte staged DB uses the same wait bound as source 0-byte DBs.
    const emptyStagedFs = {
      ...fixture.fs,
      stat: (target: string) =>
        fixture.fs
          .stat(target)
          .pipe(
            Effect.map((info) =>
              target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
              target.endsWith(fixture.path.join("conversations", `${conversationId}.db`))
                ? { ...info, size: ByteSize.bytes(0) }
                : info,
            ),
          ),
    };
    const freshStaged = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, emptyStagedFs)),
    );
    expect(freshStaged?.retryable).toBe(true);
    expect(freshStaged?.detail).toContain("database is empty");
    yield* expectNoStaging(fixture);

    yield* fixture.fs.utimes(fixture.sourceDatabase, oldSeconds, oldSeconds);
    const agedStaged = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, emptyStagedFs)),
    );
    expect(agedStaged?.retryable).toBe(false);
    expect(agedStaged?.detail).toContain("database is empty");
    yield* expectNoStaging(fixture);

    yield* fixture.fs.truncate(fixture.sourceDatabase, 0);
    yield* fixture.fs.utimes(fixture.sourceDatabase, dbMtimeMs / 1000, dbMtimeMs / 1000);
    expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(true);

    yield* fixture.fs.utimes(fixture.sourceDatabase, oldSeconds, oldSeconds);
    const aged = yield* failureOf(fixture.importState(true));
    expect(aged?.retryable).toBe(false);
    expect(aged?.detail).toContain("database is empty");
  }),
);

testCase("no candidates and no staging skip stateDir creation and chmod", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const emptyStateDir = fixture.path.join(fixture.root, "empty-state");
    const missingStateDir = fixture.path.join(fixture.root, "missing-state");
    yield* fixture.fs.makeDirectory(emptyStateDir, { recursive: true });
    yield* fixture.fs.remove(fixture.sourceDatabase, { force: true });
    let makeDirectoryCalls = 0;
    let chmodCalls = 0;
    const spyingFs = {
      ...fixture.fs,
      makeDirectory: (target: string, options?: Parameters<typeof fixture.fs.makeDirectory>[1]) => {
        makeDirectoryCalls += 1;
        return fixture.fs.makeDirectory(target, options);
      },
      chmod: (target: string, mode: number) => {
        chmodCalls += 1;
        return fixture.fs.chmod(target, mode);
      },
    };
    const runWith = (stateDir: string) =>
      importAntigravitySessionState({
        stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }).pipe(Effect.provideService(FileSystem.FileSystem, spyingFs));

    expect(yield* runWith(missingStateDir)).toBe(false);
    expect(yield* fixture.fs.exists(missingStateDir)).toBe(false);
    expect(yield* runWith(emptyStateDir)).toBe(false);
    expect(yield* fixture.fs.exists(fixture.path.join(emptyStateDir, "providers"))).toBe(false);
    expect(yield* runWith(fixture.stateDir)).toBe(false);
    expect(makeDirectoryCalls).toBe(0);
    expect(chmodCalls).toBe(0);
  }),
);

testCase("symlinked source database charges target and real sidecar sizes", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    for (const mode of ["target", "wal"] as const) {
      const realDb = fixture.path.join(fixture.root, `real-${mode}`, `${conversationId}.db`);
      yield* fixture.fs.makeDirectory(fixture.path.dirname(realDb), { recursive: true });
      if (mode === "target") {
        yield* fixture.fs.writeFileString(realDb, "");
        yield* fixture.fs.truncate(realDb, 300 * 1024 * 1024);
      } else {
        yield* writeNativeState(realDb, "linked snapshot");
        yield* fixture.fs.writeFileString(`${realDb}-wal`, "");
        yield* fixture.fs.truncate(`${realDb}-wal`, 300 * 1024 * 1024);
      }
      yield* fixture.fs.remove(fixture.sourceDatabase, { force: true });
      yield* fixture.fs.symlink(realDb, fixture.sourceDatabase);
      expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    }
  }),
);

testCase("oversized metadata sidecar is dropped with and without destinationCwd", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* fixture.fs.writeFileString(fixture.sourceMetadata, "");
    yield* fixture.fs.truncate(fixture.sourceMetadata, 300 * 1024 * 1024);
    for (const destinationCwd of [fixture.destinationCwd, undefined]) {
      expect(
        yield* importAntigravitySessionState({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
          sourceFilePath: fixture.transcriptPath,
          ...(destinationCwd === undefined ? {} : { destinationCwd }),
          refreshExisting: true,
        }),
      ).toBe(true);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
      expect(yield* fixture.fs.exists(fixture.destinationMetadata)).toBe(false);
    }
  }),
);

testCase("metadata growth past cap or budget is dropped before staging write", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const grownFs = {
      ...fixture.fs,
      stat: (target: string) =>
        fixture.fs
          .stat(target)
          .pipe(
            Effect.map((info) =>
              target === fixture.sourceMetadata ? { ...info, size: ByteSize.bytes(100) } : info,
            ),
          ),
    };
    for (const destinationCwd of [
      fixture.destinationCwd,
      undefined,
      `/${"x".repeat(200 * 1024)}`,
    ]) {
      const pad = destinationCwd?.startsWith("/xxx") ? 900 * 1024 : 2 * 1024 * 1024;
      yield* fixture.fs.writeFileString(
        fixture.sourceMetadata,
        JSON.stringify({ cwd: fixture.destinationCwd, pad: "x".repeat(pad) }),
      );
      expect(
        yield* importAntigravitySessionState({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
          sourceFilePath: fixture.transcriptPath,
          ...(destinationCwd === undefined ? {} : { destinationCwd }),
          refreshExisting: true,
        }).pipe(Effect.provideService(FileSystem.FileSystem, grownFs)),
      ).toBe(true);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
      expect(yield* fixture.fs.exists(fixture.destinationMetadata)).toBe(false);
    }

    // Verbatim growth past the 1 MiB cap must be dropped before writeFile is called.
    let metaWritten = false;
    const noWriteFs = {
      ...grownFs,
      writeFile: (
        target: string,
        data: Uint8Array,
        options?: Parameters<typeof fixture.fs.writeFile>[2],
      ) => {
        if (
          target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
          target.endsWith(".meta")
        ) {
          metaWritten = true;
        }
        return fixture.fs.writeFile(target, data, options);
      },
    };
    yield* fixture.fs.writeFileString(
      fixture.sourceMetadata,
      JSON.stringify({ cwd: fixture.destinationCwd, pad: "x".repeat(2 * 1024 * 1024) }),
    );
    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        refreshExisting: true,
      }).pipe(Effect.provideService(FileSystem.FileSystem, noWriteFs)),
    ).toBe(true);
    expect(metaWritten).toBe(false);
    expect(yield* fixture.fs.exists(fixture.destinationMetadata)).toBe(false);
  }),
);

testCase("backup growth is charged against the budget the brain copy spends", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    for (const name of ["a.bin", "b.bin"]) {
      const file = fixture.path.join(fixture.path.dirname(fixture.sourceBrainNote), name);
      yield* fixture.fs.writeFileString(file, "");
      yield* fixture.fs.truncate(file, 140 * 1024 * 1024);
    }
    const grownFs = {
      ...fixture.fs,
      stat: (target: string) =>
        fixture.fs
          .stat(target)
          .pipe(
            Effect.map((info) =>
              target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
              target.endsWith(fixture.path.join("conversations", `${conversationId}.db`))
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
    yield* expectNoStaging(fixture);
  }),
);

it.effect("missing fallback DB, aged missing preferred DB, and vanished transcript", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const second = yield* addStore(fixture, "second-store");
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

    const linked = fixture.path.join(fixture.path.dirname(fixture.sourceBrainNote), "linked.db");
    yield* fixture.fs.symlink(fixture.sourceDatabase, linked);
    expect(
      (yield* failureOf(importFrom([fixture.transcriptPath, second.transcript])))?.retryable,
    ).toBe(false);

    yield* fixture.fs.remove(linked, { force: true });
    yield* fixture.fs.remove(fixture.sourceDatabase, { force: true });
    yield* fixture.fs.makeDirectory(fixture.path.dirname(second.database), { recursive: true });
    yield* writeNativeState(second.database, "second snapshot");
    yield* fixture.fs.symlink(
      second.database,
      fixture.path.join(second.store, "brain", conversationId, "linked.db"),
    );
    const transcriptMtimeMs = Option.match((yield* fixture.fs.stat(fixture.transcriptPath)).mtime, {
      onNone: () => 0,
      onSome: (mtime) => mtime.getTime(),
    });
    yield* TestClock.setTime(transcriptMtimeMs);
    expect(yield* importFrom([fixture.transcriptPath, second.transcript])).toBe(false);

    const oldSeconds = (transcriptMtimeMs - 8 * 24 * 60 * 60 * 1000) / 1000;
    yield* fixture.fs.utimes(fixture.transcriptPath, oldSeconds, oldSeconds);
    const aged = yield* failureOf(importFrom([fixture.transcriptPath, second.transcript]));
    expect(aged?.retryable).toBe(false);
    expect(aged?.detail).toContain("symbolic link");

    yield* fixture.fs.remove(
      fixture.path.join(second.store, "brain", conversationId, "linked.db"),
      { force: true },
    );
    yield* fixture.fs.remove(second.database, { force: true });
    const missing = yield* failureOf(importFrom([fixture.transcriptPath]));
    expect(missing?.retryable).toBe(false);
    expect(missing?.detail).toContain("database is missing");
    expect(missing?.path).toBe(fixture.sourceDatabase);

    // Vanished preferred transcript after store resolution refuses deterministically instead of retrying forever.
    let transcriptStats = 0;
    const vanishingFs = {
      ...fixture.fs,
      stat: (target: string) => {
        if (target === fixture.transcriptPath && ++transcriptStats >= 2) {
          return Effect.fail(denied("stat", target, "NotFound"));
        }
        return fixture.fs.stat(target);
      },
    };
    const vanished = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, vanishingFs)),
    );
    expect(vanished?.retryable).toBe(false);
    expect(vanished?.detail).toContain("database is missing");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
  }).pipe(Effect.scoped, Effect.provide(testLayer)),
);

testCase("a complete destination wins before corrupt, empty, or over-budget source refusals", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* fixture.fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
    expect(yield* fixture.importState(false)).toBe(true);
    yield* fixture.fs.truncate(fixture.sourceDatabase, 0);
    expect(yield* fixture.importState(false)).toBe(true);
    yield* fixture.fs.truncate(fixture.sourceDatabase, 300 * 1024 * 1024);
    expect(yield* fixture.importState(false)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    expect(yield* readNote(fixture)).toBe("previous brain");
  }),
);

testCase("brain entry budget, 32-level nesting bound, and growing brain stream cap", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const sourceBrain = fixture.path.join(fixture.sourceStore, "brain", conversationId);

    // Exactly 32 levels (root + 31 nested dirs) fits; 33rd refuses.
    let nested = sourceBrain;
    for (let level = 0; level < 31; level += 1) {
      nested = fixture.path.join(nested, "nested");
      yield* fixture.fs.makeDirectory(nested);
    }
    expect(yield* fixture.importState(true)).toBe(true);
    yield* fixture.fs.makeDirectory(fixture.path.join(nested, "nested"));
    yield* writeNativeState(fixture.sourceDatabase, "too deep snapshot");
    const tooDeep = yield* failureOf(fixture.importState(true));
    expect(tooDeep?.retryable).toBe(false);
    expect(tooDeep?.detail).toContain("depth budget");
    yield* fixture.fs.remove(fixture.path.join(sourceBrain, "nested"), { recursive: true });

    // Growing brain file past per-file cap is stopped by the bounded stream.
    yield* fixture.fs.truncate(fixture.sourceBrainNote, 257 * 1024 * 1024);
    const growingFs = {
      ...fixture.fs,
      lstat: (target: string) =>
        fixture.fs
          .lstat(target)
          .pipe(
            Effect.map((info) =>
              target === fixture.sourceBrainNote ? { ...info, size: ByteSize.bytes(100) } : info,
            ),
          ),
      open: (target: string, options?: Parameters<typeof fixture.fs.open>[1]) =>
        fixture.fs
          .open(target, options)
          .pipe(
            Effect.map((file) =>
              target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
              target.endsWith(fixture.path.join("notes", "note.txt"))
                ? { ...file, writeAll: () => Effect.void }
                : file,
            ),
          ),
    };
    const grown = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, growingFs)),
    );
    expect(grown?.retryable).toBe(false);
    expect(grown?.detail).toContain("size budget");
    yield* fixture.fs.truncate(fixture.sourceBrainNote, 10);

    // Wide brain stops streaming before queueing subdirectories.
    yield* Effect.forEach(
      Array.from({ length: 10_001 }, (_, index) => index),
      (index) => fixture.fs.makeDirectory(fixture.path.join(sourceBrain, `dir-${index}`)),
      { concurrency: 64, discard: true },
    );
    let stagedBrainDirectories = 0;
    const wideFs = {
      ...fixture.fs,
      makeDirectory: (
        directory: string,
        options?: { readonly recursive?: boolean; readonly mode?: number | undefined },
      ) => {
        if (
          directory.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
          directory.includes(fixture.path.join("brain", conversationId))
        ) {
          stagedBrainDirectories += 1;
        }
        return fixture.fs.makeDirectory(directory, options);
      },
    };
    const wide = yield* failureOf(
      fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, wideFs)),
    );
    expect(wide?.retryable).toBe(false);
    expect(wide?.detail).toContain("entry budget");
    expect(stagedBrainDirectories).toBe(1);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
  }),
);

testCase(
  "crash recovery restores previous snapshot, handles uppercased staging, and breaks ties",
  () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture();
      const staging = yield* moveSnapshotToStaging(
        fixture,
        `.import-${conversationId.toUpperCase()}-crash`,
      );
      yield* fixture.fs.remove(fixture.transcriptPath, { force: true });
      yield* fixture.fs.remove(fixture.sourceDatabase, { force: true });

      const recovered = yield* failureOf(fixture.importState(true));
      expect(recovered?.retryable).toBe(false);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
      expect(yield* readMeta(fixture)).toEqual({ cwd: fixture.destinationCwd, title: "kept" });
      expect(yield* readNote(fixture)).toBe("previous brain");
      expect(yield* fixture.fs.exists(staging)).toBe(false);

      // Same mtime tie breaks by name ("-a" wins over "-b").
      for (const [suffix, value] of [
        ["b", "second snapshot"],
        ["a", "first snapshot"],
      ] as const) {
        const dir = fixture.path.join(fixture.acpDirectory, `.import-${conversationId}-${suffix}`);
        yield* fixture.fs.makeDirectory(dir, { recursive: true });
        yield* writeNativeState(fixture.path.join(dir, `previous-0-${conversationId}.db`), value);
      }
      const tieSeconds = 1_767_225_600;
      for (const suffix of ["a", "b"] as const) {
        yield* fixture.fs.utimes(
          fixture.path.join(fixture.acpDirectory, `.import-${conversationId}-${suffix}`),
          tieSeconds,
          tieSeconds,
        );
      }
      yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
      yield* fixture.fs.remove(fixture.destinationMetadata, { force: true });
      yield* fixture.fs.remove(fixture.destinationBrain, { recursive: true, force: true });
      expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("first snapshot");
      yield* expectNoStaging(fixture);
    }),
);

testCase("stale staging preserves unknown entries, missing pieces, and non-file live DBs", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const superseded = fixture.path.join(fixture.acpDirectory, `.import-${conversationId}-old`);
    yield* fixture.fs.makeDirectory(superseded, { recursive: true });
    yield* fixture.fs.writeFileString(
      fixture.path.join(superseded, `previous-0-${conversationId}.db`),
      "stale",
    );
    const unknown = fixture.path.join(fixture.acpDirectory, `.import-${conversationId}-unknown`);
    yield* fixture.fs.makeDirectory(unknown, { recursive: true });
    yield* fixture.fs.writeFileString(
      fixture.path.join(unknown, "previous-0-mystery.txt"),
      "keep me",
    );
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* fixture.fs.exists(superseded)).toBe(false);
    expect(
      yield* fixture.fs.readFileString(fixture.path.join(unknown, "previous-0-mystery.txt")),
    ).toBe("keep me");

    // Missing live brain preserves staging holding the previous brain until next complete import.
    const partial = fixture.path.join(fixture.acpDirectory, `.import-${conversationId}-partial`);
    yield* fixture.fs.makeDirectory(partial, { recursive: true });
    yield* fixture.fs.rename(
      fixture.destinationBrain,
      fixture.path.join(partial, `previous-0-${conversationId}`),
    );
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNote(fixture)).toBe("refreshed brain");
    expect(yield* fixture.fs.exists(partial)).toBe(true);
    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* fixture.fs.exists(partial)).toBe(false);

    // Non-file live database keeps staging holding the only database copy.
    yield* fixture.fs.makeDirectory(partial, { recursive: true });
    yield* fixture.fs.writeFileString(
      fixture.path.join(partial, `previous-0-${conversationId}.db`),
      "only copy",
    );
    yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
    yield* fixture.fs.makeDirectory(fixture.destinationDatabase, { recursive: true });
    const err = yield* failureOf(fixture.importState(false));
    expect(err?.retryable).toBe(false);
    expect(err?.side).toBe("destination");
    expect(yield* fixture.fs.exists(partial)).toBe(true);
  }),
);

testCase(
  "crash recovery preserves staging beside a live brain (with or without previous brain) or WAL",
  () =>
    Effect.gen(function* () {
      for (const includeBrain of [true, false]) {
        const fixture = yield* makeFixture();
        const staging = yield* moveSnapshotToStaging(fixture, `.import-${conversationId}-crash`, {
          includeBrain,
        });
        if (includeBrain) {
          yield* fixture.fs.makeDirectory(fixture.destinationBrain, { recursive: true });
          yield* fixture.fs.writeFileString(
            fixture.path.join(fixture.destinationBrain, "live.txt"),
            "live brain",
          );
        }
        yield* fixture.fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

        expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
        expect(yield* fixture.fs.exists(fixture.destinationDatabase)).toBe(false);
        expect(yield* fixture.fs.exists(staging)).toBe(true);

        yield* fixture.fs.remove(fixture.destinationBrain, { recursive: true, force: true });
        yield* fixture.fs.writeFileString(`${fixture.destinationDatabase}-wal`, "live wal");
        expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
        expect(yield* fixture.fs.exists(fixture.destinationDatabase)).toBe(false);
        expect(yield* fixture.fs.exists(staging)).toBe(true);

        yield* fixture.fs.remove(`${fixture.destinationDatabase}-wal`, { force: true });
        expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
        expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
        expect(yield* fixture.fs.exists(staging)).toBe(false);
      }
    }),
);

testCase(
  "stale staging from a WAL-bearing snapshot clears after a WAL-free install without wedging",
  () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture();
      const staging = fixture.path.join(fixture.acpDirectory, `.import-${conversationId}-wal-old`);
      yield* fixture.fs.makeDirectory(staging, { recursive: true });
      yield* writeNativeState(
        fixture.path.join(staging, `previous-0-${conversationId}.db`),
        "old wal snapshot",
      );
      yield* fixture.fs.writeFileString(
        fixture.path.join(staging, `previous-1-${conversationId}.db-wal`),
        "old wal",
      );
      yield* fixture.fs.writeFileString(
        fixture.path.join(staging, `previous-2-${conversationId}.db-shm`),
        "old shm",
      );
      yield* fixture.fs.writeFileString(
        fixture.path.join(staging, `previous-3-${conversationId}.db-journal`),
        "old journal",
      );
      yield* fixture.fs.writeFileString(
        fixture.path.join(staging, `previous-4-${conversationId}.meta`),
        "old meta",
      );
      yield* fixture.fs.makeDirectory(fixture.path.join(staging, `previous-5-${conversationId}`), {
        recursive: true,
      });

      // Even if the next source copy fails, the WAL-free live snapshot clears stale staging.
      yield* fixture.fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
      expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
      expect(yield* fixture.fs.exists(staging)).toBe(false);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("present");

      // A sidecar-only staging entry still preserves beside a 0-byte live DB.
      yield* fixture.fs.makeDirectory(staging, { recursive: true });
      yield* fixture.fs.writeFileString(
        fixture.path.join(staging, `previous-0-${conversationId}.db-wal`),
        "only sidecar",
      );
      yield* fixture.fs.writeFileString(fixture.destinationDatabase, "");
      expect((yield* failureOf(fixture.importState(false)))?.retryable).toBe(false);
      expect(yield* fixture.fs.exists(staging)).toBe(true);
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("unknown");

      // A non-file live sidecar beside a non-empty live DB also preserves staging.
      yield* writeNativeState(fixture.destinationDatabase, "live snapshot");
      yield* fixture.fs.makeDirectory(`${fixture.destinationDatabase}-wal`, { recursive: true });
      expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
      expect(yield* fixture.fs.exists(staging)).toBe(true);
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("unknown");

      // Removing the bad live sidecar clears staging and restores "present".
      yield* fixture.fs.remove(`${fixture.destinationDatabase}-wal`, {
        recursive: true,
        force: true,
      });
      expect(yield* fixture.importState(false)).toBe(true);
      expect(yield* fixture.fs.exists(staging)).toBe(false);
      expect(
        yield* hasAntigravityDestinationSnapshot({
          stateDir: fixture.stateDir,
          providerInstanceId,
          conversationId,
        }),
      ).toBe("present");
    }),
);

testCase(
  "rollback, partial-sweep, and unremovable-partial failures preserve staging for recovery",
  () =>
    Effect.gen(function* () {
      // 1. Rollback rename failure preserves all 3 previous pieces; next sweep restores them.
      {
        const fixture = yield* makeFixture();
        let failBrainInstall = true;
        const failingFs = {
          ...fixture.fs,
          rename: (from: string, to: string) => {
            if (
              failBrainInstall &&
              from.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
              from.endsWith(fixture.path.join("brain", conversationId)) &&
              to === fixture.destinationBrain
            ) {
              failBrainInstall = false;
              return Effect.fail(denied("rename", from));
            }
            if (
              from.includes(`${fixture.path.sep}previous-`) &&
              from.endsWith(`${conversationId}.db`) &&
              to === fixture.destinationDatabase
            ) {
              return Effect.fail(denied("rename", from));
            }
            return fixture.fs.rename(from, to);
          },
        };
        const error = yield* failureOf(
          fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
        );
        expect(error?.retryable).toBe(true);
        expect(error?.side).toBe("destination");
        const leftovers = yield* importDirs(fixture);
        expect(leftovers).toHaveLength(1);
        const staging = fixture.path.join(fixture.acpDirectory, leftovers[0]!);
        expect(
          (yield* fixture.fs.readDirectory(staging)).filter((e) => e.startsWith("previous-")),
        ).toHaveLength(3);
        yield* fixture.fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
        expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
        expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
        expect(yield* fixture.fs.exists(staging)).toBe(false);
      }

      // 2. Partial sweep restore rolls back into staging and preserves it.
      {
        const fixture = yield* makeFixture();
        const staging = yield* moveSnapshotToStaging(fixture, `.import-${conversationId}-crash`);
        yield* fixture.fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
        let failMetaRestore = true;
        const failingFs = {
          ...fixture.fs,
          rename: (from: string, to: string) => {
            if (
              failMetaRestore &&
              from === fixture.path.join(staging, `previous-1-${conversationId}.meta`) &&
              to === fixture.destinationMetadata
            ) {
              failMetaRestore = false;
              return Effect.fail(denied("rename", from));
            }
            return fixture.fs.rename(from, to);
          },
        };
        expect(
          (yield* failureOf(
            fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
          ))?.retryable,
        ).toBe(false);
        expect(yield* fixture.fs.exists(fixture.destinationDatabase)).toBe(false);
        expect(
          (yield* fixture.fs.readDirectory(staging)).filter((e) => e.startsWith("previous-")),
        ).toHaveLength(3);
        expect((yield* failureOf(fixture.importState(true)))?.retryable).toBe(false);
        expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
        expect(yield* fixture.fs.exists(staging)).toBe(false);
      }

      // 3. Unremovable partial install skips restore and keeps previous snapshot in staging.
      {
        const fixture = yield* makeFixture();
        const failingFs = {
          ...fixture.fs,
          rename: (from: string, to: string) =>
            from.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
            from.endsWith(fixture.path.join("brain", conversationId)) &&
            to === fixture.destinationBrain
              ? Effect.fail(denied("rename", from))
              : fixture.fs.rename(from, to),
          remove: (target: string, options?: Parameters<typeof fixture.fs.remove>[1]) =>
            target === fixture.destinationDatabase
              ? Effect.fail(denied("remove", target))
              : fixture.fs.remove(target, options),
        };
        const error = yield* failureOf(
          fixture.importState(true).pipe(Effect.provideService(FileSystem.FileSystem, failingFs)),
        );
        expect(error?.retryable).toBe(true);
        expect(error?.side).toBe("destination");
        expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
        expect(yield* fixture.fs.exists(fixture.destinationBrain)).toBe(false);
        const leftovers = yield* importDirs(fixture);
        expect(leftovers).toHaveLength(1);
        const previousDb = (yield* fixture.fs.readDirectory(
          fixture.path.join(fixture.acpDirectory, leftovers[0]!),
        )).find((e) => e.startsWith("previous-") && e.endsWith(`${conversationId}.db`));
        expect(previousDb).toBeDefined();
        expect(
          yield* readNativeState(
            fixture.path.join(fixture.acpDirectory, leftovers[0]!, previousDb!),
          ),
        ).toBe("previous snapshot");
      }
    }),
);

testCase("an uppercase source installs lowercased destination names", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const upperId = conversationId.toUpperCase();
    const upper = yield* addStore(fixture, "upper-store", {
      id: upperId,
      dbValue: "uppercase snapshot",
    });
    yield* fixture.fs.writeFileString(
      fixture.path.join(upper.store, "conversations", `${upperId}.meta`),
      JSON.stringify({ cwd: fixture.destinationCwd, title: "uppercase" }),
    );
    yield* fixture.fs.makeDirectory(fixture.path.join(upper.store, "brain", upperId), {
      recursive: true,
    });
    yield* fixture.fs.writeFileString(
      fixture.path.join(upper.store, "brain", upperId, "upper.txt"),
      "uppercase brain",
    );
    const prefixes: Array<string> = [];
    const capturingFs = {
      ...fixture.fs,
      makeTempDirectory: (options?: Parameters<typeof fixture.fs.makeTempDirectory>[0]) => {
        prefixes.push(options?.prefix ?? "");
        return fixture.fs.makeTempDirectory(options);
      },
    };
    expect(
      yield* importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId: upperId,
        sourceFilePath: upper.transcript,
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }).pipe(Effect.provideService(FileSystem.FileSystem, capturingFs)),
    ).toBe(true);
    expect(prefixes).toEqual([`.import-${conversationId}-`]);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("uppercase snapshot");
    expect(
      yield* fixture.fs.readFileString(fixture.path.join(fixture.destinationBrain, "upper.txt")),
    ).toBe("uppercase brain");
    expect(
      (yield* fixture.fs.readDirectory(
        fixture.path.join(fixture.acpDirectory, "conversations"),
      )).some((name) => name.includes(upperId)),
    ).toBe(false);
    expect(
      yield* fixture.fs.readDirectory(fixture.path.join(fixture.acpDirectory, "brain")),
    ).toEqual([conversationId]);

    expect(yield* fixture.importState(true)).toBe(true);
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("refreshed snapshot");
    expect(
      (yield* fixture.fs.readDirectory(
        fixture.path.join(fixture.acpDirectory, "conversations"),
      )).some((name) => name.includes(upperId)),
    ).toBe(false);
  }),
);

testCase("destination-side failures stop candidate loop and tag side accurately", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const second = yield* addStore(fixture, "second-store", { dbValue: "second snapshot" });

    // Non-file destination leaf stops after first candidate.
    yield* fixture.fs.remove(fixture.destinationDatabase, { force: true });
    yield* fixture.fs.makeDirectory(fixture.destinationDatabase, { recursive: true });
    let destinationStats = 0;
    const leafErr = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.transcriptPath, second.transcript],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: false,
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, {
          ...fixture.fs,
          stat: (target: string) => {
            if (target === fixture.destinationDatabase) destinationStats += 1;
            return fixture.fs.stat(target);
          },
        }),
      ),
    );
    expect(leafErr?.retryable).toBe(false);
    expect(leafErr?.side).toBe("destination");
    expect(destinationStats).toBe(1);

    // Staging makeTempDirectory failure stops after first attempt.
    yield* fixture.fs.remove(fixture.destinationDatabase, { recursive: true, force: true });
    yield* writeNativeState(fixture.destinationDatabase, "previous snapshot");
    let stagingAttempts = 0;
    const stagingErr = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        sourceFilePaths: [fixture.transcriptPath, fixture.transcriptPath],
        destinationCwd: fixture.destinationCwd,
        refreshExisting: true,
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, {
          ...fixture.fs,
          makeTempDirectory: () => {
            stagingAttempts += 1;
            return Effect.fail(denied("makeTempDirectory", fixture.acpDirectory));
          },
        }),
      ),
    );
    expect(stagingErr?.retryable).toBe(true);
    expect(stagingErr?.side).toBe("destination");
    expect(stagingAttempts).toBe(1);

    // Complete-session DB stat failure is destination-side.
    let dbStats = 0;
    const statErr = yield* failureOf(
      fixture.importState(false).pipe(
        Effect.provideService(FileSystem.FileSystem, {
          ...fixture.fs,
          stat: (target: string) => {
            if (target === fixture.destinationDatabase && ++dbStats === 2) {
              return Effect.fail(denied("stat", target));
            }
            return fixture.fs.stat(target);
          },
        }),
      ),
    );
    expect(statErr?.retryable).toBe(true);
    expect(statErr?.side).toBe("destination");
    expect(statErr?.path).toBe(fixture.destinationDatabase);

    // Brain write ENOSPC is destination-side.
    const enospcErr = yield* failureOf(
      fixture.importState(true).pipe(
        Effect.provideService(FileSystem.FileSystem, {
          ...fixture.fs,
          open: (target: string, options?: Parameters<typeof fixture.fs.open>[1]) =>
            fixture.fs.open(target, options).pipe(
              Effect.map((file) =>
                target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
                target.endsWith(fixture.path.join("notes", "note.txt"))
                  ? {
                      ...file,
                      writeAll: () =>
                        Effect.fail(
                          PlatformError.systemError({
                            _tag: "Unknown",
                            module: "FileSystem",
                            method: "writeAll",
                            pathOrDescriptor: target,
                            cause: Object.assign(new Error("ENOSPC: no space left on device"), {
                              code: "ENOSPC",
                            }),
                          }),
                        ),
                    }
                  : file,
              ),
            ),
        }),
      ),
    );
    expect(enospcErr?.retryable).toBe(true);
    expect(enospcErr?.side).toBe("destination");
    expect(enospcErr?.path).toContain(`.import-${conversationId}-`);

    // Metadata staging write failure tags destination; source chmod failure tags source.
    const metaWriteErr = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        refreshExisting: true,
      }).pipe(
        Effect.provideService(FileSystem.FileSystem, {
          ...fixture.fs,
          writeFile: (target: string, data: Uint8Array) =>
            target.includes(`${fixture.path.sep}.import-${conversationId}-`) &&
            target.endsWith(".meta")
              ? Effect.fail(denied("writeFile", target))
              : fixture.fs.writeFile(target, data),
        }),
      ),
    );
    expect(metaWriteErr?.retryable).toBe(true);
    expect(metaWriteErr?.side).toBe("destination");

    yield* fixture.fs.chmod(fixture.sourceMetadata, 0o000);
    const metaReadErr = yield* failureOf(
      importAntigravitySessionState({
        stateDir: fixture.stateDir,
        providerInstanceId,
        conversationId,
        sourceFilePath: fixture.transcriptPath,
        refreshExisting: true,
      }),
    );
    yield* fixture.fs.chmod(fixture.sourceMetadata, 0o644);
    expect(metaReadErr?.retryable).toBe(true);
    expect(metaReadErr?.side).toBe("source");
    expect(metaReadErr?.path).toBe(fixture.sourceMetadata);
  }),
);

testCaseUnix("a read-only WAL source is source-side and the fallback copy still installs", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const second = yield* addStore(fixture, "second-store", { dbValue: "fallback snapshot" });
    let walDatabase: NodeSqlite.DatabaseSync | undefined;
    yield* Effect.sync(() => {
      walDatabase = new NodeSqlite.DatabaseSync(fixture.sourceDatabase);
      walDatabase.exec(
        "PRAGMA journal_mode = WAL; PRAGMA wal_autocheckpoint = 0; " +
          "PRAGMA wal_checkpoint(TRUNCATE); DELETE FROM native_state; " +
          "INSERT INTO native_state VALUES ('wal snapshot');",
      );
    });
    const walCopy = fixture.path.join(fixture.root, "wal-copy.db");
    yield* fixture.fs.copyFile(fixture.sourceDatabase, walCopy);
    yield* fixture.fs.copyFile(`${fixture.sourceDatabase}-wal`, `${walCopy}-wal`);
    yield* Effect.sync(() => walDatabase?.close());
    for (const suffix of ["", "-wal", "-shm"]) {
      yield* fixture.fs.remove(`${fixture.sourceDatabase}${suffix}`, { force: true });
    }
    yield* fixture.fs.rename(walCopy, fixture.sourceDatabase);
    yield* fixture.fs.rename(`${walCopy}-wal`, `${fixture.sourceDatabase}-wal`);
    const sourceConversations = fixture.path.dirname(fixture.sourceDatabase);
    yield* fixture.fs.chmod(fixture.sourceDatabase, 0o444);
    yield* fixture.fs.chmod(`${fixture.sourceDatabase}-wal`, 0o444);
    yield* fixture.fs.chmod(sourceConversations, 0o555);
    const exit = yield* importAntigravitySessionState({
      stateDir: fixture.stateDir,
      providerInstanceId,
      conversationId,
      sourceFilePath: fixture.transcriptPath,
      sourceFilePaths: [fixture.transcriptPath, second.transcript],
      destinationCwd: fixture.destinationCwd,
      refreshExisting: true,
    }).pipe(Effect.exit);
    yield* fixture.fs.chmod(sourceConversations, 0o755);
    yield* fixture.fs.chmod(fixture.sourceDatabase, 0o644);
    yield* fixture.fs.chmod(`${fixture.sourceDatabase}-wal`, 0o644);
    expect(exit._tag).toBe("Success");
    expect(yield* readNativeState(fixture.destinationDatabase)).toBe("fallback snapshot");
  }),
);

testCaseUnix("read-only staging dirs report destination-side failures", () =>
  Effect.gen(function* () {
    for (const [suffix, expectedTail] of [
      [`brain/${conversationId}/notes`, "notes/note.txt"],
      ["conversations", `${conversationId}.db`],
    ] as const) {
      const fixture = yield* makeFixture();
      const targetSuffix = suffix.split("/").join(fixture.path.sep);
      const tail = expectedTail.split("/").join(fixture.path.sep);
      const error = yield* failureOf(
        fixture
          .importState(true)
          .pipe(
            Effect.provideService(
              FileSystem.FileSystem,
              makeReadonlyStagingFs(fixture, targetSuffix),
            ),
          ),
      );
      expect(error?.retryable).toBe(true);
      expect(error?.side).toBe("destination");
      expect(error?.path).toContain(`.import-${conversationId}-`);
      expect(error?.path.endsWith(tail)).toBe(true);
      expect(yield* readNativeState(fixture.destinationDatabase)).toBe("previous snapshot");
    }
  }),
);
