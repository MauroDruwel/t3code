import * as NodeSqlite from "node:sqlite";

import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import { resolveAntigravityInstanceDirectories } from "../antigravityAuthSupport.ts";

const ANTIGRAVITY_SESSION_ID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const CONVERSATION_DATABASE_SUFFIXES = [
  ".db",
  ".db-wal",
  ".db-shm",
  ".db-journal",
  ".meta",
] as const;
const TRANSCRIPT_FILE_NAMES = new Set(["transcript.jsonl", "transcript_full.jsonl"]);
const SessionMetadata = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
const decodeSessionMetadata = Schema.decodeUnknownOption(SessionMetadata);
const encodeSessionMetadata = Schema.encodeSync(SessionMetadata);
// Bounds on one native-state copy (database, metadata, brain together).
// Over-budget state is refused permanently; history still imports.
const ANTIGRAVITY_NATIVE_COPY_MAX_BYTES = 512 * 1024 * 1024;
const MAX_NATIVE_COPY_FILE_BYTES = 256 * 1024 * 1024;
const MAX_NATIVE_COPY_ENTRIES = 10_000;
const MAX_NATIVE_COPY_DEPTH = 32;
// The .meta sidecar is a small JSON object; never read an unbounded one
// into memory to rewrite its cwd.
const MAX_METADATA_READ_BYTES = 1024 * 1024;

interface NativeCopyBudget {
  bytesRemaining: number;
  entriesRemaining: number;
}

const chargeNativeCopy = (
  budget: NativeCopyBudget,
  input: { readonly bytes: number; readonly entries?: number; readonly path: string },
) => {
  budget.bytesRemaining -= input.bytes;
  budget.entriesRemaining -= input.entries ?? 0;
  if (input.bytes > MAX_NATIVE_COPY_FILE_BYTES || budget.bytesRemaining < 0) {
    return refuse("Antigravity session state exceeds the native copy size budget", input.path);
  }
  if (budget.entriesRemaining < 0) {
    return refuse("Antigravity session state exceeds the native copy entry budget", input.path);
  }
  return Effect.void;
};

export class AntigravitySessionImportError extends Schema.TaggedError<AntigravitySessionImportError>()(
  "AntigravitySessionImportError",
  {
    detail: Schema.String,
    path: Schema.String,
    /** True: leave unrecorded and retry later. False: deterministic refusal. */
    retryable: Schema.Boolean,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `${this.detail}: ${this.path}`;
  }
}

const importError = (detail: string, path: string, retryable = false, cause?: unknown) =>
  new AntigravitySessionImportError({
    detail,
    path,
    retryable,
    ...(cause === undefined ? {} : { cause }),
  });

/** Deterministic refusal unless `retryable`: history imports, copy does not retry. */
const refuse = (detail: string, path: string, retryable = false) =>
  Effect.fail(importError(detail, path, retryable));

const isImportError = Schema.is(AntigravitySessionImportError);

const toImportError = (cause: unknown, path: string) =>
  isImportError(cause)
    ? cause
    : importError("Could not copy the Antigravity session state", path, true, cause);

const lstatOptional = Effect.fnUntraced(function* (target: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.lstat(target).pipe(
    Effect.asSome,
    Effect.catchIf(
      (error) => error.reason._tag === "NotFound",
      () => Effect.succeedNone,
    ),
  );
});

// Follows symbolic links: source sizes must charge the file a copy or
// backup will actually read, not the link itself.
const statOptional = Effect.fnUntraced(function* (target: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.stat(target).pipe(
    Effect.asSome,
    Effect.catchIf(
      (error) => error.reason._tag === "NotFound",
      () => Effect.succeedNone,
    ),
  );
});

// Source paths follow symbolic links like the other providers' stores;
// only the destination profile (ensureDirectoryPath) and brain entries
// refuse links, since those are written or copied recursively.
const existingPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
  readonly kind: "file" | "directory";
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const target = path.join(input.root, ...input.segments);
  const info = yield* fs.stat(target).pipe(
    Effect.asSome,
    Effect.catchIf(
      (error) => error.reason._tag === "NotFound",
      () => Effect.succeedNone,
    ),
  );
  if (Option.isNone(info)) return Option.none<string>();
  const expectedType = input.kind === "file" ? "File" : "Directory";
  if (info.value.type !== expectedType) {
    return yield* refuse(`Expected an Antigravity session ${expectedType.toLowerCase()}`, target);
  }
  return Option.some(target);
});

// POSIX modes only; Windows ACLs are left to the profile defaults.
const chmodPrivate = Effect.fn("AntigravitySessionImport.chmodPrivate")(function* (
  target: string,
  mode: number,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  if (path.sep === "\\") return;
  const info = yield* fs.lstat(target);
  if ((info.mode & 0o777) !== mode) yield* fs.chmod(target, mode);
});

const ensureDirectoryPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  let current = input.root;
  for (const segment of input.segments) {
    current = path.join(current, segment);
    const info = yield* lstatOptional(current);
    if (Option.isNone(info)) {
      yield* fs.makeDirectory(current, { mode: 0o700 }).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "AlreadyExists",
          () => Effect.void,
        ),
      );
      const created = yield* fs.lstat(current);
      if (created.type !== "Directory") {
        return yield* refuse("Antigravity profile path is not a directory", current);
      }
      yield* chmodPrivate(current, 0o700);
      continue;
    }
    if (info.value.type === "SymbolicLink") {
      return yield* refuse("Refusing Antigravity profile symbolic link", current);
    }
    if (info.value.type !== "Directory") {
      return yield* refuse("Antigravity profile path is not a directory", current);
    }
    // mkdir mode leaves existing directories unchanged; tighten them too.
    yield* chmodPrivate(current, 0o700);
  }
  return current;
});

const resolveSourceStore = Effect.fnUntraced(function* (input: {
  readonly conversationId: string;
  readonly filePath: string;
}) {
  const path = yield* Path.Path;
  if (!ANTIGRAVITY_SESSION_ID_PATTERN.test(input.conversationId)) {
    return yield* refuse("Antigravity conversation id is not a UUID", input.filePath);
  }
  const resolvedFilePath = path.resolve(input.filePath);
  const fileName = path.basename(resolvedFilePath);
  if (!TRANSCRIPT_FILE_NAMES.has(fileName)) {
    return yield* refuse("Unexpected Antigravity transcript file", resolvedFilePath);
  }
  const storeDirectory = path.dirname(
    path.dirname(path.dirname(path.dirname(path.dirname(resolvedFilePath)))),
  );
  const sourceConversationId = path.basename(
    path.dirname(path.dirname(path.dirname(resolvedFilePath))),
  );
  if (
    !ANTIGRAVITY_SESSION_ID_PATTERN.test(sourceConversationId) ||
    sourceConversationId.toLowerCase() !== input.conversationId.toLowerCase()
  ) {
    return yield* refuse(
      "Antigravity transcript path does not match its conversation id",
      resolvedFilePath,
    );
  }
  const expectedPath = path.join(
    storeDirectory,
    "brain",
    sourceConversationId,
    ".system_generated",
    "logs",
    fileName,
  );
  if (expectedPath !== resolvedFilePath) {
    return yield* refuse(
      "Antigravity transcript path does not match its conversation layout",
      resolvedFilePath,
    );
  }
  const transcript = yield* existingPath({
    root: storeDirectory,
    segments: ["brain", sourceConversationId, ".system_generated", "logs", fileName],
    kind: "file",
  });
  if (Option.isNone(transcript)) {
    return yield* refuse(
      "Antigravity transcript is missing from its session store",
      resolvedFilePath,
    );
  }
  return { storeDirectory, conversationId: sourceConversationId };
});

// The installable destination paths that already exist. Annotations are left out: a refresh keeps them, and their
// presence alone is only a partial session (see below).
const destinationSessionPaths = Effect.fnUntraced(function* (
  profileRoot: string,
  conversationId: string,
) {
  const paths: Array<string> = [];
  for (const suffix of CONVERSATION_DATABASE_SUFFIXES) {
    const conversationFile = yield* existingPath({
      root: profileRoot,
      segments: ["antigravity-acp", "conversations", `${conversationId}${suffix}`],
      kind: "file",
    });
    if (Option.isSome(conversationFile)) paths.push(conversationFile.value);
  }
  const brainDirectory = yield* existingPath({
    root: profileRoot,
    segments: ["antigravity-acp", "brain", conversationId],
    kind: "directory",
  });
  if (Option.isSome(brainDirectory)) paths.push(brainDirectory.value);
  return paths;
});

// Resumable = database present, plus brain when the source has one.
// Anything less is partial and a copy must complete it. `.meta` is not
// required: newer runtimes write none and use database workspace URIs.
const hasCompleteDestinationSession = Effect.fn(
  "AntigravitySessionImport.hasCompleteDestinationSession",
)(function* (input: {
  readonly profileRoot: string;
  readonly conversationId: string;
  readonly sourceHasBrain: boolean;
}) {
  const database = yield* existingPath({
    root: input.profileRoot,
    segments: ["antigravity-acp", "conversations", `${input.conversationId}.db`],
    kind: "file",
  });
  if (Option.isNone(database)) return false;
  if (!input.sourceHasBrain) return true;
  const brain = yield* existingPath({
    root: input.profileRoot,
    segments: ["antigravity-acp", "brain", input.conversationId],
    kind: "directory",
  });
  return Option.isSome(brain);
});

// Destination leaves are never followed or replaced through a link,
// including a broken one (which stat would report as missing and the
// install would then fail on, retryably, forever). Checked before any
// completeness shortcut can accept a linked snapshot as resumable.
const refuseDestinationSymlinks = Effect.fnUntraced(function* (
  profileRoot: string,
  conversationId: string,
) {
  const path = yield* Path.Path;
  const leaves = [
    ...CONVERSATION_DATABASE_SUFFIXES.map((suffix) =>
      path.join(profileRoot, "antigravity-acp", "conversations", `${conversationId}${suffix}`),
    ),
    path.join(profileRoot, "antigravity-acp", "brain", conversationId),
  ];
  for (const leaf of leaves) {
    const info = yield* lstatOptional(leaf);
    if (Option.isSome(info) && info.value.type === "SymbolicLink") {
      return yield* refuse("Refusing Antigravity profile symbolic link", leaf);
    }
  }
});

const backupConversationDatabase = Effect.fnUntraced(function* (input: {
  readonly source: string;
  readonly destination: string;
}) {
  yield* Effect.tryPromise({
    try: async () => {
      const sourceDatabase = new NodeSqlite.DatabaseSync(input.source, { readOnly: true });
      try {
        sourceDatabase.exec("PRAGMA busy_timeout = 1000");
        await NodeSqlite.backup(sourceDatabase, input.destination);
      } finally {
        sourceDatabase.close();
      }
    },
    catch: (cause) =>
      importError(
        "Could not back up the Antigravity conversation database",
        input.source,
        true,
        cause,
      ),
  });
});

const copyBrainDirectory = Effect.fnUntraced(function* (input: {
  readonly source: string;
  readonly destination: string;
  readonly budget: NativeCopyBudget;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const pending: Array<{
    readonly source: string;
    readonly destination: string;
    readonly depth: number;
  }> = [{ ...input, depth: 0 }];
  while (pending.length > 0) {
    const current = pending.pop()!;
    if (current.depth > MAX_NATIVE_COPY_DEPTH) {
      return yield* refuse(
        "Antigravity session state exceeds the native copy depth budget",
        current.source,
      );
    }
    yield* chargeNativeCopy(input.budget, { bytes: 0, entries: 1, path: current.source });
    yield* fs.makeDirectory(current.destination, { mode: 0o700 });
    yield* chmodPrivate(current.destination, 0o700);
    for (const entry of yield* fs.readDirectoryEntries(current.source)) {
      const from = path.join(current.source, entry.name);
      const to = path.join(current.destination, entry.name);
      const info = yield* fs.lstat(from);
      if (info.type === "SymbolicLink") {
        return yield* refuse("Refusing Antigravity session symbolic link", from);
      }
      if (info.type === "Directory") {
        pending.push({ source: from, destination: to, depth: current.depth + 1 });
      } else if (info.type === "File") {
        // Charge the source size before copying, so an over-budget tree
        // aborts into the staging cleanup instead of filling the profile.
        yield* chargeNativeCopy(input.budget, {
          bytes: Number(info.size),
          entries: 1,
          path: from,
        });
        yield* fs.copyFile(from, to);
        yield* chmodPrivate(to, 0o600);
      } else {
        return yield* refuse("Refusing unsupported Antigravity session entry", from);
      }
    }
  }
});

const importAntigravitySessionStateUnlocked = Effect.fn("importAntigravitySessionState")(
  function* (input: {
    readonly stateDir: string;
    readonly providerInstanceId: ProviderInstanceId;
    readonly conversationId: string;
    readonly sourceFilePath: string;
    readonly sourceFilePaths?: ReadonlyArray<string> | undefined;
    /** Resume workspace; the staged `.meta` cwd is rewritten to it. */
    readonly destinationCwd?: string | undefined;
    /**
     * Replace an existing destination snapshot with the source one. Only the
     * importer sets this, and only for a thread without runs whose imported
     * history is being refreshed, so native state that advanced through T3
     * turns is never overwritten.
     */
    readonly refreshExisting?: boolean | undefined;
  }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    if (!ANTIGRAVITY_SESSION_ID_PATTERN.test(input.conversationId)) {
      return yield* refuse("Antigravity conversation id is not a UUID", input.sourceFilePath);
    }

    // Every store copy with a native database is a candidate, in the
    // scanner's preference order: a copy that cannot be copied must not
    // hide a usable one in another store.
    interface SourceCandidate {
      readonly storeDirectory: string;
      readonly conversationId: string;
      readonly databasePath: string;
    }
    const candidates: Array<SourceCandidate> = [];
    const collectionFailures: Array<AntigravitySessionImportError> = [];
    let missingDatabase = false;
    for (const sourceFilePath of input.sourceFilePaths ?? [input.sourceFilePath]) {
      const source = yield* resolveSourceStore({
        conversationId: input.conversationId,
        filePath: sourceFilePath,
      }).pipe(Effect.result);
      if (source._tag === "Failure") {
        collectionFailures.push(toImportError(source.failure, sourceFilePath));
        continue;
      }
      const database = yield* existingPath({
        root: source.success.storeDirectory,
        segments: ["conversations", `${source.success.conversationId}.db`],
        kind: "file",
      }).pipe(Effect.result);
      if (database._tag === "Failure") {
        collectionFailures.push(toImportError(database.failure, sourceFilePath));
        continue;
      }
      if (Option.isNone(database.success)) {
        // The database may still appear; that copy stays retryable.
        missingDatabase = true;
        continue;
      }
      candidates.push({
        storeDirectory: source.success.storeDirectory,
        conversationId: source.success.conversationId,
        databasePath: database.success.value,
      });
    }
    if (candidates.length === 0) {
      if (missingDatabase || collectionFailures.some((failure) => failure.retryable)) {
        return false;
      }
      // No copy can ever be copied (layout/id mismatch in every store):
      // deterministic, so the importer records history only.
      return yield* (
        collectionFailures[0] ??
        importError(
          "Antigravity transcript path does not match its conversation layout",
          input.sourceFilePath,
        )
      );
    }
    const directories = yield* resolveAntigravityInstanceDirectories(
      input.stateDir,
      input.providerInstanceId,
    );
    const stateDirRoot = yield* fs.realPath(input.stateDir);
    const profileRelative = path.relative(
      path.resolve(input.stateDir),
      path.resolve(directories.profile),
    );
    if (
      profileRelative.length === 0 ||
      profileRelative.startsWith("..") ||
      path.isAbsolute(profileRelative)
    ) {
      return yield* refuse(
        "Antigravity profile directory escapes the state directory",
        directories.profile,
      );
    }
    const profileSegments = profileRelative.split(path.sep);
    const profileRoot = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: profileSegments,
    });
    const acpSegments = [...profileSegments, "antigravity-acp"];
    const acpDirectory = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: acpSegments,
    });
    const conversationsDirectory = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: [...acpSegments, "conversations"],
    });
    const brainDirectory = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: [...acpSegments, "brain"],
    });
    yield* refuseDestinationSymlinks(profileRoot, input.conversationId);

    const attemptCopy = Effect.fnUntraced(function* (candidate: SourceCandidate) {
      for (const suffix of [".db-wal", ".db-shm", ".db-journal"] as const) {
        yield* existingPath({
          root: candidate.storeDirectory,
          segments: ["conversations", `${candidate.conversationId}${suffix}`],
          kind: "file",
        });
      }
      const sourceMetadata = yield* existingPath({
        root: candidate.storeDirectory,
        segments: ["conversations", `${candidate.conversationId}.meta`],
        kind: "file",
      });
      const sourceBrain = yield* existingPath({
        root: candidate.storeDirectory,
        segments: ["brain", candidate.conversationId],
        kind: "directory",
      });
      // Charge the database (with its WAL, which the backup folds in) and the
      // metadata against the copy budget before staging anything; the brain
      // tree is charged entry by entry while it copies.
      const budget: NativeCopyBudget = {
        bytesRemaining: ANTIGRAVITY_NATIVE_COPY_MAX_BYTES,
        entriesRemaining: MAX_NATIVE_COPY_ENTRIES,
      };
      // stat, not lstat: a symlinked database/metadata charges the file
      // the backup/copy will actually read.
      const databaseFileBytes = Number((yield* fs.stat(candidate.databasePath)).size);
      if (databaseFileBytes === 0) {
        // An empty database is still being created; retry like a missing one.
        return yield* refuse(
          "Antigravity conversation database is empty",
          candidate.databasePath,
          true,
        );
      }
      let databaseBytes = databaseFileBytes;
      for (const suffix of [".db-wal", ".db-journal"] as const) {
        const sidecar = yield* statOptional(
          path.join(
            candidate.storeDirectory,
            "conversations",
            `${candidate.conversationId}${suffix}`,
          ),
        );
        if (Option.isSome(sidecar)) databaseBytes += Number(sidecar.value.size);
      }
      yield* chargeNativeCopy(budget, {
        bytes: databaseBytes,
        entries: 1,
        path: candidate.databasePath,
      });
      let metadataBytes = 0;
      if (Option.isSome(sourceMetadata)) {
        metadataBytes = Number((yield* fs.stat(sourceMetadata.value)).size);
        yield* chargeNativeCopy(budget, {
          bytes: metadataBytes,
          entries: 1,
          path: sourceMetadata.value,
        });
      }

      if (
        input.refreshExisting !== true &&
        (yield* hasCompleteDestinationSession({
          profileRoot,
          conversationId: input.conversationId,
          sourceHasBrain: Option.isSome(sourceBrain),
        }))
      ) {
        return true;
      }

      return yield* Effect.scoped(
        Effect.gen(function* () {
          const stagingDirectory = yield* fs.makeTempDirectoryScoped({
            directory: acpDirectory,
            prefix: `.import-${input.conversationId}-`,
          });
          yield* chmodPrivate(stagingDirectory, 0o700);
          const stagedConversationsDirectory = path.join(stagingDirectory, "conversations");
          yield* fs.makeDirectory(stagedConversationsDirectory, { recursive: true, mode: 0o700 });
          yield* chmodPrivate(stagedConversationsDirectory, 0o700);
          const stagedDatabase = path.join(
            stagedConversationsDirectory,
            `${input.conversationId}.db`,
          );
          yield* backupConversationDatabase({
            source: candidate.databasePath,
            destination: stagedDatabase,
          });
          for (const suffix of [".db-wal", ".db-shm", ".db-journal"] as const) {
            yield* fs.remove(`${stagedDatabase}${suffix}`, { force: true });
          }
          // The backup can outgrow the charged source size (a WAL checkpoint
          // rewrites pages); recheck the staged result against the per-file
          // cap and the budget that remains before installing.
          const stagedDatabaseBytes = Number((yield* fs.stat(stagedDatabase)).size);
          if (stagedDatabaseBytes === 0) {
            return yield* refuse(
              "Antigravity conversation database is empty",
              candidate.databasePath,
              true,
            );
          }
          if (
            stagedDatabaseBytes > MAX_NATIVE_COPY_FILE_BYTES ||
            stagedDatabaseBytes - databaseBytes > budget.bytesRemaining
          ) {
            return yield* refuse(
              "Antigravity session state exceeds the native copy size budget",
              candidate.databasePath,
            );
          }
          yield* chmodPrivate(stagedDatabase, 0o600);
          let stagedMetadata: string | undefined;
          if (Option.isSome(sourceMetadata)) {
            const target = path.join(stagedConversationsDirectory, `${input.conversationId}.meta`);
            if (input.destinationCwd === undefined) {
              yield* fs.copyFile(sourceMetadata.value, target);
              stagedMetadata = target;
            } else if (metadataBytes > MAX_METADATA_READ_BYTES) {
              // Too large to read for a cwd rewrite; drop it like an
              // unparsable sidecar and let the database URIs decide.
            } else {
              // Rewrite the recorded cwd to the destination workspace,
              // keeping any other fields. A sidecar that is not a JSON
              // object cannot be matched on resume anyway, so drop it and
              // let the database workspace URIs decide instead.
              const parsed = decodeSessionMetadata(yield* fs.readFileString(sourceMetadata.value));
              if (Option.isSome(parsed)) {
                yield* fs.writeFileString(
                  target,
                  encodeSessionMetadata({ ...parsed.value, cwd: input.destinationCwd }),
                );
                stagedMetadata = target;
              }
            }
            if (stagedMetadata !== undefined) yield* chmodPrivate(stagedMetadata, 0o600);
          }
          let stagedBrain: string | undefined;
          if (Option.isSome(sourceBrain)) {
            yield* fs.makeDirectory(path.join(stagingDirectory, "brain"), {
              mode: 0o700,
            });
            yield* chmodPrivate(path.join(stagingDirectory, "brain"), 0o700);
            stagedBrain = path.join(stagingDirectory, "brain", input.conversationId);
            yield* copyBrainDirectory({
              source: sourceBrain.value,
              destination: stagedBrain,
              budget,
            });
          }
          const existingPaths = yield* destinationSessionPaths(profileRoot, input.conversationId);
          // Recheck after staging: a complete snapshot that appeared while
          // copying wins; a partial one is completed by this install.
          if (
            input.refreshExisting !== true &&
            (yield* hasCompleteDestinationSession({
              profileRoot,
              conversationId: input.conversationId,
              sourceHasBrain: Option.isSome(sourceBrain),
            }))
          ) {
            return true;
          }

          const finalDatabase = path.join(conversationsDirectory, `${input.conversationId}.db`);
          const finalMetadata =
            stagedMetadata === undefined
              ? undefined
              : path.join(conversationsDirectory, `${input.conversationId}.meta`);
          const finalBrain =
            stagedBrain === undefined ? undefined : path.join(brainDirectory, input.conversationId);
          // Rename the previous snapshot aside into staging, then install.
          // A failed install removes its partial files and renames the
          // previous snapshot back; on success staging cleanup deletes it,
          // including stale sidecars the new snapshot does not replace.
          const createdPaths: Array<string> = [];
          const movedAside: Array<{ readonly from: string; readonly to: string }> = [];
          const install = Effect.uninterruptible(
            Effect.gen(function* () {
              // Never move or delete through a symbolic link; check every
              // destination path before touching any of them.
              for (const destinationPath of existingPaths) {
                if ((yield* fs.lstat(destinationPath)).type === "SymbolicLink") {
                  return yield* refuse(
                    "Refusing Antigravity profile symbolic link",
                    destinationPath,
                  );
                }
              }
              for (const [index, destinationPath] of existingPaths.entries()) {
                const aside = path.join(
                  stagingDirectory,
                  `previous-${index}-${path.basename(destinationPath)}`,
                );
                yield* fs.rename(destinationPath, aside);
                movedAside.push({ from: destinationPath, to: aside });
              }
              yield* fs.link(stagedDatabase, finalDatabase);
              createdPaths.push(finalDatabase);
              if (stagedMetadata !== undefined && finalMetadata !== undefined) {
                yield* fs.link(stagedMetadata, finalMetadata);
                createdPaths.push(finalMetadata);
              }
              if (stagedBrain !== undefined && finalBrain !== undefined) {
                yield* fs.rename(stagedBrain, finalBrain);
                createdPaths.push(finalBrain);
              }
            }),
          );
          yield* install.pipe(
            Effect.onError(() =>
              Effect.gen(function* () {
                for (const createdPath of createdPaths.toReversed()) {
                  yield* fs
                    .remove(createdPath, { recursive: true, force: true })
                    .pipe(
                      Effect.catch((cause) =>
                        Effect.logWarning(
                          "Could not remove partially installed Antigravity session state.",
                          { path: createdPath, cause },
                        ),
                      ),
                    );
                }
                for (const { from, to } of movedAside.toReversed()) {
                  yield* fs.rename(to, from).pipe(
                    Effect.catch((cause) =>
                      Effect.logWarning("Could not restore previous Antigravity session state.", {
                        path: from,
                        cause,
                      }),
                    ),
                  );
                }
              }),
            ),
          );
          return true;
        }),
      );
    });

    const attemptFailures: Array<AntigravitySessionImportError> = [];
    for (const candidate of candidates) {
      const result = yield* attemptCopy(candidate).pipe(Effect.result);
      if (result._tag === "Success") return result.success;
      attemptFailures.push(toImportError(result.failure, candidate.databasePath));
    }
    const retryable = attemptFailures.find((failure) => failure.retryable);
    if (retryable !== undefined) return yield* retryable;
    if (missingDatabase) return false;
    return yield* attemptFailures[0]!;
  },
);

type AntigravitySessionImportInput = Parameters<typeof importAntigravitySessionStateUnlocked>[0];

// Keyed lock: concurrent imports of one conversation serialize;
// different conversations still copy in parallel.
const nativeCopyLocks = new Map<
  string,
  { readonly semaphore: Semaphore.Semaphore; users: number }
>();

export const importAntigravitySessionState = (input: AntigravitySessionImportInput) => {
  const key = `${input.stateDir}\0${input.providerInstanceId}\0${input.conversationId.toLowerCase()}`;
  return Effect.acquireUseRelease(
    Effect.sync(() => {
      let entry = nativeCopyLocks.get(key);
      if (entry === undefined) {
        entry = { semaphore: Semaphore.makeUnsafe(1), users: 0 };
        nativeCopyLocks.set(key, entry);
      }
      entry.users += 1;
      return entry;
    }),
    (entry) =>
      entry.semaphore.withPermits(1)(
        importAntigravitySessionStateUnlocked(input).pipe(
          // Filesystem failures are transient or fixable: typed, retryable.
          Effect.catchIf(PlatformError.isPlatformError, (cause) =>
            Effect.fail(
              importError(
                "Could not copy the Antigravity session state",
                cause.reason._tag !== "BadArgument" &&
                  typeof cause.reason.pathOrDescriptor === "string"
                  ? cause.reason.pathOrDescriptor
                  : input.sourceFilePath,
                true,
                cause,
              ),
            ),
          ),
        ),
      ),
    (entry) =>
      Effect.sync(() => {
        entry.users -= 1;
        if (entry.users === 0 && nativeCopyLocks.get(key) === entry) {
          nativeCopyLocks.delete(key);
        }
      }),
  );
};
