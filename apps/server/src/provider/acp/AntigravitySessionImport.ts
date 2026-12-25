import * as NodeSqlite from "node:sqlite";

import type { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";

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
// Bounds on one native copy (database, metadata, brain); over-budget refuses permanently, history
// still imports.
const ANTIGRAVITY_NATIVE_COPY_MAX_BYTES = 512 * 1024 * 1024;
const MAX_NATIVE_COPY_FILE_BYTES = 256 * 1024 * 1024;
const MAX_NATIVE_COPY_ENTRIES = 10_000;
const MAX_NATIVE_COPY_DEPTH = 32;
// Never read/stage an unbounded .meta to rewrite its cwd.
const MAX_METADATA_READ_BYTES = 1024 * 1024;
// A preferred database still missing this long after its transcript changed will not appear;
// waiting would retry a deterministic refusal forever.
const PREFERRED_MISSING_DATABASE_WAIT_MS = 7 * 24 * 60 * 60 * 1000;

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
    return refuseSizeBudget(input.path);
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
    /** True: retry later. False: deterministic refusal. */
    retryable: Schema.Boolean,
    /** Which side refused; destination refusals are identical for every copy, so the candidate loop
     * stops. */
    side: Schema.Literals(["source", "destination"]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `${this.detail}: ${this.path}`;
  }
}

const importError = (
  detail: string,
  path: string,
  retryable = false,
  cause?: unknown,
  side: "source" | "destination" = "source",
) =>
  new AntigravitySessionImportError({
    detail,
    path,
    retryable,
    side,
    ...(cause === undefined ? {} : { cause }),
  });

const refuse = (
  detail: string,
  path: string,
  retryable = false,
  side: "source" | "destination" = "source",
) => Effect.fail(importError(detail, path, retryable, undefined, side));

const refuseSizeBudget = (path: string) =>
  refuse("Antigravity session state exceeds the native copy size budget", path);
const refuseProfileSymlink = (path: string) =>
  refuse("Refusing Antigravity profile symbolic link", path, false, "destination");

const isImportError = Schema.is(AntigravitySessionImportError);

const toImportError = (cause: unknown, path: string) =>
  isImportError(cause)
    ? cause
    : importError("Could not copy the Antigravity session state", path, true, cause);

// Tag failures by owning side so a destination failure stops the candidate loop.
const tagPlatformError =
  (side: "source" | "destination", target: string) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    effect.pipe(
      Effect.catchIf(PlatformError.isPlatformError, (cause) =>
        Effect.fail(
          importError("Could not copy the Antigravity session state", target, true, cause, side),
        ),
      ),
    );

// Bounded streaming copy: reads tag source, writes destination (ENOSPC/EDQUOT stops the loop); one
// extra byte proves overflow, never written.
const copyFileWithSide = Effect.fnUntraced(function* (from: string, to: string, maxBytes: number) {
  const fs = yield* FileSystem.FileSystem;
  yield* Effect.scoped(
    Effect.gen(function* () {
      const source = yield* fs.open(from, { flag: "r" }).pipe(tagPlatformError("source", from));
      const destination = yield* fs
        .open(to, { flag: "w", mode: 0o600 })
        .pipe(tagPlatformError("destination", to));
      let copied = 0;
      while (copied <= maxBytes) {
        const chunk = yield* source
          .readAlloc(Math.min(1024 * 1024, maxBytes + 1 - copied))
          .pipe(tagPlatformError("source", from));
        if (Option.isNone(chunk) || chunk.value.byteLength === 0) break;
        copied += chunk.value.byteLength;
        if (copied > maxBytes) {
          return yield* refuseSizeBudget(from);
        }
        yield* destination.writeAll(chunk.value).pipe(tagPlatformError("destination", to));
      }
    }),
  );
});

// Bounded .meta read (cap+1, undefined = over): the charging stat can race a growing source. Bytes
// stay exact.
const readMetadataBounded = Effect.fnUntraced(function* (source: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* Effect.scoped(
    Effect.gen(function* () {
      const file = yield* fs.open(source, { flag: "r" });
      const chunks: Array<Uint8Array> = [];
      let total = 0;
      while (total <= MAX_METADATA_READ_BYTES) {
        const chunk = yield* file.readAlloc(MAX_METADATA_READ_BYTES + 1 - total);
        if (Option.isNone(chunk) || chunk.value.byteLength === 0) break;
        chunks.push(chunk.value);
        total += chunk.value.byteLength;
      }
      if (total > MAX_METADATA_READ_BYTES) return undefined;
      const bytes = new Uint8Array(total);
      let offset = 0;
      for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.byteLength;
      }
      return bytes;
    }),
  ).pipe(tagPlatformError("source", source));
});

const optionalInfo = <E extends PlatformError.PlatformError>(
  info: Effect.Effect<FileSystem.File.Info, E>,
) =>
  info.pipe(
    Effect.asSome,
    Effect.catchIf(
      (error) => error.reason._tag === "NotFound",
      () => Effect.succeedNone,
    ),
  );

const lstatOptional = Effect.fnUntraced(function* (target: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* optionalInfo(fs.lstat(target));
});

// Follows links: charge the file actually read, not the link.
const statOptional = Effect.fnUntraced(function* (target: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* optionalInfo(fs.stat(target));
});

// Trust model: source is the user's profile (links followed); destination/brain refuse links.
// Same-user races are bounded by staged rechecks.
const existingPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
  readonly kind: "file" | "directory";
  readonly side?: "source" | "destination" | undefined;
}) {
  const path = yield* Path.Path;
  const target = path.join(input.root, ...input.segments);
  const info = yield* statOptional(target).pipe(tagPlatformError(input.side ?? "source", target));
  if (Option.isNone(info)) return Option.none<string>();
  const expectedType = input.kind === "file" ? "File" : "Directory";
  if (info.value.type !== expectedType) {
    return yield* refuse(
      `Expected an Antigravity session ${expectedType.toLowerCase()}`,
      target,
      false,
      input.side ?? "source",
    );
  }
  return Option.some(target);
});

// POSIX modes only; Windows ACLs are left to the profile defaults. Failures tag destination.
const chmodPrivateFn = Effect.fn("AntigravitySessionImport.chmodPrivate")(function* (
  target: string,
  mode: number,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  if (path.sep === "\\") return;
  const info = yield* fs.lstat(target);
  if ((info.mode & 0o777) !== mode) yield* fs.chmod(target, mode);
});
const chmodPrivate = (target: string, mode: number) =>
  chmodPrivateFn(target, mode).pipe(tagPlatformError("destination", target));

const ensureDirectoryPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  let current = input.root;
  for (const segment of input.segments) {
    current = path.join(current, segment);
    const info = yield* lstatOptional(current).pipe(tagPlatformError("destination", current));
    if (Option.isNone(info)) {
      yield* fs.makeDirectory(current, { mode: 0o700 }).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "AlreadyExists",
          () => Effect.void,
        ),
        tagPlatformError("destination", current),
      );
      const created = yield* fs.lstat(current).pipe(tagPlatformError("destination", current));
      if (created.type !== "Directory") {
        return yield* refuse(
          "Antigravity profile path is not a directory",
          current,
          false,
          "destination",
        );
      }
      yield* chmodPrivate(current, 0o700);
      continue;
    }
    if (info.value.type === "SymbolicLink") {
      return yield* refuseProfileSymlink(current);
    }
    if (info.value.type !== "Directory") {
      return yield* refuse(
        "Antigravity profile path is not a directory",
        current,
        false,
        "destination",
      );
    }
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

// Existing installable destination paths; annotations excluded (refresh keeps them, alone they are
// partial).
const destinationSessionPaths = Effect.fnUntraced(function* (
  profileRoot: string,
  conversationIdInput: string,
) {
  // Destination names are lowercased; source reads keep source casing.
  const conversationId = conversationIdInput.toLowerCase();
  const paths: Array<string> = [];
  for (const suffix of CONVERSATION_DATABASE_SUFFIXES) {
    const conversationFile = yield* existingPath({
      root: profileRoot,
      segments: ["antigravity-acp", "conversations", `${conversationId}${suffix}`],
      kind: "file",
      side: "destination",
    });
    if (Option.isSome(conversationFile)) paths.push(conversationFile.value);
  }
  const brainDirectory = yield* existingPath({
    root: profileRoot,
    segments: ["antigravity-acp", "brain", conversationId],
    kind: "directory",
    side: "destination",
  });
  if (Option.isSome(brainDirectory)) paths.push(brainDirectory.value);
  return paths;
});

// Resumable = non-empty database, plus brain if source has one; 0-byte is a placeholder to replace.
// `.meta` not required (newer runtimes use database URIs).
const hasCompleteDestinationSession = Effect.fn(
  "AntigravitySessionImport.hasCompleteDestinationSession",
)(function* (input: {
  readonly profileRoot: string;
  readonly conversationId: string;
  readonly sourceHasBrain: boolean;
}) {
  const fs = yield* FileSystem.FileSystem;
  const conversationId = input.conversationId.toLowerCase();
  const database = yield* existingPath({
    root: input.profileRoot,
    segments: ["antigravity-acp", "conversations", `${conversationId}.db`],
    kind: "file",
    side: "destination",
  });
  if (Option.isNone(database)) return false;
  const databaseBytes = Number(
    (yield* fs.stat(database.value).pipe(tagPlatformError("destination", database.value))).size,
  );
  if (databaseBytes === 0) return false;
  if (!input.sourceHasBrain) return true;
  const brain = yield* existingPath({
    root: input.profileRoot,
    segments: ["antigravity-acp", "brain", conversationId],
    kind: "directory",
    side: "destination",
  });
  return Option.isSome(brain);
});

// Never follow/replace through a destination link, even broken (stat reads it missing, install
// would retry forever); checked before any completeness shortcut.
const refuseDestinationSymlinks = Effect.fnUntraced(function* (
  profileRoot: string,
  conversationIdInput: string,
) {
  const conversationId = conversationIdInput.toLowerCase();
  const path = yield* Path.Path;
  const leaves = [
    ...CONVERSATION_DATABASE_SUFFIXES.map((suffix) =>
      path.join(profileRoot, "antigravity-acp", "conversations", `${conversationId}${suffix}`),
    ),
    path.join(profileRoot, "antigravity-acp", "brain", conversationId),
  ];
  for (const leaf of leaves) {
    const info = yield* lstatOptional(leaf).pipe(tagPlatformError("destination", leaf));
    if (Option.isSome(info) && info.value.type === "SymbolicLink") {
      return yield* refuseProfileSymlink(leaf);
    }
  }
});

// Crash recovery: restore `previous-*` only all-or-nothing, sweep superseded staging, keep the rest
// warned. Copy lock held.
const sweepStaleImportStaging = Effect.fnUntraced(function* (input: {
  readonly acpDirectory: string;
  readonly conversationsDirectory: string;
  readonly brainDirectory: string;
  readonly conversationId: string;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const conversationId = input.conversationId.toLowerCase();
  const liveDatabase = path.join(input.conversationsDirectory, `${conversationId}.db`);
  const liveBrain = path.join(input.brainDirectory, conversationId);
  // Previous names may carry an older caller's id casing; match case-insensitively, restore
  // lowercased.
  const destinationFor = (name: string): string | undefined => {
    const normalized = name.toLowerCase();
    if (normalized === conversationId) return liveBrain;
    const suffix = CONVERSATION_DATABASE_SUFFIXES.find(
      (candidate) => normalized === `${conversationId}${candidate}`,
    );
    return suffix === undefined
      ? undefined
      : path.join(input.conversationsDirectory, `${conversationId}${suffix}`);
  };
  // Staging uses the lowercased id so all casings sweep together; match older staging
  // case-insensitively.
  const stagingPrefix = `.import-${conversationId}-`;
  const stale: Array<{
    readonly directory: string;
    readonly name: string;
    readonly mtimeMs: number;
  }> = [];
  const stagingNames = yield* fs
    .readDirectory(input.acpDirectory)
    .pipe(tagPlatformError("destination", input.acpDirectory));
  for (const name of stagingNames) {
    if (!name.toLowerCase().startsWith(stagingPrefix)) continue;
    const directory = path.join(input.acpDirectory, name);
    const info = yield* lstatOptional(directory).pipe(tagPlatformError("destination", directory));
    if (Option.isNone(info)) continue;
    if (info.value.type !== "Directory") {
      yield* Effect.logWarning(
        "Leaving unrecognized Antigravity import staging in place; it is not a directory.",
        { path: directory },
      );
      continue;
    }
    stale.push({
      directory,
      name,
      mtimeMs: Option.match(info.value.mtime, {
        onNone: () => 0,
        onSome: (date) => date.getTime(),
      }),
    });
  }
  // Oldest first (earliest crash holds the original); name breaks mtime ties.
  stale.sort(
    (left, right) =>
      left.mtimeMs - right.mtimeMs ||
      (left.name < right.name ? -1 : left.name > right.name ? 1 : 0),
  );
  for (const { directory } of stale) {
    const previous: Array<{ readonly from: string; readonly to: string }> = [];
    let preserve = false;
    const children = yield* fs.readDirectory(directory).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Leaving unreadable Antigravity import staging in place.", {
          path: directory,
          cause,
        }).pipe(Effect.as(undefined)),
      ),
    );
    if (children === undefined) continue;
    for (const name of children) {
      if (!name.startsWith("previous-")) continue;
      const from = path.join(directory, name);
      const destination = destinationFor(name.replace(/^previous-\d+-/, ""));
      const info = yield* lstatOptional(from).pipe(tagPlatformError("destination", from));
      const expectedType = destination === liveBrain ? "Directory" : "File";
      if (destination === undefined || Option.isNone(info) || info.value.type !== expectedType) {
        preserve = true;
        continue;
      }
      previous.push({ from, to: destination });
    }
    if (previous.length > 0) {
      const live = yield* lstatOptional(liveDatabase).pipe(
        tagPlatformError("destination", liveDatabase),
      );
      if (Option.isNone(live)) {
        // All-or-nothing: restoring beside live brain/WAL/.meta mixes snapshots; partial restore
        // strands the rest.
        const targets = previous.map(({ to }) => to);
        const sidecars = CONVERSATION_DATABASE_SUFFIXES.filter((suffix) => suffix !== ".db").map(
          (suffix) => path.join(input.conversationsDirectory, `${conversationId}${suffix}`),
        );
        let blocked = preserve || new Set(targets).size !== targets.length;
        // A live brain blocks even with no previous brain piece: restoring beside it mixes
        // snapshots.
        for (const target of new Set([...targets, ...sidecars, liveBrain])) {
          const targetInfo = yield* lstatOptional(target).pipe(
            tagPlatformError("destination", target),
          );
          if (Option.isSome(targetInfo)) blocked = true;
        }
        if (blocked) {
          preserve = true;
        } else {
          const restored: Array<{ readonly from: string; readonly to: string }> = [];
          for (const entry of previous) {
            const renamed = yield* fs.rename(entry.from, entry.to).pipe(
              Effect.as(true),
              Effect.catch((cause) =>
                Effect.logWarning("Could not restore previous Antigravity session state.", {
                  path: entry.to,
                  cause,
                }).pipe(Effect.as(false)),
              ),
            );
            if (!renamed) {
              // Roll restored pieces back so the snapshot stays all-or-nothing; preserve staging.
              preserve = true;
              for (const done of restored.toReversed()) {
                yield* fs
                  .rename(done.to, done.from)
                  .pipe(
                    Effect.catch((cause) =>
                      Effect.logWarning(
                        "Could not roll a restored Antigravity snapshot piece back into staging.",
                        { path: done.from, cause },
                      ),
                    ),
                  );
              }
              break;
            }
            restored.push(entry);
          }
        }
      } else {
        // Live database supersedes previous, unless a piece is missing/empty/wrong type and
        // previous may be the only usable copy.
        const brain = yield* lstatOptional(liveBrain).pipe(
          tagPlatformError("destination", liveBrain),
        );
        let missingPiece =
          live.value.type !== "File" ||
          previous.some(
            ({ to }) =>
              (to === liveBrain && (Option.isNone(brain) || brain.value.type !== "Directory")) ||
              (to === liveDatabase && Number(live.value.size) === 0),
          );
        for (const { to } of previous) {
          const livePiece = yield* lstatOptional(to).pipe(tagPlatformError("destination", to));
          const expectedType = to === liveBrain ? "Directory" : "File";
          if (Option.isSome(livePiece) && livePiece.value.type !== expectedType) {
            missingPiece = true;
          }
        }
        if (missingPiece) preserve = true;
      }
    }
    if (preserve) {
      yield* Effect.logWarning(
        "Leaving Antigravity import staging in place; it may hold the only copy of a previous snapshot.",
        { path: directory },
      );
      continue;
    }
    yield* fs.remove(directory, { recursive: true, force: true }).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not remove stale Antigravity import staging.", {
          path: directory,
          cause,
        }),
      ),
    );
  }
});

// SQLITE_CORRUPT/NOTADB (low byte = primary code) never heal: refuse deterministically, history
// imports. Busy/locked/I/O retry.
const sqliteErrcode = (cause: unknown): number | undefined =>
  cause instanceof Error && "errcode" in cause && typeof cause.errcode === "number"
    ? cause.errcode
    : undefined;

const isDamagedDatabase = (cause: unknown): boolean => {
  const errcode = sqliteErrcode(cause);
  return errcode !== undefined && [11, 26].includes(errcode & 0xff);
};

// Source read is forced pre-backup, so FULL/READONLY/CANTOPEN in backup name destination; only
// write-side IOERR codes do.
const isDestinationBackupError = (cause: unknown): boolean => {
  const errcode = sqliteErrcode(cause);
  if (errcode === undefined) return false;
  const primary = errcode & 0xff;
  if (primary === 8 || primary === 13 || primary === 14) return true;
  return primary === 10 && [778, 1034, 1290, 1546, 2570].includes(errcode);
};

const backupError = (cause: unknown, path: string, side: "source" | "destination") =>
  importError(
    isDamagedDatabase(cause)
      ? "Antigravity conversation database is corrupt or not a SQLite database"
      : "Could not back up the Antigravity conversation database",
    path,
    !isDamagedDatabase(cause),
    cause,
    side,
  );

const backupConversationDatabase = Effect.fnUntraced(function* (input: {
  readonly source: string;
  readonly destination: string;
}) {
  yield* Effect.tryPromise({
    try: async () => {
      // Outer finally so a failed source read cannot leak the handle.
      let sourceDatabase: NodeSqlite.DatabaseSync | undefined;
      try {
        // Opening the source is a source failure whatever its code (CANTOPEN = source file).
        try {
          sourceDatabase = new NodeSqlite.DatabaseSync(input.source, { readOnly: true });
          sourceDatabase.exec("PRAGMA busy_timeout = 1000");
          // Force source read/WAL recovery here: read-only WAL fails source-tagged, not as backup
          // destination READONLY/CANTOPEN.
          sourceDatabase.prepare("SELECT count(*) FROM sqlite_master").get();
        } catch (cause) {
          throw backupError(cause, input.source, "source");
        }
        try {
          await NodeSqlite.backup(sourceDatabase, input.destination);
        } catch (cause) {
          const destination = !isDamagedDatabase(cause) && isDestinationBackupError(cause);
          throw backupError(
            cause,
            destination ? input.destination : input.source,
            destination ? "destination" : "source",
          );
        }
      } finally {
        sourceDatabase?.close();
      }
    },
    catch: (cause) =>
      isImportError(cause)
        ? cause
        : importError(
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
  // Charge directories when queued so the queue stays within budget; brain root is level 1/32,
  // depth 32 refuses pre-queue.
  yield* chargeNativeCopy(input.budget, { bytes: 0, entries: 1, path: input.source });
  const pending: Array<{
    readonly source: string;
    readonly destination: string;
    readonly depth: number;
  }> = [{ ...input, depth: 0 }];
  while (pending.length > 0) {
    const current = pending.pop()!;
    yield* fs
      .makeDirectory(current.destination, { mode: 0o700 })
      .pipe(tagPlatformError("destination", current.destination));
    yield* chmodPrivate(current.destination, 0o700);
    const entries = yield* fs
      .readDirectoryEntries(current.source)
      .pipe(tagPlatformError("source", current.source));
    if (entries.length > input.budget.entriesRemaining) {
      return yield* refuse(
        "Antigravity session state exceeds the native copy entry budget",
        current.source,
      );
    }
    for (const entry of entries) {
      const from = path.join(current.source, entry.name);
      const to = path.join(current.destination, entry.name);
      const info = yield* fs.lstat(from).pipe(tagPlatformError("source", from));
      if (info.type === "SymbolicLink") {
        return yield* refuse("Refusing Antigravity session symbolic link", from);
      }
      if (info.type === "Directory") {
        const depth = current.depth + 1;
        if (depth >= MAX_NATIVE_COPY_DEPTH) {
          return yield* refuse(
            "Antigravity session state exceeds the native copy depth budget",
            from,
          );
        }
        yield* chargeNativeCopy(input.budget, { bytes: 0, entries: 1, path: from });
        pending.push({ source: from, destination: to, depth });
      } else if (info.type === "File") {
        // Charge size pre-copy so over-budget trees abort into cleanup, not fill the profile.
        const chargedBytes = Number(info.size);
        yield* chargeNativeCopy(input.budget, {
          bytes: chargedBytes,
          entries: 1,
          path: from,
        });
        // Cap stream at per-file limit and budget beyond the charged size.
        yield* copyFileWithSide(
          from,
          to,
          Math.min(MAX_NATIVE_COPY_FILE_BYTES, chargedBytes + input.budget.bytesRemaining),
        );
        // Charge staged growth (recheck also catches post-copy changes) to stay in budget.
        const stagedBytes = Number(
          (yield* fs.stat(to).pipe(tagPlatformError("destination", to))).size,
        );
        if (stagedBytes > MAX_NATIVE_COPY_FILE_BYTES) return yield* refuseSizeBudget(from);
        if (stagedBytes > chargedBytes) {
          yield* chargeNativeCopy(input.budget, {
            bytes: stagedBytes - chargedBytes,
            path: from,
          });
        }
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
    /** Replace destination snapshot; only the importer sets this, only for run-less refresh, so
     * T3-advanced state is never overwritten. */
    readonly refreshExisting?: boolean | undefined;
  }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    if (!ANTIGRAVITY_SESSION_ID_PATTERN.test(input.conversationId)) {
      return yield* refuse("Antigravity conversation id is not a UUID", input.sourceFilePath);
    }
    // Installed names lowercased; source reads keep source casing.
    const destinationId = input.conversationId.toLowerCase();

    // Every store copy with a database is a candidate in preference order; an uncopyable copy must
    // not hide a usable one.
    interface SourceCandidate {
      readonly storeDirectory: string;
      readonly conversationId: string;
      readonly databasePath: string;
    }
    const candidates: Array<SourceCandidate> = [];
    const collectionFailures: Array<AntigravitySessionImportError> = [];
    // Only the preferred copy's missing database is worth waiting for, while recent; fallbacks must
    // not mask a permanent refusal.
    let preferredMissingDatabase = false;
    let preferredMissingDatabasePath: string | undefined;
    for (const [index, sourceFilePath] of (
      input.sourceFilePaths ?? [input.sourceFilePath]
    ).entries()) {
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
        if (index === 0) {
          const transcriptStat = yield* fs.stat(sourceFilePath).pipe(Effect.result);
          const transcriptMtimeMs =
            transcriptStat._tag === "Success" ? transcriptStat.success.mtime : Option.none();
          const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
          if (
            // Vanished preferred transcript gains no database: waiting masks a deterministic
            // refusal. Other stat failures stay retryable.
            (transcriptStat._tag === "Failure" &&
              transcriptStat.failure.reason._tag === "NotFound") ||
            (Option.isSome(transcriptMtimeMs) &&
              nowMs - transcriptMtimeMs.value.getTime() > PREFERRED_MISSING_DATABASE_WAIT_MS)
          ) {
            preferredMissingDatabasePath = path.join(
              source.success.storeDirectory,
              "conversations",
              `${source.success.conversationId}.db`,
            );
          } else {
            preferredMissingDatabase = true;
          }
        }
        continue;
      }
      candidates.push({
        storeDirectory: source.success.storeDirectory,
        conversationId: source.success.conversationId,
        databasePath: database.success.value,
      });
    }
    const directories = yield* resolveAntigravityInstanceDirectories(
      input.stateDir,
      input.providerInstanceId,
    );
    const stateDirRoot = yield* fs
      .realPath(input.stateDir)
      .pipe(tagPlatformError("destination", input.stateDir));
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
        false,
        "destination",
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
    yield* refuseDestinationSymlinks(profileRoot, destinationId);
    // Crash recovery runs even with no copyable source (store deleted post-crash); restoring must
    // not wait for a candidate.
    yield* sweepStaleImportStaging({
      acpDirectory,
      conversationsDirectory,
      brainDirectory,
      conversationId: destinationId,
    });
    if (candidates.length === 0) {
      if (preferredMissingDatabase || collectionFailures.some((failure) => failure.retryable)) {
        return false;
      }
      // No copy can ever copy: deterministic, importer records history only.
      return yield* (
        collectionFailures[0] ??
        (preferredMissingDatabasePath === undefined
          ? importError(
              "Antigravity transcript path does not match its conversation layout",
              input.sourceFilePath,
            )
          : importError(
              "Antigravity conversation database is missing",
              preferredMissingDatabasePath,
            ))
      );
    }

    const attemptCopy = Effect.fnUntraced(function* (candidate: SourceCandidate) {
      // Complete destination wins before source validation/charging/refusal; database+brain always
      // complete, database alone only if source has no brain.
      if (
        input.refreshExisting !== true &&
        (yield* hasCompleteDestinationSession({
          profileRoot,
          conversationId: destinationId,
          sourceHasBrain: true,
        }))
      ) {
        return true;
      }
      const sourceBrain = yield* existingPath({
        root: candidate.storeDirectory,
        segments: ["brain", candidate.conversationId],
        kind: "directory",
      });
      if (
        input.refreshExisting !== true &&
        Option.isNone(sourceBrain) &&
        (yield* hasCompleteDestinationSession({
          profileRoot,
          conversationId: destinationId,
          sourceHasBrain: false,
        }))
      ) {
        return true;
      }
      // Sidecars sit beside the real database, so a symlinked database validates/charges those.
      // Non-file refuses; -shm checked, not charged (backup excludes it).
      const databasePath = yield* fs
        .realPath(candidate.databasePath)
        .pipe(tagPlatformError("source", candidate.databasePath));
      for (const suffix of ["-wal", "-shm", "-journal"] as const) {
        yield* existingPath({
          root: path.dirname(databasePath),
          segments: [`${path.basename(databasePath)}${suffix}`],
          kind: "file",
        });
      }
      const sourceMetadata = yield* existingPath({
        root: candidate.storeDirectory,
        segments: ["conversations", `${candidate.conversationId}.meta`],
        kind: "file",
      });
      // Charge database (WAL/journal folded in) and stageable .meta pre-staging; brain charges as
      // it copies.
      const budget: NativeCopyBudget = {
        bytesRemaining: ANTIGRAVITY_NATIVE_COPY_MAX_BYTES,
        entriesRemaining: MAX_NATIVE_COPY_ENTRIES,
      };
      // stat, not lstat: charge the file actually read.
      const databaseFileBytes = Number(
        (yield* fs.stat(databasePath).pipe(tagPlatformError("source", databasePath))).size,
      );
      let databaseBytes = databaseFileBytes;
      for (const suffix of ["-wal", "-journal"] as const) {
        const sidecar = yield* statOptional(`${databasePath}${suffix}`).pipe(
          tagPlatformError("source", `${databasePath}${suffix}`),
        );
        if (Option.isSome(sidecar)) databaseBytes += Number(sidecar.value.size);
      }
      // 0-byte database: retryable refusal, never opened (SQLite would delete its WAL unread) nor
      // grafted; retry after checkpoint.
      if (databaseFileBytes === 0) {
        return yield* refuse(
          "Antigravity conversation database is empty",
          candidate.databasePath,
          true,
        );
      }
      yield* chargeNativeCopy(budget, {
        bytes: databaseBytes,
        entries: 1,
        path: candidate.databasePath,
      });
      // Charge only a stageable .meta: oversized is dropped and must not spend budget or trip the
      // per-file cap.
      let metadataBytes = 0;
      if (Option.isSome(sourceMetadata)) {
        metadataBytes = Number(
          (yield* fs
            .stat(sourceMetadata.value)
            .pipe(tagPlatformError("source", sourceMetadata.value))).size,
        );
        if (metadataBytes <= MAX_METADATA_READ_BYTES) {
          yield* chargeNativeCopy(budget, {
            bytes: metadataBytes,
            entries: 1,
            path: sourceMetadata.value,
          });
        }
      }

      return yield* Effect.scoped(
        Effect.gen(function* () {
          // Explicit finalizer: if rollback fails, staging must survive for the next sweep, not be
          // cleaned up as the only copy.
          let preserveStaging = false;
          const stagingDirectory = yield* fs
            .makeTempDirectory({
              directory: acpDirectory,
              prefix: `.import-${destinationId}-`,
            })
            .pipe(tagPlatformError("destination", acpDirectory));
          yield* Effect.addFinalizer(() =>
            preserveStaging
              ? Effect.logWarning(
                  "Leaving Antigravity import staging in place; it holds a previous snapshot that could not be restored.",
                  { path: stagingDirectory },
                )
              : fs.remove(stagingDirectory, { recursive: true, force: true }).pipe(
                  Effect.catch((cause) =>
                    Effect.logWarning("Could not remove Antigravity import staging.", {
                      path: stagingDirectory,
                      cause,
                    }),
                  ),
                ),
          );
          yield* chmodPrivate(stagingDirectory, 0o700);
          const stagedConversationsDirectory = path.join(stagingDirectory, "conversations");
          yield* fs
            .makeDirectory(stagedConversationsDirectory, { recursive: true, mode: 0o700 })
            .pipe(tagPlatformError("destination", stagedConversationsDirectory));
          yield* chmodPrivate(stagedConversationsDirectory, 0o700);
          const stagedDatabase = path.join(stagedConversationsDirectory, `${destinationId}.db`);
          yield* backupConversationDatabase({
            source: databasePath,
            destination: stagedDatabase,
          });
          for (const suffix of [".db-wal", ".db-shm", ".db-journal"] as const) {
            yield* fs
              .remove(`${stagedDatabase}${suffix}`, { force: true })
              .pipe(tagPlatformError("destination", `${stagedDatabase}${suffix}`));
          }
          // Backup can outgrow charged size (WAL checkpoint): recheck caps, charge growth/refund
          // shrinkage before brain copies.
          const stagedDatabaseBytes = Number(
            (yield* fs.stat(stagedDatabase).pipe(tagPlatformError("destination", stagedDatabase)))
              .size,
          );
          if (stagedDatabaseBytes === 0) {
            return yield* refuse(
              "Antigravity conversation database is empty",
              candidate.databasePath,
              true,
            );
          }
          const backupGrowth = stagedDatabaseBytes - databaseBytes;
          if (
            stagedDatabaseBytes > MAX_NATIVE_COPY_FILE_BYTES ||
            backupGrowth > budget.bytesRemaining
          ) {
            return yield* refuseSizeBudget(candidate.databasePath);
          }
          budget.bytesRemaining -= backupGrowth;
          yield* chmodPrivate(stagedDatabase, 0o600);
          let stagedMetadata: string | undefined;
          // Never synthesize .meta: fabricated { cwd } shadows the database workspace check without
          // moving its URIs.
          if (Option.isSome(sourceMetadata)) {
            const target = path.join(stagedConversationsDirectory, `${destinationId}.meta`);
            if (metadataBytes > MAX_METADATA_READ_BYTES) {
              // Too large to stage/rewrite: drop like an unparsable sidecar; database URIs decide.
            } else {
              // Bounded read: source can grow post-stat; unbounded copy stages it all before the
              // recheck can drop it.
              const contents = yield* readMetadataBounded(sourceMetadata.value);
              if (contents !== undefined && input.destinationCwd === undefined) {
                yield* fs.writeFile(target, contents).pipe(tagPlatformError("destination", target));
                stagedMetadata = target;
              } else if (contents !== undefined) {
                // Rewrite cwd, keep other fields; non-object sidecar drops, database URIs decide.
                const parsed = decodeSessionMetadata(new TextDecoder().decode(contents));
                if (Option.isSome(parsed)) {
                  yield* fs
                    .writeFile(
                      target,
                      new TextEncoder().encode(
                        encodeSessionMetadata({ ...parsed.value, cwd: input.destinationCwd }),
                      ),
                    )
                    .pipe(tagPlatformError("destination", target));
                  stagedMetadata = target;
                }
              }
            }
            if (stagedMetadata !== undefined) {
              // Recheck staged size: past cap drops (copied or rewritten); growth within cap
              // charges budget.
              const stagedMetadataBytes = Number(
                (yield* fs
                  .stat(stagedMetadata)
                  .pipe(tagPlatformError("destination", stagedMetadata))).size,
              );
              const metadataGrowth = stagedMetadataBytes - metadataBytes;
              if (
                stagedMetadataBytes > MAX_METADATA_READ_BYTES ||
                metadataGrowth > budget.bytesRemaining
              ) {
                // Past cap or uncoverable growth: drop the dispensable sidecar, do not refuse the
                // copy.
                yield* fs
                  .remove(stagedMetadata, { force: true })
                  .pipe(tagPlatformError("destination", stagedMetadata));
                stagedMetadata = undefined;
              } else {
                if (metadataGrowth > 0) {
                  yield* chargeNativeCopy(budget, {
                    bytes: metadataGrowth,
                    path: sourceMetadata.value,
                  });
                }
                yield* chmodPrivate(stagedMetadata, 0o600);
              }
            }
          }
          let stagedBrain: string | undefined;
          if (Option.isSome(sourceBrain)) {
            const stagedBrainDirectory = path.join(stagingDirectory, "brain");
            yield* fs
              .makeDirectory(stagedBrainDirectory, { mode: 0o700 })
              .pipe(tagPlatformError("destination", stagedBrainDirectory));
            yield* chmodPrivate(stagedBrainDirectory, 0o700);
            stagedBrain = path.join(stagedBrainDirectory, destinationId);
            yield* copyBrainDirectory({
              source: sourceBrain.value,
              destination: stagedBrain,
              budget,
            });
          }
          const existingPaths = yield* destinationSessionPaths(profileRoot, destinationId);
          // Recheck post-staging: a complete snapshot that appeared wins; partial is completed by
          // install.
          if (
            input.refreshExisting !== true &&
            (yield* hasCompleteDestinationSession({
              profileRoot,
              conversationId: destinationId,
              sourceHasBrain: Option.isSome(sourceBrain),
            }))
          ) {
            return true;
          }

          const finalDatabase = path.join(conversationsDirectory, `${destinationId}.db`);
          const finalMetadata =
            stagedMetadata === undefined
              ? undefined
              : path.join(conversationsDirectory, `${destinationId}.meta`);
          const finalBrain =
            stagedBrain === undefined ? undefined : path.join(brainDirectory, destinationId);
          // Move previous aside, install; failure removes partials and restores previous, success
          // cleanup deletes it incl. stale sidecars.
          const createdPaths: Array<string> = [];
          const movedAside: Array<{ readonly from: string; readonly to: string }> = [];
          const install = Effect.uninterruptible(
            Effect.gen(function* () {
              // Re-check all destination leaves pre-move: a link appearing during copy must refuse,
              // not be replaced through.
              yield* refuseDestinationSymlinks(profileRoot, destinationId);
              // Check every destination path before touching any; never move/delete through a link.
              for (const destinationPath of existingPaths) {
                const info = yield* fs
                  .lstat(destinationPath)
                  .pipe(tagPlatformError("destination", destinationPath));
                if (info.type === "SymbolicLink") {
                  return yield* refuseProfileSymlink(destinationPath);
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
              yield* fs.rename(stagedDatabase, finalDatabase);
              createdPaths.push(finalDatabase);
              if (stagedMetadata !== undefined && finalMetadata !== undefined) {
                yield* fs.rename(stagedMetadata, finalMetadata);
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
                let removeFailed = false;
                for (const createdPath of createdPaths.toReversed()) {
                  yield* fs.remove(createdPath, { recursive: true, force: true }).pipe(
                    Effect.catch((cause) =>
                      Effect.sync(() => {
                        removeFailed = true;
                      }).pipe(
                        Effect.andThen(
                          Effect.logWarning(
                            "Could not remove partially installed Antigravity session state.",
                            { path: createdPath, cause },
                          ),
                        ),
                      ),
                    ),
                  );
                }
                if (removeFailed) {
                  // Partial install is live: restoring previous beside it mixes snapshots; keep it
                  // in preserved staging.
                  preserveStaging = true;
                  return;
                }
                const restored: Array<{ readonly from: string; readonly to: string }> = [];
                let restoreFailed = false;
                for (const entry of movedAside.toReversed()) {
                  const renamed = yield* fs.rename(entry.to, entry.from).pipe(
                    Effect.as(true),
                    Effect.catch((cause) =>
                      Effect.logWarning("Could not restore previous Antigravity session state.", {
                        path: entry.from,
                        cause,
                      }).pipe(Effect.as(false)),
                    ),
                  );
                  if (renamed) restored.push(entry);
                  else restoreFailed = true;
                }
                if (restoreFailed) {
                  // Move restored pieces back and preserve staging so previous stays recoverable.
                  preserveStaging = true;
                  for (const entry of restored.toReversed()) {
                    yield* fs
                      .rename(entry.from, entry.to)
                      .pipe(
                        Effect.catch((cause) =>
                          Effect.logWarning(
                            "Could not move a restored Antigravity snapshot piece back into staging.",
                            { path: entry.to, cause },
                          ),
                        ),
                      );
                  }
                }
              }),
            ),
            // Keep the path the failing install rename actually named.
            Effect.catchIf(PlatformError.isPlatformError, (cause) =>
              Effect.fail(
                importError(
                  "Could not copy the Antigravity session state",
                  cause.reason._tag !== "BadArgument" &&
                    typeof cause.reason.pathOrDescriptor === "string"
                    ? cause.reason.pathOrDescriptor
                    : finalDatabase,
                  true,
                  cause,
                  "destination",
                ),
              ),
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
      const failure = toImportError(result.failure, candidate.databasePath);
      // Destination refusal is identical per candidate; staging another copy cannot help.
      if (failure.side === "destination") return yield* failure;
      attemptFailures.push(failure);
    }
    const retryable =
      attemptFailures.find((failure) => failure.retryable) ??
      collectionFailures.find((failure) => failure.retryable);
    if (retryable !== undefined) return yield* retryable;
    if (preferredMissingDatabase) return false;
    return yield* attemptFailures[0]!;
  },
);

type AntigravitySessionImportInput = Parameters<typeof importAntigravitySessionStateUnlocked>[0];

// Same conversation serializes, others parallel; importer thread lock (bounded) keeps turns from
// advancing mid-install. One lock for all.
const nativeCopyLock = Effect.runSync(KeyedLock.make<string>());

export const importAntigravitySessionState = (input: AntigravitySessionImportInput) =>
  nativeCopyLock.withLock(
    `${input.stateDir}\0${input.providerInstanceId}\0${input.conversationId.toLowerCase()}`,
    importAntigravitySessionStateUnlocked(input).pipe(
      // Untagged filesystem failures are outside the candidate loop (profile setup): destination
      // tag is safer, it stops the loop.
      Effect.catchIf(PlatformError.isPlatformError, (cause) =>
        Effect.fail(
          importError(
            "Could not copy the Antigravity session state",
            cause.reason._tag !== "BadArgument" && typeof cause.reason.pathOrDescriptor === "string"
              ? cause.reason.pathOrDescriptor
              : input.sourceFilePath,
            true,
            cause,
            "destination",
          ),
        ),
      ),
    ),
  );
