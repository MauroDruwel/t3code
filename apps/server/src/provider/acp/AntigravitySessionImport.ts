// oxlint-disable effecttsgo/node-builtin-import -- brain copies open with O_NOFOLLOW/O_NONBLOCK, which Effect's FileSystem cannot pass
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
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
const decodeUtf8Strict = (bytes: Uint8Array): string | undefined => {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(bytes);
  } catch {
    return undefined;
  }
};
const encodeSessionMetadata = Schema.encodeSync(SessionMetadata);
// Bounds on one native-state copy (database, metadata, brain together).
// Over-budget state is refused permanently; history still imports.
const ANTIGRAVITY_NATIVE_COPY_MAX_BYTES = 512 * 1024 * 1024;
const MAX_NATIVE_COPY_FILE_BYTES = 256 * 1024 * 1024;
const MAX_NATIVE_COPY_ENTRIES = 10_000;
const MAX_NATIVE_COPY_DEPTH = 32;
// The .meta sidecar is a small JSON object; never read an unbounded one
// into memory to rewrite its cwd, and never stage one above this size.
const MAX_METADATA_READ_BYTES = 1024 * 1024;
// A preferred copy whose database is still missing this long after its
// transcript last changed will not gain one; waiting longer would retry
// a deterministic fallback refusal forever.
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
    /**
     * Which side refused. A destination refusal (profile symlink,
     * non-file destination leaf) is the same for every source copy, so
     * the candidate loop stops instead of staging each copy into it.
     */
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

/** Deterministic refusal unless `retryable`: history imports, copy does not retry. */
const refuse = (
  detail: string,
  path: string,
  retryable = false,
  side: "source" | "destination" = "source",
) => Effect.fail(importError(detail, path, retryable, undefined, side));

export const isAntigravitySessionImportError = Schema.is(AntigravitySessionImportError);
const isImportError = isAntigravitySessionImportError;

const toImportError = (cause: unknown, path: string) =>
  isImportError(cause)
    ? cause
    : importError("Could not copy the Antigravity session state", path, true, cause);

// Tag a filesystem failure with the side that owns the path, so a
// destination failure stops the candidate loop instead of staging
// every source copy into the same broken destination.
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

// Single-pass bounded streaming copy: reads tag source-side,
// writes destination-side (ENOSPC/EDQUOT stops the candidate
// loop), and at most maxBytes are staged; one extra byte is
// read only to prove overflow, never written.
const openRegularFile = (target: string, noFollow: boolean) =>
  Effect.acquireRelease(
    Effect.tryPromise({
      try: async () => {
        const handle = await NodeFSP.open(
          target,
          NodeFS.constants.O_RDONLY |
            (noFollow ? (NodeFS.constants.O_NOFOLLOW ?? 0) : 0) |
            (NodeFS.constants.O_NONBLOCK ?? 0),
        );
        try {
          if (!(await handle.stat()).isFile()) {
            throw importError("Refusing unsupported Antigravity session entry", target);
          }
        } catch (cause) {
          await handle.close();
          throw cause;
        }
        return handle;
      },
      catch: (cause) =>
        isImportError(cause)
          ? cause
          : cause instanceof Error && "code" in cause && cause.code === "ELOOP"
            ? importError("Refusing Antigravity session symbolic link", target)
            : importError(
                "Could not copy the Antigravity session state",
                target,
                true,
                cause,
                "source",
              ),
    }),
    (handle) => Effect.promise(() => handle.close().catch(() => undefined)),
  );

const copyFileWithSide = Effect.fnUntraced(function* (
  from: string,
  to: string,
  maxBytes: number,
  buffer: Buffer,
) {
  const fs = yield* FileSystem.FileSystem;
  yield* Effect.scoped(
    Effect.gen(function* () {
      const source = yield* openRegularFile(from, true);
      const destination = yield* fs
        .open(to, { flag: "w", mode: 0o600 })
        .pipe(tagPlatformError("destination", to));
      let copied = 0;
      while (copied <= maxBytes) {
        const { bytesRead } = yield* Effect.tryPromise({
          try: () =>
            source.read(buffer, 0, Math.min(buffer.byteLength, maxBytes + 1 - copied), null),
          catch: (cause) =>
            importError(
              "Could not copy the Antigravity session state",
              from,
              true,
              cause,
              "source",
            ),
        });
        if (bytesRead === 0) break;
        copied += bytesRead;
        if (copied > maxBytes) {
          return yield* refuse(
            "Antigravity session state exceeds the native copy size budget",
            from,
          );
        }
        yield* destination
          .writeAll(buffer.subarray(0, bytesRead))
          .pipe(tagPlatformError("destination", to));
      }
    }),
  );
});

// Bounded .meta read: the stat that charged the sidecar can race a
// growing source, so read at most cap+1 bytes (undefined = over) and
// drop it instead of staging an unbounded copy. Bytes stay exact.
const readMetadataBounded = Effect.fnUntraced(function* (source: string) {
  return yield* Effect.scoped(
    Effect.gen(function* () {
      // O_NONBLOCK + isFile: a FIFO swapped in after stat must not
      // hang the copy. Source links still follow (own profile).
      const file = yield* openRegularFile(source, false);
      const buffer = Buffer.alloc(MAX_METADATA_READ_BYTES + 1);
      let total = 0;
      while (total <= MAX_METADATA_READ_BYTES) {
        const { bytesRead } = yield* Effect.tryPromise({
          try: () => file.read(buffer, total, buffer.byteLength - total, null),
          catch: (cause) =>
            importError(
              "Could not copy the Antigravity session state",
              source,
              true,
              cause,
              "source",
            ),
        });
        if (bytesRead === 0) break;
        total += bytesRead;
      }
      if (total > MAX_METADATA_READ_BYTES) return undefined;
      return buffer.subarray(0, total);
    }),
  );
});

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

// Trust model: source paths follow links (the user's own profile);
// destination and brain entries refuse them. Brain files open
// O_NOFOLLOW/O_NONBLOCK where available, so a swapped-in link or
// FIFO cannot redirect or hang the copy.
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

// POSIX modes only; Windows ACLs are left to the profile defaults.
const chmodPrivate = Effect.fnUntraced(function* (target: string, mode: number) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  if (path.sep === "\\") return;
  const info = yield* fs.lstat(target);
  if (info.type === "SymbolicLink") {
    return yield* refuse(
      "Refusing Antigravity profile symbolic link",
      target,
      false,
      "destination",
    );
  }
  if ((info.mode & 0o777) !== mode) yield* fs.chmod(target, mode);
});

const ensureDirectoryPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
  // Shared parents (providers/antigravity) keep their permissions;
  // only the instance profile directory downward is tightened.
  readonly privateFromIndex?: number;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  let current = input.root;
  for (const [index, segment] of input.segments.entries()) {
    const tighten = index >= (input.privateFromIndex ?? 0);
    current = path.join(current, segment);
    const info = yield* lstatOptional(current).pipe(tagPlatformError("destination", current));
    if (Option.isNone(info)) {
      yield* fs.makeDirectory(current, tighten ? { mode: 0o700 } : undefined).pipe(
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
      if (tighten) {
        yield* chmodPrivate(current, 0o700).pipe(tagPlatformError("destination", current));
      }
      continue;
    }
    if (info.value.type === "SymbolicLink") {
      return yield* refuse(
        "Refusing Antigravity profile symbolic link",
        current,
        false,
        "destination",
      );
    }
    if (info.value.type !== "Directory") {
      return yield* refuse(
        "Antigravity profile path is not a directory",
        current,
        false,
        "destination",
      );
    }
    // mkdir mode leaves existing directories unchanged; tighten them too.
    if (tighten) {
      yield* chmodPrivate(current, 0o700).pipe(tagPlatformError("destination", current));
    }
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
  conversationIdInput: string,
) {
  // Destination names are always the lowercased id, whatever casing
  // the source store or caller used; source reads keep source casing.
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

// Resumable = non-empty database present, plus brain when the source has
// one. Anything less is partial and a copy must complete it: a 0-byte
// database is a placeholder a copy must replace, not a snapshot. `.meta`
// is not required: newer runtimes write none and use database URIs.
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

// Destination leaves are never followed or replaced through a link,
// including a broken one (which stat would report as missing and the
// install would then fail on, retryably, forever). Checked before any
// completeness shortcut can accept a linked snapshot as resumable.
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
      return yield* refuse(
        "Refusing Antigravity profile symbolic link",
        leaf,
        false,
        "destination",
      );
    }
  }
});

// Crash recovery for staging left mid-install: restore `previous-*`
// only all-or-nothing (live database, targets, sidecars absent),
// sweep superseded staging, keep the rest with a warning. Copy lock.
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
  // Previous entries were named after the destination leaves, whose
  // conversation id case may be an older caller's; match
  // case-insensitively and restore to the lowercased destination.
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
  // Staging is named with the lowercased id (see the temp directory
  // below) so every casing of the same conversation sweeps the same
  // staging; match case-insensitively for staging left before that.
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
  // Oldest first: the earliest crash holds the snapshot a later
  // staging directory's previous copy was moved aside from. Name
  // breaks mtime ties so directory order never decides.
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
        // All-or-nothing: restoring beside a live brain, WAL, or
        // metadata sidecar would mix two snapshots, and a partial
        // restore would strand the rest in staging.
        const targets = previous.map(({ to }) => to);
        const sidecars = CONVERSATION_DATABASE_SUFFIXES.filter((suffix) => suffix !== ".db").map(
          (suffix) => path.join(input.conversationsDirectory, `${conversationId}${suffix}`),
        );
        let blocked = preserve || new Set(targets).size !== targets.length;
        // A live brain blocks too, even when the previous snapshot has
        // no brain piece: restoring beside it would mix snapshots.
        for (const target of new Set([...targets, ...sidecars, liveBrain])) {
          const targetInfo = yield* lstatOptional(target).pipe(
            tagPlatformError("destination", target),
          );
          if (Option.isSome(targetInfo)) blocked = true;
        }
        if (blocked) {
          preserve = true;
        } else {
          // Uninterruptible like install: interruption mid-restore
          // must not strand a mixed live snapshot.
          yield* Effect.uninterruptible(
            Effect.gen(function* () {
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
                  // Roll the restored pieces back into staging so the
                  // previous snapshot stays all-or-nothing for a later
                  // sweep, and preserve the staging directory.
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
            }),
          );
        }
      } else {
        // A live database supersedes the previous copy, unless a
        // piece is missing, empty, or the wrong type: the previous
        // copy may be the only usable one, so keep that staging.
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
          if (Option.isNone(livePiece) || livePiece.value.type !== expectedType) {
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

// SQLITE_CORRUPT and SQLITE_NOTADB (extended codes: low byte is the
// primary code) fail the same way on every retry, so a corrupt or
// non-SQLite source database refuses deterministically and history
// imports without native state. Busy/locked/I/O stay retryable.
const sqliteErrcode = (cause: unknown): number | undefined =>
  cause instanceof Error && "errcode" in cause && typeof cause.errcode === "number"
    ? cause.errcode
    : undefined;

const isDamagedDatabase = (cause: unknown): boolean => {
  const errcode = sqliteErrcode(cause);
  return errcode !== undefined && [11, 26].includes(errcode & 0xff);
};

// The source read is forced before backup, so FULL, READONLY, and
// CANTOPEN during backup name the destination. Only write-side
// IOERR extended codes count as destination; the rest is source.
const isDestinationBackupError = (cause: unknown): boolean => {
  const errcode = sqliteErrcode(cause);
  if (errcode === undefined) return false;
  const primary = errcode & 0xff;
  if (primary === 8 || primary === 13 || primary === 14) return true;
  return primary === 10 && [778, 1034, 1290, 1546, 2570].includes(errcode);
};

const backupConversationDatabase = Effect.fnUntraced(function* (input: {
  readonly source: string;
  readonly destination: string;
  readonly maxBytes: number;
}) {
  // Uninterruptible: staging cleanup must never delete the destination
  // while the backup promise is still writing it. The progress cap
  // below bounds how long that can take.
  yield* Effect.uninterruptible(
    Effect.tryPromise({
      try: async () => {
        // Outer finally: a failure forcing the source read below must
        // not leak the opened database handle.
        let sourceDatabase: NodeSqlite.DatabaseSync | undefined;
        let pageSize = 4096;
        try {
          // Opening the source is a source failure whatever its code: a
          // CANTOPEN here is the source file, not the destination.
          try {
            sourceDatabase = new NodeSqlite.DatabaseSync(input.source, { readOnly: true });
            sourceDatabase.exec("PRAGMA busy_timeout = 100");
            // Force the source read (WAL recovery included) inside this
            // source-tagged try: a read-only WAL source fails here, not
            // during backup where READONLY/CANTOPEN would name destination.
            sourceDatabase.prepare("SELECT count(*) FROM sqlite_master").get();
            pageSize = Number(
              (
                sourceDatabase.prepare("PRAGMA page_size").get() as
                  | { page_size?: unknown }
                  | undefined
              )?.page_size ?? 4096,
            );
          } catch (cause) {
            throw importError(
              isDamagedDatabase(cause)
                ? "Antigravity conversation database is corrupt or not a SQLite database"
                : "Could not back up the Antigravity conversation database",
              input.source,
              !isDamagedDatabase(cause),
              cause,
              "source",
            );
          }
          try {
            await NodeSqlite.backup(sourceDatabase, input.destination, {
              rate: 64,
              progress: ({ totalPages }) => {
                if (totalPages * pageSize > input.maxBytes) {
                  throw importError(
                    "Antigravity session state exceeds the native copy size budget",
                    input.source,
                  );
                }
              },
            });
          } catch (cause) {
            if (isImportError(cause)) throw cause;
            const destination = !isDamagedDatabase(cause) && isDestinationBackupError(cause);
            throw importError(
              isDamagedDatabase(cause)
                ? "Antigravity conversation database is corrupt or not a SQLite database"
                : "Could not back up the Antigravity conversation database",
              destination ? input.destination : input.source,
              !isDamagedDatabase(cause),
              cause,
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
    }),
  );
});

const copyBrainDirectory = Effect.fnUntraced(function* (input: {
  readonly source: string;
  readonly destination: string;
  readonly budget: NativeCopyBudget;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // Charge directories when queued, not popped, so the pending queue
  // never exceeds the entry budget. The brain root is level 1 of 32,
  // so depth 31 fits and depth 32 refuses before queueing.
  yield* chargeNativeCopy(input.budget, { bytes: 0, entries: 1, path: input.source });
  const copyBuffer = Buffer.alloc(64 * 1024);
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
    yield* chmodPrivate(current.destination, 0o700).pipe(
      tagPlatformError("destination", current.destination),
    );
    // Stream names with a hard stop past the entry budget instead of
    // buffering a whole directory before checking its width.
    const entryNames = yield* Effect.tryPromise({
      try: async () => {
        const names: Array<string> = [];
        const directory = await NodeFSP.opendir(current.source);
        try {
          for await (const entry of directory) {
            names.push(entry.name);
            if (names.length > input.budget.entriesRemaining) break;
          }
        } finally {
          await directory.close().catch(() => undefined);
        }
        return names;
      },
      catch: (cause) =>
        importError(
          "Could not copy the Antigravity session state",
          current.source,
          true,
          cause,
          "source",
        ),
    });
    if (entryNames.length > input.budget.entriesRemaining) {
      return yield* refuse(
        "Antigravity session state exceeds the native copy entry budget",
        current.source,
      );
    }
    for (const entryName of entryNames) {
      const from = path.join(current.source, entryName);
      const to = path.join(current.destination, entryName);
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
        // Charge the source size before copying, so an over-budget tree
        // aborts into the staging cleanup instead of filling the profile.
        const chargedBytes = Number(info.size);
        yield* chargeNativeCopy(input.budget, {
          bytes: chargedBytes,
          entries: 1,
          path: from,
        });
        // Cap the stream at the per-file limit and at what the
        // remaining budget can still cover beyond the charged size.
        yield* copyFileWithSide(
          from,
          to,
          Math.min(MAX_NATIVE_COPY_FILE_BYTES, chargedBytes + input.budget.bytesRemaining),
          copyBuffer,
        );
        // Charge any staged growth the stream allowed (the recheck
        // also guards a staged file changed after the copy) so the
        // installed snapshot stays within budget.
        const stagedBytes = Number(
          (yield* fs.stat(to).pipe(tagPlatformError("destination", to))).size,
        );
        if (stagedBytes > MAX_NATIVE_COPY_FILE_BYTES) {
          return yield* refuse(
            "Antigravity session state exceeds the native copy size budget",
            from,
          );
        }
        if (stagedBytes > chargedBytes) {
          yield* chargeNativeCopy(input.budget, {
            bytes: stagedBytes - chargedBytes,
            path: from,
          });
        }
        yield* chmodPrivate(to, 0o600).pipe(tagPlatformError("destination", to));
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
    // Installed names are always lowercased; only source reads keep
    // the source store's casing (candidate.conversationId below).
    const destinationId = input.conversationId.toLowerCase();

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
    // Only the preferred copy's missing database is worth waiting for,
    // and only while its transcript is recent (see the wait bound
    // above): a fallback without one must not mask a permanent refusal.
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
            // A vanished preferred transcript will not gain a
            // database either: waiting on it would stay pending
            // forever and mask a deterministic fallback refusal.
            // Other stat failures stay retryable pending.
            (transcriptStat._tag === "Failure" &&
              transcriptStat.failure.reason._tag === "NotFound") ||
            (transcriptStat._tag === "Success" &&
              (Option.isNone(transcriptMtimeMs) ||
                nowMs - transcriptMtimeMs.value.getTime() > PREFERRED_MISSING_DATABASE_WAIT_MS))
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
      profileRelative === ".." ||
      profileRelative.startsWith(`..${path.sep}`) ||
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
      privateFromIndex: 2,
    });
    const acpSegments = [...profileSegments, "antigravity-acp"];
    const acpDirectory = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: acpSegments,
      privateFromIndex: 2,
    });
    const conversationsDirectory = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: [...acpSegments, "conversations"],
      privateFromIndex: 2,
    });
    const brainDirectory = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: [...acpSegments, "brain"],
      privateFromIndex: 2,
    });
    yield* refuseDestinationSymlinks(profileRoot, destinationId);
    // Crash recovery runs even when no source copy can be copied
    // (for example the source store was deleted after a crash left
    // the previous snapshot in staging): once the profile is
    // resolved, restoring it must not wait for a usable candidate.
    yield* sweepStaleImportStaging({
      acpDirectory,
      conversationsDirectory,
      brainDirectory,
      conversationId: destinationId,
    });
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
    if (candidates.length === 0) {
      const retryableCollection = collectionFailures.find((failure) => failure.retryable);
      if (retryableCollection !== undefined) return yield* retryableCollection;
      if (preferredMissingDatabase) {
        return false;
      }
      // No copy can ever be copied (layout/id mismatch in every store,
      // or the preferred database never appeared): deterministic, so
      // the importer records history only.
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
      // A complete destination wins before the source is validated,
      // charged, or refused (empty, over-budget, corrupt). Database
      // plus brain is complete whatever the source has; a database
      // alone is complete only when the source has no brain.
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
      // SQLite reads sidecars beside the real database file, so a symlinked
      // database validates and charges those, not ones beside the link.
      // Validation only here: a non-file sidecar refuses permanently, and
      // -shm is checked but not charged (the backup does not fold it in).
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
      // Charge the database (with WAL/journal, folded in by the backup)
      // and a stageable metadata sidecar before staging; the brain is
      // charged as it copies.
      const budget: NativeCopyBudget = {
        bytesRemaining: ANTIGRAVITY_NATIVE_COPY_MAX_BYTES,
        entriesRemaining: MAX_NATIVE_COPY_ENTRIES,
      };
      // stat, not lstat: a symlinked database/metadata charges the file
      // the backup/copy will actually read.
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
      // A 0-byte database is a retryable empty refusal, WAL beside
      // it or not: never opened here (SQLite would delete that WAL
      // unread) and never grafted/recovered in staging; a later
      // import retries once the runtime checkpoints it.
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
      // `.meta` is dispensable and only staged at or below the read
      // cap, so charge only a stageable sidecar: an oversized one is
      // dropped below and must not spend the budget or trip the
      // per-file cap and kill the whole copy.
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
          // Explicit finalizer, not makeTempDirectoryScoped: if rolling
          // the previous snapshot back fails, staging must survive so
          // the next sweep can recover its `previous-*` pieces instead
          // of the cleanup deleting the only copy.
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
          yield* chmodPrivate(stagingDirectory, 0o700).pipe(
            tagPlatformError("destination", stagingDirectory),
          );
          const stagedConversationsDirectory = path.join(stagingDirectory, "conversations");
          yield* fs
            .makeDirectory(stagedConversationsDirectory, { recursive: true, mode: 0o700 })
            .pipe(tagPlatformError("destination", stagedConversationsDirectory));
          yield* chmodPrivate(stagedConversationsDirectory, 0o700).pipe(
            tagPlatformError("destination", stagedConversationsDirectory),
          );
          const stagedDatabase = path.join(stagedConversationsDirectory, `${destinationId}.db`);
          yield* backupConversationDatabase({
            source: databasePath,
            destination: stagedDatabase,
            maxBytes: Math.min(MAX_NATIVE_COPY_FILE_BYTES, databaseBytes + budget.bytesRemaining),
          });
          for (const suffix of ["-wal", "-shm", "-journal"] as const) {
            yield* fs
              .remove(`${stagedDatabase}${suffix}`, { force: true })
              .pipe(tagPlatformError("destination", `${stagedDatabase}${suffix}`));
          }
          // The backup can outgrow the charged source size (a WAL checkpoint
          // rewrites pages): recheck the caps, then charge the growth (or
          // refund shrinkage) so the brain spends only what remains.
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
            return yield* refuse(
              "Antigravity session state exceeds the native copy size budget",
              candidate.databasePath,
            );
          }
          budget.bytesRemaining -= backupGrowth;
          yield* chmodPrivate(stagedDatabase, 0o600).pipe(
            tagPlatformError("destination", stagedDatabase),
          );
          let stagedMetadata: string | undefined;
          // An absent or dropped `.meta` is not synthesized: a fabricated
          // { cwd } sidecar would shadow the database workspace check
          // without moving its recorded URIs, so a no-meta session from
          // another workspace still cannot resume in destinationCwd.
          if (Option.isSome(sourceMetadata)) {
            const target = path.join(stagedConversationsDirectory, `${destinationId}.meta`);
            if (metadataBytes > MAX_METADATA_READ_BYTES) {
              // Too large to stage or read for a cwd rewrite; drop it
              // like an unparsable sidecar and let the database URIs
              // decide.
            } else {
              // Bounded read in both branches: the source can grow
              // after its stat, and an unbounded copy would stage it
              // all before the size recheck below could drop it.
              const contents = yield* readMetadataBounded(sourceMetadata.value);
              if (contents !== undefined && input.destinationCwd === undefined) {
                yield* fs
                  .writeFile(target, contents, { mode: 0o600 })
                  .pipe(tagPlatformError("destination", target));
                stagedMetadata = target;
              } else if (contents !== undefined) {
                // Rewrite the recorded cwd, keeping other fields. A
                // sidecar that is not valid UTF-8 JSON object is
                // dropped; database URIs decide instead.
                const decoded = decodeUtf8Strict(contents);
                const parsed =
                  decoded === undefined ? Option.none() : decodeSessionMetadata(decoded);
                if (Option.isSome(parsed)) {
                  const encoded = new TextEncoder().encode(
                    encodeSessionMetadata({ ...parsed.value, cwd: input.destinationCwd }),
                  );
                  // Check before writing: an over-cap rewrite is
                  // dropped, never staged even briefly.
                  if (
                    encoded.byteLength <= MAX_METADATA_READ_BYTES &&
                    encoded.byteLength - metadataBytes <= budget.bytesRemaining
                  ) {
                    yield* fs
                      .writeFile(target, encoded, { mode: 0o600 })
                      .pipe(tagPlatformError("destination", target));
                    stagedMetadata = target;
                  }
                }
              }
            }
            if (stagedMetadata !== undefined) {
              // Recheck the staged size: past the read cap it is
              // dropped, copied or cwd-rewritten alike; growth within
              // the cap charges the budget.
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
                // Past the read cap, or growth the budget cannot cover:
                // the sidecar is dispensable, so drop it instead of
                // refusing the whole copy for its delta.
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
                yield* chmodPrivate(stagedMetadata, 0o600).pipe(
                  tagPlatformError("destination", stagedMetadata),
                );
              }
            }
          }
          if (stagedMetadata === undefined && metadataBytes <= MAX_METADATA_READ_BYTES) {
            // Dropped sidecar: refund its charge to the brain budget.
            budget.bytesRemaining += metadataBytes;
          }
          let stagedBrain: string | undefined;
          if (Option.isSome(sourceBrain)) {
            yield* fs
              .makeDirectory(path.join(stagingDirectory, "brain"), { mode: 0o700 })
              .pipe(tagPlatformError("destination", path.join(stagingDirectory, "brain")));
            yield* chmodPrivate(path.join(stagingDirectory, "brain"), 0o700).pipe(
              tagPlatformError("destination", path.join(stagingDirectory, "brain")),
            );
            stagedBrain = path.join(stagingDirectory, "brain", destinationId);
            yield* copyBrainDirectory({
              source: sourceBrain.value,
              destination: stagedBrain,
              budget,
            });
          }
          // Recheck after staging: a complete snapshot that appeared while
          // copying wins; a partial one is completed by this install.
          if (
            input.refreshExisting !== true &&
            (yield* refuseDestinationSymlinks(profileRoot, destinationId).pipe(
              Effect.andThen(
                hasCompleteDestinationSession({
                  profileRoot,
                  conversationId: destinationId,
                  sourceHasBrain: Option.isSome(sourceBrain),
                }),
              ),
            ))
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
          // Rename the previous snapshot aside into staging, then install.
          // A failed install removes its partial files and renames the
          // previous snapshot back; on success staging cleanup deletes it,
          // including stale sidecars the new snapshot does not replace.
          const createdPaths: Array<string> = [];
          const movedAside: Array<{ readonly from: string; readonly to: string }> = [];
          const install = Effect.uninterruptible(
            Effect.gen(function* () {
              // Re-check every destination leaf, including ones that
              // did not exist when staging started: a link that
              // appeared while copying must refuse the install before
              // anything is moved aside, not be replaced through.
              yield* refuseDestinationSymlinks(profileRoot, destinationId);
              // Collect existing paths only now, inside the
              // uninterruptible install: a sidecar or brain created
              // while staging must be moved aside with the rest, not
              // left live beside the new database.
              const existingPaths = yield* destinationSessionPaths(profileRoot, destinationId);
              // Never move or delete through a symbolic link; check every
              // destination path before touching any of them.
              for (const destinationPath of existingPaths) {
                const info = yield* fs
                  .lstat(destinationPath)
                  .pipe(tagPlatformError("destination", destinationPath));
                if (info.type === "SymbolicLink") {
                  return yield* refuse(
                    "Refusing Antigravity profile symbolic link",
                    destinationPath,
                    false,
                    "destination",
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
                  // A partial install is still live, so restoring the
                  // previous snapshot beside it would mix snapshots.
                  // Keep the previous copy in preserved staging for
                  // the next sweep instead.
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
                  else {
                    restoreFailed = true;
                    break;
                  }
                }
                if (restoreFailed) {
                  // Keep the whole previous snapshot recoverable:
                  // move restored pieces back into staging and
                  // preserve it for the next sweep.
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
            // Install renames touch only destination/staging paths;
            // keep the path the failing rename actually named.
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
      // A destination-side refusal is identical for every candidate:
      // staging another copy into the same destination cannot help.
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

// Whether a native snapshot is already installed for this conversation.
// A deterministic refresh refusal only desyncs history from a snapshot
// when one exists; with none, history/title may advance freely.
export const hasAntigravityDestinationSnapshot = Effect.fn("hasAntigravityDestinationSnapshot")(
  function* (input: {
    readonly stateDir: string;
    readonly providerInstanceId: ProviderInstanceId;
    readonly conversationId: string;
  }) {
    const path = yield* Path.Path;
    const directories = yield* resolveAntigravityInstanceDirectories(
      input.stateDir,
      input.providerInstanceId,
    );
    const destinationId = input.conversationId.toLowerCase();
    const database = path.join(
      directories.profile,
      "antigravity-acp",
      "conversations",
      `${destinationId}.db`,
    );
    const info = yield* lstatOptional(database).pipe(Effect.catch(() => Effect.succeedNone));
    return Option.isSome(info) && info.value.type === "File" && Number(info.value.size) > 0;
  },
);

// Concurrent imports of one conversation serialize; others copy in
// parallel. The importer owns the lock and also holds its thread lock
// across the copy (bounded above), so dispatch waits: that keeps a T3
// turn from advancing the snapshot mid-install.
export const importAntigravitySessionState = Effect.fn("importAntigravitySessionState")(function* (
  input: AntigravitySessionImportInput,
  lock?: KeyedLock.KeyedLock<string>,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const nativeCopyLock = lock ?? (yield* KeyedLock.make<string>());
  const canonicalStateDir = yield* fs
    .realPath(input.stateDir)
    .pipe(Effect.orElseSucceed(() => path.resolve(input.stateDir)));
  return yield* nativeCopyLock.withLock(
    `${canonicalStateDir}\0${input.providerInstanceId}\0${input.conversationId.toLowerCase()}`,
    importAntigravitySessionStateUnlocked(input).pipe(
      // Filesystem failures are transient or fixable: typed, retryable.
      // Anything untagged reaching here is outside the candidate loop
      // (profile resolution and setup), so destination is the safer
      // tag: it stops instead of staging every copy into it.
      Effect.catchIf(PlatformError.isPlatformError, (cause) =>
        Effect.fail(
          importError(
            "Could not copy the Antigravity session state",
            cause.reason._tag !== "BadArgument" && typeof cause.reason.pathOrDescriptor === "string"
              ? cause.reason.pathOrDescriptor
              : input.stateDir,
            true,
            cause,
            "destination",
          ),
        ),
      ),
    ),
  );
});
