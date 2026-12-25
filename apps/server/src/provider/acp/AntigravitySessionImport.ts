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
const encodeSessionMetadata = Schema.encodeSync(SessionMetadata);
const utf8Decoder = new TextDecoder("utf-8", { fatal: true });
const decodeUtf8Strict = (bytes: Uint8Array): string | undefined => {
  try {
    return utf8Decoder.decode(bytes);
  } catch {
    return undefined;
  }
};

const ANTIGRAVITY_NATIVE_COPY_MAX_BYTES = 512 * 1024 * 1024;
const MAX_NATIVE_COPY_FILE_BYTES = 256 * 1024 * 1024;
const MAX_NATIVE_COPY_ENTRIES = 10_000;
const MAX_NATIVE_COPY_DEPTH = 32;
const MAX_METADATA_READ_BYTES = 1024 * 1024;
// Wait bound before an unbacked preferred transcript stops masking a deterministic fallback refusal.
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
    /** Destination refusals stop the candidate loop instead of staging every copy into the same target. */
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

export const isAntigravitySessionImportError = Schema.is(AntigravitySessionImportError);
const isImportError = isAntigravitySessionImportError;

const toImportError = (cause: unknown, path: string) =>
  isImportError(cause)
    ? cause
    : importError("Could not copy the Antigravity session state", path, true, cause);

const platformErrorPath = (cause: PlatformError.PlatformError, fallback: string) =>
  cause.reason._tag !== "BadArgument" && typeof cause.reason.pathOrDescriptor === "string"
    ? cause.reason.pathOrDescriptor
    : fallback;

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

const errorCodeOf = (cause: unknown) =>
  cause instanceof Error && "code" in cause ? cause.code : undefined;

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
          : errorCodeOf(cause) === "ELOOP"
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

// Reads tag source-side and writes tag destination-side; reads up to maxBytes+1 to detect overflow without writing it.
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

// Bounded read protects against a .meta sidecar growing past the cap after stat; undefined means over-cap.
const readMetadataBounded = Effect.fnUntraced(function* (source: string) {
  return yield* Effect.scoped(
    Effect.gen(function* () {
      const file = yield* openRegularFile(source, true);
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
      return total > MAX_METADATA_READ_BYTES ? undefined : buffer.subarray(0, total);
    }),
  );
});

const optionalStat = (method: "lstat" | "stat") => (target: string) =>
  Effect.flatMap(FileSystem.FileSystem, (fs) =>
    fs[method](target).pipe(
      Effect.asSome,
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.succeedNone,
      ),
    ),
  );
const lstatOptional = optionalStat("lstat");
// Follows links so source sizes charge the file a copy or backup actually reads.
const statOptional = optionalStat("stat");

const existingPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
  readonly kind: "file" | "directory";
  readonly side?: "source" | "destination" | undefined;
  readonly noFollow?: boolean | undefined;
}) {
  const path = yield* Path.Path;
  const target = path.join(input.root, ...input.segments);
  const info = yield* (input.noFollow ? lstatOptional : statOptional)(target).pipe(
    tagPlatformError(input.side ?? "source", target),
  );
  if (Option.isNone(info)) return Option.none<string>();
  if (input.noFollow && info.value.type === "SymbolicLink") {
    return yield* refuse(
      "Refusing Antigravity session symbolic link",
      target,
      false,
      input.side ?? "source",
    );
  }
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

const makePrivateDirectory = (target: string, recursive = false) =>
  Effect.flatMap(FileSystem.FileSystem, (fs) =>
    fs
      .makeDirectory(target, { recursive, mode: 0o700 })
      .pipe(Effect.andThen(chmodPrivate(target, 0o700)), tagPlatformError("destination", target)),
  );

const resolveProfileSegments = Effect.fnUntraced(function* (
  stateDir: string,
  providerInstanceId: ProviderInstanceId,
) {
  const path = yield* Path.Path;
  const directories = yield* resolveAntigravityInstanceDirectories(stateDir, providerInstanceId);
  const profileRelative = path.relative(path.resolve(stateDir), path.resolve(directories.profile));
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
  return profileRelative.split(path.sep);
});

const inspectExistingDirectoryPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
}) {
  const path = yield* Path.Path;
  let current = input.root;
  for (const segment of input.segments) {
    current = path.join(current, segment);
    const info = yield* lstatOptional(current).pipe(tagPlatformError("destination", current));
    if (Option.isNone(info)) return Option.none<string>();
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
  }
  return Option.some(current);
});

const ensureDirectoryPath = Effect.fnUntraced(function* (input: {
  readonly root: string;
  readonly segments: ReadonlyArray<string>;
  // Shared parents (providers/antigravity) keep their permissions; tighten only from the instance profile down.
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
    } else if (info.value.type === "SymbolicLink") {
      return yield* refuse(
        "Refusing Antigravity profile symbolic link",
        current,
        false,
        "destination",
      );
    } else if (info.value.type !== "Directory") {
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

const destinationLeafPaths = (
  path: Path.Path,
  profileRoot: string,
  conversationIdInput: string,
) => {
  const conversationId = conversationIdInput.toLowerCase();
  return [
    ...CONVERSATION_DATABASE_SUFFIXES.map((suffix) =>
      path.join(profileRoot, "antigravity-acp", "conversations", `${conversationId}${suffix}`),
    ),
    path.join(profileRoot, "antigravity-acp", "brain", conversationId),
  ];
};

// Annotations are excluded so refresh preserves them; their presence alone is a partial session.
const destinationSessionPaths = Effect.fnUntraced(function* (
  profileRoot: string,
  conversationIdInput: string,
) {
  const conversationId = conversationIdInput.toLowerCase();
  const paths: Array<string> = [];
  for (const suffix of CONVERSATION_DATABASE_SUFFIXES) {
    const file = yield* existingPath({
      root: profileRoot,
      segments: ["antigravity-acp", "conversations", `${conversationId}${suffix}`],
      kind: "file",
      side: "destination",
    });
    if (Option.isSome(file)) paths.push(file.value);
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

// Resumable requires a non-empty .db plus brain when the source has one; .meta is optional on newer runtimes.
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

// Refuse destination leaf symlinks (including broken ones) before completeness checks or installs.
const refuseDestinationSymlinks = Effect.fnUntraced(function* (
  profileRoot: string,
  conversationIdInput: string,
) {
  const path = yield* Path.Path;
  for (const leaf of destinationLeafPaths(path, profileRoot, conversationIdInput)) {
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

// Crash recovery for staging left mid-install: restore `previous-*` only all-or-nothing under the copy lock.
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
      mtimeMs: Option.match(info.value.mtime, { onNone: () => 0, onSome: (d) => d.getTime() }),
    });
  }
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
        const targets = previous.map(({ to }) => to);
        const sidecars = CONVERSATION_DATABASE_SUFFIXES.filter((suffix) => suffix !== ".db").map(
          (suffix) => path.join(input.conversationsDirectory, `${conversationId}${suffix}`),
        );
        let blocked = preserve || new Set(targets).size !== targets.length;
        // Block beside any live sidecar or live brain too, even if previous has no brain piece.
        for (const target of new Set([...targets, ...sidecars, liveBrain])) {
          if (
            Option.isSome(
              yield* lstatOptional(target).pipe(tagPlatformError("destination", target)),
            )
          ) {
            blocked = true;
          }
        }
        if (blocked) {
          preserve = true;
        } else {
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
        const sqliteSidecars = new Set(
          CONVERSATION_DATABASE_SUFFIXES.filter(
            (suffix) => suffix !== ".db" && suffix !== ".meta",
          ).map((suffix) => path.join(input.conversationsDirectory, `${conversationId}${suffix}`)),
        );
        let missingPiece = live.value.type !== "File";
        for (const { to } of previous) {
          if (sqliteSidecars.has(to)) {
            if (Number(live.value.size) === 0) {
              missingPiece = true;
              continue;
            }
            const livePiece = yield* lstatOptional(to).pipe(tagPlatformError("destination", to));
            if (Option.isSome(livePiece) && livePiece.value.type !== "File") {
              missingPiece = true;
            }
            continue;
          }
          if (to === liveDatabase && Number(live.value.size) === 0) {
            missingPiece = true;
            continue;
          }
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

const sqliteErrcode = (cause: unknown): number | undefined =>
  cause instanceof Error && "errcode" in cause && typeof cause.errcode === "number"
    ? cause.errcode
    : undefined;

const isDamagedDatabase = (cause: unknown): boolean => {
  const errcode = sqliteErrcode(cause);
  return errcode !== undefined && [11, 26].includes(errcode & 0xff);
};

// Source reads are forced before backup, so FULL/READONLY/CANTOPEN and write-side IOERR codes name destination.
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
  // Uninterruptible so staging cleanup never deletes the destination mid-backup.
  yield* Effect.uninterruptible(
    Effect.tryPromise({
      try: async () => {
        let sourceDatabase: NodeSqlite.DatabaseSync | undefined;
        let pageSize = 4096;
        try {
          try {
            sourceDatabase = new NodeSqlite.DatabaseSync(input.source, {
              readOnly: true,
              allowExtension: false,
            });
            sourceDatabase.exec("PRAGMA busy_timeout = 100");
            // Force WAL recovery inside the source-tagged try so read-only WAL failures name source.
            sourceDatabase.prepare("SELECT count(*) FROM sqlite_master").get();
            const rawPageSize = Number(
              (
                sourceDatabase.prepare("PRAGMA page_size").get() as
                  | { page_size?: unknown }
                  | undefined
              )?.page_size,
            );
            if (Number.isFinite(rawPageSize) && rawPageSize > 0) pageSize = rawPageSize;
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
  // Charge directories when queued (root is level 1 of 32, so depth 32 refuses before queueing).
  yield* chargeNativeCopy(input.budget, { bytes: 0, entries: 1, path: input.source });
  const copyBuffer = Buffer.alloc(64 * 1024);
  const pending: Array<{
    readonly source: string;
    readonly destination: string;
    readonly depth: number;
  }> = [{ ...input, depth: 0 }];
  while (pending.length > 0) {
    const current = pending.pop()!;
    if (current.depth === 0) {
      const rootInfo = yield* fs
        .lstat(current.source)
        .pipe(tagPlatformError("source", current.source));
      if (rootInfo.type === "SymbolicLink") {
        return yield* refuse("Refusing Antigravity session symbolic link", current.source);
      }
      if (rootInfo.type !== "Directory") {
        return yield* refuse("Expected an Antigravity session directory", current.source);
      }
    }
    yield* makePrivateDirectory(current.destination);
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
        const chargedBytes = Number(info.size);
        yield* chargeNativeCopy(input.budget, { bytes: chargedBytes, entries: 1, path: from });
        yield* copyFileWithSide(
          from,
          to,
          Math.min(MAX_NATIVE_COPY_FILE_BYTES, chargedBytes + input.budget.bytesRemaining),
          copyBuffer,
        );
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
    readonly destinationCwd?: string | undefined;
    /** Replace an existing snapshot only for run-less threads so T3-turn state is never overwritten. */
    readonly refreshExisting?: boolean | undefined;
  }) {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    if (!ANTIGRAVITY_SESSION_ID_PATTERN.test(input.conversationId)) {
      return yield* refuse("Antigravity conversation id is not a UUID", input.sourceFilePath);
    }
    // Installed names are lowercased; source reads keep candidate.conversationId casing.
    const destinationId = input.conversationId.toLowerCase();

    interface SourceCandidate {
      readonly storeDirectory: string;
      readonly conversationId: string;
      readonly databasePath: string;
    }
    const candidates: Array<SourceCandidate> = [];
    const collectionFailures: Array<AntigravitySessionImportError> = [];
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
    const settleNoCandidates = () => {
      const retryableCollection = collectionFailures.find((failure) => failure.retryable);
      if (retryableCollection !== undefined) return Effect.fail(retryableCollection);
      if (preferredMissingDatabase) return Effect.succeed(false);
      return Effect.fail(
        collectionFailures[0] ??
          (preferredMissingDatabasePath === undefined
            ? importError(
                "Antigravity transcript path does not match its conversation layout",
                input.sourceFilePath,
              )
            : importError(
                "Antigravity conversation database is missing",
                preferredMissingDatabasePath,
              )),
      );
    };
    const profileSegments = yield* resolveProfileSegments(input.stateDir, input.providerInstanceId);
    const acpSegments = [...profileSegments, "antigravity-acp"];
    const stateDirRootResult = yield* fs.realPath(input.stateDir).pipe(Effect.result);
    if (stateDirRootResult._tag === "Failure") {
      if (candidates.length === 0 && stateDirRootResult.failure.reason._tag === "NotFound") {
        return yield* settleNoCandidates();
      }
      return yield* importError(
        "Could not copy the Antigravity session state",
        input.stateDir,
        true,
        stateDirRootResult.failure,
        "destination",
      );
    }
    const stateDirRoot = stateDirRootResult.success;
    if (candidates.length === 0) {
      const existingAcp = yield* inspectExistingDirectoryPath({
        root: stateDirRoot,
        segments: acpSegments,
      });
      if (Option.isNone(existingAcp)) return yield* settleNoCandidates();
      const stagingPrefix = `.import-${destinationId}-`;
      const acpEntries = yield* fs
        .readDirectory(existingAcp.value)
        .pipe(tagPlatformError("destination", existingAcp.value));
      const hasStaging = acpEntries.some((name) => name.toLowerCase().startsWith(stagingPrefix));
      if (!hasStaging) {
        const profileRoot = path.join(stateDirRoot, ...profileSegments);
        yield* inspectExistingDirectoryPath({
          root: existingAcp.value,
          segments: ["conversations"],
        });
        yield* inspectExistingDirectoryPath({
          root: existingAcp.value,
          segments: ["brain"],
        });
        yield* refuseDestinationSymlinks(profileRoot, destinationId);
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
        return yield* settleNoCandidates();
      }
    }
    const profileRoot = yield* ensureDirectoryPath({
      root: stateDirRoot,
      segments: profileSegments,
      privateFromIndex: 2,
    });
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
    // Recover stale staging even when no source copy remains (e.g., source deleted after crash).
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
      return yield* settleNoCandidates();
    }

    const attemptCopy = Effect.fnUntraced(function* (candidate: SourceCandidate) {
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
        noFollow: true,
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
      // SQLite opens sidecars beside the real database path; validate and charge those, not beside a link.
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
        noFollow: true,
      });
      const budget: NativeCopyBudget = {
        bytesRemaining: ANTIGRAVITY_NATIVE_COPY_MAX_BYTES,
        entriesRemaining: MAX_NATIVE_COPY_ENTRIES,
      };
      const databaseStat = yield* fs
        .stat(databasePath)
        .pipe(tagPlatformError("source", databasePath));
      const databaseFileBytes = Number(databaseStat.size);
      let databaseBytes = databaseFileBytes;
      let latestDatabaseMtimeMs = Option.match(databaseStat.mtime, {
        onNone: () => 0,
        onSome: (mtime) => mtime.getTime(),
      });
      for (const suffix of ["-wal", "-journal"] as const) {
        const sidecar = yield* statOptional(`${databasePath}${suffix}`).pipe(
          tagPlatformError("source", `${databasePath}${suffix}`),
        );
        if (Option.isSome(sidecar)) {
          databaseBytes += Number(sidecar.value.size);
          const sidecarMtimeMs = Option.match(sidecar.value.mtime, {
            onNone: () => 0,
            onSome: (mtime) => mtime.getTime(),
          });
          latestDatabaseMtimeMs = Math.max(latestDatabaseMtimeMs, sidecarMtimeMs);
        }
      }
      const isEmptyDatabaseRetryable = Effect.fnUntraced(function* () {
        const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
        return (
          latestDatabaseMtimeMs > 0 &&
          nowMs - latestDatabaseMtimeMs <= PREFERRED_MISSING_DATABASE_WAIT_MS
        );
      });
      // Never open a 0-byte database: SQLite would delete a WAL beside it unread.
      // Stop retrying once the empty DB and its sidecars have not changed past the wait bound.
      if (databaseFileBytes === 0) {
        return yield* refuse(
          "Antigravity conversation database is empty",
          candidate.databasePath,
          yield* isEmptyDatabaseRetryable(),
        );
      }
      yield* chargeNativeCopy(budget, {
        bytes: databaseBytes,
        entries: 1,
        path: candidate.databasePath,
      });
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
          yield* makePrivateDirectory(stagedConversationsDirectory, true);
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
          const stagedDatabaseBytes = Number(
            (yield* fs.stat(stagedDatabase).pipe(tagPlatformError("destination", stagedDatabase)))
              .size,
          );
          if (stagedDatabaseBytes === 0) {
            return yield* refuse(
              "Antigravity conversation database is empty",
              candidate.databasePath,
              yield* isEmptyDatabaseRetryable(),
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
          // Never synthesize a missing or dropped .meta: it would shadow the DB workspace URI check.
          if (Option.isSome(sourceMetadata) && metadataBytes <= MAX_METADATA_READ_BYTES) {
            const target = path.join(stagedConversationsDirectory, `${destinationId}.meta`);
            const contents = yield* readMetadataBounded(sourceMetadata.value);
            let toWrite: Uint8Array | undefined;
            if (contents !== undefined) {
              if (input.destinationCwd === undefined) {
                toWrite = contents;
              } else {
                const decoded = decodeUtf8Strict(contents);
                const parsed =
                  decoded === undefined ? Option.none() : decodeSessionMetadata(decoded);
                if (Option.isSome(parsed)) {
                  toWrite = new TextEncoder().encode(
                    encodeSessionMetadata({ ...parsed.value, cwd: input.destinationCwd }),
                  );
                }
              }
            }
            if (
              toWrite !== undefined &&
              toWrite.byteLength <= MAX_METADATA_READ_BYTES &&
              toWrite.byteLength - metadataBytes <= budget.bytesRemaining
            ) {
              yield* fs
                .writeFile(target, toWrite, { mode: 0o600 })
                .pipe(tagPlatformError("destination", target));
              stagedMetadata = target;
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
            budget.bytesRemaining += metadataBytes;
          }
          let stagedBrain: string | undefined;
          if (Option.isSome(sourceBrain)) {
            const stagingBrainParent = path.join(stagingDirectory, "brain");
            yield* makePrivateDirectory(stagingBrainParent);
            stagedBrain = path.join(stagingBrainParent, destinationId);
            yield* copyBrainDirectory({
              source: sourceBrain.value,
              destination: stagedBrain,
              budget,
            });
          }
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
          const createdPaths: Array<string> = [];
          const movedAside: Array<{ readonly from: string; readonly to: string }> = [];
          const install = Effect.uninterruptible(
            Effect.gen(function* () {
              // Re-check every leaf inside the uninterruptible install so links planted while staging refuse.
              yield* refuseDestinationSymlinks(profileRoot, destinationId);
              const existingPaths = yield* destinationSessionPaths(profileRoot, destinationId);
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
                  // Skip restoring beside a live partial install; leave previous-* in staging for recovery.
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
            Effect.catchIf(PlatformError.isPlatformError, (cause) =>
              Effect.fail(
                importError(
                  "Could not copy the Antigravity session state",
                  platformErrorPath(cause, finalDatabase),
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

export const hasAntigravityDestinationSnapshot = Effect.fn("hasAntigravityDestinationSnapshot")(
  function* (input: {
    readonly stateDir: string;
    readonly providerInstanceId: ProviderInstanceId;
    readonly conversationId: string;
  }) {
    if (!ANTIGRAVITY_SESSION_ID_PATTERN.test(input.conversationId)) return "unknown" as const;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const profileSegments = yield* resolveProfileSegments(
      input.stateDir,
      input.providerInstanceId,
    ).pipe(Effect.orElseSucceed(() => undefined));
    if (profileSegments === undefined) return "unknown" as const;
    const root = yield* fs.realPath(input.stateDir).pipe(
      Effect.map((value) => ({ state: "ok" as const, value })),
      Effect.catch((cause) =>
        Effect.succeed({
          state:
            PlatformError.isPlatformError(cause) && cause.reason._tag === "NotFound"
              ? ("absent" as const)
              : ("unknown" as const),
        }),
      ),
    );
    if (root.state !== "ok") return root.state;
    const probeLstat = (target: string) =>
      lstatOptional(target).pipe(
        Effect.map((value) => ({ state: "ok" as const, value })),
        Effect.orElseSucceed(() => ({ state: "unknown" as const })),
      );
    let acpDirectory = root.value;
    for (const segment of [...profileSegments, "antigravity-acp"]) {
      acpDirectory = path.join(acpDirectory, segment);
      const info = yield* probeLstat(acpDirectory);
      if (info.state !== "ok") return "unknown" as const;
      if (Option.isNone(info.value)) return "absent" as const;
      if (info.value.value.type !== "Directory") return "unknown" as const;
    }
    const conversationId = input.conversationId.toLowerCase();
    const stagingPrefix = `.import-${conversationId}-`;
    const acpEntries = yield* fs.readDirectory(acpDirectory).pipe(
      Effect.map((value) => ({ state: "ok" as const, value })),
      Effect.orElseSucceed(() => ({ state: "unknown" as const })),
    );
    if (acpEntries.state !== "ok") return "unknown" as const;
    if (acpEntries.value.some((name) => name.toLowerCase().startsWith(stagingPrefix))) {
      return "unknown" as const;
    }
    let hasDatabase = false;
    let hasPartialState = false;
    const conversationsDirectory = path.join(acpDirectory, "conversations");
    const conversationsInfo = yield* probeLstat(conversationsDirectory);
    if (conversationsInfo.state !== "ok") return "unknown" as const;
    if (Option.isSome(conversationsInfo.value)) {
      if (conversationsInfo.value.value.type !== "Directory") return "unknown" as const;
      for (const suffix of CONVERSATION_DATABASE_SUFFIXES) {
        const info = yield* probeLstat(
          path.join(conversationsDirectory, `${conversationId}${suffix}`),
        );
        if (info.state !== "ok") return "unknown" as const;
        if (Option.isNone(info.value)) continue;
        if (info.value.value.type !== "File") return "unknown" as const;
        if (suffix === ".db") {
          hasDatabase = Number(info.value.value.size) > 0;
        } else {
          hasPartialState = true;
        }
      }
    }
    const brainDirectory = path.join(acpDirectory, "brain");
    const brainInfo = yield* probeLstat(brainDirectory);
    if (brainInfo.state !== "ok") return "unknown" as const;
    if (Option.isSome(brainInfo.value)) {
      if (brainInfo.value.value.type !== "Directory") return "unknown" as const;
      const sessionBrainInfo = yield* probeLstat(path.join(brainDirectory, conversationId));
      if (sessionBrainInfo.state !== "ok") return "unknown" as const;
      if (Option.isSome(sessionBrainInfo.value)) {
        if (sessionBrainInfo.value.value.type !== "Directory") return "unknown" as const;
        hasPartialState = true;
      }
    }
    if (hasDatabase) return "present" as const;
    return hasPartialState ? ("unknown" as const) : ("absent" as const);
  },
);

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
      // Untagged PlatformErrors occur outside the candidate loop (profile setup), so treat them as destination-side.
      Effect.catchIf(PlatformError.isPlatformError, (cause) =>
        Effect.fail(
          importError(
            "Could not copy the Antigravity session state",
            platformErrorPath(cause, input.stateDir),
            true,
            cause,
            "destination",
          ),
        ),
      ),
    ),
  );
});
