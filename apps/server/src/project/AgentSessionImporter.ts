import {
  AgentSessionImportProjectChangedError,
  AgentSessionImportProjectNotFoundError,
  AgentSessionScanError,
  AgentSessionSource,
  type AgentSessionImportInput,
  type AgentSessionImportResult,
} from "@t3tools/contracts/agentSessions";
import { EventId, ProjectId, ThreadId, TurnItemId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_MODEL, DEFAULT_MODEL_BY_PROVIDER } from "@t3tools/contracts/model";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind } from "@t3tools/contracts/providerInstance";
import {
  DEFAULT_PROVIDER_INTERACTION_MODE,
  DEFAULT_RUNTIME_MODE,
  isRuntimeModeAbove,
} from "@t3tools/contracts/providerPolicy";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import { normalizeProjectPathForComparison } from "@t3tools/shared/path";
import { resolveProjectSettings } from "@t3tools/shared/projectSettings";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as ImportedHistory from "../orchestration-v2/importedHistory.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import {
  hasAntigravityDestinationSnapshot,
  importAntigravitySessionState,
  isAntigravitySessionImportError,
} from "../provider/acp/AntigravitySessionImport.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ProjectService from "./ProjectService.ts";

const IMPORT_EVENT_PREFIX = "agent-session-import:v2";
// Keeps each IN (?) query below SQLite's 32,766 bound-parameter limit.
const THREAD_METADATA_BATCH_SIZE = 10_000;
const CLAUDE_SESSION_ID_PATTERN =
  /^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i;

type ImportOutcome = "imported" | "existing" | "thread-diverged" | "thread-deleting" | "failed";
type ImportSkipReason =
  | AgentSessionScanner.AgentSessionSkipReason
  | Exclude<ImportOutcome, "imported" | "existing">;

class AgentSessionUnresumableSessionError extends Schema.TaggedError<AgentSessionUnresumableSessionError>()(
  "AgentSessionUnresumableSessionError",
  {
    source: AgentSessionSource,
    providerSessionId: Schema.String,
  },
) {
  override get message(): string {
    return `Session '${this.providerSessionId}' from '${this.source}' cannot be resumed.`;
  }
}

class AgentSessionThreadProjectConflictError extends Schema.TaggedError<AgentSessionThreadProjectConflictError>()(
  "AgentSessionThreadProjectConflictError",
  {
    threadId: ThreadId,
    expectedProjectId: ProjectId,
    actualProjectId: ProjectId,
  },
) {
  override get message(): string {
    return `Imported thread '${this.threadId}' belongs to project '${this.actualProjectId}', not '${this.expectedProjectId}'.`;
  }
}

class AgentSessionThreadModifiedError extends Schema.TaggedError<AgentSessionThreadModifiedError>()(
  "AgentSessionThreadModifiedError",
  { threadId: ThreadId },
) {
  override get message(): string {
    return `Imported thread '${this.threadId}' already contains non-imported activity.`;
  }
}

// ACP imports read the history while holding the session-mutation lock, and an agent can
// leave session/resume or initialize unanswered. Longer than session/load's own deadline.
const NATIVE_HISTORY_READ_TIMEOUT = "2 minutes";

/**
 * Whether a thread bound to a native session still lacks its native history.
 * Once a turn has run, the native session also holds that turn's messages, so
 * its history can no longer be imported as run-less items.
 */
export function isNativeHistoryPending(input: {
  readonly historyOrigin: OrchestrationV2AppThread["historyOrigin"];
  readonly hasRun: boolean;
}): boolean {
  return input.historyOrigin !== "v1_import" && !input.hasRun;
}

function dateTime(value: string): DateTime.Utc {
  return DateTime.makeUnsafe(value);
}

const messageEvents = (input: {
  readonly threadId: ThreadId;
  readonly index: number;
  readonly message: ImportedHistory.ImportedHistoryMessage;
}) => ImportedHistory.importedMessageEvents({ prefix: IMPORT_EVENT_PREFIX, ...input });

function historyTruncatedEvent(input: {
  readonly threadId: ThreadId;
  readonly at: DateTime.Utc;
  readonly omittedMessageCount: number;
}): OrchestrationV2DomainEvent {
  const { threadId, at, omittedMessageCount } = input;
  return {
    id: EventId.make(`${IMPORT_EVENT_PREFIX}:history-truncated:${threadId}`),
    type: "turn-item.updated",
    threadId,
    occurredAt: at,
    payload: {
      id: TurnItemId.make(`${IMPORT_EVENT_PREFIX}:history-truncated:${threadId}`),
      threadId,
      runId: null,
      nodeId: null,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "completed",
      title: null,
      startedAt: at,
      completedAt: at,
      updatedAt: at,
      type: "system_notice",
      message: `${omittedMessageCount} earlier ${omittedMessageCount === 1 ? "message was" : "messages were"} not imported. This thread keeps the first user message and the most recent history. The original session transcript is unchanged.`,
    },
  };
}

const make = Effect.gen(function* () {
  const scanner = yield* AgentSessionScanner.AgentSessionScanner;
  const serverConfig = yield* ServerConfig.ServerConfig;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projects = yield* ProjectService.ProjectService;
  const eventSink = yield* EventSink.EventSinkV2;
  const eventStore = yield* EventStore.EventStoreV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const runtimes = yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository;
  const registry = yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2;
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
  const settingsService = yield* ServerSettings.ServerSettingsService;
  const ceiling = settingsService.managedPolicy?.limits?.maxRuntimeMode;
  const nativeCopyLock = yield* KeyedLock.make<string>();
  const readUnchangedCreatedTitle = Effect.fn("AgentSessionImporter.readUnchangedCreatedTitle")(
    function* (threadId: ThreadId) {
      const createdEvents = yield* eventStore
        .read({ threadId, eventType: "thread.created" })
        .pipe(Stream.runCollect);
      const created = createdEvents.at(-1);
      if (
        created === undefined ||
        !("event" in created) ||
        created.event.type !== "thread.created"
      ) {
        return undefined;
      }
      const createdTitle = created.event.payload.title;
      const metadataEvents = yield* eventStore
        .read({
          threadId,
          eventType: "thread.metadata-updated",
          afterSequence: created.sequence,
        })
        .pipe(Stream.runCollect);
      for (const stored of metadataEvents) {
        if (!("event" in stored) || stored.event.type !== "thread.metadata-updated") continue;
        if (
          stored.event.payload.titleRenamed === true ||
          stored.event.payload.title !== createdTitle
        ) {
          return undefined;
        }
      }
      return createdTitle;
    },
  );
  const importRecentAgentThreads = Effect.fn("importRecentAgentThreadsV2")(function* (
    input: AgentSessionImportInput,
  ) {
    const project = yield* projects.getById(input.projectId).pipe(
      Effect.mapError((cause) => new AgentSessionScanError({ operation: "read-projects", cause })),
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(new AgentSessionImportProjectNotFoundError({ projectId: input.projectId })),
          onSome: Effect.succeed,
        }),
      ),
    );
    if (
      input.expectedWorkspaceRoot !== undefined &&
      normalizeProjectPathForComparison(project.workspaceRoot) !==
        normalizeProjectPathForComparison(input.expectedWorkspaceRoot)
    ) {
      return yield* new AgentSessionImportProjectChangedError({ projectId: input.projectId });
    }
    // Imports run in full access, except under a policy ceiling: then in the project's default,
    // which the policy keeps under it, so imported threads never sit above the ceiling.
    const runtimeMode =
      ceiling === undefined
        ? DEFAULT_RUNTIME_MODE
        : yield* settingsService.getSettings.pipe(
            Effect.mapError(
              (cause) => new AgentSessionScanError({ operation: "read-settings", cause }),
            ),
            Effect.map((settings) => {
              const mode = resolveProjectSettings(settings, input.projectId, project).settings
                .defaultRuntimeMode;
              return isRuntimeModeAbove(mode, ceiling) ? ceiling : mode;
            }),
          );
    const runtimeRows = yield* runtimes
      .list()
      .pipe(
        Effect.mapError(
          (cause) => new AgentSessionScanError({ operation: "read-projects", cause }),
        ),
      );
    // The thread's project owns its transcripts: a linked worktree import records the worktree as cwd.
    // A deleted thread's transcripts are not imported any more, so the scan reads them again.
    const importedRows = runtimeRows.flatMap((runtime) => {
      const sources = AgentSessionScanner.decodeImportedTranscriptPayload(
        runtime.runtimePayload,
      ).pipe(
        Option.flatMapNullishOr((payload) => payload.importedTranscripts),
        Option.getOrElse(() => []),
      );
      return sources.length === 0 ? [] : [{ threadId: runtime.threadId, sources }];
    });
    const completedSources: Array<(typeof importedRows)[number]["sources"][number]> = [];
    for (let offset = 0; offset < importedRows.length; offset += THREAD_METADATA_BATCH_SIZE) {
      const batch = importedRows.slice(offset, offset + THREAD_METADATA_BATCH_SIZE);
      const threads = yield* orchestrator
        .getThreadLinkMetadata(batch.map(({ threadId }) => threadId))
        .pipe(
          Effect.mapError(
            (cause) => new AgentSessionScanError({ operation: "read-projects", cause }),
          ),
        );
      for (const { threadId, sources } of batch) {
        if (threads[threadId]?.projectId === input.projectId) {
          for (const source of sources) completedSources.push(source);
        }
      }
    }
    // The most recent imported title per session (recorded sources are
    // appended in import order). A refresh may only replace that title;
    // anything else is a manual rename in T3.
    const previousTitles = new Map<string, string>();
    const previousSources = new Map<string, (typeof completedSources)[number]>();
    const antigravityKey = (source: {
      readonly providerInstanceId: string;
      readonly providerSessionId: string;
    }) => `${source.providerInstanceId}\0${source.providerSessionId.toLowerCase()}`;
    const rememberPreviousSource = (source: (typeof completedSources)[number]) => {
      if (source.provider !== "antigravity") return;
      if (source.title === undefined && source.seenTitle === undefined) return;
      const key = antigravityKey(source);
      if (source.title !== undefined) {
        previousTitles.set(key, source.title.trim() === "" ? "Untitled thread" : source.title);
      }
      previousSources.set(key, source);
    };
    const recordImportedSource = (threadId: ThreadId, source: (typeof completedSources)[number]) =>
      runtimes
        .recordImportedTranscript({ threadId, source })
        .pipe(Effect.tap(() => Effect.sync(() => rememberPreviousSource(source))));
    for (const source of completedSources) rememberPreviousSource(source);
    const outcomes = scanner.recentThreads(project.workspaceRoot, completedSources);
    const importedThreadIds = new Set<ThreadId>();
    let importedCount = 0;
    let skippedCount = 0;
    const skipped = new Map<ImportSkipReason, number>();
    const skip = (reason: ImportSkipReason) => {
      skippedCount += 1;
      skipped.set(reason, (skipped.get(reason) ?? 0) + 1);
    };

    yield* Stream.runForEach(outcomes, (outcome) =>
      Effect.gen(function* () {
        if (outcome._tag === "Skipped") {
          skip(outcome.reason);
          return;
        }
        const source = outcome.source;
        const threadId = ThreadId.make(
          `import:${source.providerInstanceId}:${
            source.provider === "antigravity"
              ? source.providerSessionId.toLowerCase()
              : source.providerSessionId
          }`,
        );
        if (outcome._tag === "AlreadyImported") {
          importedThreadIds.add(threadId);
          return;
        }
        if (outcome._tag === "Duplicate") {
          if (importedThreadIds.has(threadId)) {
            // A duplicate copy must not overwrite the title or refusal
            // baseline manual-rename protection relies on.
            let recorded = source;
            if (source.provider === "antigravity") {
              const key = antigravityKey(source);
              const previousTitle = previousTitles.get(key);
              const previousSource = previousSources.get(key);
              if (previousTitle !== undefined) {
                recorded = {
                  ...source,
                  title: previousTitle,
                  seenTitle: previousSource?.seenTitle ?? previousTitle,
                };
              } else if (previousSource !== undefined) {
                const { title: _ignoredTitle, ...sourceWithoutTitle } = source;
                recorded = {
                  ...sourceWithoutTitle,
                  ...(previousSource.seenTitle === undefined
                    ? {}
                    : { seenTitle: previousSource.seenTitle }),
                };
              }
            }
            yield* runtimes
              .recordImportedTranscript({ threadId, source: recorded })
              .pipe(Effect.ignore);
          }
          return;
        }

        // Only a settled native copy lets a later Duplicate outcome
        // record its copy too; a retryable copy failure must stay
        // unrecorded on every copy so the retry still happens.
        let copied = false;
        const imported: ImportOutcome = yield* Effect.gen(function* () {
          const thread = outcome.thread;
          if (
            thread.source === "claudeAgent" &&
            !CLAUDE_SESSION_ID_PATTERN.test(thread.providerSessionId)
          ) {
            return yield* new AgentSessionUnresumableSessionError({
              source: thread.source,
              providerSessionId: thread.providerSessionId,
            });
          }
          const driver = ProviderDriverKind.make(thread.source);
          // Pi resumes by session file path; its session UUID only names the thread.
          // Antigravity installs native state under the lowercased
          // conversation id, so resume must name that id, not the
          // source store's casing. Other providers' ids are exact.
          const nativeThreadId =
            thread.source === "pi"
              ? source.filePath
              : thread.source === "antigravity"
                ? thread.providerSessionId.toLowerCase()
                : thread.providerSessionId;
          const persistRuntime = runtimes.upsert({
            threadId,
            providerName: driver,
            providerInstanceId: thread.providerInstanceId,
            adapterKey: driver,
            runtimeMode,
            status: "stopped",
            lastSeenAt: thread.updatedAt,
            resumeCursor:
              thread.source === "claudeAgent"
                ? { threadId, resume: thread.providerSessionId }
                : { threadId: nativeThreadId },
            runtimePayload: { cwd: outcome.worktree?.path ?? project.workspaceRoot },
          });
          // "retry" = copy may succeed later; leave unrecorded.
          // "refused" = deterministic; record terminal state so it stops retrying.
          const copyAntigravityState = (refreshExisting: boolean) =>
            thread.source !== "antigravity"
              ? Effect.succeed("copied" as const)
              : importAntigravitySessionState(
                  {
                    stateDir: serverConfig.stateDir,
                    providerInstanceId: thread.providerInstanceId,
                    conversationId: thread.nativeSessionId ?? thread.providerSessionId,
                    sourceFilePath: source.filePath,
                    sourceFilePaths: thread.nativeStateSourceFilePaths,
                    destinationCwd: outcome.worktree?.path ?? project.workspaceRoot,
                    refreshExisting,
                  },
                  nativeCopyLock,
                ).pipe(
                  Effect.map((ok) => (ok ? ("copied" as const) : ("retry" as const))),
                  Effect.catch((cause) =>
                    Effect.logWarning(
                      "Could not copy Antigravity session state for native resume; imported history only.",
                      {
                        providerInstanceId: thread.providerInstanceId,
                        sessionId: thread.providerSessionId,
                        cause,
                      },
                    ).pipe(
                      Effect.as(
                        isAntigravitySessionImportError(cause) && !cause.retryable
                          ? ("refused" as const)
                          : ("retry" as const),
                      ),
                    ),
                  ),
                );
          const existing = yield* Effect.option(orchestrator.getThreadRecords(threadId, []));
          if (Option.isSome(existing)) {
            // A deleted thread is created again below, in the project that imports it now.
            if (
              existing.value.thread.deletedAt === null &&
              existing.value.thread.projectId !== input.projectId
            ) {
              return yield* new AgentSessionThreadProjectConflictError({
                threadId,
                expectedProjectId: input.projectId,
                actualProjectId: existing.value.thread.projectId,
              });
            }
            if (existing.value.thread.historyOrigin !== "v1_import") {
              return yield* new AgentSessionThreadModifiedError({ threadId });
            }
          }
          if (Option.isSome(existing) && existing.value.thread.deletedAt === null) {
            // Hold the thread lock from the no-runs decision through the
            // refresh and runtime writes: dispatch takes it to create a
            // run, so no turn can advance the snapshot mid-refresh.
            const current = yield* threadCommands.withLock(
              threadId,
              Effect.gen(function* () {
                let sourceToRecord = source;
                let refusedSourceToRecord = source;
                const writeAllocated = Effect.fnUntraced(function* (
                  events: ReadonlyArray<OrchestrationV2DomainEvent>,
                ) {
                  yield* eventSink.write({
                    events: yield* Effect.forEach(events, (event) =>
                      Effect.map(idAllocator.allocate.event({ threadId }), (id) => ({
                        ...event,
                        id,
                      })),
                    ),
                  });
                });
                const finishExisting = Effect.fn("AgentSessionImporter.finishExisting")(function* (
                  events: ReadonlyArray<OrchestrationV2DomainEvent> = [],
                ) {
                  // Already recorded, or runs advanced the native state:
                  // no copy is pending, so duplicates may record too.
                  copied = true;
                  if (events.length > 0) yield* writeAllocated(events);
                  yield* persistRuntime;
                  yield* recordImportedSource(threadId, sourceToRecord);
                  return "existing" as const;
                });
                const finishRefreshed = Effect.fn("AgentSessionImporter.finishRefreshed")(
                  function* (
                    messageEvents: ReadonlyArray<OrchestrationV2DomainEvent> = [],
                    titleEv: ReadonlyArray<OrchestrationV2DomainEvent> = [],
                  ) {
                    // History lands even if the copy fails; title and baseline
                    // advance only when the snapshot matches (or none exists).
                    // Deterministic refusals still record so they stop retrying.
                    const copyResult = yield* copyAntigravityState(true);
                    const applyTitleAndBaseline =
                      copyResult === "copied" ||
                      (copyResult === "refused" &&
                        (yield* hasAntigravityDestinationSnapshot({
                          stateDir: serverConfig.stateDir,
                          providerInstanceId: thread.providerInstanceId,
                          conversationId: thread.nativeSessionId ?? thread.providerSessionId,
                        })) === "absent");
                    copied = copyResult !== "retry";
                    if (messageEvents.length > 0) yield* writeAllocated(messageEvents);
                    yield* persistRuntime;
                    if (applyTitleAndBaseline) {
                      if (titleEv.length > 0) yield* writeAllocated(titleEv);
                      yield* recordImportedSource(threadId, sourceToRecord);
                    } else if (copyResult === "refused") {
                      yield* recordImportedSource(threadId, refusedSourceToRecord);
                    }
                    return "existing" as const;
                  },
                );
                const {
                  thread: lockedThread,
                  messages: stored,
                  runs,
                } = yield* orchestrator.getThreadRecords(threadId, ["messages", "runs"]);
                if (lockedThread.deletedAt !== null || lockedThread.historyOrigin !== "v1_import") {
                  return "thread-diverged" as const;
                }
                const changed = thread.messages.flatMap((message, index) =>
                  stored[index]?.role === message.role && stored[index]?.text === message.text
                    ? []
                    : messageEvents({ threadId, index, message }),
                );
                // A rename in the source refreshes the title too, but only
                // while the thread still carries the title a previous
                // import gave it and no T3 run could have renamed it here.
                // A manual rename before any run survives.
                const importedTitle = thread.title.trim() === "" ? "Untitled thread" : thread.title;
                const previousTitle = previousTitles.get(antigravityKey(source));
                const previousSource = previousSources.get(antigravityKey(source));
                // When no baseline title is recorded (legacy record or unrecorded
                // retry after a retryable creation copy), only allow a title update
                // if the thread still holds its initial thread.created title with no
                // intervening rename event.
                const baselineTitle =
                  thread.source === "antigravity"
                    ? previousTitle !== undefined
                      ? previousTitle
                      : runs.length === 0 && lockedThread.titleRenamed !== true
                        ? yield* readUnchangedCreatedTitle(threadId)
                        : undefined
                    : undefined;
                const titleMatchesBaseline =
                  baselineTitle !== undefined && baselineTitle === lockedThread.title;
                const titleEvents: ReadonlyArray<OrchestrationV2DomainEvent> =
                  thread.source === "antigravity" &&
                  runs.length === 0 &&
                  lockedThread.titleRenamed !== true &&
                  lockedThread.title !== importedTitle &&
                  titleMatchesBaseline &&
                  previousSource?.seenTitle !== importedTitle
                    ? [
                        {
                          // writeAllocated replaces this with an allocated id.
                          id: EventId.make(`${IMPORT_EVENT_PREFIX}:thread:${threadId}:title`),
                          type: "thread.metadata-updated",
                          threadId,
                          providerInstanceId: thread.providerInstanceId,
                          occurredAt: yield* DateTime.now,
                          payload: { ...lockedThread, title: importedTitle },
                        },
                      ]
                    : [];
                // A manual rename must not advance the recorded baseline.
                // Diverged transcripts keep their old recorded identity and
                // advance only seenTitle so divergence stays visible.
                const seenOnlySource =
                  thread.source === "antigravity" &&
                  previousTitle !== undefined &&
                  previousSource !== undefined &&
                  previousSource.seenTitle !== importedTitle
                    ? { ...previousSource, title: previousTitle, seenTitle: importedTitle }
                    : undefined;
                if (thread.source === "antigravity") {
                  if (previousTitle !== undefined) {
                    sourceToRecord = {
                      ...source,
                      title: titleEvents.length > 0 ? importedTitle : previousTitle,
                      seenTitle: importedTitle,
                    };
                    refusedSourceToRecord = {
                      ...source,
                      title: previousTitle,
                      seenTitle: importedTitle,
                    };
                  } else {
                    const { title: _ignoredTitle, ...sourceWithoutTitle } = source;
                    refusedSourceToRecord = {
                      ...sourceWithoutTitle,
                      seenTitle: importedTitle,
                    };
                    sourceToRecord =
                      titleEvents.length > 0 ||
                      (runs.length === 0 &&
                        titleMatchesBaseline &&
                        lockedThread.title === importedTitle)
                        ? {
                            ...source,
                            title: importedTitle,
                            seenTitle: importedTitle,
                          }
                        : refusedSourceToRecord;
                  }
                }
                if (changed.length === 0 && stored.length === thread.messages.length) {
                  // Exact transcript identity, not just the session:
                  // a refreshed copy that failed retryably is
                  // unrecorded and must retry; a title-only change
                  // keeps the identity and never recopies.
                  const recorded = completedSources.some(
                    (completed) =>
                      completed.provider === thread.source &&
                      completed.providerInstanceId === source.providerInstanceId &&
                      completed.providerSessionId.toLowerCase() ===
                        source.providerSessionId.toLowerCase() &&
                      AgentSessionScanner.sameTranscriptIdentity(completed, source),
                  );
                  return yield* runs.length > 0 || recorded
                    ? finishExisting(titleEvents)
                    : finishRefreshed([], titleEvents);
                }
                if (runs.length > 0) {
                  // Turns run here shift positions against a capped transcript window, so match
                  // by content: only a transcript message the thread lacks counts as skipped.
                  const unmatched = new Map<string, number>();
                  for (const { role, text } of stored) {
                    const key = `${role}:${text}`;
                    unmatched.set(key, (unmatched.get(key) ?? 0) + 1);
                  }
                  const holdsAll = thread.messages.every(({ role, text }) => {
                    const key = `${role}:${text}`;
                    const left = unmatched.get(key) ?? 0;
                    unmatched.set(key, left - 1);
                    return left > 0;
                  });
                  if (holdsAll) {
                    return thread.source === "antigravity"
                      ? yield* finishExisting()
                      : ("existing" as const);
                  }
                  if (seenOnlySource !== undefined) {
                    yield* recordImportedSource(threadId, seenOnlySource);
                  }
                  return "thread-diverged" as const;
                }
                if (stored.length > thread.messages.length) {
                  if (seenOnlySource !== undefined) {
                    yield* recordImportedSource(threadId, seenOnlySource);
                  }
                  return "thread-diverged" as const;
                }
                const events = [
                  ...(thread.omittedMessageCount > 0
                    ? [
                        historyTruncatedEvent({
                          threadId,
                          at: lockedThread.createdAt,
                          omittedMessageCount: thread.omittedMessageCount,
                        }),
                      ]
                    : []),
                  ...changed,
                ];
                // Import event ids name a message slot, and a slot's later revisions need their own.
                return yield* finishRefreshed(events, titleEvents);
              }),
            );
            if (current === "existing" && copied) {
              importedThreadIds.add(threadId);
            }
            return current;
          }

          const model = thread.model ?? DEFAULT_MODEL_BY_PROVIDER[driver] ?? DEFAULT_MODEL;
          const providerThreadId = idAllocator.derive.providerThread({
            driver,
            providerInstanceId: thread.providerInstanceId,
            nativeThreadId,
          });
          const createdAt = dateTime(thread.createdAt);
          const updatedAt = dateTime(thread.updatedAt);
          const appThread: OrchestrationV2AppThread = {
            createdBy: "system",
            creationSource: "server",
            id: threadId,
            projectId: input.projectId,
            title: thread.title.trim() === "" ? "Untitled thread" : thread.title,
            providerInstanceId: thread.providerInstanceId,
            modelSelection: { instanceId: thread.providerInstanceId, model },
            runtimeMode,
            interactionMode: DEFAULT_PROVIDER_INTERACTION_MODE,
            branch: outcome.worktree?.branch ?? null,
            worktreePath: outcome.worktree?.path ?? null,
            linkedPullRequest: null,
            branchPullRequest: null,
            activeProviderThreadId: providerThreadId,
            historyOrigin: "v1_import",
            lineage: {
              parentThreadId: null,
              relationshipToParent: null,
              rootThreadId: threadId,
            },
            forkedFrom: null,
            createdAt,
            updatedAt,
            archivedAt: null,
            settledOverride: "settled",
            settledAt: updatedAt,
            unsettledAt: null,
            snoozedUntil: null,
            snoozedAt: null,
            pinnedAt: null,
            pinOrderKey: null,
            activeOrderKey: null,
            lastVisitedAt: null,
            deletedAt: null,
          };
          const providerThread: OrchestrationV2ProviderThread = {
            id: providerThreadId,
            driver,
            providerInstanceId: thread.providerInstanceId,
            providerSessionId: null,
            appThreadId: threadId,
            ownerNodeId: null,
            nativeThreadRef: {
              driver,
              nativeId: nativeThreadId,
              strength: "strong",
            },
            nativeConversationHeadRef: null,
            // Antigravity ACP sessions are not loaded in the provider
            // until resumed; other sources resume by id as idle.
            status: thread.source === "antigravity" ? "not_loaded" : "idle",
            firstRunOrdinal: null,
            lastRunOrdinal: null,
            handoffIds: [],
            forkedFrom: null,
            pendingBackgroundTasks: [],
            createdAt,
            updatedAt,
          };

          const events: ReadonlyArray<OrchestrationV2DomainEvent> = [
            {
              id: EventId.make(`${IMPORT_EVENT_PREFIX}:thread:${threadId}:created`),
              type: "thread.created",
              threadId,
              providerInstanceId: thread.providerInstanceId,
              occurredAt: createdAt,
              payload: appThread,
            },
            ...(thread.omittedMessageCount > 0
              ? [
                  historyTruncatedEvent({
                    threadId,
                    at: createdAt,
                    omittedMessageCount: thread.omittedMessageCount,
                  }),
                ]
              : []),
            ...thread.messages.flatMap((message, index) =>
              messageEvents({ threadId, index, message }),
            ),
            {
              id: EventId.make(`${IMPORT_EVENT_PREFIX}:provider-thread:${providerThreadId}`),
              type: "provider-thread.updated",
              threadId,
              driver,
              providerInstanceId: thread.providerInstanceId,
              occurredAt: updatedAt,
              payload: providerThread,
            },
          ];
          // Hold the thread lock from creation through copy and runtime
          // writes, like refresh: dispatch takes it to create a run, so no
          // turn can advance the snapshot mid-install. Neither re-acquires it.
          const created = yield* threadCommands.withLock(
            threadId,
            Effect.gen(function* () {
              // A deleted thread comes back as its transcript alone. Finish
              // its purge, then create it again in the tombstone: clients
              // reload a thread whose replay holds a creation.
              let committed: ReadonlyArray<unknown> | null;
              if (Option.isSome(existing)) {
                yield* maintenance.purgeDeletedThread(threadId);
                // The purge leaves a thread that a live fork still
                // shows or that queued teardown still reads; its title
                // marks one that ran. That teardown works by thread
                // id, so it must not find the thread restored.
                const kept = yield* orchestrator.getThreadRecords(threadId, []);
                if (
                  kept.thread.deletedAt === null ||
                  kept.thread.title !== ProjectionMaintenance.DELETED_THREAD_TITLE
                ) {
                  committed = null;
                } else {
                  // The tombstone keeps the first import's creation
                  // event, and its id with it.
                  committed = yield* eventSink.write({
                    unlessNativeThreadOwned: providerThread,
                    events: yield* Effect.forEach(events, (event) =>
                      Effect.map(idAllocator.allocate.event({ threadId }), (id) => ({
                        ...event,
                        id,
                      })),
                    ),
                  });
                }
              } else {
                committed = yield* eventSink.write({
                  unlessNativeThreadOwned: providerThread,
                  events,
                });
              }
              if (committed === null) return "thread-deleting" as const;
              if (committed.length === 0) return "existing" as const;
              copied = (yield* copyAntigravityState(false)) !== "retry";
              yield* persistRuntime;
              if (copied) {
                yield* recordImportedSource(threadId, source);
              }
              return "imported" as const;
            }),
          );
          return created;
        }).pipe(
          Effect.catch((cause) =>
            Effect.logWarning("Could not import an agent session", {
              provider: outcome.thread.source,
              sessionId: outcome.thread.providerSessionId,
              cause,
            }).pipe(Effect.as("failed" as const)),
          ),
        );
        if (imported === "imported") {
          if (copied) importedThreadIds.add(threadId);
          importedCount += 1;
        } else if (imported !== "existing") {
          skip(imported);
        }
      }),
    );
    if (skippedCount > 0) {
      yield* Effect.logWarning("Skipped agent sessions during import", {
        projectId: input.projectId,
        skipped: Object.fromEntries(skipped),
      });
    }

    return { importedCount, skippedCount } satisfies AgentSessionImportResult;
  });

  /**
   * Loading a native session replays its history only into the adapter's own
   * snapshot, so copy that snapshot into the thread as run-less history. The
   * `v1_import` origin keeps it in forks and marks the import done, so a call
   * after a failed read repairs the thread and any later call does nothing.
   */
  const importNativeHistory = Effect.fn("importNativeHistoryV2")(function* (input: {
    readonly threadId: ThreadId;
    readonly workspaceRoot: string;
  }) {
    const pendingThread = Effect.map(
      orchestrator.getThreadRecords(input.threadId, ["providerThreads", "runs"]),
      (records) =>
        records.thread.deletedAt === null &&
        isNativeHistoryPending({
          historyOrigin: records.thread.historyOrigin,
          hasRun: records.runs.length > 0,
        })
          ? records
          : null,
    );
    // Thread commands write whole thread rows, so hold their lock from the
    // re-read through the write to keep both this marker and their changes.
    const commit = (messages: ReadonlyArray<ImportedHistory.ImportedHistoryMessage>) =>
      threadCommands.withLock(
        input.threadId,
        Effect.gen(function* () {
          const current = yield* pendingThread;
          if (current === null) return 0;
          yield* eventSink.write({
            events: [
              ...messages.flatMap((message, index) =>
                messageEvents({ threadId: input.threadId, index, message }),
              ),
              {
                id: EventId.make(`${IMPORT_EVENT_PREFIX}:thread:${input.threadId}:native-history`),
                type: "thread.metadata-updated",
                threadId: input.threadId,
                providerInstanceId: current.thread.providerInstanceId,
                occurredAt: yield* DateTime.now,
                payload: { ...current.thread, historyOrigin: "v1_import" },
              },
            ],
          });
          return messages.length;
        }),
      );
    const records = yield* pendingThread;
    if (records === null) return 0;
    const { thread, providerThreads } = records;
    const providerThread = providerThreads.find(
      (candidate) => candidate.appThreadId === input.threadId && candidate.nativeThreadRef !== null,
    );
    const nativeThreadId = providerThread?.nativeThreadRef?.nativeId;
    if (providerThread === undefined || nativeThreadId == null) return 0;
    const providerSessionId = yield* idAllocator.allocate.providerSession({
      providerInstanceId: providerThread.providerInstanceId,
      threadId: input.threadId,
    });
    // The registry admits this open against sign-in changes, like any other open.
    const adapter = yield* registry.get(thread.modelSelection.instanceId);
    const snapshot = yield* adapter
      .openSession({
        threadId: input.threadId,
        providerSessionId,
        modelSelection: thread.modelSelection,
        runtimePolicy: {
          runtimeMode: thread.runtimeMode,
          interactionMode: thread.interactionMode,
          cwd: thread.worktreePath ?? input.workspaceRoot,
        },
        initialNativeThreadId: nativeThreadId,
        ...(providerThread.nativeMetadata?.itemIdentityVersion === undefined
          ? {}
          : {
              initialProviderItemIdentityVersion: providerThread.nativeMetadata.itemIdentityVersion,
            }),
      })
      .pipe(
        Effect.flatMap((session) => session.readThreadSnapshot({ providerThread })),
        Effect.timeout(NATIVE_HISTORY_READ_TIMEOUT),
        Effect.scoped,
      );
    const reasoningIds = new Set(snapshot.reasoningMessageIds);
    const messages = snapshot.messages.flatMap((message) =>
      (message.role === "user" || message.role === "assistant") && message.text.trim() !== ""
        ? [
            {
              role: reasoningIds.has(message.id) ? ("reasoning" as const) : message.role,
              text: message.text,
              createdAt: DateTime.formatIso(message.createdAt),
            },
          ]
        : [],
    );
    // Loading the session can take a while, and the thread is usable meanwhile.
    return yield* commit(messages);
  });

  return { importRecentAgentThreads, importNativeHistory };
});

type AgentSessionImporterShape = Effect.Success<typeof make>;

export class AgentSessionImporter extends Context.Service<
  AgentSessionImporter,
  AgentSessionImporterShape
>()("t3/project/AgentSessionImporter") {}

export const layer = Layer.effect(AgentSessionImporter, make);
