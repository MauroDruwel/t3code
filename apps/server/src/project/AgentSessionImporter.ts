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
import * as ImportedHistory from "../orchestration-v2/importedHistory.ts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import {
  AntigravitySessionImportError,
  importAntigravitySessionState,
} from "../provider/acp/AntigravitySessionImport.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ProjectService from "./ProjectService.ts";

const IMPORT_EVENT_PREFIX = "agent-session-import:v2";
const isAntigravitySessionImportError = Schema.is(AntigravitySessionImportError);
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

// ACP history is read under the session-mutation lock and an agent may never answer
// resume/initialize; longer than session/load's deadline.
const NATIVE_HISTORY_READ_TIMEOUT = "2 minutes";

/** Whether a native-bound thread still lacks its history; after a turn runs it can no longer be
 * imported run-less. */
export function isNativeHistoryPending(input: {
  readonly historyOrigin: OrchestrationV2AppThread["historyOrigin"];
  readonly hasRun: boolean;
}): boolean {
  return input.historyOrigin !== "v1_import" && !input.hasRun;
}

function dateTime(value: string): DateTime.Utc {
  return DateTime.makeUnsafe(value);
}

const importedTitle = (title: string) => (title.trim() === "" ? "Untitled thread" : title);
const scanError =
  (operation: "read-projects" | "read-settings") =>
  <E>(cause: E) =>
    new AgentSessionScanError({ operation, cause });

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

const historyTruncatedEvents = (input: Parameters<typeof historyTruncatedEvent>[0]) =>
  input.omittedMessageCount > 0 ? [historyTruncatedEvent(input)] : [];

const make = Effect.gen(function* () {
  const scanner = yield* AgentSessionScanner.AgentSessionScanner;
  const serverConfig = yield* ServerConfig.ServerConfig;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projects = yield* ProjectService.ProjectService;
  const eventSink = yield* EventSink.EventSinkV2;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const runtimes = yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository;
  const registry = yield* ProviderAdapterRegistry.ProviderAdapterRegistryV2;
  const threadCommands = yield* ThreadCommandExecutor.ThreadCommandExecutor;
  const maintenance = yield* ProjectionMaintenance.ProjectionMaintenanceV2;
  const settingsService = yield* ServerSettings.ServerSettingsService;
  const ceiling = settingsService.managedPolicy?.limits?.maxRuntimeMode;
  const importRecentAgentThreads = Effect.fn("importRecentAgentThreadsV2")(function* (
    input: AgentSessionImportInput,
  ) {
    const project = yield* projects.getById(input.projectId).pipe(
      Effect.mapError(scanError("read-projects")),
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
    // Full access, except under a policy ceiling: then the project default, which the policy keeps
    // under it.
    const runtimeMode =
      ceiling === undefined
        ? DEFAULT_RUNTIME_MODE
        : yield* settingsService.getSettings.pipe(
            Effect.mapError(scanError("read-settings")),
            Effect.map((settings) => {
              const mode = resolveProjectSettings(settings, input.projectId, project).settings
                .defaultRuntimeMode;
              return isRuntimeModeAbove(mode, ceiling) ? ceiling : mode;
            }),
          );
    const runtimeRows = yield* runtimes.list().pipe(Effect.mapError(scanError("read-projects")));
    // The thread's project owns its transcripts (worktree imports record the worktree cwd); deleted
    // threads' transcripts are rescanned.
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
        .pipe(Effect.mapError(scanError("read-projects")));
      for (const { threadId, sources } of batch) {
        if (threads[threadId]?.projectId === input.projectId) {
          for (const source of sources) completedSources.push(source);
        }
      }
    }
    // Most recent imported title per session (sources append in import order); refresh may only
    // replace it, else it is a manual rename.
    const previousTitles = new Map<string, string>();
    for (const source of completedSources) {
      if (source.title === undefined) continue;
      const key = `${source.providerInstanceId}\0${source.providerSessionId}`;
      previousTitles.set(key, importedTitle(source.title));
    }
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
          `import:${source.providerInstanceId}:${source.providerSessionId}`,
        );
        if (outcome._tag === "AlreadyImported") {
          importedThreadIds.add(threadId);
          return;
        }
        if (outcome._tag === "Duplicate") {
          if (importedThreadIds.has(threadId)) {
            yield* runtimes.recordImportedTranscript({ threadId, source }).pipe(Effect.ignore);
          }
          return;
        }

        // Only a settled copy lets a later Duplicate record too; a retryable failure stays
        // unrecorded on every copy so it retries.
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
          // Pi resumes by file path (UUID only names the thread); Antigravity resume uses the
          // lowercased id it installs under. Other ids are exact.
          const nativeThreadId =
            thread.source === "pi"
              ? source.filePath
              : thread.source === "antigravity"
                ? (thread.nativeSessionId ?? thread.providerSessionId).toLowerCase()
                : (thread.nativeSessionId ?? thread.providerSessionId);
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
          const recordImported = runtimes.recordImportedTranscript({ threadId, source });
          const allocateEvents = (events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
            Effect.forEach(events, (event) =>
              Effect.map(idAllocator.allocate.event({ threadId }), (id) => ({ ...event, id })),
            );
          // False = retry later, leave unrecorded. Deterministic refusals record as history only.
          const copyAntigravityState = (refreshExisting: boolean) =>
            thread.source !== "antigravity"
              ? Effect.succeed(true)
              : importAntigravitySessionState({
                  stateDir: serverConfig.stateDir,
                  providerInstanceId: thread.providerInstanceId,
                  conversationId: thread.nativeSessionId ?? thread.providerSessionId,
                  sourceFilePath: source.filePath,
                  sourceFilePaths: thread.nativeStateSourceFilePaths,
                  destinationCwd: outcome.worktree?.path ?? project.workspaceRoot,
                  refreshExisting,
                }).pipe(
                  Effect.catch((cause) =>
                    Effect.logWarning(
                      "Could not copy Antigravity session state for native resume; imported history only.",
                      {
                        providerInstanceId: thread.providerInstanceId,
                        sessionId: thread.providerSessionId,
                        cause,
                      },
                    ).pipe(Effect.as(isAntigravitySessionImportError(cause) && !cause.retryable)),
                  ),
                );
          const existing = yield* Effect.option(orchestrator.getThreadRecords(threadId, []));
          if (Option.isSome(existing)) {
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
            // Hold the thread lock from the no-runs decision through refresh/writes: dispatch takes
            // it, so no turn advances the snapshot mid-refresh.
            const current = yield* threadCommands.withLock(
              threadId,
              Effect.gen(function* () {
                const finishExisting = Effect.fn("finishExisting")(function* () {
                  // Already recorded or runs advanced native state: no copy pending, duplicates may
                  // record.
                  copied = true;
                  yield* persistRuntime;
                  yield* recordImported;
                  return "existing" as const;
                });
                const finishRefreshed = Effect.fn("finishRefreshed")(function* () {
                  // No runs: refresh snapshot with history; record only once it matches.
                  copied = yield* copyAntigravityState(true);
                  yield* persistRuntime;
                  if (copied) yield* recordImported;
                  return "existing" as const;
                });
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
                // Source rename refreshes the title only while it still carries the previous
                // import's title and no run ran; manual renames survive.
                const title = importedTitle(thread.title);
                const titleEvents: ReadonlyArray<OrchestrationV2DomainEvent> =
                  runs.length === 0 &&
                  lockedThread.title !== title &&
                  previousTitles.get(
                    `${source.providerInstanceId}\0${source.providerSessionId}`,
                  ) === lockedThread.title
                    ? [
                        {
                          id: EventId.make(
                            `${IMPORT_EVENT_PREFIX}:thread:${threadId}:title-refresh`,
                          ),
                          type: "thread.metadata-updated",
                          threadId,
                          providerInstanceId: thread.providerInstanceId,
                          occurredAt: yield* DateTime.now,
                          payload: { ...lockedThread, title },
                        },
                      ]
                    : [];
                const writeAllocated = Effect.fnUntraced(function* (
                  events: ReadonlyArray<OrchestrationV2DomainEvent>,
                ) {
                  yield* eventSink.write({ events: yield* allocateEvents(events) });
                });
                if (changed.length === 0 && stored.length === thread.messages.length) {
                  if (titleEvents.length > 0) yield* writeAllocated(titleEvents);
                  // Exact transcript identity: a retryably failed refresh stays unrecorded and
                  // retries; title-only changes never recopy.
                  const recorded = completedSources.some(
                    (completed) =>
                      completed.provider === thread.source &&
                      completed.providerInstanceId === source.providerInstanceId &&
                      completed.providerSessionId === source.providerSessionId &&
                      AgentSessionScanner.sameTranscriptIdentity(completed, source),
                  );
                  return yield* runs.length > 0 || recorded ? finishExisting() : finishRefreshed();
                }
                if (runs.length > 0) {
                  // Local turns shift positions vs the capped window, so match by content; only
                  // missing messages count as skipped.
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
                  return holdsAll ? yield* finishExisting() : ("thread-diverged" as const);
                }
                if (stored.length > thread.messages.length) return "thread-diverged" as const;
                const events = [
                  ...titleEvents,
                  ...historyTruncatedEvents({
                    threadId,
                    at: lockedThread.createdAt,
                    omittedMessageCount: thread.omittedMessageCount,
                  }),
                  ...changed,
                ];
                // Import event ids name a message slot, and a slot's later revisions need their own.
                yield* writeAllocated(events);
                return yield* finishRefreshed();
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
            title: importedTitle(thread.title),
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
            ...historyTruncatedEvents({
              threadId,
              at: createdAt,
              omittedMessageCount: thread.omittedMessageCount,
            }),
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
          // Hold the thread lock from creation through copy/writes, like refresh, so no turn
          // advances the snapshot mid-install.
          const created = yield* threadCommands.withLock(
            threadId,
            Effect.gen(function* () {
              // Deleted thread returns as transcript alone: finish purge, recreate in tombstone so
              // clients reload on the creation replay.
              let committed: ReadonlyArray<unknown> | null;
              if (Option.isSome(existing)) {
                yield* maintenance.purgeDeletedThread(threadId);
                // Purge may leave a thread a live fork/teardown still reads (title marks one that
                // ran); teardown by id must not find it restored.
                const kept = yield* orchestrator.getThreadRecords(threadId, []);
                if (
                  kept.thread.deletedAt === null ||
                  kept.thread.title !== ProjectionMaintenance.DELETED_THREAD_TITLE
                ) {
                  committed = null;
                } else {
                  // Tombstone keeps the first import's creation event and id.
                  committed = yield* eventSink.write({
                    unlessNativeThreadOwned: providerThread,
                    events: yield* allocateEvents(events),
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
              copied = yield* copyAntigravityState(false);
              yield* persistRuntime;
              if (copied) yield* recordImported;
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

  /** Native load replays only into the adapter snapshot; copy it in as run-less history. `v1_import`
   * keeps it in forks, marks done, and lets a failed read be repaired by a later call. */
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
    // Thread commands write whole rows: hold their lock from re-read through write to keep marker
    // and their changes.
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
