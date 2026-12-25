import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeSqlite from "node:sqlite";
import * as NodeURL from "node:url";
import { expect, it } from "@effect/vitest";
import type { AgentSessionSource } from "@t3tools/contracts/agentSessions";
import type { ApplicationStoredEvent } from "@t3tools/contracts/applicationEvent";
import {
  CommandId,
  EventId,
  ProjectId,
  MessageId,
  RunId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2DomainEvent,
  OrchestrationV2ProviderThread,
} from "@t3tools/contracts/orchestrationV2";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { ServerSettingsError } from "@t3tools/contracts/settings";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as AcpRegistryRuntimeCoordinator from "@t3tools/provider-acp-registry/server/AcpRegistryRuntimeCoordinator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import * as ServerConfig from "../config.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as EventStore from "../orchestration-v2/EventStore.ts";
import * as LegacyV1ThreadImporter from "../orchestration-v2/legacy/LegacyV1ThreadImporter.ts";
import * as ProjectionMaintenance from "../orchestration-v2/ProjectionMaintenance.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadCommandExecutor from "../orchestration-v2/ThreadCommandExecutor.ts";
import * as ThreadViewers from "../orchestration-v2/ThreadViewers.ts";
import * as TurnItemPositionStore from "../orchestration-v2/TurnItemPositionStore.ts";
import { CLAUDE_MODEL_SELECTION, CODEX_MODEL_SELECTION } from "../../testkit/fixtures/shared.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ProviderSessionRuntime from "../persistence/ProviderSessionRuntime.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ImportedHistory from "../orchestration-v2/importedHistory.ts";
import { resolveAntigravityInstanceDirectories } from "../provider/antigravityAuthSupport.ts";
import { importAntigravitySessionState } from "../provider/acp/AntigravitySessionImport.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ProjectEnrichmentService from "./ProjectEnrichmentService.ts";
import * as ProjectFaviconResolver from "./ProjectFaviconResolver.ts";
import * as ProjectService from "./ProjectService.ts";
import * as RepositoryIdentityResolver from "./RepositoryIdentityResolver.ts";
import * as T3ProjectFileLoader from "./T3ProjectFileLoader.ts";

const projectId = ProjectId.make("agent-session-import-project");
const timestamp = "2026-09-01T10:00:00.000Z";
const now = DateTime.makeUnsafe(timestamp);
const stores = Layer.mergeAll(
  EventStore.layer,
  ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layerDigest)),
).pipe(Layer.provideMerge(SqlitePersistence.layerMemory));
const persistence = Layer.mergeAll(
  Layer.mergeAll(
    stores,
    EventSink.layer.pipe(Layer.provide(stores)),
    ProviderSessionRuntime.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
    IdAllocator.layer,
    ProjectionMaintenance.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
  ).pipe(Layer.provideMerge(NodeCrypto.layerSecureRandom)),
  NodeServices.layer,
  NodeCrypto.layerDigest,
);

function candidate(
  modelSelection: typeof CODEX_MODEL_SELECTION,
  providerSessionId: string,
  provider: AgentSessionSource = "codex",
) {
  const providerInstanceId = modelSelection.instanceId;
  return {
    _tag: "Importable" as const,
    source: {
      provider,
      providerInstanceId,
      providerSessionId,
      filePath: `/tmp/${providerInstanceId}/${providerSessionId}.jsonl`,
      size: 100,
      mtimeMs: 2,
      device: 3,
      inode: 4,
      birthtimeMs: 1,
      ...(provider === "antigravity" ? { title: "Imported thread" } : {}),
    },
    thread: {
      source: provider,
      providerInstanceId,
      providerSessionId,
      title: "Imported thread",
      model: modelSelection.model,
      createdAt: timestamp,
      updatedAt: timestamp,
      omittedMessageCount: 0,
      messages: [
        { role: "user" as const, text: "Fix it", createdAt: timestamp },
        { role: "assistant" as const, text: "Fixed", createdAt: timestamp },
      ],
    },
    worktree: null as { path: string; branch: string | null } | null,
  } satisfies AgentSessionScanner.AgentSessionRecentThread;
}

const PI_MODEL_SELECTION = { instanceId: ProviderInstanceId.make("pi"), model: "default" };

// Pi threads are owned by their session file path, not the session UUID.
const nativeId = ({ source }: ReturnType<typeof candidate>) =>
  source.provider === "pi" ? source.filePath : source.providerSessionId;

function importId(source: ReturnType<typeof candidate>) {
  return ThreadId.make(
    `import:${source.source.providerInstanceId}:${source.source.providerSessionId}`,
  );
}

const seedOwner = Effect.fn(function* (
  source: ReturnType<typeof candidate>,
  lifecycle: "active" | "archived" | "deleted" = "active",
) {
  const sink = yield* EventSink.EventSinkV2;
  const ids = yield* IdAllocator.IdAllocatorV2;
  const { providerInstanceId, providerSessionId, provider } = source.source;
  const nativeThreadId = nativeId(source);
  const threadId = ThreadId.make(`owner:${providerInstanceId}:${providerSessionId}`);
  const driver = ProviderDriverKind.make(provider);
  const providerThread: OrchestrationV2ProviderThread = {
    id: ids.derive.providerThread({ driver, nativeThreadId }),
    driver,
    providerInstanceId,
    providerSessionId: null,
    appThreadId: threadId,
    ownerNodeId: null,
    nativeThreadRef: { driver, nativeId: nativeThreadId, strength: "strong" },
    nativeConversationHeadRef: null,
    status: "idle",
    firstRunOrdinal: 1,
    lastRunOrdinal: 1,
    handoffIds: [],
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
  };
  const thread: OrchestrationV2AppThread = {
    createdBy: "user",
    creationSource: "web",
    id: threadId,
    projectId,
    title: "Native thread",
    providerInstanceId,
    modelSelection: { instanceId: providerInstanceId, model: source.thread.model },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: providerThread.id,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    forkedFrom: null,
    createdAt: now,
    updatedAt: now,
    archivedAt: lifecycle === "archived" ? now : null,
    deletedAt: lifecycle === "deleted" ? now : null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
  };
  yield* sink.write({
    events: [
      {
        id: EventId.make(`${threadId}:created`),
        type: "thread.created",
        threadId,
        occurredAt: now,
        payload: thread,
      },
      {
        id: EventId.make(`${threadId}:provider`),
        type: "provider-thread.updated",
        threadId,
        occurredAt: now,
        payload: providerThread,
      },
    ],
  });
  return threadId;
});

const makeSnapshotRuntime = (
  input: ProviderAdapter.ProviderAdapterOpenSessionInput,
  readThreadSnapshot: ProviderAdapter.ProviderAdapterSessionRuntime["readThreadSnapshot"],
): ProviderAdapter.ProviderAdapterSessionRuntime => ({
  instanceId: CODEX_MODEL_SELECTION.instanceId,
  driver: ProviderDriverKind.make("codex"),
  providerSessionId: input.providerSessionId,
  providerSession: {
    id: input.providerSessionId,
    driver: ProviderDriverKind.make("codex"),
    providerInstanceId: CODEX_MODEL_SELECTION.instanceId,
    status: "ready",
    cwd: input.runtimePolicy.cwd ?? "/workspace/project",
    model: CODEX_MODEL_SELECTION.model,
    capabilities: CodexProviderCapabilities,
    createdAt: now,
    updatedAt: now,
    lastError: null,
  },
  events: Stream.empty,
  ensureThread: () => Effect.die("unused in AgentSessionImporter tests"),
  resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
  startTurn: () => Effect.die("unused in AgentSessionImporter tests"),
  steerTurn: () => Effect.die("unused in AgentSessionImporter tests"),
  interruptTurn: () => Effect.die("unused in AgentSessionImporter tests"),
  respondToRuntimeRequest: () => Effect.die("unused in AgentSessionImporter tests"),
  readThreadSnapshot,
  rollbackThread: () => Effect.die("unused in AgentSessionImporter tests"),
  forkThread: () => Effect.die("unused in AgentSessionImporter tests"),
});

const makeSnapshotAdapter = (
  openSession: ProviderAdapter.ProviderAdapter["Service"]["openSession"],
): ProviderAdapter.ProviderAdapter["Service"] => ({
  instanceId: CODEX_MODEL_SELECTION.instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession,
});

const makeImporter = Effect.fn(function* (
  candidates: ReadonlyArray<AgentSessionScanner.AgentSessionRecentThread>,
  beforeTransaction: Effect.Effect<void> = Effect.void,
  getAdapter?: ProviderAdapterRegistry.ProviderAdapterRegistryV2Shape["get"],
  threadCommands?: ThreadCommandExecutor.ThreadCommandExecutor["Service"],
  settings: Layer.Layer<
    ServerSettings.ServerSettingsService,
    ServerSettingsError
  > = ServerSettings.layerTest(),
  options: {
    readonly workspaceRoot?: string;
    readonly realScanner?: boolean;
    readonly seedProject?: boolean;
    readonly baseDir?: string;
  } = {},
) {
  const workspaceRoot = options.workspaceRoot ?? "/workspace/project";
  const sql = yield* SqlClient.SqlClient;
  const events = yield* EventStore.EventStoreV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const published: Array<ApplicationStoredEvent> = [];
  const layerDatabase = Layer.succeed(SqlClient.SqlClient, sql);
  const layerNode = Layer.mergeAll(NodeServices.layer, NodeCrypto.layer);
  const layerWorkspacePaths = WorkspacePaths.layer.pipe(Layer.provide(NodeServices.layer));
  const configuredLayer = ServerConfig.layerTest(
    workspaceRoot,
    options.baseDir ?? { prefix: "t3-agent-importer-" },
  ).pipe(Layer.provide(layerNode));
  const layerProjectStore = ProjectStore.layer.pipe(Layer.provide(layerDatabase));
  const layerSeedProject =
    options.seedProject === false
      ? Layer.empty
      : Layer.effectDiscard(
          Effect.gen(function* () {
            const store = yield* ProjectStore.ProjectStoreV2;
            yield* store.apply({
              type: "project.created",
              eventId: EventId.make(`seed:project:${projectId}`),
              sequence: 1,
              aggregateKind: "project",
              aggregateId: projectId,
              occurredAt: timestamp,
              commandId: null,
              causationEventId: null,
              correlationId: null,
              metadata: {},
              payload: {
                projectId,
                title: "Project",
                workspaceRoot,
                defaultModelSelection: null,
                scripts: [],
                createdAt: timestamp,
                updatedAt: timestamp,
              },
            });
          }),
        ).pipe(Layer.provide(layerProjectStore));
  const baseSinkLayer = Layer.fresh(EventSink.layerFromStores).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerDatabase,
        layerProjectStore,
        CommandReceiptStore.layer.pipe(
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(layerDatabase),
        ),
        EffectOutbox.layer.pipe(Layer.provide(layerDatabase)),
        TurnItemPositionStore.layer.pipe(Layer.provide(layerDatabase)),
        ThreadViewers.layer,
        Layer.succeed(ProjectionStore.ProjectionStoreV2, projections),
        Layer.succeed(EventStore.EventStoreV2, {
          ...events,
          publishCommitted: (batch) =>
            events.publishCommitted(batch).pipe(
              Effect.tap(() =>
                Effect.sync(() => {
                  published.push(...batch);
                }),
              ),
            ),
        }),
      ),
    ),
  );
  const sinkLayer = Layer.effect(
    EventSink.EventSinkV2,
    Effect.map(EventSink.EventSinkV2, (sink) => ({
      ...sink,
      write: (input) => beforeTransaction.pipe(Effect.andThen(sink.write(input))),
    })),
  ).pipe(Layer.provide(baseSinkLayer));
  const layerProjectService = ProjectService.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        layerProjectStore,
        layerSeedProject,
        Layer.succeed(ProjectionStore.ProjectionStoreV2, projections),
        baseSinkLayer,
        Layer.succeed(IdAllocator.IdAllocatorV2, yield* IdAllocator.IdAllocatorV2),
        LegacyV1ThreadImporter.layer.pipe(Layer.provide(baseSinkLayer)),
        configuredLayer,
        settings,
        ProjectEnrichmentService.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              Layer.succeed(RepositoryIdentityResolver.RepositoryIdentityResolver, {
                resolve: () => Effect.succeed(null),
              }),
              ProjectFaviconResolver.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(
                    layerWorkspacePaths,
                    T3ProjectFileLoader.layer.pipe(Layer.provide(NodeServices.layer)),
                    NodeServices.layer,
                  ),
                ),
              ),
            ),
          ),
        ),
      ).pipe(
        Layer.provideMerge(layerDatabase),
        Layer.provideMerge(layerWorkspacePaths),
        Layer.provideMerge(layerNode),
      ),
    ),
  );
  const projects = Context.get(
    yield* Layer.build(layerProjectService),
    ProjectService.ProjectService,
  );
  const scanner = options.realScanner
    ? Context.get(
        yield* Layer.build(
          AgentSessionScanner.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                settings,
                configuredLayer,
                layerProjectStore,
                Layer.succeed(
                  ProviderSessionRuntime.ProviderSessionRuntimeRepository,
                  yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository,
                ),
                NodeServices.layer,
              ),
            ),
          ),
        ),
        AgentSessionScanner.AgentSessionScanner,
      )
    : AgentSessionScanner.AgentSessionScanner.of({
        scan: Effect.die("unused in AgentSessionImporter tests"),
        recentThreads: () => Stream.fromIterable(candidates),
      });
  const layerAdapterRegistry =
    getAdapter === undefined
      ? ProviderAdapterRegistry.layerFromAdapters([])
      : Layer.succeed(
          ProviderAdapterRegistry.ProviderAdapterRegistryV2,
          ProviderAdapterRegistry.ProviderAdapterRegistryV2.of({
            get: getAdapter,
            list: () => Effect.succeed([]),
          }),
        );
  const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "agent-session-importer" },
    layerAdapterRegistry,
    { databaseLayer: layerDatabase, runEffectWorker: false },
  );
  const context = yield* Layer.build(
    AgentSessionImporter.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          layerOrchestrator,
          configuredLayer,
          Layer.succeed(ProjectService.ProjectService, projects),
          layerAdapterRegistry,
          sinkLayer,
          Layer.succeed(EventStore.EventStoreV2, events),
          settings,
          Layer.succeed(IdAllocator.IdAllocatorV2, yield* IdAllocator.IdAllocatorV2),
          Layer.succeed(
            ProjectionMaintenance.ProjectionMaintenanceV2,
            yield* ProjectionMaintenance.ProjectionMaintenanceV2,
          ),
          Layer.succeed(
            ProviderSessionRuntime.ProviderSessionRuntimeRepository,
            yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository,
          ),
          Layer.succeed(AgentSessionScanner.AgentSessionScanner, scanner),
          Layer.succeed(
            ThreadCommandExecutor.ThreadCommandExecutor,
            threadCommands ?? (yield* ThreadCommandExecutor.make),
          ),
        ),
      ),
    ),
  );
  const importer = Context.get(context, AgentSessionImporter.AgentSessionImporter);
  return {
    run: importer.importRecentAgentThreads({ projectId }),
    importNativeHistory: importer.importNativeHistory,
    published,
    scan: scanner.scan,
    projects,
  };
});

const runtimeOf = Effect.fn(function* (threadId: ThreadId) {
  const runtimes = yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository;
  return (yield* runtimes.list()).find((runtime) => runtime.threadId === threadId);
});

it.effect(
  "ignores owned sessions, including archived and deleted threads, but imports other instances and unowned sessions",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const events = yield* EventStore.EventStoreV2;
      const active = candidate(CODEX_MODEL_SELECTION, "active");
      const archived = candidate(
        CLAUDE_MODEL_SELECTION,
        "020e7f00-dce6-406b-8ec6-ed90498945d6",
        "claudeAgent",
      );
      const deleted = candidate(CODEX_MODEL_SELECTION, "deleted");
      const ownedPi = candidate(PI_MODEL_SELECTION, "owned-pi", "pi");
      const owners = [
        yield* seedOwner(active),
        yield* seedOwner(archived, "archived"),
        yield* seedOwner(deleted, "deleted"),
        yield* seedOwner(ownedPi),
      ];
      const before = yield* Effect.forEach(owners, (id) =>
        projections.getThreadRecords(id, ["providerThreads"]),
      );
      const otherInstance = candidate(
        { ...CLAUDE_MODEL_SELECTION, instanceId: ProviderInstanceId.make("claude-other") },
        archived.source.providerSessionId,
        "claudeAgent",
      );
      const unowned = candidate(CODEX_MODEL_SELECTION, "unowned");
      unowned.thread.omittedMessageCount = 1;
      unowned.worktree = { path: "/workspace/project/.claude/worktrees/feat ", branch: "feat" };
      const unownedPi = candidate(PI_MODEL_SELECTION, "unowned-pi", "pi");
      const importer = yield* makeImporter([
        active,
        archived,
        deleted,
        ownedPi,
        otherInstance,
        unowned,
        unownedPi,
      ]);

      expect(yield* importer.run).toEqual({ importedCount: 3, skippedCount: 0 });
      for (const source of [active, archived, deleted, ownedPi]) {
        const threadId = importId(source);
        expect(yield* Effect.option(projections.getThread(threadId))).toEqual(Option.none());
        expect(yield* events.read({ threadId }).pipe(Stream.runCollect)).toEqual([]);
        expect(yield* runtimeOf(threadId)).toBeUndefined();
      }
      expect(
        yield* Effect.forEach(owners, (id) =>
          projections.getThreadRecords(id, ["providerThreads"]),
        ),
      ).toEqual(before);
      expect(
        new Set(
          importer.published.flatMap((stored) =>
            "event" in stored ? [stored.event.threadId] : [],
          ),
        ),
      ).toEqual(new Set([importId(otherInstance), importId(unowned), importId(unownedPi)]));
      for (const source of [otherInstance, unowned, unownedPi]) {
        const threadId = importId(source);
        const records = yield* projections.getThreadRecords(threadId, [
          "messages",
          "turnItems",
          "providerThreads",
        ]);
        expect(records.messages.map((message) => message.text)).toEqual(["Fix it", "Fixed"]);
        const notices = records.turnItems.filter((item) => item.type === "system_notice");
        if (source === unowned) {
          expect(records.turnItems[0]).toBe(notices[0]);
          expect(notices).toMatchObject([
            {
              ordinal: 1,
              runId: null,
              message: expect.stringContaining("1 earlier message was not imported"),
            },
          ]);
        } else {
          expect(notices).toEqual([]);
        }
        expect(records.thread.historyOrigin).toBe("v1_import");
        expect(records.thread.worktreePath).toBe(source.worktree?.path ?? null);
        expect(records.thread.branch).toBe(source.worktree?.branch ?? null);
        expect(records.thread.activeProviderThreadId).toBe(records.providerThreads[0]?.id);
        expect(records.providerThreads[0]?.nativeThreadRef?.nativeId).toBe(nativeId(source));
        expect(yield* runtimeOf(threadId)).toMatchObject({
          providerInstanceId: source.source.providerInstanceId,
          resumeCursor:
            source.source.provider === "claudeAgent"
              ? { threadId, resume: source.source.providerSessionId }
              : { threadId: nativeId(source) },
          runtimePayload: {
            cwd: source.worktree?.path ?? "/workspace/project",
            importedTranscripts: [source.source],
          },
        });
      }
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "retries failed commits and runtime persistence without replaying committed history",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const events = yield* EventStore.EventStoreV2;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const runtimes = yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository;
      const source = candidate(CODEX_MODEL_SELECTION, "retry");
      const threadId = importId(source);
      const importer = yield* makeImporter([source]);
      yield* sql`CREATE TEMP TRIGGER fail_import BEFORE INSERT ON orchestration_events WHEN NEW.event_type = 'message.updated' BEGIN SELECT RAISE(ABORT, 'test publication failure'); END`;
      expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 1 });
      expect(yield* events.read({ threadId }).pipe(Stream.runCollect)).toEqual([]);
      expect(yield* Effect.option(projections.getThread(threadId))).toEqual(Option.none());
      expect(yield* runtimes.list()).toEqual([]);
      expect(importer.published).toEqual([]);
      yield* sql`DROP TRIGGER fail_import`;

      yield* sql`CREATE TEMP TRIGGER fail_runtime BEFORE INSERT ON provider_session_runtime BEGIN SELECT RAISE(ABORT, 'test runtime failure'); END`;
      expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 1 });
      const committed = yield* events.read({ threadId }).pipe(Stream.runCollect);
      expect(committed).toHaveLength(6);
      expect(importer.published).toHaveLength(6);
      expect(yield* runtimes.list()).toEqual([]);
      yield* sql`DROP TRIGGER fail_runtime`;

      expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 0 });
      expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 0 });
      expect(yield* events.read({ threadId }).pipe(Stream.runCollect)).toEqual(committed);
      expect(importer.published).toHaveLength(6);
      expect(
        (yield* projections.getThreadRecords(threadId, ["messages"])).messages.map(
          (message) => message.text,
        ),
      ).toEqual(["Fix it", "Fixed"]);
      expect(yield* runtimeOf(threadId)).toMatchObject({
        providerInstanceId: source.source.providerInstanceId,
        resumeCursor: { threadId: source.source.providerSessionId },
        runtimePayload: { importedTranscripts: [source.source] },
      });
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("counts only new threads when re-importing cached and recovered transcripts", () =>
  Effect.gen(function* () {
    const events = yield* EventStore.EventStoreV2;
    const cached = candidate(
      CLAUDE_MODEL_SELECTION,
      "020e7f00-dce6-406b-8ec6-ed90498945d6",
      "claudeAgent",
    );
    const recovered = candidate(CODEX_MODEL_SELECTION, "recovered");
    const initial = yield* makeImporter([cached, recovered]);
    expect(yield* initial.run).toEqual({ importedCount: 2, skippedCount: 0 });
    const before = yield* events.read({ threadId: importId(recovered) }).pipe(Stream.runCollect);
    // The file changed on disk but still holds the imported messages.
    recovered.source.size += 100;
    recovered.source.mtimeMs += 1;
    const duplicate = { ...recovered.source, filePath: "/tmp/duplicate.jsonl" };
    const fresh = candidate(CODEX_MODEL_SELECTION, "fresh");
    const repeated = yield* makeImporter([
      { _tag: "AlreadyImported", source: cached.source },
      recovered,
      { _tag: "Duplicate", source: duplicate },
      fresh,
      { _tag: "Skipped", reason: "limit" },
    ]);

    expect(yield* repeated.run).toEqual({ importedCount: 1, skippedCount: 1 });
    expect(yield* events.read({ threadId: importId(recovered) }).pipe(Stream.runCollect)).toEqual(
      before,
    );
    expect(
      new Set(
        repeated.published.flatMap((stored) => ("event" in stored ? [stored.event.threadId] : [])),
      ),
    ).toEqual(new Set([importId(fresh)]));
    expect(yield* runtimeOf(importId(recovered))).toMatchObject({
      runtimePayload: { importedTranscripts: [recovered.source, duplicate] },
    });
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("re-import brings a continued transcript into an import thread with no runs", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const first = candidate(
      CLAUDE_MODEL_SELECTION,
      "7a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
      "claudeAgent",
    );
    const threadId = importId(first);
    yield* (yield* makeImporter([first])).run;
    expect((yield* projections.getThreadRecords(threadId, ["runs"])).runs).toEqual([]);

    const continued = candidate(
      CLAUDE_MODEL_SELECTION,
      first.source.providerSessionId,
      "claudeAgent",
    );
    continued.source.size = 200;
    continued.source.mtimeMs = 3;
    continued.thread.messages.push(
      { role: "user", text: "Continue in the terminal", createdAt: timestamp },
      { role: "assistant", text: "Continued in the terminal", createdAt: timestamp },
    );

    expect(yield* (yield* makeImporter([continued])).run).toMatchObject({ skippedCount: 0 });
    expect(
      (yield* projections.getThreadRecords(threadId, ["messages"])).messages.map(
        (message) => message.text,
      ),
    ).toEqual(["Fix it", "Fixed", "Continue in the terminal", "Continued in the terminal"]);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("re-import refreshes a source rename but keeps a manual rename", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const sourceRenamed = candidate(
      CODEX_MODEL_SELECTION,
      "11111111-1111-4111-8111-111111111111",
      "antigravity",
    );
    const manualRenamed = candidate(
      CODEX_MODEL_SELECTION,
      "22222222-2222-4222-8222-222222222222",
      "antigravity",
    );
    yield* (yield* makeImporter([sourceRenamed, manualRenamed])).run;

    const manualThreadId = importId(manualRenamed);
    const { thread: manualThread } = yield* projections.getThreadRecords(manualThreadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${manualThreadId}:manual-rename`),
          type: "thread.metadata-updated",
          threadId: manualThreadId,
          providerInstanceId: manualThread.providerInstanceId,
          occurredAt: now,
          payload: { ...manualThread, title: "Manual title" },
        },
      ],
    });

    const continued = [sourceRenamed, manualRenamed].map((first) => {
      const next = candidate(CODEX_MODEL_SELECTION, first.source.providerSessionId, "antigravity");
      next.source.size = 200;
      next.source.mtimeMs = 3;
      next.source.title = "Renamed in source";
      next.thread.title = "Renamed in source";
      next.thread.messages.push({
        role: "user" as const,
        text: "Continue in the terminal",
        createdAt: timestamp,
      });
      return next;
    });
    const duplicate = {
      ...continued[0]!.source,
      filePath: "/tmp/codex/source-renamed-duplicate.jsonl",
      title: "Stale duplicate title",
    };
    expect(
      yield* (yield* makeImporter([...continued, { _tag: "Duplicate", source: duplicate }])).run,
    ).toMatchObject({ skippedCount: 0 });
    expect(
      (
        (yield* runtimeOf(importId(sourceRenamed)))?.runtimePayload as {
          importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
        }
      )?.importedTranscripts?.at(-1),
    ).toMatchObject({ title: "Renamed in source", seenTitle: "Renamed in source" });

    const titles = yield* Effect.forEach([sourceRenamed, manualRenamed], (first) =>
      projections
        .getThreadRecords(importId(first), ["messages"])
        .pipe(Effect.map(({ thread, messages }) => [thread.title, messages.length])),
    );
    // Both histories refreshed; only the manual title survived.
    expect(titles).toEqual([
      ["Renamed in source", 3],
      ["Manual title", 3],
    ]);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("re-import keeps a manual rename back to an older imported title", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const first = candidate(
      CODEX_MODEL_SELECTION,
      "33333333-3333-4333-8333-333333333333",
      "antigravity",
    );
    const threadId = importId(first);
    yield* (yield* makeImporter([first])).run;

    // A second copy of the same session carries the source rename, so both
    // titles stay recorded as previously imported.
    const renamed = candidate(CODEX_MODEL_SELECTION, first.source.providerSessionId, "antigravity");
    renamed.source.filePath = "/tmp/codex/renamed-back-copy.jsonl";
    renamed.source.size = 200;
    renamed.source.mtimeMs = 3;
    renamed.source.title = "Renamed in source";
    renamed.thread.title = "Renamed in source";
    renamed.thread.messages.push({
      role: "user" as const,
      text: "Continue in the terminal",
      createdAt: timestamp,
    });
    yield* (yield* makeImporter([renamed])).run;
    expect((yield* projections.getThreadRecords(threadId, [])).thread.title).toBe(
      "Renamed in source",
    );

    // The user renames the thread back to the older imported title by hand.
    const { thread } = yield* projections.getThreadRecords(threadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${threadId}:manual-rename-back`),
          type: "thread.metadata-updated",
          threadId,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: now,
          payload: { ...thread, title: "Imported thread" },
        },
      ],
    });

    const renamedAgain = candidate(
      CODEX_MODEL_SELECTION,
      first.source.providerSessionId,
      "antigravity",
    );
    renamedAgain.source.filePath = renamed.source.filePath;
    renamedAgain.source.size = 300;
    renamedAgain.source.mtimeMs = 4;
    renamedAgain.source.title = "Renamed again in source";
    renamedAgain.thread.title = "Renamed again in source";
    renamedAgain.thread.messages.push(
      { role: "user" as const, text: "Continue in the terminal", createdAt: timestamp },
      { role: "assistant" as const, text: "Continued again", createdAt: timestamp },
    );
    yield* (yield* makeImporter([renamedAgain])).run;

    // Only the most recent imported title may be refreshed; the manual
    // rename back to the older title survives.
    const { thread: after, messages } = yield* projections.getThreadRecords(threadId, ["messages"]);
    expect(after.title).toBe("Imported thread");
    expect(messages).toHaveLength(4);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "re-import does not reapply an ignored rename after manual rename back to the baseline",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sink = yield* EventSink.EventSinkV2;
      const first = candidate(
        CODEX_MODEL_SELECTION,
        "44444444-4444-4444-8444-444444444444",
        "antigravity",
      );
      first.source.title = "Title A";
      first.thread.title = "Title A";
      const threadId = importId(first);
      yield* (yield* makeImporter([first])).run;

      const manualRename = (title: string, suffix: string) =>
        projections.getThreadRecords(threadId, []).pipe(
          Effect.flatMap(({ thread }) =>
            sink.write({
              events: [
                {
                  id: EventId.make(`${threadId}:${suffix}`),
                  type: "thread.metadata-updated",
                  threadId,
                  providerInstanceId: thread.providerInstanceId,
                  occurredAt: now,
                  payload: { ...thread, title },
                },
              ],
            }),
          ),
        );
      yield* manualRename("Manual title", "manual-1");

      const makeRevision = (size: number, mtimeMs: number, title: string, extras: number) => {
        const next = candidate(
          CODEX_MODEL_SELECTION,
          first.source.providerSessionId,
          "antigravity",
        );
        next.source.size = size;
        next.source.mtimeMs = mtimeMs;
        next.source.title = title;
        next.thread.title = title;
        for (let i = 0; i < extras; i += 1) {
          next.thread.messages.push({
            role: "user" as const,
            text: `Revision ${i + 1}`,
            createdAt: timestamp,
          });
        }
        return next;
      };

      yield* (yield* makeImporter([makeRevision(200, 3, "Title B", 1)])).run;
      expect((yield* projections.getThreadRecords(threadId, [])).thread.title).toBe("Manual title");

      yield* manualRename("Title A", "manual-back-to-a");
      yield* (yield* makeImporter([makeRevision(300, 4, "Title B", 2)])).run;
      expect((yield* projections.getThreadRecords(threadId, [])).thread.title).toBe("Title A");
      expect(
        (
          (yield* runtimeOf(threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts?.at(-1),
      ).toMatchObject({ title: "Title A", seenTitle: "Title B" });

      yield* (yield* makeImporter([makeRevision(400, 5, "Title C", 3)])).run;
      expect((yield* projections.getThreadRecords(threadId, [])).thread.title).toBe("Title C");
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "re-import preserves a manual A->B->A rename with titleRenamed when source changes to C",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const sink = yield* EventSink.EventSinkV2;
      const first = candidate(CODEX_MODEL_SELECTION, "manual-a-b-a-source-c", "antigravity");
      first.source.title = "Title A";
      first.thread.title = "Title A";
      const threadId = importId(first);
      yield* (yield* makeImporter([first])).run;

      const manualRename = (title: string, suffix: string) =>
        projections.getThreadRecords(threadId, []).pipe(
          Effect.flatMap(({ thread }) =>
            sink.write({
              events: [
                {
                  id: EventId.make(`${threadId}:${suffix}`),
                  type: "thread.metadata-updated",
                  threadId,
                  providerInstanceId: thread.providerInstanceId,
                  occurredAt: now,
                  payload: { ...thread, title, titleRenamed: true },
                },
              ],
            }),
          ),
        );

      yield* manualRename("Title B", "manual-b");
      yield* manualRename("Title A", "manual-a");

      // Unchanged messages path with source title C preserves manual "Title A".
      const sameMessagesC = candidate(
        CODEX_MODEL_SELECTION,
        first.source.providerSessionId,
        "antigravity",
      );
      sameMessagesC.source.title = "Title C";
      sameMessagesC.thread.title = "Title C";
      yield* (yield* makeImporter([sameMessagesC])).run;
      expect((yield* projections.getThreadRecords(threadId, [])).thread.title).toBe("Title A");
      expect(
        (
          (yield* runtimeOf(threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts?.at(-1),
      ).toMatchObject({ title: "Title A", seenTitle: "Title C" });

      // Refreshed messages path with source title D also preserves manual "Title A".
      const changedMessagesD = candidate(
        CODEX_MODEL_SELECTION,
        first.source.providerSessionId,
        "antigravity",
      );
      changedMessagesD.source.size = 200;
      changedMessagesD.source.mtimeMs = 3;
      changedMessagesD.source.title = "Title D";
      changedMessagesD.thread.title = "Title D";
      changedMessagesD.thread.messages.push({
        role: "user",
        text: "Follow up",
        createdAt: timestamp,
      });
      yield* (yield* makeImporter([changedMessagesD])).run;
      expect((yield* projections.getThreadRecords(threadId, [])).thread.title).toBe("Title A");
      expect(
        (
          (yield* runtimeOf(threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts?.at(-1),
      ).toMatchObject({ title: "Title A", seenTitle: "Title D" });
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("re-import brings back a deleted import thread with its continued transcript", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const first = candidate(
      CLAUDE_MODEL_SELECTION,
      "8b3c4d5e-6f7a-4b8c-9d0e-1f2a3b4c5d6e",
      "claudeAgent",
    );
    const threadId = importId(first);
    yield* (yield* makeImporter([first])).run;
    const { thread } = yield* projections.getThreadRecords(threadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${threadId}:deleted`),
          type: "thread.deleted",
          threadId,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: now,
          payload: { ...thread, deletedAt: now, updatedAt: now },
        },
      ],
    });
    const continued = candidate(
      CLAUDE_MODEL_SELECTION,
      first.source.providerSessionId,
      "claudeAgent",
    );
    continued.source.size = 200;
    continued.source.mtimeMs = 3;
    continued.thread.messages.push(
      { role: "user", text: "Continue in the terminal", createdAt: timestamp },
      { role: "assistant", text: "Continued in the terminal", createdAt: timestamp },
    );

    yield* (yield* makeImporter([continued])).run;
    const reimported = yield* projections.getThreadRecords(threadId, ["messages"]);
    expect({
      deletedAt: reimported.thread.deletedAt,
      messages: reimported.messages.map((message) => message.text),
    }).toEqual({
      deletedAt: null,
      messages: ["Fix it", "Fixed", "Continue in the terminal", "Continued in the terminal"],
    });
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("re-import brings back an import thread deleted with its previous project", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const source = candidate(
      CLAUDE_MODEL_SELECTION,
      "9c4d5e6f-7a8b-4c9d-8e1f-2a3b4c5d6e7f",
      "claudeAgent",
    );
    const threadId = importId(source);
    yield* (yield* makeImporter([source])).run;
    const { thread } = yield* projections.getThreadRecords(threadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${threadId}:deleted`),
          type: "thread.deleted",
          threadId,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: now,
          payload: {
            ...thread,
            projectId: ProjectId.make("deleted-project"),
            deletedAt: now,
            updatedAt: now,
          },
        },
      ],
    });

    const result = yield* (yield* makeImporter([source])).run;
    const reimported = yield* projections.getThreadRecords(threadId, ["messages"]);
    expect({
      result,
      projectId: reimported.thread.projectId,
      deletedAt: reimported.thread.deletedAt,
      messages: reimported.messages.map((message) => message.text),
    }).toEqual({
      result: { importedCount: 1, skippedCount: 0 },
      projectId,
      deletedAt: null,
      messages: ["Fix it", "Fixed"],
    });
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("re-import leaves an import thread that has runs at its stored messages", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const first = candidate(CODEX_MODEL_SELECTION, "continued-in-t3");
    const threadId = importId(first);
    yield* (yield* makeImporter([first])).run;
    const { thread } = yield* projections.getThreadRecords(threadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${threadId}:run`),
          type: "run.updated",
          threadId,
          occurredAt: now,
          payload: {
            id: RunId.make(`${threadId}:run`),
            threadId,
            ordinal: 1,
            providerInstanceId: thread.providerInstanceId,
            modelSelection: thread.modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`${threadId}:prompt`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "queued",
            requestedAt: now,
            startedAt: null,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
      ],
    });
    const continued = candidate(CODEX_MODEL_SELECTION, first.source.providerSessionId);
    continued.source.size = 200;
    continued.source.mtimeMs = 3;
    continued.thread.messages.push(
      { role: "user", text: "Continue outside T3", createdAt: timestamp },
      { role: "assistant", text: "Native continuation", createdAt: timestamp },
    );

    expect(yield* (yield* makeImporter([continued])).run).toMatchObject({ skippedCount: 1 });
    expect(
      (yield* projections.getThreadRecords(threadId, ["messages"])).messages.map(
        (message) => message.text,
      ),
    ).toEqual(["Fix it", "Fixed"]);

    // A turn run here, then a transcript window that no longer reaches back to "Fixed".
    const turn = [
      { role: "user" as const, text: "Continue here", createdAt: timestamp },
      { role: "assistant" as const, text: "Continued here", createdAt: timestamp },
    ];
    yield* sink.write({
      events: turn.flatMap((message, index) =>
        ImportedHistory.importedMessageEvents({
          prefix: "turn",
          threadId,
          index: index + 2,
          message,
        }),
      ),
    });
    const windowed = candidate(CODEX_MODEL_SELECTION, first.source.providerSessionId);
    windowed.source.size = 300;
    windowed.source.mtimeMs = 4;
    windowed.thread.messages.splice(1, 1, ...turn);

    expect(yield* (yield* makeImporter([windowed])).run).toEqual({
      importedCount: 0,
      skippedCount: 0,
    });
    expect(
      (yield* projections.getThreadRecords(threadId, ["messages"])).messages.map(
        (message) => message.text,
      ),
    ).toEqual(["Fix it", "Fixed", "Continue here", "Continued here"]);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "copies native session history into the imported thread once, retrying a failed read",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const source = candidate(CODEX_MODEL_SELECTION, "native-history");
      const threadId = yield* seedOwner(source);
      const resolved: Array<ProviderInstanceId> = [];
      const opened: Array<ProviderAdapter.ProviderAdapterOpenSessionInput> = [];
      let closed = false;
      let failRead = true;
      const replayed = (role: "user" | "assistant", text: string) => ({
        createdBy: role === "user" ? ("user" as const) : ("agent" as const),
        creationSource: "provider" as const,
        id: MessageId.make(`replayed:${text}`),
        threadId,
        runId: null,
        nodeId: null,
        role,
        text,
        attachments: [],
        streaming: false,
        createdAt: now,
        updatedAt: now,
      });
      const adapter = makeSnapshotAdapter((input) =>
        Effect.acquireRelease(
          Effect.sync(() => {
            opened.push(input);
            return makeSnapshotRuntime(input, ({ providerThread }) =>
              failRead
                ? Effect.fail(
                    new ProviderAdapter.ProviderAdapterReadThreadSnapshotError({
                      driver: providerThread.driver,
                      providerThreadId: providerThread.id,
                    }),
                  )
                : Effect.succeed({
                    providerThread,
                    providerTurns: [],
                    runtimeRequests: [],
                    reasoningMessageIds: [MessageId.make("replayed:Check the build log")],
                    messages: [
                      replayed("user", "Fix the build"),
                      replayed("assistant", "Check the build log"),
                      replayed("assistant", "Fixed it"),
                      replayed("assistant", " "),
                    ],
                  }),
            );
          }),
          () =>
            Effect.sync(() => {
              closed = true;
            }),
        ),
      );
      const importer = yield* makeImporter([], Effect.void, (instanceId) =>
        Effect.sync(() => {
          resolved.push(instanceId);
          return adapter;
        }),
      );

      const importHistory = importer.importNativeHistory({
        threadId,
        workspaceRoot: "/workspace/project",
      });

      expect((yield* Effect.flip(importHistory))._tag).toBe(
        "ProviderAdapterReadThreadSnapshotError",
      );
      expect(closed).toBe(true);
      expect(
        (yield* projections.getThreadRecords(threadId, [])).thread.historyOrigin,
      ).toBeUndefined();

      failRead = false;
      expect(yield* importHistory).toBe(3);
      expect(resolved).toEqual([
        CODEX_MODEL_SELECTION.instanceId,
        CODEX_MODEL_SELECTION.instanceId,
      ]);
      expect(opened[1]).toMatchObject({
        threadId,
        initialNativeThreadId: source.source.providerSessionId,
        runtimePolicy: { cwd: "/workspace/project" },
      });
      // Forks keep run-less history only for this origin.
      expect((yield* projections.getThreadRecords(threadId, [])).thread.historyOrigin).toBe(
        "v1_import",
      );
      expect(yield* importHistory).toBe(0);
      expect(opened).toHaveLength(2);
      const page = yield* projections.getTimelinePage(threadId, { view: "activity", limit: 10 });
      expect(
        page.items.map(({ item }) => [
          item.type,
          item.runId,
          "text" in item ? item.text : undefined,
        ]),
      ).toEqual([
        ["user_message", null, "Fix the build"],
        ["reasoning", null, "Check the build log"],
        ["assistant_message", null, "Fixed it"],
      ]);
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("releases the ACP import lock when a native session never answers", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const coordinator = yield* AcpRegistryRuntimeCoordinator.AcpRegistryRuntimeCoordinator;
    const threadId = yield* seedOwner(candidate(CODEX_MODEL_SELECTION, "native-history-hang"));
    const opened = yield* Deferred.make<void>();
    let closed = false;
    // An agent that only resumes sessions and never answers its first session/resume.
    const adapter = makeSnapshotAdapter((input) =>
      Effect.suspend(() => {
        if (!closed) {
          return Effect.addFinalizer(() =>
            Effect.sync(() => {
              closed = true;
            }),
          ).pipe(Effect.andThen(Deferred.succeed(opened, undefined)), Effect.andThen(Effect.never));
        }
        return Effect.succeed(
          makeSnapshotRuntime(input, ({ providerThread }) =>
            Effect.succeed({
              providerThread,
              providerTurns: [],
              runtimeRequests: [],
              messages: [
                {
                  createdBy: "user",
                  creationSource: "provider",
                  id: MessageId.make("replayed:hang"),
                  threadId,
                  runId: null,
                  nodeId: null,
                  role: "user",
                  text: "Fix the build",
                  attachments: [],
                  streaming: false,
                  createdAt: now,
                  updatedAt: now,
                },
              ],
            }),
          ),
        );
      }),
    );
    const importer = yield* makeImporter([], Effect.void, () => Effect.succeed(adapter));
    const importHistory = coordinator.withSessionMutation(
      importer.importNativeHistory({ threadId, workspaceRoot: "/workspace/project" }),
    );

    const importing = yield* importHistory.pipe(Effect.flip, Effect.forkChild);
    yield* Deferred.await(opened);
    // Any other ACP import or delete waits for the same lock.
    const next = yield* coordinator
      .withSessionMutation(Effect.succeed("next"))
      .pipe(Effect.forkChild);
    yield* TestClock.adjust("2 minutes");

    expect((yield* Fiber.join(importing))._tag).toBe("TimeoutError");
    expect(closed).toBe(true);
    expect(yield* Fiber.join(next)).toBe("next");
    expect(
      (yield* projections.getThreadRecords(threadId, [])).thread.historyOrigin,
    ).toBeUndefined();
    expect(yield* importHistory).toBe(1);
    expect((yield* projections.getThreadRecords(threadId, [])).thread.historyOrigin).toBe(
      "v1_import",
    );
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(persistence, AcpRegistryRuntimeCoordinator.layer)),
  ),
);

/**
 * Runs a thread command that read the thread before the history load ended and
 * writes once the importer is about to commit, as an unserialized write would.
 */
const importDuringCommand = Effect.fn(function* (
  name: string,
  command: (thread: OrchestrationV2AppThread) => ReadonlyArray<OrchestrationV2DomainEvent>,
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sink = yield* EventSink.EventSinkV2;
  const threadId = yield* seedOwner(candidate(CODEX_MODEL_SELECTION, name));
  const lock = yield* ThreadCommandExecutor.make;
  const loaded = yield* Deferred.make<void>();
  const importerCommitting = yield* Deferred.make<void>();
  const commandWritten = yield* Deferred.make<void>();
  const committing = Deferred.succeed(importerCommitting, undefined);
  const adapter = makeSnapshotAdapter((input) =>
    Effect.succeed(
      makeSnapshotRuntime(input, ({ providerThread }) =>
        Deferred.await(loaded).pipe(
          Effect.as({
            providerThread,
            providerTurns: [],
            runtimeRequests: [],
            messages: [
              {
                createdBy: "user" as const,
                creationSource: "provider" as const,
                id: MessageId.make(`replayed:${name}`),
                threadId,
                runId: null,
                nodeId: null,
                role: "user" as const,
                text: "Fix the build",
                attachments: [],
                streaming: false,
                createdAt: now,
                updatedAt: now,
              },
            ],
          }),
        ),
      ),
    ),
  );
  const importer = yield* makeImporter(
    [],
    committing.pipe(Effect.andThen(Deferred.await(commandWritten))),
    () => Effect.succeed(adapter),
    {
      ...lock,
      withLock: (key, effect) => committing.pipe(Effect.andThen(lock.withLock(key, effect))),
    },
  );
  const commanding = yield* Effect.forkScoped(
    lock.withLock(
      threadId,
      Effect.gen(function* () {
        const { thread } = yield* projections.getThreadRecords(threadId, []);
        yield* Deferred.succeed(loaded, undefined);
        yield* Deferred.await(importerCommitting);
        yield* sink.write({ events: command(thread) });
        yield* Deferred.succeed(commandWritten, undefined);
      }),
    ),
  );
  const imported = yield* importer.importNativeHistory({
    threadId,
    workspaceRoot: "/workspace/project",
  });
  yield* Fiber.join(commanding);
  const records = yield* projections.getThreadRecords(threadId, ["runs"]);
  const page = yield* projections.getTimelinePage(threadId, { view: "messages", limit: 10 });
  return { imported, thread: records.thread, runs: records.runs, items: page.items };
});

it.effect("skips the native history when a run starts while it loads", () =>
  Effect.gen(function* () {
    const result = yield* importDuringCommand("run-during-load", (thread) => [
      {
        id: EventId.make(`${thread.id}:run`),
        type: "run.updated",
        threadId: thread.id,
        occurredAt: now,
        payload: {
          id: RunId.make(`${thread.id}:run`),
          threadId: thread.id,
          ordinal: 1,
          providerInstanceId: thread.providerInstanceId,
          modelSelection: thread.modelSelection,
          providerThreadId: null,
          userMessageId: MessageId.make(`${thread.id}:prompt`),
          rootNodeId: null,
          activeAttemptId: null,
          status: "queued",
          requestedAt: now,
          startedAt: null,
          completedAt: null,
          checkpointId: null,
          contextHandoffId: null,
        },
      },
    ]);
    expect(result.imported).toBe(0);
    expect(result.runs).toHaveLength(1);
    expect(result.thread.historyOrigin).toBeUndefined();
    expect(result.items).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("skips the native history when the thread is deleted while it loads", () =>
  Effect.gen(function* () {
    const result = yield* importDuringCommand("deleted-during-load", (thread) => [
      {
        id: EventId.make(`${thread.id}:deleted`),
        type: "thread.deleted",
        threadId: thread.id,
        occurredAt: now,
        payload: { ...thread, deletedAt: now, updatedAt: now },
      },
    ]);
    expect(result.imported).toBe(0);
    expect(result.thread.deletedAt).toEqual(now);
    expect(result.thread.historyOrigin).toBeUndefined();
    expect(result.items).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("imports under a policy ceiling in the project's default, kept under the ceiling", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const source = candidate(CODEX_MODEL_SELECTION, "ceiling");
    const threadId = importId(source);
    const importer = yield* makeImporter(
      [source],
      Effect.void,
      undefined,
      undefined,
      ServerSettings.layerTest(
        { defaultRuntimeMode: "full-access" },
        {
          organization: "Example Corp",
          lockedSettings: [],
          limits: { maxRuntimeMode: "auto-accept-edits" },
        },
      ),
    );
    expect(yield* importer.run).toEqual({ importedCount: 1, skippedCount: 0 });
    expect((yield* projections.getThread(threadId)).runtimeMode).toBe("auto-accept-edits");
    expect((yield* runtimeOf(threadId))?.runtimeMode).toBe("auto-accept-edits");
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("imports an Antigravity session end to end and dedupes a second import", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const events = yield* EventStore.EventStoreV2;
    const runtimes = yield* ProviderSessionRuntime.ProviderSessionRuntimeRepository;
    const nowMs = Date.parse("2026-08-24T12:00:00.000Z");
    yield* TestClock.setTime(nowMs);
    const homeDir = yield* fs.realPath(
      yield* fs.makeTempDirectoryScoped({ prefix: "t3code-antigravity-e2e-" }),
    );
    const workspace = path.join(homeDir, "my project");
    const geminiHome = path.join(homeDir, ".gemini");
    const serverBaseDir = path.join(homeDir, "server");
    const stateDir = path.join(serverBaseDir, "userdata");
    // The source store names the conversation in upper case; the
    // imported thread and every resume reference use the lowercased id.
    const conversationId = "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA";
    const importedId = conversationId.toLowerCase();
    const storeDir = path.join(geminiHome, "antigravity");
    yield* fs.makeDirectory(workspace, { recursive: true });

    const transcript = (prompt: string, reply: string) =>
      [
        {
          type: "USER_INPUT",
          created_at: "2026-08-24T11:00:00.000Z",
          content: `<system>meta</system>\n<USER_REQUEST>\n${prompt}\n</USER_REQUEST>\n<ADDITIONAL_METADATA>ignored</ADDITIONAL_METADATA>`,
        },
        { type: "TOOL_CALL", content: "read_file src/index.ts" },
        { type: "PLANNER_RESPONSE", content: "", thinking: "thinking only" },
        {
          type: "PLANNER_RESPONSE",
          created_at: "2026-08-24T11:01:00.000Z",
          content: reply,
          model: "gemini-3.8-flash-high",
        },
      ]
        .map((record) => JSON.stringify(record))
        .join("\n") + "\n";
    const writeTranscript = (contents: string, mtimeMs: number, fileName = "transcript.jsonl") =>
      Effect.gen(function* () {
        const filePath = path.join(
          storeDir,
          "brain",
          conversationId,
          ".system_generated",
          "logs",
          fileName,
        );
        yield* fs.makeDirectory(path.dirname(filePath), { recursive: true });
        yield* fs.writeFileString(filePath, contents);
        yield* fs.utimes(filePath, mtimeMs / 1000, mtimeMs / 1000);
      });
    const nativeState = (databasePath: string) =>
      Effect.sync(() => {
        const database = new NodeSqlite.DatabaseSync(databasePath, { readOnly: true });
        try {
          return (database.prepare("SELECT value FROM native_state").get() as { value: string })
            .value;
        } finally {
          database.close();
        }
      });
    const updateNativeState = (databasePath: string, value: string) =>
      Effect.sync(() => {
        const database = new NodeSqlite.DatabaseSync(databasePath);
        try {
          database.prepare("UPDATE native_state SET value = ?").run(value);
        } finally {
          database.close();
        }
      });

    yield* fs.makeDirectory(storeDir, { recursive: true });
    yield* Effect.sync(() => {
      const db = new NodeSqlite.DatabaseSync(path.join(storeDir, "conversation_summaries.db"));
      try {
        db.exec(
          "CREATE TABLE conversation_summaries (conversation_id TEXT, title TEXT, workspace_uris TEXT, parent_conversation_id TEXT)",
        );
        db.prepare("INSERT INTO conversation_summaries VALUES (?, ?, ?, NULL)").run(
          conversationId,
          "App chat",
          JSON.stringify([NodeURL.pathToFileURL(workspace).href]),
        );
      } finally {
        db.close();
      }
    });
    // An empty transcript_full.jsonl must not shadow the compact transcript.
    yield* writeTranscript("", nowMs - 2_900, "transcript_full.jsonl");
    yield* writeTranscript(transcript("App prompt", "App reply"), nowMs - 3_000);
    // Live WAL database: the copy must include the uncheckpointed state.
    const sourceDatabase = path.join(storeDir, "conversations", `${conversationId}.db`);
    yield* fs.makeDirectory(path.dirname(sourceDatabase), { recursive: true });
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        const connection = new NodeSqlite.DatabaseSync(sourceDatabase);
        connection.exec("PRAGMA journal_mode = WAL");
        connection.exec("CREATE TABLE native_state (value TEXT NOT NULL)");
        connection.prepare("INSERT INTO native_state VALUES (?)").run("native app state");
        return connection;
      }),
      (connection) => Effect.sync(() => connection.close()),
    );
    expect(yield* fs.exists(`${sourceDatabase}-wal`)).toBe(true);
    const brainNote = path.join(storeDir, "brain", conversationId, "notes", "native.txt");
    yield* fs.makeDirectory(path.dirname(brainNote), { recursive: true });
    yield* fs.writeFileString(brainNote, "copied brain file");

    const emptyHome = (name: string) => path.join(homeDir, name);
    const instance = (driver: string, extra: Record<string, unknown> = {}) => ({
      driver: ProviderDriverKind.make(driver),
      ...extra,
    });
    const importer = yield* makeImporter(
      [],
      Effect.void,
      undefined,
      undefined,
      ServerSettings.layerTest({
        providerInstances: {
          [ProviderInstanceId.make("claudeAgent")]: instance("claudeAgent", {
            config: { homePath: emptyHome("claude-home") },
          }),
          [ProviderInstanceId.make("codex")]: instance("codex", {
            config: { homePath: emptyHome("codex-home") },
          }),
          [ProviderInstanceId.make("pi")]: instance("pi", {
            enabled: true,
            environment: [
              { name: "PI_CODING_AGENT_DIR", value: emptyHome("pi-agent"), sensitive: false },
              { name: "PI_CODING_AGENT_SESSION_DIR", value: "", sensitive: false },
            ],
            config: {},
          }),
          [ProviderInstanceId.make("antigravity")]: instance("antigravity", {
            enabled: true,
            environment: [{ name: "GEMINI_HOME", value: geminiHome, sensitive: false }],
            config: {},
          }),
        },
      }),
      { workspaceRoot: workspace, realScanner: true, seedProject: false, baseDir: serverBaseDir },
    );

    // The Welcome flow: scan first, create the chosen project, then import.
    expect((yield* importer.scan).candidates).toEqual([
      {
        path: workspace,
        title: "my project",
        sources: ["antigravity"],
        threadCount: 1,
        lastActiveAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - 3_000)),
        alreadyImported: false,
        git: null,
      },
    ]);
    yield* importer.projects.create({
      commandId: CommandId.make("create:antigravity-import"),
      projectId,
      title: "my project",
      workspaceRoot: workspace,
    });
    expect(yield* importer.run).toEqual({ importedCount: 1, skippedCount: 0 });

    const threadId = ThreadId.make(`import:antigravity:${importedId}`);
    const records = yield* projections.getThreadRecords(threadId, ["messages", "providerThreads"]);
    expect(records.thread).toMatchObject({
      projectId,
      title: "App chat",
      providerInstanceId: ProviderInstanceId.make("antigravity"),
      modelSelection: {
        instanceId: ProviderInstanceId.make("antigravity"),
        model: "gemini-3.8-flash-high",
      },
      historyOrigin: "v1_import",
      worktreePath: null,
    });
    expect(records.messages.map((message) => message.text)).toEqual(["App prompt", "App reply"]);
    expect(records.providerThreads).toHaveLength(1);
    expect(records.providerThreads[0]).toMatchObject({
      driver: ProviderDriverKind.make("antigravity"),
      nativeThreadRef: { nativeId: importedId, strength: "strong" },
      status: "not_loaded",
    });
    const runtime = yield* runtimeOf(threadId);
    expect(runtime).toMatchObject({
      providerInstanceId: ProviderInstanceId.make("antigravity"),
      resumeCursor: { threadId: importedId },
      runtimePayload: { cwd: workspace },
    });
    expect(
      (runtime?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> } | undefined)
        ?.importedTranscripts,
    ).toHaveLength(1);
    expect(yield* runtimes.list()).toHaveLength(1);
    const eventCount = (yield* events.read({ threadId }).pipe(Stream.runCollect)).length;

    const directories = yield* resolveAntigravityInstanceDirectories(
      stateDir,
      ProviderInstanceId.make("antigravity"),
    );
    const acpDirectory = path.join(directories.profile, "antigravity-acp");
    const nativeDatabase = path.join(acpDirectory, "conversations", `${importedId}.db`);
    expect(yield* nativeState(nativeDatabase)).toBe("native app state");
    expect(
      yield* fs.readFileString(path.join(acpDirectory, "brain", importedId, "notes", "native.txt")),
    ).toBe("copied brain file");
    // Traversal ids are refused before any path is built from them.
    expect(
      yield* importAntigravitySessionState({
        stateDir,
        providerInstanceId: ProviderInstanceId.make("antigravity"),
        conversationId: "../outside",
        sourceFilePath: path.join(storeDir, "brain", "../outside", "transcript.jsonl"),
      }).pipe(Effect.isFailure),
    ).toBe(true);

    // A second import creates nothing new and keeps newer destination state.
    yield* updateNativeState(nativeDatabase, "newer native state");
    expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* nativeState(nativeDatabase)).toBe("newer native state");
    expect((yield* events.read({ threadId }).pipe(Stream.runCollect)).length).toBe(eventCount);

    // The conversation continues in Antigravity before any T3 run: the
    // refreshed history and the native snapshot must advance together, or
    // a native resume would continue from the first-import snapshot.
    yield* updateNativeState(sourceDatabase, "refreshed native state");
    yield* writeTranscript(
      transcript("App prompt", "App reply") + transcript("App follow-up", "App follow-up reply"),
      nowMs - 1_000,
    );
    expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* nativeState(nativeDatabase)).toBe("refreshed native state");
    expect(
      (yield* projections.getThreadRecords(threadId, ["messages"])).messages.map(
        (message) => message.text,
      ),
    ).toEqual(["App prompt", "App reply", "App follow-up", "App follow-up reply"]);
    // A /rename in Antigravity changes only the summary index: the next
    // scan + import refreshes the thread title without touching messages.
    yield* Effect.sync(() => {
      const db = new NodeSqlite.DatabaseSync(path.join(storeDir, "conversation_summaries.db"));
      try {
        db.prepare("UPDATE conversation_summaries SET title = ?").run("Renamed app chat");
      } finally {
        db.close();
      }
    });
    yield* importer.scan;
    expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 0 });
    const renamed = yield* projections.getThreadRecords(threadId, ["messages"]);
    expect(renamed.thread.title).toBe("Renamed app chat");
    expect(renamed.messages.map((message) => message.text)).toEqual([
      "App prompt",
      "App reply",
      "App follow-up",
      "App follow-up reply",
    ]);
    // A manual rename in T3 before any run survives a later source rename.
    const sink = yield* EventSink.EventSinkV2;
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${threadId}:manual-rename`),
          type: "thread.metadata-updated",
          threadId,
          providerInstanceId: renamed.thread.providerInstanceId,
          occurredAt: DateTime.makeUnsafe(nowMs),
          payload: { ...renamed.thread, title: "Manual title" },
        },
      ],
    });
    yield* Effect.sync(() => {
      const db = new NodeSqlite.DatabaseSync(path.join(storeDir, "conversation_summaries.db"));
      try {
        db.prepare("UPDATE conversation_summaries SET title = ?").run("Renamed again in source");
      } finally {
        db.close();
      }
    });
    expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 0 });
    expect((yield* projections.getThreadRecords(threadId, [])).thread.title).toBe("Manual title");
    // Settled: a further import is a no-op again.
    const renamedEventCount = (yield* events.read({ threadId }).pipe(Stream.runCollect)).length;
    expect(yield* importer.run).toEqual({ importedCount: 0, skippedCount: 0 });
    expect((yield* events.read({ threadId }).pipe(Stream.runCollect)).length).toBe(
      renamedEventCount,
    );
    expect((yield* importer.scan).candidates).toEqual([
      {
        path: workspace,
        title: "my project",
        projectId,
        sources: ["antigravity"],
        threadCount: 1,
        lastActiveAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - 1_000)),
        alreadyImported: true,
        git: null,
      },
    ]);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

const ANTIGRAVITY_MODEL_SELECTION = {
  instanceId: ProviderInstanceId.make("antigravity"),
  model: "antigravity-default",
};

// One Antigravity conversation on disk plus the candidate the scanner would
// emit for it, importing into a fresh server base directory.
const makeAntigravityImportFixture = Effect.fn(function* (input: {
  readonly withDatabase: boolean;
  readonly nativeSessionId?: string;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "t3-agy-imp-" }));
  const workspace = path.join(root, "workspace");
  const baseDir = path.join(root, "server");
  const conversationId = "047c62f6-607b-44db-bfbe-f83b67e9e8b1";
  const storeDir = path.join(root, "gemini", "antigravity");
  const transcriptPath = path.join(
    storeDir,
    "brain",
    conversationId,
    ".system_generated",
    "logs",
    "transcript.jsonl",
  );
  yield* fs.makeDirectory(workspace, { recursive: true });
  yield* fs.makeDirectory(path.dirname(transcriptPath), { recursive: true });
  yield* fs.writeFileString(transcriptPath, "{}\n");
  const sourceDatabase = path.join(storeDir, "conversations", `${conversationId}.db`);
  const writeSourceState = (value: string) =>
    Effect.gen(function* () {
      yield* fs.makeDirectory(path.dirname(sourceDatabase), { recursive: true });
      yield* Effect.sync(() => {
        const database = new NodeSqlite.DatabaseSync(sourceDatabase);
        try {
          database.exec(
            "CREATE TABLE IF NOT EXISTS native_state (value TEXT NOT NULL); DELETE FROM native_state;",
          );
          database.prepare("INSERT INTO native_state VALUES (?)").run(value);
        } finally {
          database.close();
        }
      });
    });
  if (input.withDatabase) yield* writeSourceState("source snapshot");
  const directories = yield* resolveAntigravityInstanceDirectories(
    path.join(baseDir, "userdata"),
    ANTIGRAVITY_MODEL_SELECTION.instanceId,
  );
  const destinationDatabase = path.join(
    directories.profile,
    "antigravity-acp",
    "conversations",
    `${conversationId}.db`,
  );
  const readDestinationState = Effect.sync(() => {
    const database = new NodeSqlite.DatabaseSync(destinationDatabase, { readOnly: true });
    try {
      const row = database.prepare("SELECT value FROM native_state").get() as
        | { value: string }
        | undefined;
      return row?.value;
    } finally {
      database.close();
    }
  });
  const base = candidate(ANTIGRAVITY_MODEL_SELECTION, conversationId, "antigravity");
  const antigravityCandidate = {
    ...base,
    source: { ...base.source, filePath: transcriptPath },
    thread: {
      ...base.thread,
      nativeSessionId: input.nativeSessionId ?? conversationId,
      nativeStateSourceFilePaths: [transcriptPath],
    },
  } satisfies AgentSessionScanner.AgentSessionRecentThread;
  const runImport = (
    candidateOverride:
      | typeof antigravityCandidate
      | ReadonlyArray<AgentSessionScanner.AgentSessionRecentThread> = antigravityCandidate,
  ) =>
    makeImporter(
      Array.isArray(candidateOverride) ? candidateOverride : [candidateOverride],
      Effect.void,
      undefined,
      undefined,
      undefined,
      {
        workspaceRoot: workspace,
        baseDir,
      },
    ).pipe(Effect.flatMap((importer) => importer.run));
  return {
    root,
    sourceDatabase,
    conversationId,
    destinationDatabase,
    readDestinationState,
    runImport,
    threadId: importId(base),
    writeSourceState,
    antigravityCandidate,
  };
});

it.effect("re-import with runs leaves the Antigravity snapshot untouched", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("source snapshot");

    // A turn runs in T3 and advances the native snapshot; the source
    // conversation also moves on. The unchanged transcript re-imports
    // through the with-runs path, which must not refresh the snapshot.
    yield* Effect.sync(() => {
      const database = new NodeSqlite.DatabaseSync(fixture.destinationDatabase);
      try {
        database.prepare("UPDATE native_state SET value = ?").run("advanced in T3");
      } finally {
        database.close();
      }
    });
    yield* fixture.writeSourceState("continued outside T3");
    const { thread } = yield* projections.getThreadRecords(fixture.threadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${thread.id}:run`),
          type: "run.updated",
          threadId: thread.id,
          occurredAt: now,
          payload: {
            id: RunId.make(`${thread.id}:run`),
            threadId: thread.id,
            ordinal: 1,
            providerInstanceId: thread.providerInstanceId,
            modelSelection: thread.modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`${thread.id}:prompt`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "queued",
            requestedAt: now,
            startedAt: null,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        },
      ],
    });

    expect(yield* fixture.runImport()).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("advanced in T3");
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("a missing Antigravity database stays unrecorded until it appears", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: false });
    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
    const pending = yield* runtimeOf(fixture.threadId);
    expect(
      (pending?.runtimePayload as { importedTranscripts?: unknown } | undefined)
        ?.importedTranscripts,
    ).toBeUndefined();

    // The database appears later: the retry copies it and records.
    yield* fixture.writeSourceState("late snapshot");
    expect(yield* fixture.runImport()).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("late snapshot");
    const recorded = yield* runtimeOf(fixture.threadId);
    expect(
      (recorded?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> } | undefined)
        ?.importedTranscripts,
    ).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("a title-only Antigravity re-import does not recopy the native snapshot", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const sink = yield* EventSink.EventSinkV2;
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("source snapshot");

    // A /rename changes only the title: messages are unchanged and
    // the transcript is recorded, so the native state must not be
    // copied again even though the source database moved on.
    yield* fixture.writeSourceState("renamed snapshot");
    const renamed = {
      ...fixture.antigravityCandidate,
      source: { ...fixture.antigravityCandidate.source, title: "Renamed thread" },
      thread: { ...fixture.antigravityCandidate.thread, title: "Renamed thread" },
    };
    expect(yield* fixture.runImport(renamed)).toEqual({ importedCount: 0, skippedCount: 0 });
    expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
      "Renamed thread",
    );
    expect(yield* fixture.readDestinationState).toBe("source snapshot");

    // A manual rename in T3 is also a pure title no-op for the
    // snapshot: the later source rename neither replaces the manual
    // title nor recopies the native state.
    const { thread } = yield* projections.getThreadRecords(fixture.threadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${thread.id}:manual-rename`),
          type: "thread.metadata-updated",
          threadId: thread.id,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: now,
          payload: { ...thread, title: "Manual title" },
        },
      ],
    });
    yield* fixture.writeSourceState("manual rename snapshot");
    const renamedAgain = {
      ...fixture.antigravityCandidate,
      source: { ...fixture.antigravityCandidate.source, title: "Renamed again" },
      thread: { ...fixture.antigravityCandidate.thread, title: "Renamed again" },
    };
    expect(yield* fixture.runImport(renamedAgain)).toEqual({ importedCount: 0, skippedCount: 0 });
    expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
      "Manual title",
    );
    expect(yield* fixture.readDestinationState).toBe("source snapshot");
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("a deterministic Antigravity refusal records history and stops retrying", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
    yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");

    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
    const recorded = yield* runtimeOf(fixture.threadId);
    expect(
      (recorded?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> } | undefined)
        ?.importedTranscripts,
    ).toHaveLength(1);

    // Repairing the source does not reopen the copy for the same
    // recorded transcript: the refusal was deterministic.
    yield* fs.remove(fixture.sourceDatabase, { force: true });
    yield* fixture.writeSourceState("repaired snapshot");
    expect(yield* fixture.runImport()).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "a deterministic Antigravity refusal on refresh with an existing snapshot records without retrying",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
      expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
      expect(yield* fixture.readDestinationState).toBe("source snapshot");

      // Refresh with a corrupt source DB over an existing destination snapshot:
      // messages update, title and snapshot stay at v1, and the v2 identity is
      // recorded with seenTitle so the refusal does not retry forever.
      const continued = {
        ...fixture.antigravityCandidate,
        source: {
          ...fixture.antigravityCandidate.source,
          size: 101,
          mtimeMs: 3,
          title: "Continued title",
        },
        thread: {
          ...fixture.antigravityCandidate.thread,
          title: "Continued title",
          messages: [
            { role: "user" as const, text: "Fix it", createdAt: timestamp },
            { role: "assistant" as const, text: "Fixed, continued", createdAt: timestamp },
          ],
        },
      };
      yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
      expect(yield* fixture.runImport(continued)).toEqual({ importedCount: 0, skippedCount: 0 });
      expect(yield* fixture.readDestinationState).toBe("source snapshot");
      const refreshed = yield* projections.getThreadRecords(fixture.threadId, ["messages"]);
      expect(refreshed.thread.title).toBe("Imported thread");
      expect(refreshed.messages.map((message) => message.text)).toEqual([
        "Fix it",
        "Fixed, continued",
      ]);
      const recordedAfterRefusal = yield* runtimeOf(fixture.threadId);
      expect(
        (recordedAfterRefusal?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> })
          ?.importedTranscripts,
      ).toEqual([
        expect.objectContaining({
          size: 101,
          mtimeMs: 3,
          title: "Imported thread",
          seenTitle: "Continued title",
        }),
      ]);

      // Repairing the source DB must not retry or overwrite the snapshot/title.
      yield* fs.remove(fixture.sourceDatabase, { force: true });
      yield* fixture.writeSourceState("repaired snapshot");
      expect(yield* fixture.runImport(continued)).toEqual({ importedCount: 0, skippedCount: 0 });
      expect(yield* fixture.readDestinationState).toBe("source snapshot");
      expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
        "Imported thread",
      );
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("a retryable Antigravity copy failure stays unrecorded until it succeeds", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
    // An empty database is still being created: retryable, so the
    // history imports but the transcript stays unrecorded.
    yield* fs.truncate(fixture.sourceDatabase, 0);
    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    expect(yield* fs.exists(fixture.destinationDatabase)).toBe(false);
    const pending = yield* runtimeOf(fixture.threadId);
    expect(
      (pending?.runtimePayload as { importedTranscripts?: unknown } | undefined)
        ?.importedTranscripts,
    ).toBeUndefined();

    yield* fixture.writeSourceState("late snapshot");
    expect(yield* fixture.runImport()).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("late snapshot");
    const recorded = yield* runtimeOf(fixture.threadId);
    expect(
      (recorded?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> } | undefined)
        ?.importedTranscripts,
    ).toHaveLength(1);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("a refreshed transcript whose copy failed retryably retries the native copy", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("source snapshot");

    // The transcript continues (new identity, changed messages) but
    // the native copy fails retryably: history refreshes, the new
    // transcript stays unrecorded, the snapshot stays at v1.
    const continued = {
      ...fixture.antigravityCandidate,
      source: { ...fixture.antigravityCandidate.source, size: 101, mtimeMs: 3 },
      thread: {
        ...fixture.antigravityCandidate.thread,
        messages: [
          { role: "user" as const, text: "Fix it", createdAt: timestamp },
          { role: "assistant" as const, text: "Fixed, continued", createdAt: timestamp },
        ],
      },
    };
    yield* fs.truncate(fixture.sourceDatabase, 0);
    expect(yield* fixture.runImport(continued)).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("source snapshot");
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const refreshed = yield* projections.getThreadRecords(fixture.threadId, ["messages"]);
    expect(refreshed.messages.map((message) => message.text)).toEqual([
      "Fix it",
      "Fixed, continued",
    ]);
    const pending = yield* runtimeOf(fixture.threadId);
    expect(
      (pending?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> } | undefined)
        ?.importedTranscripts,
    ).toHaveLength(1);

    // Messages now match the stored thread, so only the recorded
    // check decides: v1 is recorded, v2 is not, and the copy must
    // retry instead of recording v2 over the stale snapshot.
    yield* fixture.writeSourceState("continued snapshot");
    expect(yield* fixture.runImport(continued)).toEqual({ importedCount: 0, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("continued snapshot");
    const recorded = yield* runtimeOf(fixture.threadId);
    expect(
      (recorded?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> } | undefined)
        ?.importedTranscripts,
    ).toEqual([expect.objectContaining({ size: 101, mtimeMs: 3 })]);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("Antigravity resume ids use the lowercased installed conversation id", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const fixture = yield* makeAntigravityImportFixture({
      withDatabase: true,
      nativeSessionId: "047C62F6-607B-44DB-BFBE-F83B67E9E8B1",
    });
    // The source store names the conversation in upper case, but the
    // native state installs under the lowercased id, so every resume
    // reference must name the lowercased id too.
    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    expect(yield* fixture.readDestinationState).toBe("source snapshot");
    const records = yield* projections.getThreadRecords(fixture.threadId, ["providerThreads"]);
    expect(fixture.threadId).toBe(fixture.threadId.toLowerCase());
    expect(records.providerThreads[0]?.nativeThreadRef?.nativeId).toBe(fixture.conversationId);
    expect(yield* runtimeOf(fixture.threadId)).toMatchObject({
      resumeCursor: { threadId: fixture.conversationId },
    });
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("a duplicate copy is not recorded while the native copy is still pending", () =>
  Effect.gen(function* () {
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: false });
    const duplicate = {
      _tag: "Duplicate" as const,
      source: { ...fixture.antigravityCandidate.source, filePath: "/tmp/duplicate.jsonl" },
    };
    // The database is missing, so the copy is pending and the primary
    // transcript stays unrecorded. Recording the duplicate copy now
    // would let a later scan treat the session as settled and skip
    // the copy retry.
    expect(yield* fixture.runImport([fixture.antigravityCandidate, duplicate])).toEqual({
      importedCount: 1,
      skippedCount: 0,
    });
    const pending = yield* runtimeOf(fixture.threadId);
    expect(
      (pending?.runtimePayload as { importedTranscripts?: unknown } | undefined)
        ?.importedTranscripts,
    ).toBeUndefined();
    // Same on the refresh path while the copy still cannot happen.
    expect(yield* fixture.runImport([fixture.antigravityCandidate, duplicate])).toEqual({
      importedCount: 0,
      skippedCount: 0,
    });
    const stillPending = yield* runtimeOf(fixture.threadId);
    expect(
      (stillPending?.runtimePayload as { importedTranscripts?: unknown } | undefined)
        ?.importedTranscripts,
    ).toBeUndefined();
    // Once the database appears and the copy lands, the duplicate
    // copy records alongside the primary.
    yield* fixture.writeSourceState("late snapshot");
    expect(yield* fixture.runImport([fixture.antigravityCandidate, duplicate])).toEqual({
      importedCount: 0,
      skippedCount: 0,
    });
    expect(yield* fixture.readDestinationState).toBe("late snapshot");
    const recorded = yield* runtimeOf(fixture.threadId);
    expect(
      (recorded?.runtimePayload as { importedTranscripts?: ReadonlyArray<unknown> } | undefined)
        ?.importedTranscripts,
    ).toHaveLength(2);
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("a symlinked destination refusal on refresh does not advance the title or baseline", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
    expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });

    const conversationsDir = path.dirname(fixture.destinationDatabase);
    const external = path.join(fixture.root, "external-conversations");
    yield* fs.makeDirectory(external, { recursive: true });
    yield* fs.rename(
      fixture.destinationDatabase,
      path.join(external, `${fixture.conversationId}.db`),
    );
    yield* fs.remove(conversationsDir, { recursive: true, force: true });
    yield* fs.symlink(external, conversationsDir);

    const continued = {
      ...fixture.antigravityCandidate,
      source: {
        ...fixture.antigravityCandidate.source,
        size: 101,
        mtimeMs: 3,
        title: "Refused title",
      },
      thread: {
        ...fixture.antigravityCandidate.thread,
        title: "Refused title",
        messages: [
          { role: "user" as const, text: "Fix it", createdAt: timestamp },
          { role: "assistant" as const, text: "Fixed, continued", createdAt: timestamp },
        ],
      },
    };
    expect(yield* fixture.runImport(continued)).toEqual({ importedCount: 0, skippedCount: 0 });
    expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
      "Imported thread",
    );
    expect(
      (
        (yield* runtimeOf(fixture.threadId))?.runtimePayload as {
          importedTranscripts?: ReadonlyArray<unknown>;
        }
      )?.importedTranscripts,
    ).toEqual([
      expect.objectContaining({
        size: 101,
        mtimeMs: 3,
        title: "Imported thread",
        seenTitle: "Refused title",
      }),
    ]);

    // Restore conversations directory and verify non-.db destination symlinks
    // (.meta, -wal, brain/<id>) also block title/baseline advancement even when .db is absent.
    yield* fs.remove(conversationsDir, { force: true });
    yield* fs.makeDirectory(conversationsDir, { recursive: true });
    const brainDir = path.join(path.dirname(conversationsDir), "brain");
    const brainEntry = path.join(brainDir, fixture.conversationId);
    const externalTarget = path.join(fixture.root, "external-leaf");
    yield* fs.makeDirectory(externalTarget, { recursive: true });
    yield* fs.writeFileString(path.join(fixture.root, "external-leaf-file"), "external");
    for (const [offset, linkPath, target] of [
      [
        1,
        `${fixture.destinationDatabase.slice(0, -3)}.meta`,
        path.join(fixture.root, "external-leaf-file"),
      ],
      [2, `${fixture.destinationDatabase}-wal`, path.join(fixture.root, "external-leaf-file")],
      [3, brainEntry, externalTarget],
    ] as const) {
      yield* fs.remove(linkPath, { recursive: true, force: true });
      yield* fs.makeDirectory(path.dirname(linkPath), { recursive: true });
      yield* fs.symlink(target, linkPath);
      const nonDbRefused = {
        ...continued,
        source: {
          ...continued.source,
          size: 101 + offset,
          mtimeMs: 3 + offset,
          title: `Refused leaf ${offset}`,
        },
        thread: {
          ...continued.thread,
          title: `Refused leaf ${offset}`,
        },
      };
      expect(yield* fixture.runImport(nonDbRefused)).toEqual({ importedCount: 0, skippedCount: 0 });
      expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
        "Imported thread",
      );
      expect(
        (
          (yield* runtimeOf(fixture.threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<unknown>;
          }
        )?.importedTranscripts,
      ).toEqual([
        expect.objectContaining({
          size: 101 + offset,
          mtimeMs: 3 + offset,
          title: "Imported thread",
          seenTitle: `Refused leaf ${offset}`,
        }),
      ]);
      yield* fs.remove(linkPath, { force: true });
    }
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "a duplicate after a refused refresh with no previous title does not record the refused title",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const sql = yield* SqlClient.SqlClient;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const fixture = yield* makeAntigravityImportFixture({ withDatabase: true });
      expect(yield* fixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });

      // Simulate a legacy recorded transcript that had no baseline title.
      const { title: _dropped, ...legacySource } = fixture.antigravityCandidate.source;
      yield* sql`
        UPDATE provider_session_runtime
        SET runtime_payload_json = ${JSON.stringify({
          cwd: fixture.root,
          importedTranscripts: [legacySource],
        })}
        WHERE thread_id = ${fixture.threadId}
      `;

      const continued = {
        ...fixture.antigravityCandidate,
        source: {
          ...fixture.antigravityCandidate.source,
          size: 101,
          mtimeMs: 3,
          title: "Refused title",
        },
        thread: {
          ...fixture.antigravityCandidate.thread,
          title: "Refused title",
          messages: [
            { role: "user" as const, text: "Fix it", createdAt: timestamp },
            { role: "assistant" as const, text: "Fixed, continued", createdAt: timestamp },
          ],
        },
      };
      const duplicate = {
        _tag: "Duplicate" as const,
        source: { ...continued.source, filePath: "/tmp/refused-duplicate.jsonl" },
      };
      yield* fs.writeFileString(fixture.sourceDatabase, "not a sqlite database");
      expect(yield* fixture.runImport([continued, duplicate])).toEqual({
        importedCount: 0,
        skippedCount: 0,
      });
      expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
        "Imported thread",
      );
      const transcripts =
        (
          (yield* runtimeOf(fixture.threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts ?? [];
      expect(transcripts).toHaveLength(2);
      for (const entry of transcripts) {
        expect(entry.title).toBeUndefined();
        expect(entry.seenTitle).toBe("Refused title");
      }

      // A later pass with no message changes must preserve the omitted title baseline too.
      expect(yield* fixture.runImport(continued)).toEqual({ importedCount: 0, skippedCount: 0 });
      const afterSecondPass =
        (
          (yield* runtimeOf(fixture.threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts ?? [];
      expect(afterSecondPass.at(-1)?.title).toBeUndefined();
      expect(afterSecondPass.at(-1)?.seenTitle).toBe("Refused title");

      // Once a later refresh copies successfully, the recorded baseline
      // restores title instead of staying permanently stripped.
      yield* fs.remove(fixture.sourceDatabase, { force: true });
      yield* fixture.writeSourceState("recovered snapshot");
      const recovered = {
        ...continued,
        source: {
          ...continued.source,
          size: 102,
          mtimeMs: 4,
          title: "Recovered title",
        },
        thread: {
          ...continued.thread,
          title: "Recovered title",
          messages: [
            ...continued.thread.messages,
            { role: "user" as const, text: "One more", createdAt: timestamp },
          ],
        },
      };
      expect(yield* fixture.runImport(recovered)).toEqual({ importedCount: 0, skippedCount: 0 });
      expect(yield* fixture.readDestinationState).toBe("recovered snapshot");
      expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
        "Recovered title",
      );
      const afterRecovery =
        (
          (yield* runtimeOf(fixture.threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts ?? [];
      expect(afterRecovery.at(-1)?.title).toBe("Recovered title");
      expect(afterRecovery.at(-1)?.seenTitle).toBe("Recovered title");

      // Subsequent renames keep working because thread title and baseline stay aligned.
      const renamedAfterRecovery = {
        ...recovered,
        source: { ...recovered.source, title: "After recovery rename" },
        thread: { ...recovered.thread, title: "After recovery rename" },
      };
      expect(yield* fixture.runImport(renamedAfterRecovery)).toEqual({
        importedCount: 0,
        skippedCount: 0,
      });
      expect((yield* projections.getThreadRecords(fixture.threadId, [])).thread.title).toBe(
        "After recovery rename",
      );
      const afterRename =
        (
          (yield* runtimeOf(fixture.threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts ?? [];
      expect(afterRename.at(-1)?.title).toBe("After recovery rename");
      expect(afterRename.at(-1)?.seenTitle).toBe("After recovery rename");
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "a creation retry with a changed source title keeps thread title and baseline aligned",
  () =>
    Effect.gen(function* () {
      const projections = yield* ProjectionStore.ProjectionStoreV2;

      const copiedFixture = yield* makeAntigravityImportFixture({ withDatabase: false });
      expect(yield* copiedFixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
      yield* copiedFixture.writeSourceState("late snapshot");
      const retried = {
        ...copiedFixture.antigravityCandidate,
        source: { ...copiedFixture.antigravityCandidate.source, title: "Retried title" },
        thread: { ...copiedFixture.antigravityCandidate.thread, title: "Retried title" },
      };
      expect(yield* copiedFixture.runImport(retried)).toEqual({
        importedCount: 0,
        skippedCount: 0,
      });
      expect(yield* copiedFixture.readDestinationState).toBe("late snapshot");
      expect((yield* projections.getThreadRecords(copiedFixture.threadId, [])).thread.title).toBe(
        "Retried title",
      );
      const retriedTranscripts =
        (
          (yield* runtimeOf(copiedFixture.threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts ?? [];
      expect(retriedTranscripts.at(-1)).toMatchObject({
        title: "Retried title",
        seenTitle: "Retried title",
      });

      const renamed = {
        ...retried,
        source: { ...retried.source, title: "Later source title" },
        thread: { ...retried.thread, title: "Later source title" },
      };
      expect(yield* copiedFixture.runImport(renamed)).toEqual({
        importedCount: 0,
        skippedCount: 0,
      });
      expect((yield* projections.getThreadRecords(copiedFixture.threadId, [])).thread.title).toBe(
        "Later source title",
      );
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "a refused creation retry with an absent snapshot keeps thread title and baseline aligned",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const projections = yield* ProjectionStore.ProjectionStoreV2;

      const refusedFixture = yield* makeAntigravityImportFixture({ withDatabase: false });
      expect(yield* refusedFixture.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
      yield* fs.makeDirectory(path.dirname(refusedFixture.sourceDatabase), { recursive: true });
      yield* fs.writeFileString(refusedFixture.sourceDatabase, "not a sqlite database");
      const refusedRetry = {
        ...refusedFixture.antigravityCandidate,
        source: { ...refusedFixture.antigravityCandidate.source, title: "Absent refused title" },
        thread: { ...refusedFixture.antigravityCandidate.thread, title: "Absent refused title" },
      };
      expect(yield* refusedFixture.runImport(refusedRetry)).toEqual({
        importedCount: 0,
        skippedCount: 0,
      });
      expect((yield* projections.getThreadRecords(refusedFixture.threadId, [])).thread.title).toBe(
        "Absent refused title",
      );
      const refusedTranscripts =
        (
          (yield* runtimeOf(refusedFixture.threadId))?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts ?? [];
      expect(refusedTranscripts.at(-1)).toMatchObject({
        title: "Absent refused title",
        seenTitle: "Absent refused title",
      });
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

const renameThreadTo = (threadId: ThreadId, title: string, suffix: string, titleRenamed = false) =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const { thread } = yield* projections.getThreadRecords(threadId, []);
    yield* sink.write({
      events: [
        {
          id: EventId.make(`${threadId}:${suffix}`),
          type: "thread.metadata-updated",
          threadId,
          providerInstanceId: thread.providerInstanceId,
          occurredAt: now,
          payload: { ...thread, title, ...(titleRenamed ? { titleRenamed: true } : {}) },
        },
      ],
    });
  });

const lastImportedTranscript = (threadId: ThreadId) =>
  runtimeOf(threadId).pipe(
    Effect.map((runtime) =>
      (
        (
          runtime?.runtimePayload as {
            importedTranscripts?: ReadonlyArray<{ title?: string; seenTitle?: string }>;
          }
        )?.importedTranscripts ?? []
      ).at(-1),
    ),
  );

it.effect(
  "manual rename to Custom survives legacy no-baseline copied, matching, and refused refreshes",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const sql = yield* SqlClient.SqlClient;
      const projections = yield* ProjectionStore.ProjectionStoreV2;

      const legacy = yield* makeAntigravityImportFixture({ withDatabase: true });
      expect(yield* legacy.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
      const { title: _dropped, ...legacySource } = legacy.antigravityCandidate.source;
      yield* sql`
        UPDATE provider_session_runtime
        SET runtime_payload_json = ${JSON.stringify({
          cwd: legacy.root,
          importedTranscripts: [legacySource],
        })}
        WHERE thread_id = ${legacy.threadId}
      `;
      yield* renameThreadTo(legacy.threadId, "Custom", "manual-legacy");

      // Copied refresh with a new source title preserves "Custom" and keeps title omitted.
      yield* legacy.writeSourceState("legacy refreshed");
      const legacyCopied = {
        ...legacy.antigravityCandidate,
        source: {
          ...legacy.antigravityCandidate.source,
          size: 101,
          mtimeMs: 3,
          title: "Source V2",
        },
        thread: {
          ...legacy.antigravityCandidate.thread,
          title: "Source V2",
          messages: [
            { role: "user" as const, text: "Fix it", createdAt: timestamp },
            { role: "assistant" as const, text: "Fixed V2", createdAt: timestamp },
          ],
        },
      };
      expect(yield* legacy.runImport(legacyCopied)).toEqual({ importedCount: 0, skippedCount: 0 });
      expect((yield* projections.getThreadRecords(legacy.threadId, [])).thread.title).toBe(
        "Custom",
      );
      expect((yield* lastImportedTranscript(legacy.threadId))?.title).toBeUndefined();
      expect((yield* lastImportedTranscript(legacy.threadId))?.seenTitle).toBe("Source V2");

      // Source title matching "Custom" must NOT adopt "Custom" as baseline.
      yield* legacy.writeSourceState("legacy matches custom");
      const legacyMatchesCustom = {
        ...legacyCopied,
        source: { ...legacyCopied.source, size: 102, mtimeMs: 4, title: "Custom" },
        thread: {
          ...legacyCopied.thread,
          title: "Custom",
          messages: [
            ...legacyCopied.thread.messages,
            { role: "user" as const, text: "Matching title", createdAt: timestamp },
          ],
        },
      };
      expect(yield* legacy.runImport(legacyMatchesCustom)).toEqual({
        importedCount: 0,
        skippedCount: 0,
      });
      expect((yield* lastImportedTranscript(legacy.threadId))?.title).toBeUndefined();
      expect((yield* lastImportedTranscript(legacy.threadId))?.seenTitle).toBe("Custom");

      // Subsequent refusal (present snapshot) preserves "Custom" and keeps title omitted.
      yield* fs.writeFileString(legacy.sourceDatabase, "not a sqlite database");
      const legacyRefused = {
        ...legacyMatchesCustom,
        source: { ...legacyMatchesCustom.source, size: 103, mtimeMs: 5, title: "Source V3" },
        thread: {
          ...legacyMatchesCustom.thread,
          title: "Source V3",
          messages: [
            ...legacyMatchesCustom.thread.messages,
            { role: "user" as const, text: "Refused turn", createdAt: timestamp },
          ],
        },
      };
      expect(yield* legacy.runImport(legacyRefused)).toEqual({ importedCount: 0, skippedCount: 0 });
      expect((yield* projections.getThreadRecords(legacy.threadId, [])).thread.title).toBe(
        "Custom",
      );
      expect((yield* lastImportedTranscript(legacy.threadId))?.title).toBeUndefined();
      expect((yield* lastImportedTranscript(legacy.threadId))?.seenTitle).toBe("Source V3");
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("manual rename to Custom survives an unrecorded copied creation retry", () =>
  Effect.gen(function* () {
    const projections = yield* ProjectionStore.ProjectionStoreV2;

    const retryCopied = yield* makeAntigravityImportFixture({ withDatabase: false });
    expect(yield* retryCopied.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    yield* renameThreadTo(retryCopied.threadId, "Custom", "manual-retry-copied");
    yield* retryCopied.writeSourceState("late snapshot");
    const retryCopiedCandidate = {
      ...retryCopied.antigravityCandidate,
      source: { ...retryCopied.antigravityCandidate.source, title: "Retried title" },
      thread: { ...retryCopied.antigravityCandidate.thread, title: "Retried title" },
    };
    expect(yield* retryCopied.runImport(retryCopiedCandidate)).toEqual({
      importedCount: 0,
      skippedCount: 0,
    });
    expect(yield* retryCopied.readDestinationState).toBe("late snapshot");
    expect((yield* projections.getThreadRecords(retryCopied.threadId, [])).thread.title).toBe(
      "Custom",
    );
    expect((yield* lastImportedTranscript(retryCopied.threadId))?.title).toBeUndefined();
    expect((yield* lastImportedTranscript(retryCopied.threadId))?.seenTitle).toBe("Retried title");

    // Later source rename after unrecorded copied retry still preserves "Custom".
    const retryCopiedLater = {
      ...retryCopiedCandidate,
      source: { ...retryCopiedCandidate.source, size: 101, mtimeMs: 3, title: "Later title" },
      thread: {
        ...retryCopiedCandidate.thread,
        title: "Later title",
        messages: [
          ...retryCopiedCandidate.thread.messages,
          { role: "user" as const, text: "Later", createdAt: timestamp },
        ],
      },
    };
    expect(yield* retryCopied.runImport(retryCopiedLater)).toEqual({
      importedCount: 0,
      skippedCount: 0,
    });
    expect((yield* projections.getThreadRecords(retryCopied.threadId, [])).thread.title).toBe(
      "Custom",
    );
    expect((yield* lastImportedTranscript(retryCopied.threadId))?.title).toBeUndefined();
    expect((yield* lastImportedTranscript(retryCopied.threadId))?.seenTitle).toBe("Later title");
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect(
  "manual rename to Custom survives an unrecorded refused creation retry with absent snapshot",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const projections = yield* ProjectionStore.ProjectionStoreV2;

      const retryRefused = yield* makeAntigravityImportFixture({ withDatabase: false });
      expect(yield* retryRefused.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
      yield* renameThreadTo(retryRefused.threadId, "Custom", "manual-retry-refused", true);
      yield* fs.makeDirectory(path.dirname(retryRefused.sourceDatabase), { recursive: true });
      yield* fs.writeFileString(retryRefused.sourceDatabase, "not a sqlite database");
      const retryRefusedCandidate = {
        ...retryRefused.antigravityCandidate,
        source: { ...retryRefused.antigravityCandidate.source, title: "Absent refused title" },
        thread: { ...retryRefused.antigravityCandidate.thread, title: "Absent refused title" },
      };
      expect(yield* retryRefused.runImport(retryRefusedCandidate)).toEqual({
        importedCount: 0,
        skippedCount: 0,
      });
      expect((yield* projections.getThreadRecords(retryRefused.threadId, [])).thread.title).toBe(
        "Custom",
      );
      expect((yield* lastImportedTranscript(retryRefused.threadId))?.title).toBeUndefined();
      expect((yield* lastImportedTranscript(retryRefused.threadId))?.seenTitle).toBe(
        "Absent refused title",
      );
    }).pipe(Effect.scoped, Effect.provide(persistence)),
);

it.effect("manual rename to Custom survives recovery after a refused no-baseline refresh", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const sql = yield* SqlClient.SqlClient;
    const projections = yield* ProjectionStore.ProjectionStoreV2;

    const recoveryManual = yield* makeAntigravityImportFixture({ withDatabase: true });
    expect(yield* recoveryManual.runImport()).toEqual({ importedCount: 1, skippedCount: 0 });
    const { title: _dropped, ...legacyRecoverySource } = recoveryManual.antigravityCandidate.source;
    yield* sql`
      UPDATE provider_session_runtime
      SET runtime_payload_json = ${JSON.stringify({
        cwd: recoveryManual.root,
        importedTranscripts: [legacyRecoverySource],
      })}
      WHERE thread_id = ${recoveryManual.threadId}
    `;
    yield* fs.writeFileString(recoveryManual.sourceDatabase, "not a sqlite database");
    const refusedFirst = {
      ...recoveryManual.antigravityCandidate,
      source: {
        ...recoveryManual.antigravityCandidate.source,
        size: 101,
        mtimeMs: 3,
        title: "Refused title",
      },
      thread: {
        ...recoveryManual.antigravityCandidate.thread,
        title: "Refused title",
        messages: [
          { role: "user" as const, text: "Fix it", createdAt: timestamp },
          { role: "assistant" as const, text: "Refused reply", createdAt: timestamp },
        ],
      },
    };
    expect(yield* recoveryManual.runImport(refusedFirst)).toEqual({
      importedCount: 0,
      skippedCount: 0,
    });
    yield* renameThreadTo(recoveryManual.threadId, "Custom", "manual-before-recovery");
    yield* fs.remove(recoveryManual.sourceDatabase, { force: true });
    yield* recoveryManual.writeSourceState("recovered after custom");
    const recoveredAfterCustom = {
      ...refusedFirst,
      source: { ...refusedFirst.source, size: 102, mtimeMs: 4, title: "Recovered title" },
      thread: {
        ...refusedFirst.thread,
        title: "Recovered title",
        messages: [
          ...refusedFirst.thread.messages,
          { role: "user" as const, text: "After recovery", createdAt: timestamp },
        ],
      },
    };
    expect(yield* recoveryManual.runImport(recoveredAfterCustom)).toEqual({
      importedCount: 0,
      skippedCount: 0,
    });
    expect(yield* recoveryManual.readDestinationState).toBe("recovered after custom");
    expect((yield* projections.getThreadRecords(recoveryManual.threadId, [])).thread.title).toBe(
      "Custom",
    );
    expect((yield* lastImportedTranscript(recoveryManual.threadId))?.title).toBeUndefined();
    expect((yield* lastImportedTranscript(recoveryManual.threadId))?.seenTitle).toBe(
      "Recovered title",
    );
  }).pipe(Effect.scoped, Effect.provide(persistence)),
);
