import {
  asTypedStorage,
  compactionDeleteKey,
  objKey,
  type Head,
  type RepoStateSchema,
} from "./repoState";
import type { RepoActivity } from "@/worker/common";
import type { PackCatalogRow } from "./db/schema";
import type { ReceiveCommand } from "@/worker/git/operations/validation";

import { DurableObject } from "cloudflare:workers";

import { doPrefix } from "@/worker/keys";
import { text, createLogger } from "@/worker/common";
import { clearRepositoryStorage, removePack, type RemovePackResult } from "./packOperations";
import {
  abortCompactionLease,
  abortReceiveLease,
  type BeginCompactionResult,
  beginCompactionState,
  beginReceiveLease,
  type ClearCompactionRequestResult,
  clearCompactionRequestState,
  clearExpiredLeases,
  type CommitCompactionResult,
  commitCompactionState,
  finalizeReceiveState,
  type PreviewCompactionResult,
  previewCompactionState,
  type RequestCompactionResult,
  requestCompactionState,
  rearmCompactionQueueFromAlarm,
  resolveCompactionPublication,
  resolveReceivePublication,
  type StagedPack,
  getActivePackCatalogSnapshot,
  getRepoActivitySnapshot,
} from "./catalog";
import { getRefs, setRefs, resolveHead, setHead, getHeadAndRefs } from "./refs";
import { handleIdleAndMaintenance } from "./maintenance";
import { retryPendingCompactionDeletes } from "./catalog/compaction/cleanup";
import {
  debugState,
  type DebugObjectKind,
  type DebugObjectSnapshot,
  type DebugStateSnapshot,
} from "./debug";
import { migrate } from "drizzle-orm/durable-sqlite/migrator";
import { getDb, listPackCatalog } from "./db";
import migrations from "../../../../drizzle/repo-do/migrations.js";
import {
  ensureAccessAndAlarm,
  touchAndMaybeSchedule,
  type RepoDOAccessContext,
} from "./repoDO/access";
import { seedMinimalRepoState } from "./repoDO/seeding";

/**
 * Repository Durable Object (per-repo authority)
 *
 * Responsibilities
 * - Acts as the strongly consistent source of truth for repository metadata.
 * - Stores refs, HEAD, and pack catalog state in DO storage/SQLite.
 * - All operations are provided as typed RPC methods on the class.
 *
 * Read Path (RPC)
 * - Correctness reads live in worker-local pack-first helpers under `src/worker/git/object-store/`.
 * - There is no public HTTP endpoint for object reads; this keeps internal state access typed
 *   and easy to audit.
 *
 * Write Path
 * - Streaming receive: the Worker writes staged `.pack` and `.idx` data to R2, then
 *   commits refs and pack-catalog metadata through typed DO RPCs.
 *
 * Maintenance & Background Work
 * - `alarm()` handles: lease cleanup, compaction queue re-arm, idle cleanup.
 * - The DO is the metadata authority; the data plane lives in R2 packs.
 */
export class RepoDurableObject extends DurableObject {
  declare env: Env;
  private lastAccessMemMs: number | undefined;

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    ctx.blockConcurrencyWhile(async () => {
      this.lastAccessMemMs = await ctx.storage.get("lastAccessMs");
      const db = getDb(ctx.storage);
      await migrate(db, migrations);
      // The constructor also runs before `alarm()`. Do not touch
      // `lastAccessMs` here, or an alarm wakeup would make an idle object look
      // freshly accessed and would keep cleanup from ever seeing it as idle.
    });
  }

  async fetch(request: Request): Promise<Response> {
    try {
      await this.touchAndMaybeSchedule();
    } catch {}
    this.logger.debug("fetch", { path: new URL(request.url).pathname, method: request.method });
    return text("Not found\n", 404);
  }

  async alarm(): Promise<void> {
    this.logger.debug("alarm:start", {});

    await clearExpiredLeases(this.ctx, this.logger);
    const pendingDeletes = await retryPendingCompactionDeletes(this.ctx, this.env, this.logger);

    if (
      await rearmCompactionQueueFromAlarm({ ctx: this.ctx, env: this.env, logger: this.logger })
    ) {
      return;
    }

    // A pending deletion has its own alarm. Idle cleanup must not cancel it.
    if (!pendingDeletes) await handleIdleAndMaintenance(this.ctx, this.env, this.logger);
    this.logger.debug("alarm:end", {});
  }

  private async touchAndMaybeSchedule(): Promise<void> {
    await touchAndMaybeSchedule(this.accessContext());
  }

  private async ensureAccessAndAlarm(): Promise<void> {
    await ensureAccessAndAlarm(this.accessContext());
  }

  private accessContext(): RepoDOAccessContext {
    return {
      ctx: this.ctx,
      env: this.env,
      logger: this.logger,
      getLastAccessMemMs: () => this.lastAccessMemMs,
      setLastAccessMemMs: (value) => {
        this.lastAccessMemMs = value;
      },
    };
  }

  public async listRefs(): Promise<{ name: string; oid: string }[]> {
    await this.ensureAccessAndAlarm();
    return await getRefs(this.ctx);
  }

  public async setRefs(refs: { name: string; oid: string }[]): Promise<void> {
    await this.ensureAccessAndAlarm();
    await setRefs(this.ctx, refs);
  }

  public async getHead(): Promise<Head> {
    await this.ensureAccessAndAlarm();
    return await resolveHead(this.ctx);
  }

  public async setHead(head: Head): Promise<void> {
    await this.ensureAccessAndAlarm();
    await setHead(this.ctx, head);
  }

  public async getHeadAndRefs(): Promise<{ head: Head; refs: { name: string; oid: string }[] }> {
    await this.ensureAccessAndAlarm();
    return await getHeadAndRefs(this.ctx);
  }

  public async getActivePackCatalog(): Promise<PackCatalogRow[]> {
    await this.ensureAccessAndAlarm();
    return await getActivePackCatalogSnapshot(this.ctx);
  }

  public async getRepoActivity(): Promise<RepoActivity | null> {
    await this.ensureAccessAndAlarm();
    const snapshot = await getRepoActivitySnapshot(this.ctx);
    if (snapshot.state === "idle") return null;
    return {
      state: snapshot.state,
      startedAt: snapshot.lease.createdAt,
      expiresAt: snapshot.lease.expiresAt,
    };
  }

  public async beginReceive() {
    await this.ensureAccessAndAlarm();
    return await this.ctx.storage.transaction(() => beginReceiveLease(this.ctx, this.logger));
  }

  public async abortReceive(token: string): Promise<boolean> {
    await this.ensureAccessAndAlarm();
    return await abortReceiveLease(this.ctx, token);
  }

  public async finalizeReceive(args: {
    token: string;
    commands: ReceiveCommand[];
    stagedPack?: StagedPack;
  }) {
    await this.ensureAccessAndAlarm();
    // In this SQLite-backed DO, a storage transaction includes both the
    // catalog DAL and DO KV. Keep all R2 and queue I/O outside publication.
    return await this.ctx.storage.transaction(() =>
      finalizeReceiveState({ ...args, ctx: this.ctx, env: this.env, logger: this.logger })
    );
  }

  public async resolveReceivePublication(args: { token: string; packKey?: string }) {
    const result = await this.ctx.storage.transaction(() =>
      resolveReceivePublication(this.ctx, args.token, args.packKey)
    );
    this.logger.warn("receive:publication-resolved", {
      packKey: args.packKey,
      status: result.status,
    });
    return result;
  }

  public async beginCompaction(): Promise<BeginCompactionResult> {
    await this.ensureAccessAndAlarm();
    return await this.ctx.storage.transaction(() =>
      beginCompactionState({
        ctx: this.ctx,
        env: this.env,
        prefix: this.prefix(),
        logger: this.logger,
      })
    );
  }

  public async abortCompaction(token: string, blockedPacksetVersion?: number): Promise<boolean> {
    await this.ensureAccessAndAlarm();
    return await this.ctx.storage.transaction(() =>
      abortCompactionLease(this.ctx, token, blockedPacksetVersion, this.logger)
    );
  }

  public async commitCompaction(args: {
    token: string;
    sourcePacks: PackCatalogRow[];
    targetTier: number;
    packsetVersion: number;
    stagedPack: StagedPack;
  }): Promise<CommitCompactionResult> {
    await this.ensureAccessAndAlarm();
    return await this.ctx.storage.transaction(() =>
      commitCompactionState({ ...args, ctx: this.ctx, env: this.env, logger: this.logger })
    );
  }

  public async resolveCompactionPublication(args: { token: string; packKey: string }) {
    const result = await this.ctx.storage.transaction(() =>
      resolveCompactionPublication(this.ctx, args.token, args.packKey)
    );
    this.logger.warn("compaction:publication-resolved", {
      packKey: args.packKey,
      status: result.status,
    });
    return result;
  }

  public async completeCompactionDelete(cleanupId: string): Promise<void> {
    const cleared = await this.ctx.storage.delete(compactionDeleteKey(cleanupId));
    this.logger.info("compaction:delete-acknowledged", { cleanupId, cleared });
  }

  public async previewCompaction(): Promise<PreviewCompactionResult> {
    await this.ensureAccessAndAlarm();
    return await previewCompactionState({
      ctx: this.ctx,
      env: this.env,
      prefix: this.prefix(),
      logger: this.logger,
    });
  }

  public async requestCompaction(): Promise<RequestCompactionResult> {
    await this.ensureAccessAndAlarm();
    return await requestCompactionState({
      ctx: this.ctx,
      env: this.env,
      prefix: this.prefix(),
      logger: this.logger,
    });
  }

  public async clearCompactionRequest(): Promise<ClearCompactionRequestResult> {
    await this.ensureAccessAndAlarm();
    return await clearCompactionRequestState({
      ctx: this.ctx,
      logger: this.logger,
    });
  }

  public async debugState(): Promise<DebugStateSnapshot> {
    await this.ensureAccessAndAlarm();
    return await debugState(this.ctx, this.env);
  }

  // Diagnostics report membership in all catalog rows. The Worker uses
  // only the active rows to resolve objects and performs every R2 read.
  public async debugObjectSnapshot(
    oid: string,
    kind: DebugObjectKind
  ): Promise<DebugObjectSnapshot> {
    await this.ensureAccessAndAlarm();
    const catalog = await listPackCatalog(getDb(this.ctx.storage));
    const store = asTypedStorage<RepoStateSchema>(this.ctx.storage);
    const loose = await store.get(objKey(oid));
    this.logger.debug("debug:object-snapshot", {
      oid,
      kind,
      packs: catalog.length,
      hasLoose: !!loose,
    });
    return { catalog, hasLoose: !!loose, looseData: kind === "commit" ? loose : undefined };
  }

  // The Worker learns the tree OID only after decoding the commit.
  public async debugHasLooseObject(oid: string): Promise<boolean> {
    await this.ensureAccessAndAlarm();
    const hasLoose = !!(await this.ctx.storage.get(objKey(oid)));
    this.logger.debug("debug:loose-presence", { oid, hasLoose });
    return hasLoose;
  }

  private prefix() {
    return doPrefix(this.ctx.id.toString());
  }

  private get logger() {
    return createLogger(this.env.LOG_LEVEL, {
      service: "RepoDO",
      doId: this.ctx.id.toString(),
    });
  }

  public async seedMinimalRepo(
    withPack: boolean = true
  ): Promise<{ commitOid: string; treeOid: string }> {
    await this.ensureAccessAndAlarm();
    return await seedMinimalRepoState({
      ctx: this.ctx,
      env: this.env,
      prefix: this.prefix(),
      withPack,
    });
  }

  // DO-only storage clear used by the `repository-delete` queue consumer
  // after R2 cleanup. Callers must NOT chain this from a Worker handler that
  // also enumerates R2 - that would be the forbidden Worker -> DO -> R2 hop.
  public async clearRepositoryStorage(): Promise<{ deletedDO: boolean }> {
    return await clearRepositoryStorage(this.ctx, this.env);
  }

  public async removePack(packKey: string): Promise<RemovePackResult> {
    await this.ensureAccessAndAlarm();
    return await removePack(this.ctx, this.env, packKey);
  }
}
