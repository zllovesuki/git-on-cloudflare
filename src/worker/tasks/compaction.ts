import type { CacheContext } from "@/worker/cache";
import type { Logger } from "@/worker/common/logger";
import type { OrderedPackSnapshotEntry } from "@/worker/git/operations/fetch/types";
import type { RepoDurableObject } from "@/worker/do/repo/repoDO";
import type { PackCatalogRow } from "@/worker/do/repo/db/schema";
import type { CommitCompactionResult, PublicationResolution } from "@/worker/do/repo/catalog";

import {
  type CompactionDeleteQueueMessage,
  type CompactionQueueMessage,
  type RepoQueueMessageHandle,
} from "./types";

import { getRepoStubByDoId } from "@/worker/common";
import { COMPACTION_DELETE_DELAY_SECONDS } from "@/worker/do/repo/catalog/shared";
import { loadIdxView } from "@/worker/git/object-store";
import { type SubrequestLimiter } from "@/worker/git/operations/limits";
import { scanPack, resolveDeltasAndWriteIdx } from "@/worker/git/pack/indexer";
import { rewritePackResult } from "@/worker/git/pack/rewrite";
import { selectUniquePackEntries } from "@/worker/git/pack/snapshot";
import {
  deleteStagedPack,
  stagePackToR2,
  type StagedPackUpload,
} from "@/worker/git/receive/r2Upload";
import { compactionPackKey, packIndexKey, packRefsKey } from "@/worker/keys";
import { createQueueTaskContext, logSoftBudgetExhausted, retryQueueMessage } from "./context";

const COMPACTION_SUBREQUEST_BUDGET = 7_500;
const COMPACTION_RETRY_DELAY_SECONDS = 30;
const COMPACTION_CONFLICT_RETRY_DELAY_SECONDS = 10;

function countCompactionSubrequest(cacheCtx: CacheContext, log: Logger, op: string, n = 1): void {
  logSoftBudgetExhausted({
    cacheCtx,
    log,
    flagPrefix: "compaction-soft-budget",
    op,
    count: n,
  });
}

async function cleanupStagedCompaction(args: {
  stagedUpload: StagedPackUpload | undefined;
  log: Logger;
  reason: string;
}) {
  if (!args.stagedUpload) return;
  try {
    await deleteStagedPack(args.stagedUpload);
  } catch (error) {
    args.log.warn("compaction:cleanup-failed", {
      reason: args.reason,
      packKey: args.stagedUpload.packKey,
      error: String(error),
    });
  }
}

async function abortCompactionLease(args: {
  stub: DurableObjectStub<RepoDurableObject>;
  leaseToken: string | undefined;
  limiter: SubrequestLimiter;
  cacheCtx: CacheContext;
  log: Logger;
  reason: string;
  blockedPacksetVersion?: number;
}) {
  const leaseToken = args.leaseToken;
  if (!leaseToken) return;
  try {
    countCompactionSubrequest(args.cacheCtx, args.log, "do:abort-compaction");
    const cleared = await args.limiter.run("do:abort-compaction", async () => {
      return await args.stub.abortCompaction(leaseToken, args.blockedPacksetVersion);
    });
    if (!cleared) {
      args.log.warn("compaction:abort-missed", {
        reason: args.reason,
        leaseToken: args.leaseToken,
      });
      return;
    }
    args.log.info("compaction:abort-complete", {
      reason: args.reason,
      leaseToken,
    });
  } catch (error) {
    args.log.warn("compaction:abort-failed", {
      reason: args.reason,
      leaseToken: args.leaseToken,
      error: String(error),
    });
  }
}

export async function handleCompactionMessage(
  message: Omit<RepoQueueMessageHandle<CompactionQueueMessage>, "body">,
  body: CompactionQueueMessage,
  env: Env,
  ctx: ExecutionContext
): Promise<void> {
  const repoLabel = body.repoId || `do:${body.doId}`;
  const task = createQueueTaskContext({
    env,
    ctx,
    repoLabel,
    operation: "compaction",
    subrequestBudget: COMPACTION_SUBREQUEST_BUDGET,
  });
  const log = task.logFor({
    service: "CompactionQueue",
    repoId: repoLabel,
    doId: body.doId,
  });
  const stub = getRepoStubByDoId(env, body.doId);
  const { cacheCtx, limiter } = task;

  let stagedUpload: StagedPackUpload | undefined;
  let leaseToken: string | undefined;

  try {
    countCompactionSubrequest(cacheCtx, log, "do:begin-compaction");
    const begin = await limiter.run("do:begin-compaction", async () => {
      return await stub.beginCompaction();
    });
    if (!begin.ok) {
      if (begin.status === "busy" && begin.reason === "receive-active") {
        log.info("compaction:busy-retry", { reason: begin.reason });
        retryQueueMessage(message, COMPACTION_CONFLICT_RETRY_DELAY_SECONDS);
        return;
      }

      log.info("compaction:skip", {
        status: begin.status,
        reason: "reason" in begin ? begin.reason : undefined,
      });
      message.ack();
      return;
    }

    leaseToken = begin.lease.token;
    cacheCtx.memo = cacheCtx.memo || {};
    cacheCtx.memo.packCatalog = begin.activeCatalog;

    async function loadPack(row: PackCatalogRow): Promise<OrderedPackSnapshotEntry> {
      const { packKey, packBytes } = row;
      const idx = await loadIdxView(env, packKey, cacheCtx, packBytes);
      if (!idx) {
        log.warn("compaction:index-unavailable", { packKey });
        throw new Error("A required compaction index is unavailable.");
      }
      return { packKey, packBytes, idx };
    }

    // Keep source entries authoritative. A newer duplicate REF_DELTA could
    // otherwise shadow its own base. Only open unrelated indexes if a delta
    // needs an external base, in the original newest-first catalog order.
    const sourcePacks = await Promise.all(begin.sourcePacks.map(loadPack));
    const neededEntries = selectUniquePackEntries(sourcePacks);
    const sourceKeySet = new Set(begin.sourcePacks.map((row) => row.packKey));
    let nextFallback = 0;
    log.info("compaction:rewrite-start", {
      sourceTier: begin.targetTier - 1,
      targetTier: begin.targetTier,
      sourceCount: begin.sourcePacks.length,
      neededCount: neededEntries.count,
    });

    const rewriteResult = await rewritePackResult(env, { packs: sourcePacks }, neededEntries, {
      limiter,
      countSubrequest: (n) => countCompactionSubrequest(cacheCtx, log, "r2:rewrite-pack", n),
      async loadNextFallbackPack() {
        while (nextFallback < begin.activeCatalog.length) {
          const row = begin.activeCatalog[nextFallback++];
          if (sourceKeySet.has(row.packKey)) continue;
          log.debug("compaction:load-fallback-index", { packKey: row.packKey });
          return await loadPack(row);
        }
        return undefined;
      },
    });
    if (rewriteResult.status !== "ok") {
      log.warn("compaction:rewrite-unavailable", {
        reason: rewriteResult.failure.reason,
        retryable: rewriteResult.failure.retryable,
        details: rewriteResult.failure.details,
      });
      await abortCompactionLease({
        stub,
        leaseToken,
        limiter,
        cacheCtx,
        log,
        reason: rewriteResult.failure.reason,
        blockedPacksetVersion: rewriteResult.failure.retryable ? undefined : begin.packsetVersion,
      });

      if (rewriteResult.failure.retryable) {
        retryQueueMessage(message, COMPACTION_RETRY_DELAY_SECONDS);
        return;
      }

      leaseToken = undefined;
      log.error("compaction:blocked", {
        reason: rewriteResult.failure.reason,
        sourceCount: begin.sourcePacks.length,
        sourceSeqLo: begin.sourcePacks[0]?.seqLo,
        sourceSeqHi: begin.sourcePacks[begin.sourcePacks.length - 1]?.seqHi,
      });
      message.ack();
      return;
    }

    const packKey = compactionPackKey(body.doId, begin.lease.token);
    stagedUpload = await stagePackToR2({
      env,
      log,
      packStream: rewriteResult.stream,
      packKey,
      limiter,
      countSubrequest: (op, n = 1) => countCompactionSubrequest(cacheCtx, log, op, n),
    });

    const scanResult = await scanPack({
      env,
      packKey: stagedUpload.packKey,
      packSize: stagedUpload.packBytes,
      limiter,
      countSubrequest: (n = 1) => countCompactionSubrequest(cacheCtx, log, "r2:scan-pack", n),
      log,
    });
    const resolveResult = await resolveDeltasAndWriteIdx({
      env,
      packKey: stagedUpload.packKey,
      packSize: stagedUpload.packBytes,
      limiter,
      countSubrequest: (n = 1) => countCompactionSubrequest(cacheCtx, log, "r2:resolve-pack", n),
      log,
      scanResult,
      activeCatalog: begin.activeCatalog,
      cacheCtx,
      repoId: repoLabel,
    });

    // From dispatch onward, even a thrown RPC can mean that the catalog swap
    // succeeded. Disarm the pre-publication catch before crossing that boundary.
    const committedUpload = stagedUpload;
    stagedUpload = undefined;
    leaseToken = undefined;
    let commit: PublicationResolution<CommitCompactionResult>;
    try {
      countCompactionSubrequest(cacheCtx, log, "do:commit-compaction");
      commit = await limiter.run(
        "do:commit-compaction",
        async () =>
          await stub.commitCompaction({
            token: begin.lease.token,
            sourcePacks: begin.sourcePacks,
            targetTier: begin.targetTier,
            packsetVersion: begin.packsetVersion,
            stagedPack: {
              packKey: committedUpload.packKey,
              packBytes: committedUpload.packBytes,
              idxBytes: resolveResult.idxBytes,
              objectCount: resolveResult.objectCount,
            },
          })
      );
    } catch (error) {
      log.warn("compaction:commit-reply-lost", { packKey, error: String(error) });
      const recoveryStub = getRepoStubByDoId(env, body.doId);
      countCompactionSubrequest(cacheCtx, log, "do:resolve-compaction-publication");
      commit = await limiter.run(
        "do:resolve-compaction-publication",
        async () =>
          await recoveryStub.resolveCompactionPublication({ token: begin.lease.token, packKey })
      );
    }

    if (commit.status === "unknown") {
      log.warn("compaction:publication-unknown", { packKey });
      retryQueueMessage(message, COMPACTION_RETRY_DELAY_SECONDS);
      return;
    }
    if (commit.status === "retry" || commit.status === "aborted") {
      const reason = commit.status === "retry" ? commit.reason : "publication-aborted";
      if (commit.status === "aborted" || commit.cleanupAllowed) {
        await cleanupStagedCompaction({ stagedUpload: committedUpload, log, reason });
      }
      log.info("compaction:retry", { reason, packKey });
      retryQueueMessage(message, COMPACTION_CONFLICT_RETRY_DELAY_SECONDS);
      return;
    }

    if (commit.shouldRequeue) {
      ctx.waitUntil(
        env.REPO_TASKS_QUEUE.send({
          kind: "compaction",
          doId: body.doId,
          repoId: body.repoId,
        }).catch((error) => {
          log.warn("compaction:follow-up-enqueue-failed", { error: String(error) });
        })
      );
    }

    if (commit.supersededPackKeys.length > 0) {
      ctx.waitUntil(
        env.REPO_TASKS_QUEUE.send(
          {
            kind: "compaction-delete",
            doId: body.doId,
            repoId: body.repoId,
            cleanupId: begin.lease.token,
            packKeys: commit.supersededPackKeys,
          },
          { delaySeconds: COMPACTION_DELETE_DELAY_SECONDS }
        ).catch((error) => {
          log.warn("compaction:delete-enqueue-failed", { error: String(error) });
        })
      );
    }

    log.info("compaction:done", {
      targetPackKey: commit.targetPackKey,
      supersededCount: commit.supersededPackKeys.length,
      shouldRequeue: commit.shouldRequeue,
    });
    message.ack();
  } catch (error) {
    log.error("compaction:error", { error: String(error) });
    await cleanupStagedCompaction({
      stagedUpload,
      log,
      reason: "error",
    });
    await abortCompactionLease({
      stub,
      leaseToken,
      limiter,
      cacheCtx,
      log,
      reason: "error",
    });
    retryQueueMessage(message, COMPACTION_RETRY_DELAY_SECONDS);
  }
}

export async function handleCompactionDeleteMessage(
  message: Omit<RepoQueueMessageHandle<CompactionDeleteQueueMessage>, "body">,
  body: CompactionDeleteQueueMessage,
  env: Env,
  ctx: ExecutionContext
): Promise<void> {
  const repoLabel = body.repoId || `do:${body.doId}`;
  const task = createQueueTaskContext({
    env,
    ctx,
    repoLabel,
    operation: "compaction-delete",
    subrequestBudget: 25,
  });
  const log = task.logFor({
    service: "CompactionDeleteQueue",
    repoId: repoLabel,
    doId: body.doId,
  });
  const { limiter, cacheCtx } = task;

  try {
    const keysToDelete: string[] = [];
    for (const packKey of body.packKeys) {
      // Each superseded pack has three derived immutable artifacts in R2:
      // the pack bytes, the idx, and the logical-reference sidecar.
      keysToDelete.push(packKey, packIndexKey(packKey), packRefsKey(packKey));
    }

    countCompactionSubrequest(cacheCtx, log, "r2:delete-superseded-packs");
    await limiter.run("r2:delete-superseded-packs", async () => {
      await env.REPO_BUCKET.delete(keysToDelete);
    });
    const cleanupId = body.cleanupId;
    if (cleanupId) {
      const stub = getRepoStubByDoId(env, body.doId);
      countCompactionSubrequest(cacheCtx, log, "do:complete-compaction-delete");
      await limiter.run("do:complete-compaction-delete", () =>
        stub.completeCompactionDelete(cleanupId)
      );
    }
    log.info("compaction:delete-complete", {
      packCount: body.packKeys.length,
      artifactCount: keysToDelete.length,
    });
    message.ack();
  } catch (error) {
    log.warn("compaction:delete-failed", { error: String(error) });
    retryQueueMessage(message, COMPACTION_RETRY_DELAY_SECONDS);
  }
}
