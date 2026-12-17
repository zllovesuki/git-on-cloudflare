import type { CacheContext } from "@/worker/cache";
import type { Logger } from "@/worker/common/logger";
import type { RepoDurableObject } from "@/worker/do";
import type { FinalizeReceiveResult, StagedPack } from "@/worker/do/repo/catalog";
import type { PackCatalogRow } from "@/worker/do/repo/db/schema";
import type { Limiter } from "@/worker/git/operations/limits";
import type { ReceiveCommand, ReceiveStatus } from "@/worker/git/operations/validation";

import { getRepoStub, zeroOid } from "@/worker/common";
import {
  resolveDeltasAndWriteIdx,
  runPackConnectivityCheck,
  scanPack,
} from "@/worker/git/pack/indexer";
import { receivePackKey } from "@/worker/keys";
import { deleteStagedPack, stagePackToR2, type StagedPackUpload } from "./r2Upload";
import { buildReceiveReportStatus, isReceiveAbort, throwIfReceiveAborted } from "./support";

type ReceiveLeaseContext = {
  env: Env;
  repoId: string;
  ctx: ExecutionContext;
  stub: DurableObjectStub<RepoDurableObject>;
  leaseToken: string;
  log: Logger;
  limiter: Limiter;
  countSubrequest(op: string, n?: number): void;
};

export type ExecuteReceivePipelineArgs = ReceiveLeaseContext & {
  signal: AbortSignal;
  packStream: ReadableStream<Uint8Array>;
  expectedLength?: number;
  activeCatalog: PackCatalogRow[];
  commands: ReceiveCommand[];
  cacheCtx: CacheContext;
  onProgress?: (message: string) => void;
};

export type ReceivePipelineResult = {
  reportStatusBody: Uint8Array;
  rejection?: string;
  changed: boolean;
  empty: boolean;
  packKey?: string;
  packBytes?: number;
};

export class ReceivePipelineHttpError extends Error {
  readonly status: number;
  readonly reason: string;

  constructor(status: number, reason: string, message: string) {
    super(message);
    this.name = "ReceivePipelineHttpError";
    this.status = status;
    this.reason = reason;
  }
}

type ReceiveCleanupAttempt = "inline" | "retry";

// Only call this before publication starts or after an authoritative rejection.
// A failed RPC on its own is never permission to delete a pack.
export async function cleanupFailedReceive(
  args: ReceiveLeaseContext,
  failure: { reason: string; stagedUpload?: StagedPackUpload; leaseReleased?: boolean }
): Promise<void> {
  let releaseLease = !failure.leaseReleased;
  let stagedUpload = failure.stagedUpload;
  const fields = {
    reason: failure.reason,
    leaseToken: args.leaseToken,
    packKey: stagedUpload?.packKey,
  };

  async function cleanup(attempt: ReceiveCleanupAttempt) {
    if (releaseLease) {
      try {
        // A failed RPC can disconnect its stub. Use a new one on retry.
        const stub = attempt === "inline" ? args.stub : getRepoStub(args.env, args.repoId);
        args.countSubrequest("do:abort-receive");
        const cleared = await args.limiter.run(
          "do:abort-receive",
          async () => await stub.abortReceive(args.leaseToken)
        );
        // A stale token cannot release a different lease, even on retry.
        releaseLease = false;
        if (!cleared) args.log.warn("receive:abort-missed", { ...fields, attempt });
      } catch (error) {
        args.log.warn("receive:abort-failed", { ...fields, attempt, error: String(error) });
      }
    }

    if (stagedUpload) {
      try {
        await deleteStagedPack(stagedUpload);
        stagedUpload = undefined;
      } catch (error) {
        args.log.warn("receive:staged-pack-cleanup-failed", {
          ...fields,
          attempt,
          error: String(error),
        });
      }
    }
  }

  await cleanup("inline");
  if (!releaseLease && !stagedUpload) return;

  args.log.warn("receive:cleanup-retry-scheduled", fields);
  args.ctx.waitUntil(
    cleanup("retry").then(() => {
      if (releaseLease || stagedUpload) {
        args.log.error("receive:cleanup-retry-incomplete", {
          ...fields,
          leaseCleared: !releaseLease,
          stagedPackDeleted: !stagedUpload,
        });
      }
    })
  );
}

async function finalizeReceive(
  args: ExecuteReceivePipelineArgs,
  stagedPack: StagedPack | undefined,
  stagedUpload: StagedPackUpload | undefined
): Promise<FinalizeReceiveResult> {
  const token = args.leaseToken;
  const packKey = stagedPack?.packKey;
  try {
    args.countSubrequest("do:finalize-receive");
    return await args.limiter.run(
      "do:finalize-receive",
      async () => await args.stub.finalizeReceive({ token, commands: args.commands, stagedPack })
    );
  } catch (error) {
    // The DO might have published the pack and updated refs before the reply
    // was lost. Resolve against the same lease on a fresh RPC connection.
    args.log.warn("receive:finalize-failed", { packKey, error: String(error) });
    const outcome = await args.limiter
      .run("do:resolve-receive-publication", async () => {
        args.countSubrequest("do:resolve-receive-publication");
        return await getRepoStub(args.env, args.repoId).resolveReceivePublication({
          token,
          packKey,
        });
      })
      .catch((recoveryError) => {
        args.log.error("receive:publication-resolution-failed", {
          packKey,
          error: String(recoveryError),
        });
      });
    if (outcome?.status === "committed") {
      args.log.info("receive:publication-recovered", { packKey });
      return {
        ...outcome,
        statuses: args.commands.map(({ ref }) => ({ ref, ok: true })),
      };
    }
    if (outcome?.status === "aborted") {
      args.log.warn("receive:publication-aborted", { packKey });
      await cleanupFailedReceive(args, {
        reason: "publication-aborted",
        stagedUpload,
        leaseReleased: true,
      });
      throw error;
    }

    // Preserve the bytes if the DO could not rule out a commit. This also
    // protects the pack if resolving the first transport error fails.
    args.log.error("receive:publication-unknown", { packKey });
    throw new ReceivePipelineHttpError(
      503,
      "publication-unknown",
      "Could not confirm the push outcome. Check remote refs before retrying."
    );
  }
}

function buildReceiveResult(args: {
  unpackOk: boolean;
  unpackMessage?: string;
  commands: ReceiveCommand[];
  statuses: ReceiveStatus[];
  changed: boolean;
  empty: boolean;
  packKey?: string;
  packBytes?: number;
}): ReceivePipelineResult {
  // A rejected batch still needs a failure signal when the client did not
  // negotiate per-ref status packets. Keep the first failing command's reason.
  const rejected = args.statuses.find((status) => !status.ok);
  return {
    rejection: rejected ? rejected.msg || "rejected" : undefined,
    reportStatusBody: buildReceiveReportStatus({
      unpackOk: args.unpackOk,
      unpackMessage: args.unpackMessage,
      commands: args.commands,
      statuses: args.statuses,
    }),
    changed: args.changed,
    empty: args.empty,
    packKey: args.packKey,
    packBytes: args.packBytes,
  };
}

export async function executeReceivePipeline(
  args: ExecuteReceivePipelineArgs
): Promise<ReceivePipelineResult> {
  let stagedUpload: StagedPackUpload | undefined;
  let stagedPack: StagedPack | undefined;

  try {
    const hasNonDelete = args.commands.some((command) => command.newOid !== zeroOid());
    if (hasNonDelete) {
      const packKey = receivePackKey(args.stub.id.toString(), args.leaseToken);
      stagedUpload = await stagePackToR2({
        env: args.env,
        log: args.log,
        packStream: args.packStream,
        packKey,
        expectedLength: args.expectedLength,
        limiter: args.limiter,
        countSubrequest: args.countSubrequest,
        onProgress: args.onProgress,
      });
      throwIfReceiveAborted(args.signal, args.log, "stage-pack");

      const scanResult = await scanPack({
        env: args.env,
        packKey: stagedUpload.packKey,
        packSize: stagedUpload.packBytes,
        limiter: args.limiter,
        countSubrequest: (n = 1) => args.countSubrequest("r2:scan-pack", n),
        log: args.log,
        signal: args.signal,
        onProgress: args.onProgress,
      });
      throwIfReceiveAborted(args.signal, args.log, "scan-pack");

      const connectivityStatuses: ReceiveStatus[] = args.commands.map(({ ref }) => ({
        ref,
        ok: true,
      }));
      const { packBytes } = stagedUpload;
      const resolveResult = await resolveDeltasAndWriteIdx({
        env: args.env,
        packKey: stagedUpload.packKey,
        packSize: stagedUpload.packBytes,
        limiter: args.limiter,
        countSubrequest: (n = 1) => args.countSubrequest("r2:resolve-pack", n),
        log: args.log,
        scanResult,
        activeCatalog: args.activeCatalog,
        cacheCtx: args.cacheCtx,
        repoId: args.repoId,
        signal: args.signal,
        onProgress: args.onProgress,
        async checkConnectivity(newIdxView, newRefs) {
          args.onProgress?.("Checking received object connectivity\n");
          const verified = await runPackConnectivityCheck({
            env: args.env,
            repoId: args.repoId,
            newPackKey: packKey,
            newIdxView,
            newRefs,
            newPackSize: packBytes,
            activeCatalog: args.activeCatalog,
            commands: args.commands,
            statuses: connectivityStatuses,
            log: args.log,
            cacheCtx: args.cacheCtx,
            signal: args.signal,
          });
          return connectivityStatuses.every((status) => status.ok) ? verified : undefined;
        },
      });
      throwIfReceiveAborted(args.signal, args.log, "resolve-pack");

      if (!connectivityStatuses.every((status) => status.ok)) {
        await cleanupFailedReceive(args, {
          stagedUpload,
          reason: "connectivity-rejected",
        });
        args.log.warn("receive:connectivity-rejected", {
          conflictCount: connectivityStatuses.filter((status) => !status.ok).length,
        });
        return buildReceiveResult({
          unpackOk: true,
          commands: args.commands,
          statuses: connectivityStatuses,
          changed: false,
          empty: false,
        });
      }

      if (resolveResult.objectCount === 0) {
        // A lightweight tag or a new branch can point to existing history.
        // Git still sends a valid, checksummed empty pack. Once its targets
        // are checked, publish only the refs and leave the packset unchanged.
        await deleteStagedPack(stagedUpload);
        stagedUpload = undefined;
        args.log.debug("receive:refs-only", { packKey, commands: args.commands.length });
      } else {
        stagedPack = {
          packKey,
          packBytes,
          idxBytes: resolveResult.idxBytes,
          objectCount: resolveResult.objectCount,
        };
      }
    } else {
      // Delete-only requests have no pack consumer. Release the request body
      // just as we do when preflight rejects the commands.
      await args.packStream.cancel().catch((error) => {
        args.log.warn("receive:cancel-pack-failed", { error: String(error) });
      });
    }

    throwIfReceiveAborted(args.signal, args.log, "finalize-receive");
    args.onProgress?.("Updating refs\n");
  } catch (error) {
    await cleanupFailedReceive(args, {
      stagedUpload,
      reason: isReceiveAbort(args.signal, error) ? "receive-aborted" : "receive-error",
    });
    throw error;
  }

  // Once finalize starts, cleanup depends on the DO's publication decision.
  // Keep response formatting and background scheduling outside the rollback scope.
  const finalize = await finalizeReceive(args, stagedPack, stagedUpload);

  if (finalize.status === "lease_mismatch") {
    // A replay can encounter a consumed lease for an already-published key.
    if (finalize.cleanupAllowed) {
      await cleanupFailedReceive(args, {
        stagedUpload,
        reason: "finalize-lease-mismatch",
        leaseReleased: true,
      });
    }
    args.log.warn("receive:lease-mismatch", {
      leaseToken: args.leaseToken,
      cleanupAllowed: finalize.cleanupAllowed,
    });
    throw new ReceivePipelineHttpError(
      503,
      "lease-mismatch",
      "Repository receive lease expired before commit."
    );
  }

  if (finalize.status === "ref_conflict") {
    await cleanupFailedReceive(args, {
      stagedUpload,
      reason: "finalize-ref-conflict",
      leaseReleased: true,
    });
    args.log.warn("receive:ref-conflict", {
      conflictCount: finalize.statuses.filter((status) => !status.ok).length,
      stage: "finalize",
    });
    return buildReceiveResult({
      unpackOk: true,
      commands: args.commands,
      statuses: finalize.statuses,
      changed: false,
      empty: false,
    });
  }

  if (finalize.shouldQueueCompaction) {
    args.log.info("receive:compaction-requested", { repoId: args.repoId });
    args.ctx.waitUntil(
      Promise.resolve()
        .then(() =>
          args.env.REPO_TASKS_QUEUE.send({
            kind: "compaction",
            doId: args.stub.id.toString(),
            repoId: args.repoId,
          })
        )
        .catch((error) => {
          args.log.warn("receive:compaction-enqueue-failed", {
            repoId: args.repoId,
            error: String(error),
          });
        })
    );
  }

  return buildReceiveResult({
    unpackOk: true,
    commands: args.commands,
    statuses: finalize.statuses,
    changed: finalize.changed,
    empty: finalize.empty,
    packKey: stagedPack?.packKey,
    packBytes: stagedPack?.packBytes,
  });
}
