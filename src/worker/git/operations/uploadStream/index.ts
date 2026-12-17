import type { CacheContext } from "@/worker/cache";
import type { ServeUploadPackPlan } from "../fetch/types";

import { flushPkt, pktLine } from "@/worker/git/core";
import { createByteStream } from "@/worker/git/stream";
import { responseCacheControl } from "@/worker/cache/policy";
import { asBodyInit, createLogger } from "@/worker/common";
import { getLimiter, countSubrequest } from "../limits";
import { parseFetchArgs } from "../args";
import { findCommonHaves } from "../closure";
import { buildAckOnlyResponse } from "../fetch/protocol";
import { repositoryNotReadyResponse } from "../fetch/responses";
import {
  buildServeUploadPackPlan,
  FetchPlanRetryError,
  FetchWantError,
  loadUploadPackSnapshot,
} from "../fetch/plan";
import { resolvePackStreamResult } from "../fetch/execute";
import { createSidebandPacketChunks, SIDEBAND_PAYLOAD_MAX_BYTES } from "../fetch/sideband";

export * from "../fetch/types";

function fetchPlanRetryResponse(error: FetchPlanRetryError): Response {
  return new Response("Repository fetch planning is not ready, please retry in a few moments.\n", {
    status: 503,
    headers: {
      "Retry-After": String(error.retryAfterSeconds),
      "Content-Type": "text/plain; charset=utf-8",
      "X-Git-Error": error.reason,
    },
  });
}

export async function handleFetchV2Streaming(
  env: Env,
  repoId: string,
  args: readonly string[],
  signal?: AbortSignal,
  cacheCtx?: CacheContext
): Promise<Response> {
  const log = createLogger(env.LOG_LEVEL, { service: "StreamFetchV2", repoId });

  if (signal?.aborted) {
    return new Response("client aborted\n", { status: 499 });
  }

  const parsed = parseFetchArgs(args);
  if (!parsed) {
    log.warn("stream:fetch:invalid-arguments");
    return new Response("Malformed or unsupported fetch arguments\n", { status: 400 });
  }
  const { wants, haves, done, noProgress, ofsDelta } = parsed;

  if (wants.length === 0) {
    return buildAckOnlyResponse([], cacheCtx);
  }

  if (!done) {
    let ackOids: string[] = [];
    if (haves.length > 0) {
      ackOids = await findCommonHaves(env, repoId, haves, cacheCtx);
      log.debug("stream:fetch:negotiation", { haves: haves.length, acks: ackOids.length });
    }
    return buildAckOnlyResponse(ackOids, cacheCtx);
  }

  // Keep fetch readiness ahead of the response so clients still receive the
  // current 503 + Retry-After signal while the repository is not yet fetchable.
  const snapshotStart = Date.now();
  const snapshotLoad = await loadUploadPackSnapshot(env, repoId, cacheCtx, haves.length > 0);
  if (snapshotLoad.type === "RepositoryNotReady") {
    log.warn("stream:fetch:repository-not-ready", { reason: snapshotLoad.reason });
    return repositoryNotReadyResponse();
  }
  const snapshot = snapshotLoad.snapshot;

  log.info("stream:fetch:snapshot-ready", {
    wants: wants.length,
    haves: haves.length,
    packs: snapshot.packs.length,
    timeMs: Date.now() - snapshotStart,
  });

  const planStart = Date.now();
  const headers = {
    "Content-Type": "application/x-git-upload-pack-result",
    "Cache-Control": responseCacheControl(cacheCtx),
  };
  log.info("stream:fetch:planning-start", {
    wants: wants.length,
    haves: haves.length,
  });
  let plan: ServeUploadPackPlan | undefined;
  try {
    plan = await buildServeUploadPackPlan(env, repoId, snapshot, wants, haves, signal, cacheCtx);
  } catch (error) {
    if (signal?.aborted) {
      log.debug("stream:fetch:planning-aborted");
      return new Response("client aborted\n", { status: 499 });
    }
    if (error instanceof FetchWantError) {
      log.warn("stream:fetch:unknown-want", { oid: error.oid });
      const packet = pktLine(`ERR ${error.message}\n`);
      return new Response(asBodyInit(packet), { headers });
    }
    if (error instanceof FetchPlanRetryError) {
      log.warn("stream:fetch:planning-retry", { reason: error.reason });
      if (error.reason === "snapshot-missing-idx") return repositoryNotReadyResponse();
      return fetchPlanRetryResponse(error);
    }
    throw error;
  }
  // Only the logical walk consumes reference graphs. Do not pin them for
  // the lifetime of a slow transfer in this request's memo.
  cacheCtx?.memo?.packRefViews?.clear();
  const needed = plan.neededEntries.count;
  log.info("stream:fetch:planning-complete", {
    needed,
    timeMs: Date.now() - planStart,
  });

  async function* streamPack(responseSignal: AbortSignal) {
    if (!plan) return;
    const encoder = new TextEncoder();
    yield pktLine("packfile\n");
    if (!noProgress) {
      yield* createSidebandPacketChunks(2, encoder.encode("Preparing pack...\n"));
    }

    let progress: string | undefined;
    let packReads = 0;
    try {
      const packResult = await resolvePackStreamResult(env, plan, {
        signal: responseSignal,
        allowOfsDelta: ofsDelta,
        limiter: getLimiter(cacheCtx),
        countSubrequest: (n = 1) => {
          packReads += n;
          return countSubrequest(cacheCtx, n);
        },
        onProgress: noProgress
          ? undefined
          : (message) => {
              progress = message;
            },
      });
      // The stream now owns the sources it needs. In particular, a complete
      // pack stream no longer needs the selection arrays or the index views.
      plan = undefined;
      cacheCtx?.memo?.idxViews?.clear();
      if (responseSignal.aborted) return;
      if (packResult.status !== "ok") {
        log.warn("stream:fetch:assemble-unavailable", {
          needed,
          reason: packResult.failure.reason,
          retryable: packResult.failure.retryable,
          details: packResult.failure.details,
        });
        yield* createSidebandPacketChunks(
          3,
          encoder.encode(`fatal: Unable to assemble pack: ${packResult.failure.reason}\n`)
        );
        return;
      }

      // The rewrite yields a header and payload per object. Batch the tiny
      // pieces into one sideband packet to avoid two HTTP writes per object.
      // A large source window is still framed lazily as the client reads.
      const pending = new Uint8Array(SIDEBAND_PAYLOAD_MAX_BYTES);
      let used = 0;
      for await (const chunk of packResult.stream) {
        if (progress) {
          yield* createSidebandPacketChunks(2, encoder.encode(progress));
          progress = undefined;
        }
        if (used && used + chunk.length > pending.length) {
          yield* createSidebandPacketChunks(1, pending.subarray(0, used));
          used = 0;
        }
        if (chunk.length >= pending.length) {
          yield* createSidebandPacketChunks(1, chunk);
        } else {
          pending.set(chunk, used);
          used += chunk.length;
        }
      }
      if (responseSignal.aborted) return;
      if (used) yield* createSidebandPacketChunks(1, pending.subarray(0, used));
      log.info("stream:fetch:complete", { packReads, needed });
      yield flushPkt();
    } catch (error) {
      if (responseSignal.aborted) return;
      // The HTTP headers are committed. A stream error would discard the fatal
      // packet, and the normal flush would misleadingly signal success.
      log.error("stream:response:error", { error: String(error) });
      yield* createSidebandPacketChunks(3, encoder.encode("fatal: Unable to stream pack\n"));
    }
  }

  return new Response(createByteStream(streamPack, log, signal), { headers });
}
