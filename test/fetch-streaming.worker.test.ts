import { it, expect, describe } from "vitest";
import { env } from "cloudflare:workers";
import { concatChunks, pktLine } from "@/worker/git/core";
import { handleFetchV2Streaming } from "@/worker/git/operations/uploadStream";
import {
  buildServeUploadPackPlan,
  loadUploadPackSnapshot,
} from "@/worker/git/operations/fetch/plan";
import { resolvePackStreamResult } from "@/worker/git/operations/fetch/execute";
import { countSubrequest, getLimiter } from "@/worker/git/operations/limits";
import { WHOLE_PACK_MAX_BYTES } from "@/worker/git/pack/rewrite/shared";
import { readPackRange } from "@/worker/git/pack/packMeta";
import { uniqueRepoId } from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { asBufferSource } from "@/worker/common";
import { packRefsKey } from "@/worker/keys";
import { runQueueMessage } from "./util/queue";
import {
  postFetch,
  readFetchOids,
  readFetchPack,
  readUploadPackLines,
} from "./util/fetch-protocol";
import { createTestCacheContext, seedPackFirstRepo } from "./util/pack-first";
import { makeTracingLimiter } from "./util/pack-indexer.helpers";
import { selectedOids } from "./util/pack-ref-index";
import { buildAppendOnlyDelta, buildCopyPrefixDelta, buildPack } from "./util/git-pack";
import { seedPackedRepoState } from "./util/packed-repo";
import { computeOid, encodeGitObject } from "@/worker/git/core/objects";

async function seedTwoCommitRepo(prefix: string) {
  const { doName: repoId } = await setupRepoForTests(env, "o", uniqueRepoId(prefix));
  const seeded = await seedPackFirstRepo(repoId);
  return {
    repoId,
    packKey: seeded.packKeys[0],
    firstCommit: seeded.baseCommit.oid,
    secondCommit: seeded.nextCommit.oid,
    allOids: seeded.objectOids.sort(),
    newOids: [seeded.nextBlob.oid, seeded.nextTree.oid, seeded.nextCommit.oid].sort(),
  };
}

describe("git fetch streaming", () => {
  it.each(["initial", "incremental"])(
    "streams the exact %s object set with progress before data",
    async (mode) => {
      const { repoId, firstCommit, secondCommit, allOids, newOids } = await seedTwoCommitRepo(mode);
      const incremental = mode === "incremental";
      const response = await postFetch(repoId, {
        wants: [secondCommit],
        haves: incremental ? [firstCommit] : [],
        done: true,
        ofsDelta: true,
      });
      const { pack, progress, firstBand, objectCount, dataPackets } = await readFetchPack(response);
      expect(dataPackets).toBe(1);
      const expected = incremental ? newOids : allOids;
      expect(firstBand).toBe(2);
      expect(progress[0]).toBe("Preparing pack...\n");
      expect(progress.at(-1)).toBe(
        `Counting objects: 100% (${expected.length}/${expected.length}), done.\n`
      );
      expect(objectCount).toBe(expected.length);
      expect(await readFetchOids(pack)).toEqual(expected);
    }
  );

  it("sends OFS_DELTA only when requested and otherwise rewrites it to REF_DELTA", async () => {
    const { doName: repoId } = await setupRepoForTests(env, "o", uniqueRepoId("ofs-negotiation"));
    const id = env.REPO_DO.idFromName(repoId);
    const base = new TextEncoder().encode("base\n");
    const suffix = new TextEncoder().encode("next\n");
    const baseOid = await computeOid("blob", base);
    const nextOid = await computeOid("blob", concatChunks([base, suffix]));
    const delta = buildAppendOnlyDelta(base, suffix);
    const original = await buildPack([
      { type: "blob", payload: base },
      { type: "ofs-delta", baseIndex: 0, delta },
    ]);
    await seedPackedRepoState({
      env,
      repoId,
      getStub: () => env.REPO_DO.get(id),
      packs: [{ name: "pack-ofs.pack", packBytes: original }],
    });

    // All objects are selected, so this also checks that the fast path does
    // not copy a pack with offset deltas to a client that cannot read them.
    const wants = [baseOid, nextOid];
    const negotiated = await postFetch(repoId, { wants, ofsDelta: true, done: true });
    expect((await readFetchPack(negotiated)).pack).toEqual(original);

    const omitted = await postFetch(repoId, { wants, done: true });
    const { pack } = await readFetchPack(omitted);
    const expected = await buildPack([
      { type: "blob", payload: base },
      { type: "ref-delta", baseOid, delta },
    ]);
    expect(pack).toEqual(expected);
    expect(await readFetchOids(pack)).toEqual([...wants].sort());
  });

  it.each(["missing", "corrupt", "stale"])(
    "returns retry before packfile for a %s sidecar and serves the repaired graph",
    async (problem) => {
      const { repoId, firstCommit, secondCommit, packKey, newOids } = await seedTwoCommitRepo(
        `${problem}-sidecar`
      );
      const key = packRefsKey(packKey);
      if (problem === "missing") {
        await env.REPO_BUCKET.delete(key);
      } else {
        const object = await env.REPO_BUCKET.get(key);
        if (!object) throw new Error("expected a ref sidecar");
        const bytes = new Uint8Array(await object.arrayBuffer());
        // Break the magic or the checksum binding the sidecar to its source.
        bytes[problem === "corrupt" ? 0 : 40] ^= 0xff;
        await env.REPO_BUCKET.put(key, asBufferSource(bytes));
      }

      const request = { wants: [secondCommit], haves: [firstCommit], done: true, ofsDelta: true };
      const retry = await postFetch(repoId, request);
      expect(retry.status).toBe(503);
      expect(retry.headers.get("Retry-After")).toBe("10");
      expect(retry.headers.get("X-Git-Error")).toBe("missing-ref-index");
      expect(await retry.text()).not.toContain("packfile");

      const result = await runQueueMessage({
        kind: "pack-ref-backfill",
        doId: env.REPO_DO.idFromName(repoId).toString(),
        repoId,
        packKey,
      });
      expect(result).toEqual({ acked: true, retried: false });
      await expect(env.REPO_BUCKET.head(key)).resolves.toBeTruthy();
      const { pack } = await readFetchPack(await postFetch(repoId, request));
      expect(await readFetchOids(pack)).toEqual(newOids);
    }
  );

  it("backfills refs for an already-active same-pack REF_DELTA pack", async () => {
    const owner = "o";
    const repo = uniqueRepoId("missing-ref-sidecar-ref-delta");
    await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const id = env.REPO_DO.idFromName(repoId);
    const getStub = () => env.REPO_DO.get(id);

    const baseBlobPayload = new TextEncoder().encode("base\n");
    const midSuffix = new TextEncoder().encode("mid\n");
    const finalSuffix = new TextEncoder().encode("final\n");
    const baseBlob = await encodeGitObject("blob", baseBlobPayload);

    const midPayload = concatChunks([baseBlobPayload, midSuffix]);
    const midOid = await computeOid("blob", midPayload);

    const finalOid = await computeOid("blob", concatChunks([midPayload, finalSuffix]));

    const packBytes = await buildPack([
      {
        type: "ref-delta",
        baseOid: midOid,
        delta: buildAppendOnlyDelta(midPayload, finalSuffix),
      },
      {
        type: "ref-delta",
        baseOid: baseBlob.oid,
        delta: buildAppendOnlyDelta(baseBlobPayload, midSuffix),
      },
      { type: "blob", payload: baseBlobPayload },
    ]);

    await seedPackedRepoState({
      env,
      repoId,
      getStub,
      packs: [{ name: "pack-ref-delta-chain.pack", packBytes }],
    });

    const activeCatalog = await getStub().getActivePackCatalog();
    expect(activeCatalog).toHaveLength(1);
    const targetPack = activeCatalog[0]!;
    await env.REPO_BUCKET.delete(packRefsKey(targetPack.packKey));

    const queueResult = await runQueueMessage({
      kind: "pack-ref-backfill",
      doId: id.toString(),
      repoId,
      packKey: targetPack.packKey,
    });

    expect(queueResult).toEqual({ acked: true, retried: false });
    await expect(env.REPO_BUCKET.head(packRefsKey(targetPack.packKey))).resolves.toBeTruthy();
    const response = await postFetch(repoId, { wants: [finalOid], done: true });
    const { pack } = await readFetchPack(response);
    expect(await readFetchOids(pack)).toEqual([baseBlob.oid, midOid, finalOid].sort());
  });

  it("backfills refs when the newest external duplicate base points back to the target pack", async () => {
    const owner = "o";
    const repo = uniqueRepoId("missing-ref-sidecar-external-duplicate-cycle");
    await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const id = env.REPO_DO.idFromName(repoId);
    const getStub = () => env.REPO_DO.get(id);

    const targetPayload = new TextEncoder().encode("target prefix\n");
    const duplicateSuffix = new TextEncoder().encode("duplicate suffix\n");
    const duplicatePayload = concatChunks([targetPayload, duplicateSuffix]);

    const targetOid = await computeOid("blob", targetPayload);
    const duplicateOid = await computeOid("blob", duplicatePayload);

    const olderPack = await buildPack([{ type: "blob", payload: duplicatePayload }]);
    const targetPack = await buildPack([
      {
        type: "ref-delta",
        baseOid: duplicateOid,
        delta: buildCopyPrefixDelta(duplicatePayload, targetPayload.length),
      },
    ]);
    const newerPack = await buildPack([
      {
        type: "ref-delta",
        baseOid: targetOid,
        delta: buildAppendOnlyDelta(targetPayload, duplicateSuffix),
      },
    ]);

    const seeded = await seedPackedRepoState({
      env,
      repoId,
      getStub,
      // The seeder indexes the reversed list, so this caller order creates
      // older -> target -> newer catalog history while active reads remain
      // newest-first.
      packs: [
        { name: "pack-newer-duplicate.pack", packBytes: newerPack },
        { name: "pack-target-cycle.pack", packBytes: targetPack },
        { name: "pack-older-base.pack", packBytes: olderPack },
      ],
    });

    const targetPackKey = seeded.packKeys[1]!;
    const activeCatalog = await getStub().getActivePackCatalog();
    expect(activeCatalog.map((row) => row.packKey)).toContain(targetPackKey);
    await env.REPO_BUCKET.delete(packRefsKey(targetPackKey));

    const queueResult = await runQueueMessage({
      kind: "pack-ref-backfill",
      doId: id.toString(),
      repoId,
      packKey: targetPackKey,
    });

    expect(queueResult).toEqual({ acked: true, retried: false });
    await expect(env.REPO_BUCKET.head(packRefsKey(targetPackKey))).resolves.toBeTruthy();
  });

  it("plans the exact incremental object set from sidecars without pack range reads", async () => {
    const { repoId, firstCommit, secondCommit, newOids } =
      await seedTwoCommitRepo("sidecar-no-range");
    const cacheCtx = createTestCacheContext(`https://example.com/${repoId}/git-upload-pack`);
    const labels: string[] = [];
    cacheCtx.memo = { limiter: makeTracingLimiter(labels) };
    const loaded = await loadUploadPackSnapshot(env, repoId, cacheCtx);
    if (loaded.type !== "Ready") throw new Error("expected a ready pack");
    labels.length = 0;
    const plan = await buildServeUploadPackPlan(
      env,
      repoId,
      loaded.snapshot,
      [secondCommit],
      [firstCommit],
      undefined,
      cacheCtx
    );
    expect(selectedOids(loaded.snapshot.packs, plan.neededEntries).sort()).toEqual(newOids);
    expect(labels).toContain("r2:get-pack-refs");
    expect(labels).not.toContain("r2:get-range");
  });

  it("does not require ref sidecars for ACK-only negotiation", async () => {
    const { repoId, firstCommit, secondCommit, packKey } =
      await seedTwoCommitRepo("negotiation-sidecar");
    await env.REPO_BUCKET.delete(packRefsKey(packKey));
    const response = await postFetch(repoId, {
      wants: [secondCommit],
      haves: [firstCommit],
      done: false,
    });
    expect(await readUploadPackLines(response)).toEqual([
      "acknowledgments\n",
      `ACK ${firstCommit}\n`,
    ]);
  });

  it("returns 503 before validating wants when the repository has no active pack", async () => {
    const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("not-ready"));
    const response = await postFetch(doName, { wants: ["a".repeat(40)], done: true });
    expect(response.status).toBe(503);
    expect(response.headers.get("X-Git-Error")).toBe("repository-not-ready");
    expect(response.headers.get("Retry-After")).toBe("5");
  });

  it("rejects malformed object IDs before planning and unknown wants before packfile", async () => {
    const { repoId, secondCommit } = await seedTwoCommitRepo("unknown-want");
    const malformed = await postFetch(repoId, { wants: [`${secondCommit}x`], done: true });
    expect(malformed.status).toBe(400);

    const unknown = "a".repeat(40);
    const response = await postFetch(repoId, { wants: [secondCommit, unknown], done: true });
    expect(response.status).toBe(200);
    expect(new Uint8Array(await response.arrayBuffer())).toEqual(
      pktLine(`ERR upload-pack: not our ref ${unknown}\n`)
    );
  });

  it("respects no-progress while sending a complete pack and flush", async () => {
    const { repoId, secondCommit, allOids } = await seedTwoCommitRepo("no-progress");
    const response = await postFetch(repoId, {
      wants: [secondCommit],
      noProgress: true,
      done: true,
    });
    const { pack, progress, firstBand } = await readFetchPack(response);
    expect(progress).toEqual([]);
    expect(firstBand).toBe(1);
    expect(await readFetchOids(pack)).toEqual(allOids);
  });

  it("does not assemble the pack while the client pauses and cancels after progress", async () => {
    const { repoId, firstCommit, secondCommit } = await seedTwoCommitRepo("pause-after-progress");
    const cacheCtx = createTestCacheContext(`https://example.com/${repoId}/git-upload-pack`);
    const labels: string[] = [];
    cacheCtx.memo = { limiter: makeTracingLimiter(labels) };

    const response = await handleFetchV2Streaming(
      env,
      repoId,
      [`want ${secondCommit}`, `have ${firstCommit}`, "done"],
      undefined,
      cacheCtx
    );
    expect(response.status).toBe(200);
    const reader = response.body!.getReader();
    expect((await reader.read()).value).toEqual(pktLine("packfile\n"));
    expect((await reader.read()).value).toEqual(pktLine("\x02Preparing pack...\n"));
    // Give an eager producer an event-loop turn to start the R2 preload.
    await scheduler.wait(0);
    expect(labels).not.toContain("r2:get-range");
    await reader.cancel("client disconnected");
    expect((await reader.read()).done).toBe(true);
    expect(labels).not.toContain("r2:get-range");
  });

  it("stops a partial rewrite at the last requested entry when its reader cancels", async () => {
    const { repoId, firstCommit, secondCommit } = await seedTwoCommitRepo("pause-rewrite");
    const cacheCtx = createTestCacheContext(`https://example.com/${repoId}/git-upload-pack`);
    const loaded = await loadUploadPackSnapshot(env, repoId, cacheCtx);
    if (loaded.type !== "Ready") throw new Error("expected a ready pack");
    const plan = await buildServeUploadPackPlan(
      env,
      repoId,
      loaded.snapshot,
      [secondCommit],
      [firstCommit],
      undefined,
      cacheCtx
    );

    const progress: string[] = [];
    const result = await resolvePackStreamResult(env, plan, {
      limiter: getLimiter(cacheCtx),
      countSubrequest: (n) => countSubrequest(cacheCtx, n),
      onProgress: (message) => progress.push(message),
    });
    if (result.status !== "ok") throw new Error("expected a partial rewrite");
    const reader = result.stream.getReader();
    const header = await reader.read();
    expect(new TextDecoder().decode(header.value?.subarray(0, 4))).toBe("PACK");
    expect((await reader.read()).done).toBe(false); // first object header
    expect((await reader.read()).done).toBe(false); // first object payload
    await scheduler.wait(0);
    await reader.cancel("client disconnected");
    expect(progress).toEqual(["Enumerating objects: 3, from 1 packs\n"]);
    expect((await reader.read()).done).toBe(true);
  });

  it("skips an R2 range if the client disconnected while waiting for the limiter", async () => {
    const abort = new AbortController();
    let reads = 0;
    const source = {
      ...env,
      REPO_BUCKET: {
        ...env.REPO_BUCKET,
        async get() {
          reads++;
          return null;
        },
      },
    };
    const result = await readPackRange(source, "cancelled.pack", 0, 12, {
      signal: abort.signal,
      limiter: {
        run: async (_label, read) => {
          abort.abort();
          return read();
        },
      },
    });
    expect(result).toBeUndefined();
    expect(reads).toBe(0);
  });

  it("cancels an outstanding partial rewrite range when the upload response is cancelled", async () => {
    const { repoId, firstCommit, secondCommit, packKey } = await seedTwoCommitRepo("cancel-range");
    const object = await env.REPO_BUCKET.get(packKey);
    if (!object) throw new Error("expected a pack object");
    await object.arrayBuffer();

    // Stall the pack range only after the consumer requests the first bytes.
    // The index and sidecar reads still go to R2 for normal fetch planning.
    let notifyRead: () => void;
    const reading = new Promise<void>((resolve) => {
      notifyRead = resolve;
    });
    const reasons: unknown[] = [];
    const body = new ReadableStream<Uint8Array>(
      {
        pull() {
          notifyRead();
        },
        cancel(reason: unknown) {
          reasons.push(reason);
        },
      },
      { highWaterMark: 0 }
    );
    Object.defineProperty(object, "body", { value: body });
    const source = {
      ...env,
      REPO_BUCKET: {
        ...env.REPO_BUCKET,
        get(key: string, options?: R2GetOptions) {
          if (key === packKey && options?.range) return Promise.resolve(object);
          return env.REPO_BUCKET.get(key, options);
        },
      },
    };
    const response = await handleFetchV2Streaming(source, repoId, [
      `want ${secondCommit}`,
      `have ${firstCommit}`,
      "ofs-delta",
      "no-progress",
      "done",
    ]);
    const reader = response.body!.getReader();
    expect((await reader.read()).value).toEqual(pktLine("packfile\n"));
    const pending = reader.read();
    await reading;
    await reader.cancel("client disconnected");
    expect((await pending).done).toBe(true);
    expect(reasons).toEqual(["client disconnected"]);
    expect(body.locked).toBe(false);
  });

  it("cancels the active R2 body while a passthrough read is waiting", async () => {
    const { repoId, secondCommit, packKey } = await seedTwoCommitRepo("cancel-passthrough");
    const loaded = await loadUploadPackSnapshot(env, repoId);
    if (loaded.type !== "Ready") throw new Error("expected a ready pack");
    const plan = await buildServeUploadPackPlan(env, repoId, loaded.snapshot, [secondCommit], []);
    const object = await env.REPO_BUCKET.get(packKey);
    if (!object) throw new Error("expected a pack object");
    await object.arrayBuffer();

    // Keep the real catalog and index but simulate a large transfer that stalls
    // after the first chunk. The test needs no multi-megabyte fixture or timer.
    const firstChunk = new TextEncoder().encode("PACK");
    let cancellations = 0;
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(firstChunk);
      },
      cancel() {
        cancellations++;
      },
    });
    Object.defineProperty(object, "body", { value: body });
    const source = { ...env, REPO_BUCKET: { ...env.REPO_BUCKET, get: async () => object } };
    const pack = { ...loaded.snapshot.packs[0], packBytes: WHOLE_PACK_MAX_BYTES + 1 };
    const labels: string[] = [];
    const result = await resolvePackStreamResult(
      source,
      { ...plan, snapshot: { packs: [pack] } },
      {
        allowOfsDelta: true,
        limiter: makeTracingLimiter(labels),
        countSubrequest: () => true,
      }
    );
    if (result.status !== "ok") throw new Error("expected a passthrough stream");
    const reader = result.stream.getReader();
    expect(new TextDecoder().decode((await reader.read()).value)).toBe("PACK");
    const pending = reader.read();
    await reader.cancel("client disconnected");
    expect((await pending).done).toBe(true);
    expect(cancellations).toBe(1);
    expect(labels).toEqual(["r2:get-pack"]);
  });

  it("closes an aborted response without emitting a fatal packet or a success flush", async () => {
    const { repoId, secondCommit } = await seedTwoCommitRepo("abort");
    const abort = new AbortController();
    const response = await handleFetchV2Streaming(
      env,
      repoId,
      [`want ${secondCommit}`, "ofs-delta", "no-progress", "done"],
      abort.signal
    );
    const reader = response.body!.getReader();
    expect((await reader.read()).value).toEqual(pktLine("packfile\n"));
    const data = await reader.read();
    expect(data.value?.[4]).toBe(1);
    abort.abort();
    expect((await reader.read()).done).toBe(true);
  });

  it("delivers exactly one fatal packet when the R2 pack disappears after the header", async () => {
    const { repoId, secondCommit, packKey } = await seedTwoCommitRepo("fatal");
    const response = await handleFetchV2Streaming(env, repoId, [
      `want ${secondCommit}`,
      "ofs-delta",
      "no-progress",
      "done",
    ]);
    expect(response.status).toBe(200);
    const reader = response.body!.getReader();
    expect((await reader.read()).value).toEqual(pktLine("packfile\n"));

    // The missing R2 body fails only after successful planning and header delivery.
    await env.REPO_BUCKET.delete(packKey);
    expect((await reader.read()).value).toEqual(pktLine("\x03fatal: Unable to stream pack\n"));
    expect((await reader.read()).done).toBe(true);
  });

  it("returns 499 for a request aborted before negotiation", async () => {
    const { repoId, firstCommit, secondCommit } = await seedTwoCommitRepo("abort-negotiation");
    const response = await handleFetchV2Streaming(
      env,
      repoId,
      [`want ${secondCommit}`, `have ${firstCommit}`],
      AbortSignal.abort()
    );
    expect(response.status).toBe(499);
  });
});
