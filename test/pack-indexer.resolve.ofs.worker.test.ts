import { describe, expect, it } from "vitest";
import { env } from "cloudflare:workers";
import { buildPack, buildAppendOnlyDelta } from "./util/git-pack";
import { uniqueRepoId } from "./util/test-helpers";
import {
  makeCountSubrequest,
  makeLimiter,
  makeTracingLimiter,
  packIndexerLog as log,
} from "./util/pack-indexer.helpers";

import {
  allocateEntryTable,
  isResolveAbortedError,
  scanPack,
  resolveDeltasAndWriteIdx,
} from "@/worker/git/pack/indexer";
import { computeOid } from "@/worker/git/core/objects";
import { concatChunks } from "@/worker/git/core/pktline";
import { bytesToHex } from "@/worker/common/hex";
import { DEFAULT_SUBREQUEST_BUDGET } from "@/worker/git/operations/limits";
import { getOidHexAt, parseIdxView } from "@/worker/git/object-store";
import { packIndexKey } from "@/worker/keys";
import { getBasePayload } from "@/worker/git/pack/indexer/resolve/materialize";
import { PayloadLRU } from "@/worker/git/pack/indexer/resolve/payloadCache";
import { SequentialReader } from "@/worker/git/pack/indexer/resolve/reader";

async function expectResolveAborted(promise: Promise<unknown>): Promise<void> {
  try {
    await promise;
  } catch (error) {
    expect(isResolveAbortedError(error)).toBe(true);
    return;
  }
  throw new Error("expected resolve to abort");
}

describe("resolveDeltasAndWriteIdx OFS_DELTA", () => {
  it("reuses the forward window and aligned replay pages within the second reader's budget", async () => {
    const page = 64 * 1024;
    const bytes = new Uint8Array(5 * page + 3);
    for (let index = 0; index < bytes.length; index++) bytes[index] = index % 251;
    const key = `test/${uniqueRepoId("replay")}.pack`;
    await env.REPO_BUCKET.put(key, bytes);
    const counter = { count: 0 };
    const main = new SequentialReader(
      env,
      key,
      bytes.length,
      2 * page,
      makeLimiter(),
      makeCountSubrequest(counter),
      log
    );
    const replay = main.createReplayReader();
    await main.preload(3 * page);
    expect(await replay.readWindow(4 * page, 2)).toEqual(bytes.slice(4 * page, 4 * page + 2));
    expect(counter.count).toBe(1);

    // Two unrelated bases, then a backwards seek inside the first page.
    for (const offset of [123, page + 99, 20, page - 1]) {
      expect(await replay.readWindow(offset, 1)).toEqual(bytes.slice(offset, offset + 1));
    }
    expect(counter.count).toBe(3);
    // The short final page takes the least recently used page's slot.
    expect(await replay.readWindow(5 * page, 8)).toEqual(bytes.slice(5 * page));
    expect(await replay.readWindow(42, 1)).toEqual(bytes.slice(42, 43));
    expect(counter.count).toBe(4);
    expect(await replay.readWindow(page + 1, 1)).toEqual(bytes.slice(page + 1, page + 2));
    expect(counter.count).toBe(5);
    // A zlib header can straddle a page even when both payloads are tiny.
    expect(await replay.readRange(page - 1, 2)).toEqual(bytes.slice(page - 1, page + 1));
    expect(await main.readWindow(3 * page, 1)).toEqual(bytes.slice(3 * page, 3 * page + 1));
  });

  it("keeps only the bytes charged to the decompressed payload cache", () => {
    const cache = new PayloadLRU(10, 2);
    const payload = new Uint8Array(65536).subarray(10, 17);
    payload.fill(31);
    cache.set(0, { type: "tree", payload });
    const stored = cache.get(0);
    expect(stored?.payload).toEqual(payload);
    expect(stored?.payload.buffer.byteLength).toBe(payload.length);
  });

  it("resolves OFS_DELTA and writes valid idx", async () => {
    const baseBlobPayload = new TextEncoder().encode("base content here\n");
    const suffix = new TextEncoder().encode("appended text\n");
    const delta = buildAppendOnlyDelta(baseBlobPayload, suffix);

    const expectedPayload = new Uint8Array(baseBlobPayload.length + suffix.length);
    expectedPayload.set(baseBlobPayload, 0);
    expectedPayload.set(suffix, baseBlobPayload.length);
    const expectedOid = await computeOid("blob", expectedPayload);

    const packBytes = await buildPack([
      { type: "blob", payload: baseBlobPayload },
      { type: "ofs-delta", baseIndex: 0, delta },
    ]);

    const packKey = "test/resolve-ofs.pack";
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    expect(scanResult.objectCount).toBe(2);
    expect(scanResult.table.resolved[0]).toBe(1);
    expect(scanResult.table.resolved[1]).toBe(0);

    const repoId = uniqueRepoId();
    const resolveResult = await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
      scanResult,
      repoId,
    });

    expect(scanResult.table.resolved[1]).toBe(1);
    expect(bytesToHex(scanResult.table.oids.subarray(20, 40))).toBe(expectedOid);

    const idxObj = await env.REPO_BUCKET.get(packIndexKey(packKey));
    expect(idxObj).not.toBeNull();

    const idxBuf = new Uint8Array(await idxObj!.arrayBuffer());
    const idxView = parseIdxView(packKey, idxBuf, head!.size);
    expect(idxView).not.toBeUndefined();
    expect(idxView!.count).toBe(2);
    expect([getOidHexAt(idxView!, 0), getOidHexAt(idxView!, 1)]).toContain(expectedOid);

    expect(resolveResult.idxView.count).toBe(2);
    expect(resolveResult.objectCount).toBe(2);
  });

  it("rejects an already-aborted resolve before writing idx", async () => {
    const baseBlobPayload = new TextEncoder().encode("abort base\n");
    const suffix = new TextEncoder().encode("abort tail\n");
    const packKey = "test/resolve-aborted-before-start.pack";
    const packBytes = await buildPack([
      { type: "blob", payload: baseBlobPayload },
      { type: "ofs-delta", baseIndex: 0, delta: buildAppendOnlyDelta(baseBlobPayload, suffix) },
    ]);
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    const abortController = new AbortController();
    abortController.abort();

    await expectResolveAborted(
      resolveDeltasAndWriteIdx({
        env,
        packKey,
        packSize: head!.size,
        limiter: makeLimiter(),
        countSubrequest: () => {},
        log,
        scanResult,
        repoId: uniqueRepoId(),
        signal: abortController.signal,
      })
    );

    expect(await env.REPO_BUCKET.get(packIndexKey(packKey))).toBeNull();
  });

  it("replays interleaved OFS chains within the peak live span budget", async () => {
    const first = new Uint8Array(8192).fill(1);
    const second = new Uint8Array(8192).fill(2);
    const third = new Uint8Array(8192).fill(3);
    const fourth = new Uint8Array(8192).fill(4);
    const x = Uint8Array.of(120);
    const y = Uint8Array.of(121);
    const middle = concatChunks([first, x]);
    const pack = await buildPack([
      { type: "blob", payload: first },
      { type: "ofs-delta", baseIndex: 0, delta: buildAppendOnlyDelta(first, x) },
      { type: "blob", payload: second },
      { type: "ofs-delta", baseIndex: 1, delta: buildAppendOnlyDelta(middle, x) },
      { type: "ofs-delta", baseIndex: 2, delta: buildAppendOnlyDelta(second, x) },
      // The first root's direct child has long since consumed it. Replaying
      // the middle delta for its last child still needs both compressed spans.
      { type: "ofs-delta", baseIndex: 1, delta: buildAppendOnlyDelta(middle, y) },
      // These two roots fit only after the previous chains have expired.
      { type: "blob", payload: third },
      { type: "blob", payload: fourth },
      { type: "ofs-delta", baseIndex: 6, delta: buildAppendOnlyDelta(third, x) },
      { type: "ofs-delta", baseIndex: 7, delta: buildAppendOnlyDelta(fourth, y) },
    ]);
    const expected = await computeOid("blob", concatChunks([middle, y]));
    const repoId = uniqueRepoId("ofs-replay");

    async function indexWithBudget(lruBudget: number) {
      const packKey = `test/${repoId}/${lruBudget}.pack`;
      await env.REPO_BUCKET.put(packKey, pack);
      const options = { env, packKey, packSize: pack.length, log, countSubrequest: () => {} };
      const scanResult = await scanPack({ ...options, limiter: makeLimiter() });
      const labels: string[] = [];
      const { idxView } = await resolveDeltasAndWriteIdx({
        ...options,
        repoId,
        scanResult,
        lruBudget,
        limiter: makeTracingLimiter(labels),
        // Split the first zlib header and make every saved span cross windows.
        chunkSize: scanResult.table.headerLens[0] + 1,
      });
      expect(bytesToHex(scanResult.table.oids.subarray(5 * 20, 6 * 20))).toBe(expected);
      return {
        reads: labels.filter((label) => label === "r2:get-range").length,
        checksum: idxView.idxChecksum,
      };
    }

    const expanded = await indexWithBudget(64 * 1024);
    // 160 bytes fit the live compressed spans and no expanded base. With
    // just one byte the resolver must fall back to ordinary replay reads.
    const compressed = await indexWithBudget(160);
    const fallback = await indexWithBudget(1);
    expect(compressed).toEqual(expanded);
    expect(fallback.checksum).toEqual(expanded.checksum);
    expect(fallback.reads).toBeGreaterThan(expanded.reads);
  });

  it("rejects a zero-distance OFS reference before planning replay", async () => {
    const base = new Uint8Array(1024);
    const suffix = Uint8Array.of(1);
    const pack = await buildPack([
      { type: "blob", payload: base },
      { type: "ofs-delta", baseIndex: 0, delta: buildAppendOnlyDelta(base, suffix) },
    ]);
    const repoId = uniqueRepoId("ofs-self");
    const packKey = `test/${repoId}/self.pack`;
    await env.REPO_BUCKET.put(packKey, pack);
    const options = {
      env,
      packKey,
      packSize: pack.length,
      limiter: makeLimiter(),
      log,
      countSubrequest: () => {},
    };
    const scanResult = await scanPack(options);
    scanResult.table.ofsBaseOffsets[1] = scanResult.table.offsets[1];
    await expect(
      resolveDeltasAndWriteIdx({ ...options, scanResult, repoId, chunkSize: 4, lruBudget: 16 })
    ).rejects.toThrow(/OFS_DELTA base is not ready/);
  });

  it("re-materializes evicted bases when the LRU budget is tiny", async () => {
    const baseBlobPayload = new TextEncoder().encode("base\n");
    const midSuffix = new TextEncoder().encode("mid\n");
    const finalSuffix = new TextEncoder().encode("final\n");
    const midDelta = buildAppendOnlyDelta(baseBlobPayload, midSuffix);

    const midPayload = new Uint8Array(baseBlobPayload.length + midSuffix.length);
    midPayload.set(baseBlobPayload, 0);
    midPayload.set(midSuffix, baseBlobPayload.length);
    const finalDelta = buildAppendOnlyDelta(midPayload, finalSuffix);

    const finalPayload = new Uint8Array(midPayload.length + finalSuffix.length);
    finalPayload.set(midPayload, 0);
    finalPayload.set(finalSuffix, midPayload.length);
    const finalOid = await computeOid("blob", finalPayload);

    const packBytes = await buildPack([
      { type: "blob", payload: baseBlobPayload },
      { type: "ofs-delta", baseIndex: 0, delta: midDelta },
      { type: "ofs-delta", baseIndex: 1, delta: finalDelta },
    ]);

    const packKey = "test/resolve-lru-rematerialize.pack";
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    const repoId = uniqueRepoId();
    await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
      scanResult,
      repoId,
      lruBudget: 1,
    });

    expect(bytesToHex(scanResult.table.oids.subarray(40, 60))).toBe(finalOid);
  });

  it("routes idx writes through the shared limiter and subrequest counter", async () => {
    const baseBlobPayload = new TextEncoder().encode("budget test\n");
    const packBytes = await buildPack([{ type: "blob", payload: baseBlobPayload }]);

    const packKey = "test/subreq-budget.pack";
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const labels: string[] = [];
    const limiter = makeTracingLimiter(labels);
    const counter = { count: 0 };
    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter,
      countSubrequest: makeCountSubrequest(counter),
      log,
    });

    const repoId = uniqueRepoId();
    await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      limiter,
      countSubrequest: makeCountSubrequest(counter),
      log,
      scanResult,
      repoId,
    });

    expect(labels).toContain("r2:get-range");
    expect(labels).toContain("r2:put-pack-idx");
    expect(counter.count).toBeGreaterThan(0);
    expect(counter.count).toBeLessThan(DEFAULT_SUBREQUEST_BUDGET);
  });

  it("streams pass-2 inflates in multiple range reads when the resolve chunk size is tiny", async () => {
    const baseBlobPayload = new Uint8Array(8 * 1024);
    for (let i = 0; i < baseBlobPayload.length; i++) {
      baseBlobPayload[i] = (i * 31) & 0xff;
    }

    const suffix = new Uint8Array(4 * 1024);
    for (let i = 0; i < suffix.length; i++) {
      suffix[i] = (255 - i * 17) & 0xff;
    }

    const expectedPayload = new Uint8Array(baseBlobPayload.length + suffix.length);
    expectedPayload.set(baseBlobPayload, 0);
    expectedPayload.set(suffix, baseBlobPayload.length);
    const expectedOid = await computeOid("blob", expectedPayload);

    const packKey = "test/resolve-streamed-pass2.pack";
    const packBytes = await buildPack([
      { type: "blob", payload: baseBlobPayload },
      { type: "ofs-delta", baseIndex: 0, delta: buildAppendOnlyDelta(baseBlobPayload, suffix) },
    ]);
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    const labels: string[] = [];
    const limiter = makeTracingLimiter(labels);
    const counter = { count: 0 };

    await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      chunkSize: 32,
      limiter,
      countSubrequest: makeCountSubrequest(counter),
      log,
      scanResult,
      repoId: uniqueRepoId(),
    });

    expect(bytesToHex(scanResult.table.oids.subarray(20, 40))).toBe(expectedOid);
    expect(labels.filter((label) => label === "r2:get-range").length).toBeGreaterThan(1);
    expect(counter.count).toBeLessThan(DEFAULT_SUBREQUEST_BUDGET);
  });

  it("aborts mid-resolve without writing an idx", async () => {
    const entries: (
      | { type: "blob"; payload: Uint8Array }
      | { type: "ofs-delta"; baseIndex: number; delta: Uint8Array }
    )[] = [];
    let currentPayload = new TextEncoder().encode("base\n");
    entries.push({ type: "blob", payload: currentPayload });

    for (let i = 0; i < 96; i++) {
      const suffix = new TextEncoder().encode(String.fromCharCode(97 + (i % 26)));
      entries.push({
        type: "ofs-delta",
        baseIndex: i,
        delta: buildAppendOnlyDelta(currentPayload, suffix),
      });

      const nextPayload = new Uint8Array(currentPayload.length + suffix.length);
      nextPayload.set(currentPayload, 0);
      nextPayload.set(suffix, currentPayload.length);
      currentPayload = nextPayload;
    }

    const packKey = "test/resolve-mid-abort.pack";
    const packBytes = await buildPack(entries);
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    const abortController = new AbortController();
    const counter = { count: 0 };
    await expectResolveAborted(
      resolveDeltasAndWriteIdx({
        env,
        packKey,
        packSize: head!.size,
        chunkSize: 16,
        limiter: makeLimiter(),
        countSubrequest: (n = 1) => {
          counter.count += n;
          if (counter.count >= 8 && !abortController.signal.aborted) {
            abortController.abort();
          }
        },
        log,
        scanResult,
        repoId: uniqueRepoId(),
        lruBudget: 1,
        signal: abortController.signal,
      })
    );

    expect(counter.count).toBeGreaterThanOrEqual(8);
    expect(await env.REPO_BUCKET.get(packIndexKey(packKey))).toBeNull();
  });

  it("re-materializes a longer OFS chain when the LRU budget is tiny", async () => {
    const entries: (
      | { type: "blob"; payload: Uint8Array }
      | { type: "ofs-delta"; baseIndex: number; delta: Uint8Array }
    )[] = [];
    let currentPayload = new TextEncoder().encode("base\n");
    entries.push({ type: "blob", payload: currentPayload });

    for (let i = 0; i < 128; i++) {
      const suffix = new TextEncoder().encode(String.fromCharCode(97 + (i % 26)));
      entries.push({
        type: "ofs-delta",
        baseIndex: i,
        delta: buildAppendOnlyDelta(currentPayload, suffix),
      });

      const nextPayload = new Uint8Array(currentPayload.length + suffix.length);
      nextPayload.set(currentPayload, 0);
      nextPayload.set(suffix, currentPayload.length);
      currentPayload = nextPayload;
    }

    const packKey = "test/resolve-long-ofs-rematerialize.pack";
    const packBytes = await buildPack(entries);
    await env.REPO_BUCKET.put(packKey, packBytes);
    const head = await env.REPO_BUCKET.head(packKey);

    const scanResult = await scanPack({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
    });

    await resolveDeltasAndWriteIdx({
      env,
      packKey,
      packSize: head!.size,
      limiter: makeLimiter(),
      countSubrequest: () => {},
      log,
      scanResult,
      repoId: uniqueRepoId(),
      lruBudget: 1,
    });

    const expectedOid = await computeOid("blob", currentPayload);
    const lastStart = scanResult.table.oids.length - 20;
    expect(bytesToHex(scanResult.table.oids.subarray(lastStart, lastStart + 20))).toBe(expectedOid);
  });

  it("fails fast when rematerialization encounters a cyclic base chain", async () => {
    const table = allocateEntryTable(2);
    table.types[0] = 6;
    table.types[1] = 6;

    const reader = new SequentialReader(
      env,
      "test/materialize-cycle.pack",
      0,
      1,
      makeLimiter(),
      () => {},
      log
    );
    const baseIndex = new Int32Array([1, 0]);

    await expect(
      getBasePayload(
        {
          env,
          packKey: "test/materialize-cycle.pack",
          packSize: 0,
          limiter: makeLimiter(),
          countSubrequest: () => {},
          log,
          scanResult: {
            table,
            refBaseOids: new Uint8Array(40),
            refDeltaCount: 0,
            resolvedCount: 2,
            objectCount: 2,
            packChecksum: new Uint8Array(20),
          },
          repoId: uniqueRepoId(),
        },
        0,
        new PayloadLRU(1, 2),
        reader,
        table,
        baseIndex
      )
    ).rejects.toThrow(/cycle or runaway traversal/);
  });
});
