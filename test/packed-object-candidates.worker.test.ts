import { describe, expect, it } from "vitest";
import { env } from "cloudflare:workers";
import { buildAppendOnlyDelta, buildCopyPrefixDelta, buildPack } from "./util/git-pack";
import { createTestCacheContext } from "./util/pack-first";
import { uniqueRepoId } from "./util/test-helpers";
import {
  makeActiveCatalogRow,
  makeLimiter,
  makeTracingLimiter,
  packIndexerLog as log,
} from "./util/pack-indexer.helpers";

import { computeOid } from "@/worker/git/core/objects";
import {
  collectPackedObjectCandidates,
  findFirstPackedObjectCandidate,
  findOidRunInIdx,
  loadIdxView,
  materializePackedObjectCandidate,
  readPackedBlobBody,
  readObject,
  readObjectBounded,
  type IndexedPackSource,
  type PackedMaterializerCyclePolicy,
  type PackedObjectCandidate,
} from "@/worker/git/object-store";
import type { PackedObjectResult, PackCatalogRow } from "@/worker/git/object-store/types";
import {
  scanPack,
  resolveDeltasAndWriteIdx,
  type ResolveOptions,
  type ScanResult,
} from "@/worker/git/pack/indexer";
import { readExternalBaseObject } from "@/worker/git/pack/indexer/resolve/externalBase";

type IndexedTestPack = {
  packKey: string;
  packBytes: number;
  objectCount: number;
  idxBytes: number;
  scanResult: ScanResult;
  source: IndexedPackSource;
};

async function putIndexedPack(args: {
  packKey: string;
  packBytes: Uint8Array;
  activeCatalog?: PackCatalogRow[];
}): Promise<IndexedTestPack> {
  await env.REPO_BUCKET.put(args.packKey, args.packBytes);
  const packSize = args.packBytes.byteLength;
  const scanResult = await scanPack({
    env,
    packKey: args.packKey,
    packSize,
    limiter: makeLimiter(),
    countSubrequest: () => {},
    log,
  });
  const resolveResult = await resolveDeltasAndWriteIdx({
    env,
    packKey: args.packKey,
    packSize,
    limiter: makeLimiter(),
    countSubrequest: () => {},
    log,
    scanResult,
    activeCatalog: args.activeCatalog,
    repoId: "test",
  });

  const idx = await loadIdxView(env, args.packKey, undefined, packSize);
  if (!idx) throw new Error(`test failed to load idx for ${args.packKey}`);

  return {
    packKey: args.packKey,
    packBytes: packSize,
    objectCount: scanResult.objectCount,
    idxBytes: resolveResult.idxBytes,
    scanResult,
    source: {
      packKey: args.packKey,
      packBytes: packSize,
      idx,
    },
  };
}

function catalogRow(pack: IndexedTestPack): PackCatalogRow {
  return makeActiveCatalogRow({
    packKey: pack.packKey,
    packBytes: pack.packBytes,
    objectCount: pack.objectCount,
    idxBytes: pack.idxBytes,
  });
}

async function materializeWithFirstHitRefs(args: {
  candidate: PackedObjectCandidate;
  sources: IndexedPackSource[];
  cyclePolicy: PackedMaterializerCyclePolicy;
  visited: Set<string>;
}): Promise<PackedObjectResult | undefined> {
  return await materializePackedObjectCandidate({
    env,
    candidate: args.candidate,
    limiter: makeLimiter(),
    countSubrequest: () => {},
    log,
    cyclePolicy: args.cyclePolicy,
    resolveRefBase: async (baseOid, nextVisited) => {
      const baseCandidate = findFirstPackedObjectCandidate(args.sources, baseOid);
      if (!baseCandidate) return undefined;
      return await materializeWithFirstHitRefs({
        ...args,
        candidate: baseCandidate,
        visited: nextVisited,
      });
    },
    visited: args.visited,
  });
}

describe("packed object candidate helpers", () => {
  it("enumerates the full duplicate OID run in an idx", async () => {
    const prefix = uniqueRepoId("candidate-duplicate-run");
    const duplicatePayload = new TextEncoder().encode("duplicate blob\n");
    const duplicateOid = await computeOid("blob", duplicatePayload);
    const otherPayload = new TextEncoder().encode("other blob\n");
    const packBytes = await buildPack([
      { type: "blob", payload: otherPayload },
      { type: "blob", payload: duplicatePayload },
      { type: "blob", payload: duplicatePayload },
      { type: "blob", payload: duplicatePayload },
    ]);
    const pack = await putIndexedPack({
      packKey: `test/${prefix}.pack`,
      packBytes,
    });

    const run = findOidRunInIdx(pack.source.idx, duplicateOid);
    if (!run) throw new Error("test failed to find duplicate OID run");
    expect(run.endIndex - run.startIndex + 1).toBe(3);

    const candidates = collectPackedObjectCandidates([pack.source], duplicateOid);
    expect(candidates).toHaveLength(3);
    expect(new Set(candidates.map((candidate) => candidate.objectIndex)).size).toBe(3);
    expect(candidates.every((candidate) => candidate.oid === duplicateOid)).toBe(true);
  });

  it("keeps first-candidate lookup in snapshot order", async () => {
    const prefix = uniqueRepoId("candidate-first-hit");
    const payload = new TextEncoder().encode("shared object\n");
    const oid = await computeOid("blob", payload);
    const tree = new Uint8Array();
    const older = await putIndexedPack({
      packKey: `test/${prefix}-older.pack`,
      packBytes: await buildPack([{ type: "blob", payload }]),
    });
    const newer = await putIndexedPack({
      packKey: `test/${prefix}-newer.pack`,
      packBytes: await buildPack([
        { type: "blob", payload },
        { type: "tree", payload: tree },
      ]),
    });

    const first = findFirstPackedObjectCandidate([newer.source, older.source], oid);
    expect(first?.source.packKey).toBe(newer.packKey);
    expect(first?.packSlot).toBe(0);

    const reversed = findFirstPackedObjectCandidate([older.source, newer.source], oid);
    expect(reversed?.source.packKey).toBe(older.packKey);
    expect(reversed?.packSlot).toBe(0);

    const cacheCtx = createTestCacheContext("https://example.test/objects");
    cacheCtx.memo = { packCatalog: [newer, older].map(catalogRow) };
    expect((await readObject(env, prefix, oid, cacheCtx))?.packKey).toBe(newer.packKey);
    const treeOid = await computeOid("tree", tree);
    expect(await readPackedBlobBody(env, prefix, treeOid, cacheCtx)).toBeNull();
    expect(cacheCtx.memo.idxViews?.has(older.packKey)).toBeFalsy();
  });

  it("returns a miss for cyclic candidates so callers can try an older duplicate", async () => {
    const prefix = uniqueRepoId("candidate-cycle-miss");
    const payload = new TextEncoder().encode("cycle base\n");
    const oid = await computeOid("blob", payload);
    const older = await putIndexedPack({
      packKey: `test/${prefix}-older.pack`,
      packBytes: await buildPack([{ type: "blob", payload }]),
    });
    const newer = await putIndexedPack({
      packKey: `test/${prefix}-newer.pack`,
      packBytes: await buildPack([
        {
          type: "ref-delta",
          baseOid: oid,
          delta: buildCopyPrefixDelta(payload, payload.length),
        },
      ]),
      activeCatalog: [catalogRow(older)],
    });

    const sources = [newer.source, older.source];
    const candidates = collectPackedObjectCandidates(sources, oid);
    let resolved: PackedObjectResult | undefined;
    for (const candidate of candidates) {
      resolved = await materializeWithFirstHitRefs({
        candidate,
        sources,
        cyclePolicy: "miss",
        visited: new Set<string>(),
      });
      if (resolved) break;
    }

    expect(resolved?.packKey).toBe(older.packKey);
    expect(resolved?.payload).toEqual(payload);
  });

  it("coalesces concurrent roots and rejects a cycle with no usable alternative", async () => {
    const prefix = uniqueRepoId("candidate-cycle-throw");
    const payload = new TextEncoder().encode("throwing cycle base\n");
    const oid = await computeOid("blob", payload);
    const older = await putIndexedPack({
      packKey: `test/${prefix}-older.pack`,
      packBytes: await buildPack([{ type: "blob", payload }]),
    });
    const newer = await putIndexedPack({
      packKey: `test/${prefix}-newer.pack`,
      packBytes: await buildPack([
        {
          type: "ref-delta",
          baseOid: oid,
          delta: buildCopyPrefixDelta(payload, payload.length),
        },
      ]),
      activeCatalog: [catalogRow(older)],
    });

    const labels: string[] = [];
    const cacheCtx = createTestCacheContext("https://example.test/objects");
    cacheCtx.memo = {
      // The original full copy was available during indexing but has since
      // left the active catalog. The identity delta cannot resolve on its own.
      packCatalog: [catalogRow(newer)],
      limiter: makeTracingLimiter(labels),
    };
    await Promise.all(
      [oid, oid.toUpperCase()].map((id) =>
        expect(readObject(env, prefix, id, cacheCtx)).rejects.toThrow("pack object recursion cycle")
      )
    );
    expect(labels.filter((label) => label === "r2:get-range")).toHaveLength(1);
    expect(cacheCtx.memo.packedObjectPromises?.size).toBe(0);
    expect(cacheCtx.memo.packedObjects?.has(oid)).toBeFalsy();
  });

  it("uses a second idx row before loading an older pack for an identity delta", async () => {
    const repoId = uniqueRepoId("candidate-duplicate-identity");
    const payload = Uint8Array.of(1, 2, 3);
    const oid = await computeOid("blob", payload);
    const pack = await putIndexedPack({
      packKey: `test/${repoId}.pack`,
      packBytes: await buildPack([
        { type: "ref-delta", baseOid: oid, delta: buildCopyPrefixDelta(payload, payload.length) },
        { type: "blob", payload },
      ]),
    });
    const older = await putIndexedPack({
      packKey: `test/${repoId}-older.pack`,
      packBytes: await buildPack([{ type: "blob", payload }]),
    });
    const labels: string[] = [];
    const cacheCtx = createTestCacheContext("https://example.test/objects");
    cacheCtx.memo = {
      packCatalog: [pack, older].map(catalogRow),
      limiter: makeTracingLimiter(labels),
    };
    const value = await readObject(env, repoId, oid, cacheCtx);
    expect(value).toMatchObject({ payload, packKey: pack.packKey, objectIndex: 0 });
    expect(await readObject(env, repoId, oid, cacheCtx)).toBe(value);
    expect(labels.filter((label) => label === "r2:get-range")).toHaveLength(2);
    expect(cacheCtx.memo.idxViews?.has(older.packKey)).toBeFalsy();
  });

  it("resolves reciprocal REF_DELTA roots through an older full copy", async () => {
    const repoId = uniqueRepoId("candidate-mutual-cycle");
    const a = Uint8Array.of(1);
    const b = Uint8Array.of(1, 2);
    const oidA = await computeOid("blob", a);
    const oidB = await computeOid("blob", b);
    const original = await putIndexedPack({
      packKey: `test/${repoId}-base.pack`,
      packBytes: await buildPack([{ type: "blob", payload: a }]),
    });
    const second = await putIndexedPack({
      packKey: `test/${repoId}-b.pack`,
      packBytes: await buildPack([
        { type: "ref-delta", baseOid: oidA, delta: buildAppendOnlyDelta(a, b.subarray(1)) },
      ]),
      activeCatalog: [catalogRow(original)],
    });
    const first = await putIndexedPack({
      packKey: `test/${repoId}-a.pack`,
      packBytes: await buildPack([
        { type: "ref-delta", baseOid: oidB, delta: buildCopyPrefixDelta(b, a.length) },
      ]),
      activeCatalog: [catalogRow(second), catalogRow(original)],
    });
    const packCatalog = [first, second, original].map(catalogRow);
    const cacheCtx = createTestCacheContext("https://example.test/objects");
    cacheCtx.memo = { packCatalog };
    const [resolvedA, resolvedB, repeatedA] = await Promise.all([
      readObject(env, repoId, oidA, cacheCtx),
      readObject(env, repoId, oidB, cacheCtx),
      readObject(env, repoId, oidA.toUpperCase(), cacheCtx),
    ]);
    expect(resolvedA?.payload).toEqual(a);
    expect(resolvedB?.payload).toEqual(b);
    expect(repeatedA).toBe(resolvedA);
    expect(cacheCtx.memo.packedObjectPromises?.size).toBe(0);
    expect(cacheCtx.memo.packedObjects?.get(oidA)?.payload).toEqual(a);
    expect(cacheCtx.memo.packedObjects?.get(oidB)?.payload).toEqual(b);

    // A cold read of B must back out of A-on-B, then use the full A instead.
    const preview = createTestCacheContext("https://example.test/objects");
    preview.memo = { packCatalog };
    expect(await readObjectBounded(env, repoId, oidB, preview, 1)).toEqual({
      type: "blob",
      tooLarge: true,
      size: b.length,
    });
    expect(preview.memo.packedObjects?.has(oidB)).toBeFalsy();
    expect(await readObjectBounded(env, repoId, oidA, preview, 1)).toMatchObject({ payload: a });
    const raw = await readPackedBlobBody(env, repoId, oidB, { memo: { packCatalog } });
    expect(new Uint8Array(await new Response(raw).arrayBuffer())).toEqual(b);

    // A missing B makes the newest A unusable. A full fallback can still be
    // returned as a stream, and the failed branch must not cache a false miss.
    const missingBase = createTestCacheContext("https://example.test/objects");
    missingBase.memo = { packCatalog: [first, original].map(catalogRow) };
    const full = await readPackedBlobBody(env, repoId, oidA, missingBase);
    expect(full).toBeInstanceOf(ReadableStream);
    expect(new Uint8Array(await new Response(full).arrayBuffer())).toEqual(a);
    expect(missingBase.memo.packedObjects?.has(oidB)).toBeFalsy();

    const noFallback = createTestCacheContext("https://example.test/objects");
    noFallback.memo = { packCatalog: [first, second].map(catalogRow) };
    await Promise.all(
      [oidA, oidB].map((oid) =>
        expect(readObject(env, repoId, oid, noFallback)).rejects.toThrow(
          "pack object recursion cycle"
        )
      )
    );
    expect(noFallback.memo.packedObjectPromises?.size).toBe(0);
    expect(noFallback.memo.packedObjects?.size ?? 0).toBe(0);
  });

  it("resolves external bases lazily and separately from first-hit object reads", async () => {
    const repoId = uniqueRepoId("external-base-cache");
    const payload = Uint8Array.of(1, 2, 3);
    const oid = await computeOid("blob", payload);
    const bytes = await buildPack([{ type: "blob", payload }]);
    const target = await putIndexedPack({
      packKey: `test/${repoId}-target.pack`,
      packBytes: bytes,
    });
    const source = await putIndexedPack({
      packKey: `test/${repoId}-source.pack`,
      packBytes: bytes,
    });
    const trailing = await putIndexedPack({
      packKey: `test/${repoId}-trailing.pack`,
      packBytes: bytes,
    });
    const cacheCtx = createTestCacheContext("https://example.test/objects");
    const activeCatalog = [target, source, trailing].map(catalogRow);
    const labels: string[] = [];
    const limiter = makeTracingLimiter(labels);
    cacheCtx.memo = { packCatalog: activeCatalog, limiter };
    expect((await readObject(env, repoId, oid, cacheCtx))?.packKey).toBe(target.packKey);
    cacheCtx.memo.idxViews?.clear();
    labels.length = 0;
    const opts: ResolveOptions = {
      env,
      repoId,
      activeCatalog,
      cacheCtx,
      limiter,
      log,
      countSubrequest: () => {},
      packKey: target.packKey,
      packSize: target.packBytes,
      scanResult: target.scanResult,
    };
    expect((await readExternalBaseObject(opts, oid))?.packKey).toBe(source.packKey);
    expect((await readExternalBaseObject(opts, oid))?.payload).toEqual(payload);
    expect([...cacheCtx.memo.idxViews!.keys()]).toEqual([source.packKey]);
    expect(labels.filter((label) => label === "r2:get-range")).toHaveLength(1);
    expect((await readObject(env, repoId, oid, cacheCtx))?.packKey).toBe(target.packKey);

    const tinyBudget: ResolveOptions = { ...opts, externalBases: undefined, lruBudget: 1 };
    expect((await readExternalBaseObject(tinyBudget, oid))?.payload).toEqual(payload);
    expect(tinyBudget.externalBases?.objects.size).toBe(0);
  });

  it("limits full blobs before buffering large entries and streams raw downloads intact", async () => {
    const repoId = uniqueRepoId("bounded-raw");
    const payload = new Uint8Array(96 * 1024);
    crypto.getRandomValues(payload.subarray(0, 48 * 1024));
    crypto.getRandomValues(payload.subarray(48 * 1024));
    const oid = await computeOid("blob", payload);
    const pack = await putIndexedPack({
      packKey: `test/${repoId}.pack`,
      packBytes: await buildPack([{ type: "blob", payload }]),
    });
    const labels: string[] = [];
    const cacheCtx = createTestCacheContext("https://example.test/objects");
    cacheCtx.memo = { packCatalog: [catalogRow(pack)], limiter: makeTracingLimiter(labels) };
    const oversized = { type: "blob", tooLarge: true, size: payload.length };
    expect(await readObjectBounded(env, repoId, oid, cacheCtx, 128)).toEqual(oversized);
    expect(cacheCtx.memo.packedObjects?.has(oid)).toBeFalsy();
    const body = await readPackedBlobBody(env, repoId, oid, cacheCtx);
    expect(body).toBeInstanceOf(ReadableStream);
    expect(new Uint8Array(await new Response(body).arrayBuffer())).toEqual(payload);
    expect(labels).toContain("r2:get-pack-blob");
    expect(cacheCtx.memo.packedObjects?.has(oid)).toBeFalsy();
    expect((await readObject(env, repoId, oid, cacheCtx))?.payload).toEqual(payload);
    expect(await readObjectBounded(env, repoId, oid, cacheCtx, 128)).toEqual(oversized);
  });

  it("limits the final delta result and permits a smaller result with a larger base", async () => {
    const repoId = uniqueRepoId("bounded-deltas");
    const base = new Uint8Array(512).fill(7);
    const suffix = Uint8Array.of(1, 2);
    const longer = new Uint8Array([...base, ...suffix]);
    const shorter = base.subarray(0, 8);
    const baseOid = await computeOid("blob", base);
    const longerOid = await computeOid("blob", longer);
    const shorterOid = await computeOid("blob", shorter);
    const pack = await putIndexedPack({
      packKey: `test/${repoId}.pack`,
      packBytes: await buildPack([
        { type: "blob", payload: base },
        { type: "ref-delta", baseOid, delta: buildAppendOnlyDelta(base, suffix) },
        { type: "ofs-delta", baseIndex: 1, delta: buildCopyPrefixDelta(longer, shorter.length) },
      ]),
    });
    const cacheCtx = createTestCacheContext("https://example.test/objects");
    cacheCtx.memo = { packCatalog: [catalogRow(pack)] };
    expect(await readObjectBounded(env, repoId, longerOid, cacheCtx, 64)).toEqual({
      type: "blob",
      tooLarge: true,
      size: longer.length,
    });
    expect(cacheCtx.memo.packedObjects?.has(baseOid)).toBeFalsy();
    const small = await readObjectBounded(env, repoId, shorterOid, cacheCtx, shorter.length);
    expect(small).toMatchObject({ type: "blob", payload: shorter });
    const raw = await readPackedBlobBody(env, repoId, longerOid, cacheCtx);
    expect(new Uint8Array(await new Response(raw).arrayBuffer())).toEqual(longer);
  });
});
