/**
 * Fixture-based validation for the streaming pack indexer.
 *
 * PACK_INDEXER_FIXTURE selects a local .pack and sibling .idx. The Node
 * service in vitest.config.ts exposes just these two files to the Worker.
 */

import { describe, expect, it } from "vitest";
import { env } from "cloudflare:workers";
import { scanPack, resolveDeltasAndWriteIdx, type IndexerOptions } from "@/worker/git/pack/indexer";
import { DEFAULT_SUBREQUEST_BUDGET } from "@/worker/git/operations/limits";
import { createLogger } from "@/worker/common/logger";
import { bytesEqual } from "@/worker/common/bytes";
import { packIndexKey, packRefsKey } from "@/worker/keys";
import { buildPack, buildAppendOnlyDelta, makeCommit, makeTree } from "./util/git-pack";
import { makeCountSubrequest, makeLimiter } from "./util/pack-indexer.helpers";
import { computeOid, concatChunks } from "@/worker/git/core";
import { findOidIndex } from "@/worker/git/object-store/idxView";
import { getPackRefRefsAt, loadPackRefView } from "@/worker/git/pack/refIndex";

// Keep test-only bindings local. Wrangler declares Env and Cloudflare.Env
// independently, and production Durable Objects must work with either type.
interface FixtureEnv extends Env {
  FIXTURE_READER?: Fetcher;
  PACK_INDEXER_FIXTURE?: string;
}

const fixtureEnv: FixtureEnv = env;
const log = createLogger("debug", { service: "PackIndexerFixture" });

const fixtureName = fixtureEnv.PACK_INDEXER_FIXTURE ?? "";
const fixturePackKey = `test/fixture/${fixtureName}`;

async function readFixtureFile(endpoint: string): Promise<Response> {
  if (!fixtureEnv.FIXTURE_READER) throw new Error("Missing FIXTURE_READER test binding");
  const response = await fixtureEnv.FIXTURE_READER.fetch(`http://fixture/${endpoint}`);
  if (!response.ok) {
    throw new Error(
      `PACK_INDEXER_FIXTURE failed (HTTP ${response.status}) ${await response.text()}`
    );
  }
  return response;
}

describe("pack indexer fixture validation", () => {
  it("indexes a multi-object pack with mixed types and deltas", { timeout: 30_000 }, async () => {
    const blob1 = new TextEncoder().encode("file one content version 1\n");
    const blob2 = new TextEncoder().encode("file two content version 1\n");
    const blob1v2Suffix = new TextEncoder().encode("modified line\n");
    const delta1 = buildAppendOnlyDelta(blob1, blob1v2Suffix);

    const tree = await makeTree();
    const commit1 = await makeCommit(tree.oid, "first commit");
    const commit2 = await makeCommit(tree.oid, "second commit", [commit1.oid]);

    const packBytes = await buildPack([
      { type: "blob", payload: blob1 },
      { type: "blob", payload: blob2 },
      { type: "ofs-delta", baseIndex: 0, delta: delta1 },
      { type: "tree", payload: tree.payload },
      { type: "commit", payload: commit1.payload },
      { type: "commit", payload: commit2.payload },
    ]);

    const packKey = "test/multi-object.pack";
    await env.REPO_BUCKET.put(packKey, packBytes);
    const counter = { count: 0 };
    const options: IndexerOptions = {
      env,
      packKey,
      packSize: packBytes.byteLength,
      limiter: makeLimiter(),
      countSubrequest: makeCountSubrequest(counter),
      log,
    };

    const scanResult = await scanPack(options);
    expect(scanResult.objectCount).toBe(6);
    expect(scanResult.resolvedCount).toBe(5);

    const resolveResult = await resolveDeltasAndWriteIdx({
      ...options,
      scanResult,
      repoId: "test/multi",
    });

    expect(scanResult.table.resolved.every((flag) => flag === 1)).toBe(true);
    expect(resolveResult.objectCount).toBe(6);
    expect(counter.count).toBeLessThan(DEFAULT_SUBREQUEST_BUDGET);

    const expectedOid = await computeOid("blob", concatChunks([blob1, blob1v2Suffix]));
    const deltaIndex = findOidIndex(resolveResult.idxView, expectedOid);
    expect(resolveResult.idxView.offsets[deltaIndex]).toBe(scanResult.table.offsets[2]);
    expect(resolveResult.newRefs.getObjectType(deltaIndex)).toBe("blob");

    // Verify that fetch can use the persisted sidecar with the resolved idx.
    const idxObj = await env.REPO_BUCKET.head(packIndexKey(packKey));
    expect(idxObj?.size).toBe(resolveResult.idxBytes);
    const refs = await loadPackRefView(env, packKey, resolveResult.idxView);
    if (refs.type !== "Ready") throw new Error(`Cannot read pack refs (${refs.reason})`);
    const commitIndex = findOidIndex(resolveResult.idxView, commit2.oid);
    expect(getPackRefRefsAt(refs.view, commitIndex)).toEqual([tree.oid, commit1.oid]);
  });

  it.runIf(fixtureName)(
    "matches Git's reference pack index byte-for-byte",
    { timeout: 120_000 },
    async () => {
      const index = await readFixtureFile("idx");
      const fixtureIdx = new Uint8Array(await index.arrayBuffer());
      const fixturePack = await readFixtureFile("pack");
      const packBytes = Number(fixturePack.headers.get("Content-Length"));
      if (!fixturePack.body || !Number.isSafeInteger(packBytes) || packBytes <= 0) {
        throw new Error(`Missing body or invalid length for ${fixtureName}`);
      }

      // Give R2 a known-length stream without retaining the entire pack in this isolate.
      const upload = new FixedLengthStream(packBytes);
      const [uploaded] = await Promise.all([
        env.REPO_BUCKET.put(fixturePackKey, upload.readable),
        fixturePack.body.pipeTo(upload.writable),
      ]);
      expect(uploaded?.size).toBe(packBytes);
      log.info("fixture:loaded", {
        fixtureName,
        packBytes,
        expectedIdxBytes: fixtureIdx.byteLength,
      });

      const counter = { count: 0 };
      const options: IndexerOptions = {
        env,
        packKey: fixturePackKey,
        packSize: packBytes,
        limiter: makeLimiter(),
        countSubrequest: makeCountSubrequest(counter),
        log,
      };
      const scanStart = Date.now();
      const scanResult = await scanPack(options);
      const scanMs = Date.now() - scanStart;
      const scanSubrequests = counter.count;

      const resolveStart = Date.now();
      const resolveResult = await resolveDeltasAndWriteIdx({
        ...options,
        scanResult,
        repoId: "fixture/test",
        activeCatalog: [],
      });
      const resolveMs = Date.now() - resolveStart;

      // Measure only scan and resolution. Fixture upload and validation reads
      // are outside the indexer's counter and the elapsed intervals.
      log.info("fixture:stats", {
        fixtureName,
        packBytes,
        objectCount: scanResult.objectCount,
        refDeltas: scanResult.refDeltaCount,
        ofsDeltas: scanResult.objectCount - scanResult.resolvedCount - scanResult.refDeltaCount,
        scanMs,
        resolveMs,
        totalMs: scanMs + resolveMs,
        scanSubrequests,
        resolveSubrequests: counter.count - scanSubrequests,
        subrequests: counter.count,
        idxBytes: resolveResult.idxBytes,
        refIndexBytes: resolveResult.refIndexBytes,
      });

      expect(resolveResult.objectCount).toBe(scanResult.objectCount);
      expect(resolveResult.idxBytes).toBe(fixtureIdx.byteLength);
      const idxObj = await env.REPO_BUCKET.get(packIndexKey(fixturePackKey));
      if (!idxObj) throw new Error(`Missing generated index for ${fixtureName}`);
      const generatedIdx = new Uint8Array(await idxObj.arrayBuffer());
      expect(bytesEqual(generatedIdx, fixtureIdx)).toBe(true);
      const refs = await env.REPO_BUCKET.head(packRefsKey(fixturePackKey));
      expect(refs?.size).toBe(resolveResult.refIndexBytes);
    }
  );
});
