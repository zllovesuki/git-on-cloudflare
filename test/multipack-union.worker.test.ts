import { it, expect } from "vitest";
import { env } from "cloudflare:workers";
import { computeOid, concatChunks, encodeGitObject } from "@/worker/git/core";
import { resolvePackStreamResult } from "@/worker/git/operations/fetch/execute";
import { loadUploadPackSnapshot } from "@/worker/git/operations/fetch/plan";
import { handleFetchV2Streaming } from "@/worker/git/operations/uploadStream";
import { rewritePackResult } from "@/worker/git/pack/rewrite";
import { selectUniquePackEntries } from "@/worker/git/pack/snapshot";
import {
  postFetch,
  readFetchOids,
  readFetchPack,
  readUploadPackLines,
} from "./util/fetch-protocol";
import { createTestCacheContext } from "./util/pack-first";
import { makeCountSubrequest, makeLimiter, makeTracingLimiter } from "./util/pack-indexer.helpers";
import { setupRepoForTests } from "./util/repoSeed";
import {
  buildAppendOnlyDelta,
  buildPack,
  seedPackedRepoState,
  uniqueRepoId,
} from "./util/test-helpers";

it("reuses complete pack bodies with a cross-pack REF base and a local OFS child", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("reuse"));
  const id = env.REPO_DO.idFromName(doName);
  const base = Uint8Array.of(1);
  const middle = Uint8Array.of(1, 2);
  const tip = Uint8Array.of(1, 2, 3);
  const baseOid = await computeOid("blob", base);
  const middleOid = await computeOid("blob", middle);
  const tipOid = await computeOid("blob", tip);
  const firstDelta = buildAppendOnlyDelta(base, middle.subarray(1));
  const secondDelta = buildAppendOnlyDelta(middle, tip.subarray(2));
  const older = await buildPack([{ type: "blob", payload: base }]);
  const newer = await buildPack([
    { type: "ref-delta", baseOid, delta: firstDelta },
    { type: "ofs-delta", baseIndex: 0, delta: secondDelta },
  ]);
  await seedPackedRepoState({
    env,
    repoId: doName,
    getStub: () => env.REPO_DO.get(id),
    packs: [
      { name: "newer.pack", packBytes: newer },
      { name: "empty.pack", packBytes: await buildPack([]) },
      { name: "older.pack", packBytes: older },
    ],
  });

  const wants = [tipOid, middleOid, baseOid];
  const labels: string[] = [];
  const cacheCtx = createTestCacheContext(`https://example.com/${doName}/git-upload-pack`);
  cacheCtx.memo = { limiter: makeTracingLimiter(labels) };
  const response = await handleFetchV2Streaming(
    env,
    doName,
    [...wants.map((oid) => `want ${oid}`), "ofs-delta", "done"],
    undefined,
    cacheCtx
  );
  expect(labels).not.toContain("r2:get-pack");
  const { pack, objectCount, progress } = await readFetchPack(response);
  expect(objectCount).toBe(3);
  expect(progress.at(-1)).toBe("Counting objects: 100% (3/3), done.\n");
  expect(labels.filter((label) => label === "r2:get-pack")).toHaveLength(2);
  expect(labels).not.toContain("r2:get-range");
  expect(pack.subarray(12, -20)).toEqual(
    concatChunks([older.subarray(12, -20), newer.subarray(12, -20)])
  );
  expect(await readFetchOids(pack)).toEqual([...wants].sort());

  // Without ofs-delta even a complete selection must rewrite the final entry.
  const fallback = await readFetchPack(await postFetch(doName, { wants, done: true }));
  expect(fallback.pack).toEqual(
    await buildPack([
      { type: "blob", payload: base },
      { type: "ref-delta", baseOid, delta: firstDelta },
      { type: "ref-delta", baseOid: middleOid, delta: secondDelta },
    ])
  );

  // All loaded rows can be selected while the snapshot is only a prefix.
  // The older pack is essential here even though the client omitted its OID.
  const loaded = await loadUploadPackSnapshot(env, doName, cacheCtx, true);
  if (loaded.type !== "Ready") throw new Error("expected a partial catalog");
  const { snapshot } = loaded;
  const neededEntries = selectUniquePackEntries(snapshot.packs);
  expect(neededEntries.count).toBe(2);
  const result = await resolvePackStreamResult(
    env,
    {
      type: "Serve",
      repoId: doName,
      snapshot,
      neededEntries,
      cacheCtx,
    },
    {
      allowOfsDelta: true,
      limiter: makeTracingLimiter(labels),
      countSubrequest: () => true,
    }
  );
  if (result.status !== "ok") throw new Error(result.failure.reason);
  const bytes = new Uint8Array(await new Response(result.stream).arrayBuffer());
  expect(await readFetchOids(bytes)).toEqual([...wants].sort());
  expect(snapshot.remaining?.length).toBeGreaterThan(0);
  expect(selectUniquePackEntries(snapshot.packs).count).toBe(2);
});

it("validates split source framing before advancing to the next pack", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("reuse-framing"));
  const id = env.REPO_DO.idFromName(doName);
  const older = await buildPack([{ type: "blob", payload: Uint8Array.of(1) }]);
  const newer = await buildPack([{ type: "blob", payload: Uint8Array.of(2) }]);
  const { packKeys } = await seedPackedRepoState({
    env,
    repoId: doName,
    getStub: () => env.REPO_DO.get(id),
    packs: [
      { name: "newer.pack", packBytes: newer },
      { name: "older.pack", packBytes: older },
    ],
  });
  const loaded = await loadUploadPackSnapshot(env, doName);
  if (loaded.type !== "Ready") throw new Error("expected a complete catalog");
  const { snapshot } = loaded;
  const needed = selectUniquePackEntries(snapshot.packs);
  const reads = { count: 0 };

  async function readCombined(bytes: Uint8Array) {
    const object = await env.REPO_BUCKET.get(packKeys[1]);
    if (!object) throw new Error("expected the older pack");
    await object.arrayBuffer();
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        for (const byte of bytes) controller.enqueue(Uint8Array.of(byte));
        controller.close();
      },
    });
    Object.defineProperty(object, "body", { value: body });
    const source = {
      ...env,
      REPO_BUCKET: {
        ...env.REPO_BUCKET,
        get(key: string, options?: R2GetOptions) {
          if (key === packKeys[1]) return Promise.resolve(object);
          return env.REPO_BUCKET.get(key, options);
        },
      },
    };
    reads.count = 0;
    const result = await rewritePackResult(source, snapshot, needed, {
      allowOfsDelta: true,
      limiter: makeLimiter(),
      countSubrequest: makeCountSubrequest(reads),
    });
    if (result.status !== "ok") throw new Error(result.failure.reason);
    const chunks: Uint8Array[] = [];
    for await (const chunk of result.stream) chunks.push(chunk);
    return concatChunks(chunks);
  }

  const output = await readCombined(older);
  expect(reads.count).toBe(2);
  expect(output.subarray(12, -20)).toEqual(
    concatChunks([older.subarray(12, -20), newer.subarray(12, -20)])
  );
  const stale = older.slice();
  stale[stale.length - 1] ^= 1;
  await expect(readCombined(stale)).rejects.toThrow("checksum mismatch");
  expect(reads.count).toBe(1);
  await expect(readCombined(older.subarray(0, -1))).rejects.toThrow("truncated");
  expect(reads.count).toBe(1);
  const badHeader = older.slice();
  badHeader[11] ^= 1;
  await expect(readCombined(badHeader)).rejects.toThrow("header mismatch");
  expect(reads.count).toBe(1);
});

it("assembles exactly the requested commit and its tree across two R2 packs", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("multipack"));
  const id = env.REPO_DO.idFromName(doName);
  const treePayload = new Uint8Array(0);
  const { oid: treeOid } = await encodeGitObject("tree", treePayload);
  const author = "You <you@example.com> 0 +0000";
  const commitPayload = new TextEncoder().encode(
    `tree ${treeOid}\nauthor ${author}\ncommitter ${author}\n\ninitial\n`
  );
  const { oid: commitOid } = await encodeGitObject("commit", commitPayload);

  // The second pack also contains an unreachable blob. A union of the two
  // indexes would send it even though the requested tree is empty.
  const commitPack = await buildPack([{ type: "commit", payload: commitPayload }]);
  const treePack = await buildPack([
    { type: "tree", payload: treePayload },
    { type: "blob", payload: new TextEncoder().encode("unrelated") },
  ]);
  await seedPackedRepoState({
    env,
    repoId: doName,
    getStub: () => env.REPO_DO.get(id),
    packs: [
      { name: "commit.pack", packBytes: commitPack },
      { name: "tree.pack", packBytes: treePack },
    ],
    refs: [{ name: "refs/heads/main", oid: commitOid }],
    head: { target: "refs/heads/main", oid: commitOid },
  });

  const wants = [commitOid];
  const negotiation = await postFetch(doName, { wants });
  expect(await readUploadPackLines(negotiation)).toEqual(["acknowledgments\n", "NAK\n"]);
  const response = await postFetch(doName, { wants, done: true, ofsDelta: true });
  const { pack } = await readFetchPack(response);
  expect(await readFetchOids(pack)).toEqual([commitOid, treeOid].sort());
});
