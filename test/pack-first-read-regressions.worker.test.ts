import { describe, expect, it } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";
import { createGitObject, encodeGitObject } from "@/worker/git/core";
import { listCommitsFirstParentRange } from "@/worker/git";
import { markRequestPrivate, type CachedObject } from "@/worker/cache";
import { packRefsKey } from "@/worker/keys";
import {
  buildPack,
  callStubWithRetry,
  deleteLooseObjectCopies,
  makeTree,
  registerTestPack,
  seedPackedRepo,
  seedPackedRepoState,
  toRequestBody,
  uniqueRepoId,
} from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { createTestCacheContext, seedPackFirstRepo } from "./util/pack-first";
import { buildFetchBody, findBytes } from "./util/fetch-protocol";

describe("pack-first read-path regressions", () => {
  it("serves UI routes from packs after all loose copies are deleted", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-first-ui");
    await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const id = env.REPO_DO.idFromName(repoId);
    const getStub = () => env.REPO_DO.get(id);

    const seeded = await seedPackedRepo({ env, repoId, getStub, mirrorLooseToR2: true });
    await callStubWithRetry(getStub, (stub) => stub.getActivePackCatalog());
    await deleteLooseObjectCopies(env, getStub, seeded.objectOids);

    const treeRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/tree?ref=main`
    );
    expect(treeRes.status).toBe(200);
    expect(await treeRes.text()).toContain("hello.txt");

    const blobRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/blob?ref=main&path=${encodeURIComponent("hello.txt")}`
    );
    expect(blobRes.status).toBe(200);
    expect(await blobRes.text()).toContain("hello from packed storage");

    const rawRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/raw?oid=${encodeURIComponent(seeded.blob.oid)}&name=hello.txt`
    );
    expect(rawRes.status).toBe(200);
    expect(rawRes.headers.get("Cache-Control")).toContain("immutable");
    expect(await rawRes.text()).toBe("hello from packed storage\n");

    const rawPathRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/rawpath?ref=main&path=${encodeURIComponent("hello.txt")}&name=hello.txt`,
      {
        headers: {
          referer: `https://example.com/${owner}/${repo}/blob?ref=main&path=hello.txt`,
        },
      }
    );
    expect(rawPathRes.status).toBe(200);
    expect(rawPathRes.headers.get("Cache-Control")).toBe("no-cache");
    expect(await rawPathRes.text()).toBe("hello from packed storage\n");

    const commitRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/commit/${encodeURIComponent(seeded.commit.oid)}`
    );
    expect(commitRes.status).toBe(200);
    expect(await commitRes.text()).toContain("packed commit");

    const diffRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/commit/${encodeURIComponent(seeded.commit.oid)}/diff?path=${encodeURIComponent("hello.txt")}`
    );
    expect(diffRes.status).toBe(200);
    const diff = (await diffRes.json()) as {
      changeType: string;
      patch?: string;
    };
    expect(diff.changeType).toBe("A");
    expect(diff.patch).toContain("+++ b/hello.txt");
    expect(diff.patch).toContain("+hello from packed storage");
  });

  it("keeps branch and tag links distinct and follows a moving ref on rawpath", async () => {
    const repo = uniqueRepoId("pack-overview");
    const { doName: repoId } = await setupRepoForTests(env, "o", repo);
    const { getStub, baseCommit, nextCommit } = await seedPackFirstRepo(repoId);
    const url = `https://git.example.com/o/${repo}`;
    const branch = { name: "refs/heads/main", oid: nextCommit.oid };
    const tag = { name: "refs/tags/main", oid: baseCommit.oid };
    await callStubWithRetry(getStub, (stub) => stub.setRefs([branch, tag]));

    const overview = await workerExports.default.fetch(url);
    const html = await overview.text();
    expect(html).toContain(`git clone ${url}`);
    expect(html).toContain("tree?ref=refs%2Fheads%2Fmain");
    expect(html).toContain("tree?ref=refs%2Ftags%2Fmain");
    expect(html).toContain("version two");
    const refs = await workerExports.default.fetch(`${url}/api/refs`);
    expect(await refs.json()).toMatchObject({
      branches: [{ name: "refs%2Fheads%2Fmain", displayName: "main" }],
      tags: [{ name: "refs%2Ftags%2Fmain", displayName: "main" }],
    });
    // A tree link to a file must keep working after a public cache hit.
    for (let attempt = 0; attempt < 2; attempt++) {
      const tagged = await workerExports.default.fetch(
        `${url}/tree?ref=refs%2Ftags%2Fmain&path=README.md`
      );
      expect(await tagged.text()).toContain("version one");
    }
    const rawUrl = `${url}/rawpath?ref=main&path=README.md`;
    const headers = { Referer: url };
    const before = await workerExports.default.fetch(rawUrl, { headers });
    expect(before.headers.get("Cache-Control")).toBe("no-cache");
    expect(await before.text()).toBe("version two\n");
    await callStubWithRetry(getStub, (stub) =>
      stub.setRefs([{ ...branch, oid: baseCommit.oid }, tag])
    );
    const after = await workerExports.default.fetch(rawUrl, { headers });
    expect(await after.text()).toBe("version one\n");
  });

  it("continues at the next parent and keeps Newer pinned to the original tip", async () => {
    const repo = uniqueRepoId("pack-history");
    const { doName: repoId } = await setupRepoForTests(env, "o", repo);
    const getStub = () => env.REPO_DO.get(env.REPO_DO.idFromName(repoId));
    const tree = await makeTree();
    const objects: CachedObject[] = [{ type: "tree", payload: tree.payload }];
    const oids: string[] = [];
    const author = "You <you@example.com> 0 +0000";
    for (let index = 0; index < 10; index++) {
      const parent = index ? `parent ${oids[index - 1]}\n` : "";
      const payload = new TextEncoder().encode(
        `tree ${tree.oid}\n${parent}author ${author}\ncommitter ${author}\n\nsubject ${index}\n`
      );
      oids.push((await createGitObject("commit", payload)).oid);
      objects.push({ type: "commit", payload });
    }
    await registerTestPack({ env, repoId, getStub, packName: "pack-history.pack", objects });
    const tip = oids[9];
    const branch = { name: "refs/heads/main", oid: tip };
    await callStubWithRetry(getStub, (stub) => stub.setRefs([branch]));
    const origin = "https://example.com";
    const route = `/o/${repo}/commits?ref=main`;
    const first = await workerExports.default.fetch(`${origin}${route}&per_page=5`);
    const firstHtml = await first.text();
    const older = `${route}&page=1&per_page=5&tip=${tip}&cursor=${oids[4]}`;
    expect(firstHtml).toContain(older.replaceAll("&", "&amp;"));
    expect(firstHtml).toContain("subject 9");
    expect(firstHtml).not.toContain("subject 4");

    // An old numbered bookmark needs only the visible commit payloads and
    // the starting object for tag peeling, even with the shared cache off.
    const cacheCtx = createTestCacheContext(`${origin}${route}&page=1&per_page=5`);
    markRequestPrivate(cacheCtx);
    const skipped = await listCommitsFirstParentRange(env, repoId, "main", 5, 5, cacheCtx);
    expect(skipped.map((entry) => entry.oid)).toEqual(oids.slice(0, 5).reverse());
    expect(cacheCtx.memo?.objects?.has(oids[8])).toBe(false);
    const bookmarked = await workerExports.default.fetch(cacheCtx.req.url);
    expect(await bookmarked.text()).toContain("subject 4");

    await callStubWithRetry(getStub, (stub) => stub.setRefs([{ ...branch, oid: oids[7] }]));
    const second = await workerExports.default.fetch(origin + older);
    const secondHtml = await second.text();
    const newer = `${route}&page=0&per_page=5&tip=${tip}`;
    expect(secondHtml).toContain(newer.replaceAll("&", "&amp;"));
    expect(secondHtml).toContain("subject 4");
    expect(secondHtml).not.toContain("subject 5");
    // Exactly a full final page should not link to an empty page.
    expect(secondHtml).not.toContain("Older →");
    const back = await workerExports.default.fetch(origin + newer);
    expect(await back.text()).toContain("subject 9");
    const invalid = await workerExports.default.fetch(`${origin}${route}&cursor=invalid`);
    expect(invalid.status).toBe(400);
  });

  it("serves fetch from packs after all loose copies are deleted", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-first-fetch");
    await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const id = env.REPO_DO.idFromName(repoId);
    const getStub = () => env.REPO_DO.get(id);

    const seeded = await seedPackedRepo({ env, repoId, getStub, mirrorLooseToR2: true });
    await callStubWithRetry(getStub, (stub) => stub.getActivePackCatalog());
    await deleteLooseObjectCopies(env, getStub, seeded.objectOids);

    const res = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/git-upload-pack`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/x-git-upload-pack-request",
          "Git-Protocol": "version=2",
        },
        body: toRequestBody(buildFetchBody({ wants: [seeded.commit.oid], done: true })),
      }
    );

    expect(res.status).toBe(200);
    const bytes = new Uint8Array(await res.arrayBuffer());
    const packOffset = findBytes(bytes, new TextEncoder().encode("PACK"));
    expect(packOffset).toBeGreaterThan(-1);
    expect(new TextDecoder().decode(bytes.subarray(packOffset, packOffset + 4))).toBe("PACK");
  });

  it("serves commits and merge fragments from packs after all loose copies are deleted", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-first-commits");
    await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const id = env.REPO_DO.idFromName(repoId);
    const getStub = () => env.REPO_DO.get(id);

    const author = "You <you@example.com> 0 +0000";
    const tree = await encodeGitObject("tree", new Uint8Array(0));

    const baseCommitPayload = new TextEncoder().encode(
      `tree ${tree.oid}\n` + `author ${author}\n` + `committer ${author}\n\nbase\n`
    );
    const baseCommit = await encodeGitObject("commit", baseCommitPayload);

    const mainCommitPayload = new TextEncoder().encode(
      `tree ${tree.oid}\n` +
        `parent ${baseCommit.oid}\n` +
        `author ${author}\n` +
        `committer ${author}\n\nmainline\n`
    );
    const mainCommit = await encodeGitObject("commit", mainCommitPayload);

    const sideCommitPayload = new TextEncoder().encode(
      `tree ${tree.oid}\n` +
        `parent ${baseCommit.oid}\n` +
        `author ${author}\n` +
        `committer ${author}\n\nside branch\n`
    );
    const sideCommit = await encodeGitObject("commit", sideCommitPayload);

    const mergeCommitPayload = new TextEncoder().encode(
      `tree ${tree.oid}\n` +
        `parent ${mainCommit.oid}\n` +
        `parent ${sideCommit.oid}\n` +
        `author ${author}\n` +
        `committer ${author}\n\nmerge commit\n`
    );
    const mergeCommit = await encodeGitObject("commit", mergeCommitPayload);

    const packBytes = await buildPack([
      { type: "tree", payload: new Uint8Array(0) },
      { type: "commit", payload: baseCommitPayload },
      { type: "commit", payload: mainCommitPayload },
      { type: "commit", payload: sideCommitPayload },
      { type: "commit", payload: mergeCommitPayload },
    ]);

    const { packKeys } = await seedPackedRepoState({
      env,
      repoId,
      getStub,
      packs: [{ name: "pack-merge.pack", packBytes }],
      refs: [{ name: "refs/heads/main", oid: mergeCommit.oid }],
      head: { target: "refs/heads/main", oid: mergeCommit.oid },
      looseObjects: [tree, baseCommit, mainCommit, sideCommit, mergeCommit],
      mirrorLooseToR2: true,
    });

    await callStubWithRetry(getStub, (stub) => stub.getActivePackCatalog());
    await deleteLooseObjectCopies(env, getStub, [
      tree.oid,
      baseCommit.oid,
      mainCommit.oid,
      sideCommit.oid,
      mergeCommit.oid,
    ]);

    const commitsRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/commits?ref=main`
    );
    expect(commitsRes.status).toBe(200);
    const commitsHtml = await commitsRes.text();
    expect(commitsHtml).toContain("merge commit");
    expect(commitsHtml).toContain("mainline");

    // A legacy pack without a sidecar must retain first-parent semantics.
    await env.REPO_BUCKET.delete(packRefsKey(packKeys[0]));
    const uncached = createTestCacheContext(`https://example.com/${repoId}/commits`);
    markRequestPrivate(uncached);
    const next = await listCommitsFirstParentRange(env, repoId, "main", 1, 1, uncached);
    expect(next.map((entry) => entry.oid)).toEqual([mainCommit.oid]);

    const fragmentsRes = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/commits/fragments/${encodeURIComponent(mergeCommit.oid)}?limit=10`
    );
    expect(fragmentsRes.status).toBe(200);
    const payload = (await fragmentsRes.json()) as {
      commits: Array<{ firstLine: string }>;
    };
    expect(payload.commits.some((commit) => commit.firstLine === "side branch")).toBe(true);
  });
});
