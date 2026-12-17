import { it, expect } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";
import type { CachedObject } from "@/worker/cache";
import { createGitObject, type GitObjectType } from "@/worker/git/core";
import { findOidIndex, loadIdxView } from "@/worker/git/object-store/idxView";
import type { ReceiveCommand } from "@/worker/git/operations/validation";
import { isPackRefVerified, loadPackRefView } from "@/worker/git/pack/refIndex";
import { postFetch, readFetchOids, readFetchPack } from "./util/fetch-protocol";
import {
  buildPack,
  buildTreePayload,
  callStubWithRetry,
  makeCommit,
  makeTree,
  postReceivePack,
  uniqueRepoId,
  zero40,
} from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { buildReceiveBody, expectReportStatus } from "./util/streaming-helpers";

async function pushToEmptyRepo(commands: ReceiveCommand[], pack: Uint8Array) {
  const repo = uniqueRepoId("receive-connectivity");
  const { doName, cookieHeader } = await setupRepoForTests(env, "o", repo);
  const url = `https://example.com/o/${repo}`;
  const response = await postReceivePack(
    `${url}/git-receive-pack`,
    buildReceiveBody(commands, pack)
  );
  const getStub = () => env.REPO_DO.get(env.REPO_DO.idFromName(doName));
  return { response, getStub, url, cookieHeader, doName };
}

async function makeTag(targetOid: string, type: GitObjectType, name: string) {
  const payload = new TextEncoder().encode(
    `object ${targetOid}\ntype ${type}\ntag ${name}\ntagger You <you@example.com> 0 +0000\n\nmsg\n`
  );
  const { oid } = await createGitObject("tag", payload);
  return { oid, payload };
}

it("rejects the entire multi-ref push when a nested blob is missing", async () => {
  const validTree = await makeTree();
  const valid = await makeCommit(validTree.oid, "complete");
  const subtree = await makeTree(
    buildTreePayload([{ mode: "100644", name: "lost", oid: "a".repeat(40) }])
  );
  const root = await makeTree(buildTreePayload([{ mode: "40000", name: "src", oid: subtree.oid }]));
  const invalid = await makeCommit(root.oid, "incomplete");
  const pack = await buildPack([
    { type: "tree", payload: validTree.payload },
    { type: "commit", payload: valid.payload },
    { type: "tree", payload: subtree.payload },
    { type: "tree", payload: root.payload },
    { type: "commit", payload: invalid.payload },
  ]);
  const { response, getStub } = await pushToEmptyRepo(
    [
      { oldOid: zero40(), newOid: valid.oid, ref: "refs/heads/main" },
      { oldOid: zero40(), newOid: invalid.oid, ref: "refs/heads/topic" },
    ],
    pack
  );

  await expectReportStatus(response, [
    "unpack ok",
    "ng refs/heads/main atomic push failure",
    "ng refs/heads/topic missing-objects",
  ]);
  expect(await callStubWithRetry(getStub, (stub) => stub.listRefs())).toEqual([]);
  expect(await callStubWithRetry(getStub, (stub) => stub.getActivePackCatalog())).toEqual([]);
});

it("keeps a branch absent when its commit points to a missing tree", async () => {
  const commit = await makeCommit("c".repeat(40), "missing tree\n");
  const pack = await buildPack([{ type: "commit", payload: commit.payload }]);
  const { response, url, cookieHeader } = await pushToEmptyRepo(
    [{ oldOid: zero40(), newOid: commit.oid, ref: "refs/heads/main" }],
    pack
  );
  await expectReportStatus(response, ["unpack ok", "ng refs/heads/main missing-objects"]);

  const refs = await workerExports.default.fetch(`${url}/admin/refs`, {
    headers: { Cookie: cookieHeader },
  });
  expect(refs.status).toBe(200);
  expect(await refs.json()).toEqual([]);
});

it("rejects a merge with an incomplete active parent until the push supplies the missing tree", async () => {
  const mainTree = await makeTree();
  const main = await makeCommit(mainTree.oid, "main");
  const blob = new TextEncoder().encode("from topic");
  const { oid: blobOid } = await createGitObject("blob", blob);
  const topicTree = await makeTree(
    buildTreePayload([{ mode: "100644", name: "file", oid: blobOid }])
  );
  const topic = await makeCommit(topicTree.oid, "topic");
  const ref = "refs/heads/main";
  // The first push publishes the whole pack. Only main and its tree were
  // reached, so sharing the same physical pack cannot make topic trustworthy.
  const initial = await buildPack([
    { type: "commit", payload: main.payload },
    { type: "tree", payload: mainTree.payload },
    { type: "commit", payload: topic.payload },
  ]);
  const { response, getStub, url, doName } = await pushToEmptyRepo(
    [{ ref, oldOid: zero40(), newOid: main.oid }],
    initial
  );
  await expectReportStatus(response, ["unpack ok", `ok ${ref}`]);
  const catalog = await callStubWithRetry(getStub, (stub) => stub.getActivePackCatalog());
  const [{ packKey, packBytes }] = catalog;
  const idx = await loadIdxView(env, packKey, undefined, packBytes);
  if (!idx) throw new Error("Missing published pack index");
  const refs = await loadPackRefView(env, packKey, idx);
  if (refs.type !== "Ready") throw new Error("Missing published graph");
  expect(isPackRefVerified(refs.view, findOidIndex(idx, main.oid))).toBe(true);
  expect(isPackRefVerified(refs.view, findOidIndex(idx, topic.oid))).toBe(false);

  const merge = await makeCommit(mainTree.oid, "merge", [main.oid, topic.oid]);
  const commands = [{ ref, oldOid: main.oid, newOid: merge.oid }];
  const incomplete = await buildPack([{ type: "commit", payload: merge.payload }]);
  const pushUrl = `${url}/git-receive-pack`;
  const rejected = await postReceivePack(pushUrl, buildReceiveBody(commands, incomplete));
  await expectReportStatus(rejected, ["unpack ok", `ng ${ref} missing-objects`]);
  expect(await callStubWithRetry(getStub, (stub) => stub.listRefs())).toEqual([
    { name: ref, oid: main.oid },
  ]);
  expect(await callStubWithRetry(getStub, (stub) => stub.getActivePackCatalog())).toEqual(catalog);
  const previous = await readFetchPack(await postFetch(doName, { wants: [main.oid], done: true }));
  expect(await readFetchOids(previous.pack)).toEqual([main.oid, mainTree.oid].sort());

  // The active parent now leads back into this push. No older pack has to
  // be rewritten to accept the repaired graph.
  const repaired = await buildPack([
    { type: "commit", payload: merge.payload },
    { type: "tree", payload: topicTree.payload },
    { type: "blob", payload: blob },
  ]);
  const accepted = await postReceivePack(pushUrl, buildReceiveBody(commands, repaired));
  await expectReportStatus(accepted, ["unpack ok", `ok ${ref}`]);
  const current = await readFetchPack(await postFetch(doName, { wants: [merge.oid], done: true }));
  expect(await readFetchOids(current.pack)).toEqual(
    [merge.oid, main.oid, mainTree.oid, topic.oid, topicTree.oid, blobOid].sort()
  );
});

it("checks the kind on each use of a verified active object", async () => {
  const tree = await makeTree();
  const main = await makeCommit(tree.oid, "main");
  const initial = await buildPack([
    { type: "tree", payload: tree.payload },
    { type: "commit", payload: main.payload },
  ]);
  const { response, url } = await pushToEmptyRepo(
    [{ ref: "refs/heads/main", oldOid: zero40(), newOid: main.oid }],
    initial
  );
  await expectReportStatus(response, ["unpack ok", "ok refs/heads/main"]);

  // The same tree is valid in slot zero but cannot also be a parent. An
  // ordinary file entry cannot point at main's commit, even though it exists.
  const badParent = await makeCommit(tree.oid, "bad parent", [tree.oid]);
  const badChild = await makeTree(
    buildTreePayload([{ mode: "100644", name: "file", oid: main.oid }])
  );
  const pack = await buildPack([
    { type: "commit", payload: badParent.payload },
    { type: "tree", payload: badChild.payload },
  ]);
  const body = buildReceiveBody(
    [
      { ref: "refs/heads/topic", oldOid: zero40(), newOid: badParent.oid },
      { ref: "refs/tags/bad", oldOid: zero40(), newOid: badChild.oid },
    ],
    pack
  );
  const rejected = await postReceivePack(`${url}/git-receive-pack`, body);
  await expectReportStatus(rejected, [
    "unpack ok",
    "ng refs/heads/topic missing-objects",
    "ng refs/tags/bad missing-objects",
  ]);
});

it("accepts an annotated tag pointing to a commit with a present tree", async () => {
  const tree = await makeTree();
  const commit = await makeCommit(tree.oid, "tagged commit\n");
  const tag = await makeTag(commit.oid, "commit", "v1");
  const pack = await buildPack([
    { type: "tree", payload: tree.payload },
    { type: "commit", payload: commit.payload },
    { type: "tag", payload: tag.payload },
  ]);
  const { response } = await pushToEmptyRepo(
    [{ oldOid: zero40(), newOid: tag.oid, ref: "refs/tags/v1" }],
    pack
  );
  await expectReportStatus(response, ["unpack ok", "ok refs/tags/v1"]);
});

it("rejects an annotated tag whose target commit lacks its tree", async () => {
  const commit = await makeCommit("c".repeat(40), "missing tree\n");
  const tag = await makeTag(commit.oid, "commit", "v3");
  const pack = await buildPack([
    { type: "commit", payload: commit.payload },
    { type: "tag", payload: tag.payload },
  ]);
  const { response } = await pushToEmptyRepo(
    [{ oldOid: zero40(), newOid: tag.oid, ref: "refs/tags/v3" }],
    pack
  );
  await expectReportStatus(response, ["unpack ok", "ng refs/tags/v3 missing-objects"]);
});

async function pushTreeTagChain(depth: number) {
  const tree = await makeTree();
  const entries: CachedObject[] = [{ type: "tree", payload: tree.payload }];
  let target = tree.oid;
  for (let hop = 1; hop <= depth; hop++) {
    const tag = await makeTag(target, hop === 1 ? "tree" : "tag", `v${hop}`);
    entries.push({ type: "tag", payload: tag.payload });
    target = tag.oid;
  }
  const pack = await buildPack(entries);
  const ref = `refs/tags/v${depth}`;
  const { response, url } = await pushToEmptyRepo(
    [{ oldOid: zero40(), newOid: target, ref }],
    pack
  );
  await expectReportStatus(response, ["unpack ok", `ok ${ref}`]);
  return { target, url };
}

it.each([1, 2])("accepts a tree through %i annotated tag hops", async (depth) => {
  await pushTreeTagChain(depth);
});

it("counts the entire verified active tag chain against the eight-hop limit", async () => {
  const { target, url } = await pushTreeTagChain(7);
  const eighth = await makeTag(target, "tag", "v8");
  const ninth = await makeTag(eighth.oid, "tag", "v9");
  const pushUrl = `${url}/git-receive-pack`;
  const accepted = await postReceivePack(
    pushUrl,
    buildReceiveBody(
      [{ ref: "refs/tags/v8", oldOid: zero40(), newOid: eighth.oid }],
      await buildPack([{ type: "tag", payload: eighth.payload }])
    )
  );
  await expectReportStatus(accepted, ["unpack ok", "ok refs/tags/v8"]);
  const rejected = await postReceivePack(
    pushUrl,
    buildReceiveBody(
      [{ ref: "refs/tags/v9", oldOid: zero40(), newOid: ninth.oid }],
      await buildPack([{ type: "tag", payload: ninth.payload }])
    )
  );
  await expectReportStatus(rejected, ["unpack ok", "ng refs/tags/v9 missing-objects"]);
});

const directTargets: GitObjectType[] = ["tree", "blob"];
it.each(directTargets)("accepts a lightweight tag pointing directly to a %s", async (type) => {
  const payload = type === "tree" ? new Uint8Array(0) : new TextEncoder().encode("hello\n");
  const { oid } = await createGitObject(type, payload);
  const pack = await buildPack([{ type, payload }]);
  const ref = `refs/tags/${type}-only`;
  const { response, getStub } = await pushToEmptyRepo(
    [{ oldOid: zero40(), newOid: oid, ref }],
    pack
  );
  await expectReportStatus(response, ["unpack ok", `ok ${ref}`]);
  expect(await callStubWithRetry(getStub, (stub) => stub.listRefs())).toEqual([{ name: ref, oid }]);
});
