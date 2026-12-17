import { it } from "vitest";
import { env } from "cloudflare:workers";
import {
  buildPack,
  makeCommit,
  makeTree,
  postReceivePack,
  uniqueRepoId,
  zero40,
} from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { buildReceiveBody, expectReportStatus } from "./util/streaming-helpers";

it("rejects a commit with a present root tree and a missing parent", async () => {
  const repo = uniqueRepoId("missing-parent");
  await setupRepoForTests(env, "o", repo);
  const tree = await makeTree();
  const commit = await makeCommit(tree.oid, "missing parent\n", ["d".repeat(40)]);
  const pack = await buildPack([
    { type: "tree", payload: tree.payload },
    { type: "commit", payload: commit.payload },
  ]);
  const body = buildReceiveBody(
    [{ oldOid: zero40(), newOid: commit.oid, ref: "refs/heads/dev" }],
    pack
  );
  const response = await postReceivePack(`https://example.com/o/${repo}/git-receive-pack`, body);
  await expectReportStatus(response, ["unpack ok", "ng refs/heads/dev missing-objects"]);
});
