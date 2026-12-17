import { it, expect } from "vitest";
import { env } from "cloudflare:workers";
import { encodeGitObject } from "@/worker/git/core";
import {
  postFetch,
  readFetchOids,
  readFetchPack,
  readUploadPackLines,
} from "./util/fetch-protocol";
import { setupRepoForTests } from "./util/repoSeed";
import { buildPack, seedPackedRepoState, uniqueRepoId } from "./util/test-helpers";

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
