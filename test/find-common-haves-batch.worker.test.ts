import { it, expect } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";
import { uniqueRepoId, runDOWithRetry, toRequestBody } from "./util/test-helpers";
import { buildFetchBody, decodePktTextLines } from "./util/fetch-protocol";
import { setupRepoForTests } from "./util/repoSeed";

it("acknowledges common objects beyond 128 haves once, in first-seen order", async () => {
  const repo = uniqueRepoId("find-haves");
  await setupRepoForTests(env, "o", repo);
  const repoId = `o/${repo}`;
  const id = env.REPO_DO.idFromName(repoId);
  const { commitOid, treeOid } = await runDOWithRetry(
    () => env.REPO_DO.get(id),
    async (instance) => instance.seedMinimalRepo()
  );

  const missing = Array.from({ length: 128 }, (_, index) =>
    (index + 1).toString(16).padStart(40, "0")
  );
  const body = buildFetchBody({
    wants: [commitOid],
    haves: [...missing, commitOid, treeOid, commitOid],
  });
  const response = await workerExports.default.fetch(
    `https://example.com/${repoId}/git-upload-pack`,
    {
      method: "POST",
      headers: {
        "Content-Type": "application/x-git-upload-pack-request",
        "Git-Protocol": "version=2",
      },
      body: toRequestBody(body),
    }
  );
  expect(response.status).toBe(200);
  expect(decodePktTextLines(new Uint8Array(await response.arrayBuffer()))).toEqual([
    "acknowledgments",
    `ACK ${commitOid}`,
    `ACK ${treeOid}`,
  ]);
});
