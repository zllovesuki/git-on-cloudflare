import { it, expect } from "vitest";
import { env } from "cloudflare:workers";
import {
  postFetch,
  readFetchOids,
  readFetchPack,
  readUploadPackLines,
} from "./util/fetch-protocol";
import { uniqueRepoId, runDOWithRetry } from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";

it("upload-pack fetch returns acknowledgments before the final packfile response", async () => {
  const repo = uniqueRepoId("fetch-acks");
  const { doName } = await setupRepoForTests(env, "o", repo);
  const id = env.REPO_DO.idFromName(doName);
  const { commitOid, treeOid } = await runDOWithRetry(
    () => env.REPO_DO.get(id),
    (instance) => instance.seedMinimalRepo()
  );

  const wants = [commitOid];
  const negotiation = await postFetch(doName, { wants });
  expect(await readUploadPackLines(negotiation)).toEqual(["acknowledgments\n", "NAK\n"]);

  const final = await postFetch(doName, { wants, done: true, ofsDelta: true });
  const { pack } = await readFetchPack(final);
  expect(await readFetchOids(pack)).toEqual([commitOid, treeOid].sort());
});
