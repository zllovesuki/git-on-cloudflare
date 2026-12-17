import { it, expect } from "vitest";
import { env } from "cloudflare:workers";
import { uniqueRepoId, runDOWithRetry } from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { buildLsRefsBody, postUploadPack, readUploadPackLines } from "./util/fetch-protocol";

async function discover(repoId: string) {
  const body = buildLsRefsBody(["ref-prefix refs/heads/"]);
  return readUploadPackLines(await postUploadPack(repoId, body));
}

it("ls-refs: unborn HEAD advertises correctly", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("lsrefs-unborn"));
  expect(await discover(doName)).toEqual(["unborn HEAD symref-target:refs/heads/main\n"]);
});

it("ls-refs: .git upload-pack URL resolves to the canonical repository", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("lsrefs-dotgit"));
  const id = env.REPO_DO.idFromName(doName);
  const { commitOid } = await runDOWithRetry(
    () => env.REPO_DO.get(id),
    (instance) => instance.seedMinimalRepo()
  );
  expect(await discover(`${doName}.git`)).toEqual([
    `${commitOid} HEAD symref-target:refs/heads/main\n`,
    `${commitOid} refs/heads/main\n`,
  ]);
});

it("ls-refs reads a moved branch immediately after a previous anonymous discovery", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("ls-refs-moved"));
  const id = env.REPO_DO.idFromName(doName);
  const stub = () => env.REPO_DO.get(id);
  const { commitOid } = await runDOWithRetry(stub, (instance) => instance.seedMinimalRepo());

  expect(await discover(doName)).toEqual([
    `${commitOid} HEAD symref-target:refs/heads/main\n`,
    `${commitOid} refs/heads/main\n`,
  ]);
  const next = "2".repeat(40);
  await runDOWithRetry(stub, (instance) =>
    instance.setRefs([{ name: "refs/heads/main", oid: next }])
  );
  expect(await discover(doName)).toEqual([
    `${next} HEAD symref-target:refs/heads/main\n`,
    `${next} refs/heads/main\n`,
  ]);
});
