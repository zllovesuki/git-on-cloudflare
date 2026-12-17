import { it, expect } from "vitest";
import { env } from "cloudflare:workers";
import type { Ref } from "@/worker/do/repo/repoState";
import { encodeGitObject } from "@/worker/git/core";
import { buildLsRefsBody, postUploadPack, readUploadPackLines } from "./util/fetch-protocol";
import { setupRepoForTests } from "./util/repoSeed";
import {
  registerTestPack,
  runDOWithRetry,
  seedPackedRepo,
  uniqueRepoId,
} from "./util/test-helpers";

it("ls-refs: ref-prefix filters refs and peel adds the annotated tag target only on request", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("lsrefs-filters"));
  const id = env.REPO_DO.idFromName(doName);
  const { commit, tag } = await seedPackedRepo({
    env,
    repoId: doName,
    getStub: () => env.REPO_DO.get(id),
  });
  const head = `${commit.oid} HEAD symref-target:refs/heads/main\n`;
  const prefix = "ref-prefix refs/tags/";

  const unpeeled = await postUploadPack(doName, buildLsRefsBody([prefix]));
  expect(await readUploadPackLines(unpeeled)).toEqual([head, `${tag.oid} refs/tags/v1\n`]);

  const peeled = await postUploadPack(doName, buildLsRefsBody([prefix, "peel"]));
  expect(await readUploadPackLines(peeled)).toEqual([
    head,
    `${tag.oid} refs/tags/v1 peeled:${commit.oid}\n`,
  ]);
});

it("ls-refs: peel resolves many annotated tags stored across multiple packs", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("lsrefs-many-tags"));
  const id = env.REPO_DO.idFromName(doName);
  const getStub = () => env.REPO_DO.get(id);
  const { commitOid } = await runDOWithRetry(getStub, (instance) => instance.seedMinimalRepo());

  const refs: Ref[] = [];
  const tags: Array<{ type: "tag"; payload: Uint8Array }> = [];
  for (let index = 0; index < 48; index++) {
    const tagName = `v${index.toString().padStart(2, "0")}`;
    const payload = new TextEncoder().encode(
      `object ${commitOid}\n` +
        `type commit\n` +
        `tag ${tagName}\n` +
        `tagger You <you@example.com> 0 +0000\n\nmsg ${tagName}\n`
    );
    const { oid } = await encodeGitObject("tag", payload);
    refs.push({ name: `refs/tags/${tagName}`, oid });
    tags.push({ type: "tag", payload });
  }

  for (const [index, objects] of [tags.slice(0, 24), tags.slice(24)].entries()) {
    await registerTestPack({
      env,
      repoId: doName,
      getStub,
      packName: `pack-tags-${index}.pack`,
      objects,
    });
  }

  await runDOWithRetry(getStub, async (instance) => {
    const current = await instance.getHeadAndRefs();
    await instance.setRefs([...current.refs, ...refs]);
  });

  const body = buildLsRefsBody(["ref-prefix refs/tags/", "peel"]);
  const response = await postUploadPack(doName, body);
  expect(await readUploadPackLines(response)).toEqual([
    `${commitOid} HEAD symref-target:refs/heads/main\n`,
    ...refs.map(({ name, oid }) => `${oid} ${name} peeled:${commitOid}\n`),
  ]);
});
