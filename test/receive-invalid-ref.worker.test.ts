import { expect, it } from "vitest";
import { env } from "cloudflare:workers";
import { concatChunks, flushPkt, pktLine } from "@/worker/git/core";
import { buildPack, postReceivePack, uniqueRepoId, zero40 } from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { buildReceiveBody, expectReportStatus } from "./util/streaming-helpers";

it.each(["HEAD", "refs/heads/invalid name"])(
  "rejects invalid ref %s before unpacking",
  async (ref) => {
    const repo = uniqueRepoId("invalid-ref");
    await setupRepoForTests(env, "o", repo);
    const body = buildReceiveBody(
      [{ oldOid: zero40(), newOid: "a".repeat(40), ref }],
      await buildPack([])
    );
    const response = await postReceivePack(`https://example.com/o/${repo}/git-receive-pack`, body);
    await expectReportStatus(response, ["unpack error invalid-ref", `ng ${ref} invalid`]);
  }
);

it("never applies a valid deletion next to a malformed or repeated update", async () => {
  const repo = uniqueRepoId("invalid-batch");
  await setupRepoForTests(env, "o", repo);
  const stub = env.REPO_DO.get(env.REPO_DO.idFromName(`o/${repo}`));
  const { commitOid } = await stub.seedMinimalRepo();
  const ref = "refs/heads/main";
  const url = `https://example.com/o/${repo}/git-receive-pack`;
  const command = { oldOid: commitOid, newOid: zero40(), ref };
  const malformed = concatChunks([
    pktLine(`${commitOid} ${zero40()} ${ref}\0report-status atomic\n`),
    pktLine("malformed\n"),
    flushPkt(),
  ]);
  expect((await postReceivePack(url, malformed)).status).toBe(400);
  const response = await postReceivePack(url, buildReceiveBody([command, command]));
  await expectReportStatus(response, [
    "unpack ok",
    `ng ${ref} atomic push failure`,
    `ng ${ref} duplicate update`,
  ]);
  expect(await stub.listRefs()).toEqual([{ name: ref, oid: commitOid }]);
});
