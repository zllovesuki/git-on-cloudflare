import { it, expect } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";
import { generatePatPlaintext } from "@/worker/auth/pat";
import { setupRepoForTests } from "./util/repoSeed";
import { buildReceiveBody, expectReportStatus } from "./util/streaming-helpers";
import {
  buildPack,
  makeTree,
  makeCommit,
  postReceivePack,
  uniqueRepoId,
  zero40,
} from "./util/test-helpers";

function basicAuth(user: string, password: string) {
  return `Basic ${btoa(`${user}:${password}`)}`;
}

it("auth: owner token management API is absent", async () => {
  const res = await workerExports.default.fetch("https://example.com/auth/api/users", {
    headers: { Authorization: "Bearer admin" },
  });
  expect(res.status).toBe(404);
});

it("auth: receive-pack accepts only a push PAT for the named namespace", async () => {
  const owner = "alice";
  const repo = uniqueRepoId("auth-repo");
  const seeded = await setupRepoForTests(env, owner, repo);
  const tree = await makeTree();
  const commit = await makeCommit(tree.oid, "initial commit\n");
  const pack = await buildPack([
    { type: "tree", payload: tree.payload },
    { type: "commit", payload: commit.payload },
  ]);
  const body = buildReceiveBody(
    [{ oldOid: zero40(), newOid: commit.oid, ref: "refs/heads/main" }],
    pack
  );
  const url = `https://example.com/${owner}/${repo}/git-receive-pack`;

  const rejected = [
    { reason: "no credentials", authHeader: "" },
    {
      reason: "valid PAT with the wrong namespace",
      authHeader: basicAuth("bob", seeded.patPlaintext),
    },
    { reason: "unknown PAT", authHeader: basicAuth(owner, generatePatPlaintext().plaintext) },
    { reason: "non-PAT password", authHeader: basicAuth(owner, "alicesecret") },
  ];
  for (const { authHeader, reason } of rejected) {
    const response = await postReceivePack(url, body, { authHeader });
    expect(response.status, reason).toBe(401);
    expect(response.headers.get("WWW-Authenticate"), reason).toMatch(/^Basic /);
  }

  // A valid PAT must still be able to publish the same first push.
  const accepted = await postReceivePack(url, body, { authHeader: seeded.pushAuthHeader });
  await expectReportStatus(accepted, ["unpack ok", "ok refs/heads/main"]);
});

it("auth: per-repo admin endpoints reject Basic credentials and require session membership", async () => {
  const owner = "alice2";
  const repo = "auth-repo2";
  const seededRepo = await setupRepoForTests(env, owner, repo);
  const refsUrl = `https://example.com/${owner}/${repo}/admin/refs`;

  const anonymous = await workerExports.default.fetch(refsUrl);
  expect(anonymous.status).toBe(401);

  // Even a valid push token grants no access to the administration API.
  const basic = await workerExports.default.fetch(refsUrl, {
    headers: { Authorization: seededRepo.pushAuthHeader },
  });
  expect(basic.status).toBe(401);

  const member = await workerExports.default.fetch(refsUrl, {
    headers: { Cookie: seededRepo.cookieHeader },
  });
  expect(member.status).toBe(200);
  expect(Array.isArray(await member.json())).toBe(true);
});
