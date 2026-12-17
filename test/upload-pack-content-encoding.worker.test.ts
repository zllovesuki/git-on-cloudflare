import { it, expect } from "vitest";
import { env } from "cloudflare:workers";
import { gzip } from "@/worker/common";
import {
  buildFetchBody,
  buildLsRefsBody,
  postUploadPack,
  readFetchOids,
  readFetchPack,
  readUploadPackLines,
} from "./util/fetch-protocol";
import { uniqueRepoId, runDOWithRetry } from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";

it("upload-pack fetch accepts gzip-encoded request bodies", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("gzip-fetch"));
  const id = env.REPO_DO.idFromName(doName);
  const { commitOid, treeOid } = await runDOWithRetry(
    () => env.REPO_DO.get(id),
    (instance) => instance.seedMinimalRepo()
  );
  const body = await gzip(buildFetchBody({ wants: [commitOid], done: true, ofsDelta: true }));
  const response = await postUploadPack(doName, body, "gzip");
  const { pack } = await readFetchPack(response);
  expect(await readFetchOids(pack)).toEqual([commitOid, treeOid].sort());
});

it("upload-pack ls-refs accepts gzip-encoded request bodies", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("gzip-lsrefs"));
  const body = await gzip(buildLsRefsBody(["ref-prefix refs/heads/"]));
  const response = await postUploadPack(doName, body, "gzip");
  expect(await readUploadPackLines(response)).toEqual([
    "unborn HEAD symref-target:refs/heads/main\n",
  ]);
});

it("upload-pack rejects unsupported content encodings", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("encoding-unsupported"));
  const response = await postUploadPack(doName, buildLsRefsBody(), "br");
  expect(response.status).toBe(415);
  expect(await response.text()).toBe("Unsupported Content-Encoding: br\n");
});

it("upload-pack rejects invalid gzip payloads", async () => {
  const { doName } = await setupRepoForTests(env, "o", uniqueRepoId("encoding-invalid"));
  const body = Uint8Array.of(0x1f, 0x8b, 0x08, 0x00, 0x00);
  const response = await postUploadPack(doName, body, "gzip");
  expect(response.status).toBe(400);
  expect(await response.text()).toBe("Invalid gzip request body\n");
});
