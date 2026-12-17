import { describe, expect, it } from "vitest";
import { createExecutionContext } from "cloudflare:test";
import { env, exports as workerExports } from "cloudflare:workers";
import type { Limiter } from "@/worker/git/operations/limits";
import { handleStreamingReceivePackPOST } from "@/worker/git/receive/streamReceivePack";
import { flushPkt } from "@/worker/git/core/pktline";
import { doPrefix, packIndexKey, packRefsKey, r2PackDirPrefix } from "@/worker/keys";
import { postFetch, readFetchOids, readFetchPack } from "./util/fetch-protocol";
import {
  buildPack,
  callStubWithRetry,
  deleteLooseObjectCopies,
  makeCommit,
  postReceivePack,
  toRequestBody,
  uniqueRepoId,
  zero40,
} from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { seedPackFirstRepo } from "./util/pack-first";
import {
  buildReceiveBody,
  buildStreamingReceiveBody,
  decodeReceiveSideband,
  decodeReportStatus,
  expectReportStatus,
  pushStreamingUpdate,
} from "./util/streaming-helpers";

function streamBody(bytes: Uint8Array): ReadableStream<Uint8Array> {
  // Keep the request chunked and split even the first command across reads.
  const chunkSize = 64;
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (let offset = 0; offset < bytes.byteLength; offset += chunkSize) {
        controller.enqueue(bytes.subarray(offset, offset + chunkSize));
      }
      controller.close();
    },
  });
}

async function seedReceiveRepo(prefix: string) {
  const owner = "o";
  const repo = uniqueRepoId(prefix);
  const { doName, cookieHeader } = await setupRepoForTests(env, owner, repo);
  const seeded = await seedPackFirstRepo(doName);
  const url = `https://example.com/${owner}/${repo}`;
  return {
    ...seeded,
    owner,
    repo,
    repoId: doName,
    cookieHeader,
    url,
    pushUrl: `${url}/git-receive-pack`,
  };
}

async function listReceiveArtifacts(repoId: string): Promise<string[]> {
  const doId = env.REPO_DO.idFromName(repoId);
  const prefix = r2PackDirPrefix(doPrefix(doId.toString()));
  const listed = await env.REPO_BUCKET.list({ prefix });
  return listed.objects.map((object) => object.key).filter((key) => key.includes("/pack-rx-"));
}

describe("streaming receive-pack", () => {
  it("accepts Git's pre-upload flush probe without acquiring or consuming a receive lease", async () => {
    const seeded = await seedReceiveRepo("push-probe");
    const stub = seeded.getStub();
    const begin = await stub.beginReceive();
    if (!begin.ok) throw new Error("expected an available receive lease");
    try {
      const response = await postReceivePack(seeded.pushUrl, flushPkt());
      expect(response.status).toBe(200);
      expect(response.headers.get("Content-Type")).toBe("application/x-git-receive-pack-result");
      expect((await response.arrayBuffer()).byteLength).toBe(0);
      expect((await postReceivePack(seeded.pushUrl, new TextEncoder().encode("0001"))).status).toBe(
        400
      );
      expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
    } finally {
      expect(await stub.abortReceive(begin.lease.token)).toBe(true);
    }
  });

  it.each(["lost reply", "lost recovery reply", "failed dispatch"])(
    "checks publication before cleanup after a %s",
    async (failure) => {
      const repoId = `o/${uniqueRepoId("stream-publication")}`;
      const seeded = await seedPackFirstRepo(repoId);
      const push = await buildStreamingReceiveBody({
        parentOid: seeded.nextCommit.oid,
        nextText: "new content\n",
        commitMessage: "publish",
        capabilities: "report-status",
      });
      const request = new Request(`https://example.com/${repoId}/git-receive-pack`, {
        method: "POST",
        body: streamBody(push.body),
      });
      const ctx = createExecutionContext();
      const labels: string[] = [];
      const limiter: Limiter = {
        async run(label, fn) {
          labels.push(label);
          if (failure === "failed dispatch" && label === "do:finalize-receive") {
            throw new Error("dispatch failed");
          }
          // Lose only the reply. The actual DO already ran its transaction.
          const result = await fn();
          if (
            label === "do:finalize-receive" ||
            (failure === "lost recovery reply" && label === "do:resolve-receive-publication")
          ) {
            throw new Error("reply lost");
          }
          return result;
        },
      };
      const cacheCtx = { req: request, ctx, memo: { limiter, subreqBudget: 100 } };
      const response = await handleStreamingReceivePackPOST(env, repoId, request, ctx, {
        cacheCtx,
      });
      expect(labels.filter((label) => label.startsWith("do:"))).toEqual([
        "do:begin-receive",
        "do:finalize-receive",
        "do:resolve-receive-publication",
      ]);
      expect(cacheCtx.memo.subreqBudget).toBe(100 - labels.length);
      const refs = await callStubWithRetry(seeded.getStub, (stub) => stub.listRefs());
      expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();

      if (failure === "failed dispatch") {
        expect(response.status).toBe(500);
        expect(refs).toEqual([{ name: "refs/heads/main", oid: seeded.nextCommit.oid }]);
        expect(labels).toContain("r2:delete-staged-pack");
        expect(await listReceiveArtifacts(repoId)).toEqual([]);
        return;
      }

      expect(labels).not.toContain("r2:delete-staged-pack");
      expect(refs).toEqual([{ name: "refs/heads/main", oid: push.commit.oid }]);
      const catalog = await callStubWithRetry(seeded.getStub, (stub) =>
        stub.getActivePackCatalog()
      );
      const received = catalog.find((row) => row.packKey.includes("/pack-rx-"));
      if (!received) throw new Error("expected a committed receive pack");
      const keys = [
        received.packKey,
        packIndexKey(received.packKey),
        packRefsKey(received.packKey),
      ];
      expect(await listReceiveArtifacts(repoId)).toEqual(keys.sort());
      if (failure === "lost recovery reply") {
        expect(response.status).toBe(503);
        expect(await response.text()).toContain("Check remote refs");
      } else {
        await expectReportStatus(response, ["unpack ok", "ok refs/heads/main"]);
      }
    }
  );

  it.each(["plain", "sideband"])(
    "rejects every ref of a mixed stale batch in %s mode",
    async (mode) => {
      const seeded = await seedReceiveRepo("stream-mixed");
      const capabilities =
        mode === "plain" ? "report-status" : "report-status atomic side-band-64k";
      const body = buildReceiveBody(
        [
          { oldOid: zero40(), newOid: seeded.nextCommit.oid, ref: "refs/heads/new" },
          { oldOid: zero40(), newOid: seeded.baseCommit.oid, ref: "refs/heads/main" },
        ],
        undefined,
        capabilities
      );
      const response = await postReceivePack(seeded.pushUrl, body);
      expect(response.status).toBe(200);
      const bytes = new Uint8Array(await response.arrayBuffer());
      const lines =
        mode === "plain" ? decodeReportStatus(bytes) : decodeReceiveSideband(bytes).reportStatus;
      expect(lines).toEqual([
        "unpack ok",
        "ng refs/heads/new atomic push failure",
        "ng refs/heads/main stale old-oid",
      ]);
      expect(await callStubWithRetry(seeded.getStub, (stub) => stub.listRefs())).toEqual([
        { name: "refs/heads/main", oid: seeded.nextCommit.oid },
      ]);
      expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();
      expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
    }
  );

  it.each(["plain", "sideband"])(
    "signals preflight and connectivity rejections without report-status in %s mode",
    async (mode) => {
      const seeded = await seedReceiveRepo("stream-no-report");
      const capabilities = mode === "plain" ? "quiet" : "side-band-64k quiet";
      const commit = await makeCommit("f".repeat(40), "missing tree");
      const pack = await buildPack([{ type: "commit", payload: commit.payload }]);
      const main = { oldOid: seeded.nextCommit.oid, newOid: commit.oid, ref: "refs/heads/main" };
      const cases = [
        { command: { ...main, ref: "HEAD" }, reason: "invalid-ref" },
        { command: { ...main, oldOid: zero40() }, reason: "stale old-oid" },
        { command: main, reason: "missing-objects" },
      ];
      for (const { command, reason } of cases) {
        const body = buildReceiveBody([command], pack, capabilities);
        const response = await postReceivePack(seeded.pushUrl, body);
        if (mode === "plain") {
          expect(response.status).toBe(400);
          expect(await response.text()).toBe(`${reason}\n`);
        } else {
          expect(response.status).toBe(200);
          expect(decodeReceiveSideband(new Uint8Array(await response.arrayBuffer()))).toEqual({
            progress: [],
            reportStatus: [],
            fatal: [`fatal: ${reason}\n`],
          });
        }
      }
      expect(await callStubWithRetry(seeded.getStub, (stub) => stub.listRefs())).toEqual([
        { name: "refs/heads/main", oid: seeded.nextCommit.oid },
      ]);
      expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
    }
  );

  it("sends only the outer flush when quiet sideband omits report-status", async () => {
    const seeded = await seedReceiveRepo("stream-quiet-no-status");
    const body = buildReceiveBody(
      [{ oldOid: seeded.nextCommit.oid, newOid: zero40(), ref: "refs/heads/main" }],
      undefined,
      "side-band-64k quiet"
    );
    const response = await postReceivePack(seeded.pushUrl, body);
    expect(response.status).toBe(200);
    expect(await response.text()).toBe("0000");
    expect(await callStubWithRetry(seeded.getStub, (stub) => stub.listRefs())).toEqual([]);
  });

  it("releases a stalled upload when a quiet sideband client disconnects", async () => {
    const repoId = `o/${uniqueRepoId("stream-cancel-quiet")}`;
    const seeded = await seedPackFirstRepo(repoId);
    const commands = buildReceiveBody(
      [{ oldOid: seeded.nextCommit.oid, newOid: seeded.baseCommit.oid, ref: "refs/heads/main" }],
      undefined,
      "report-status side-band-64k quiet"
    );
    let cancelled = false;
    const request = new Request(`https://example.com/${repoId}/git-receive-pack`, {
      method: "POST",
      body: new ReadableStream<Uint8Array>({
        start(controller) {
          // No EOF and no pack bytes. Cancellation has to wake the pending read.
          controller.enqueue(commands);
        },
        cancel() {
          cancelled = true;
        },
      }),
    });
    const response = await handleStreamingReceivePackPOST(
      env,
      repoId,
      request,
      createExecutionContext()
    );
    if (!response.body) throw new Error("expected a sideband stream");
    await response.body.cancel();
    expect(cancelled).toBe(true);
    expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();
    expect(await listReceiveArtifacts(repoId)).toEqual([]);
  });

  it("returns 499 without a lease for an already aborted request", async () => {
    const repoId = `o/${uniqueRepoId("stream-receive-aborted-start")}`;
    const seeded = await seedPackFirstRepo(repoId);
    const abortController = new AbortController();
    abortController.abort();
    const body = buildReceiveBody([
      { oldOid: seeded.nextCommit.oid, newOid: seeded.nextCommit.oid, ref: "refs/heads/main" },
    ]);
    const request = new Request(`https://example.com/${repoId}/git-receive-pack`, {
      method: "POST",
      body: toRequestBody(body),
      signal: abortController.signal,
    });
    const response = await handleStreamingReceivePackPOST(
      env,
      repoId,
      request,
      createExecutionContext()
    );
    expect(response.status).toBe(499);
    expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();
    expect(await listReceiveArtifacts(repoId)).toEqual([]);
  });

  it("serves the pushed blob and incremental fetch after loose copies are removed", async () => {
    const seeded = await seedReceiveRepo("stream-receive-create");
    const push = await buildStreamingReceiveBody({
      parentOid: seeded.nextCommit.oid,
      nextText: "version three\n",
      commitMessage: "third commit",
    });
    const response = await postReceivePack(seeded.pushUrl, streamBody(push.body));
    await expectReportStatus(response, ["unpack ok", "ok refs/heads/main"]);
    await deleteLooseObjectCopies(env, seeded.getStub, seeded.objectOids);

    const raw = await workerExports.default.fetch(
      `${seeded.url}/raw?oid=${push.blob.oid}&name=README.md`
    );
    expect(raw.status).toBe(200);
    expect(await raw.text()).toBe("version three\n");

    const fetch = await postFetch(seeded.repoId, {
      wants: [push.commit.oid],
      haves: [seeded.nextCommit.oid],
      done: true,
    });
    const { pack } = await readFetchPack(fetch);
    expect(await readFetchOids(pack)).toEqual(
      [push.blob.oid, push.tree.oid, push.commit.oid].sort()
    );
  });

  it("reports upload, scan, delta resolution, and index writes on sideband 2", async () => {
    const seeded = await seedReceiveRepo("stream-receive-sideband");
    const push = await buildStreamingReceiveBody({
      parentOid: seeded.nextCommit.oid,
      nextText: "sideband progress\n",
      commitMessage: "sideband progress",
      capabilities: "report-status side-band-64k ofs-delta agent=test",
      deltaBase: { oid: seeded.nextBlob.oid, payload: new TextEncoder().encode("version two\n") },
    });
    const response = await postReceivePack(seeded.pushUrl, streamBody(push.body));
    expect(response.status).toBe(200);
    const decoded = decodeReceiveSideband(new Uint8Array(await response.arrayBuffer()));
    const progress = decoded.progress.join("");
    expect(progress).toContain("Uploading pack to object storage");
    expect(progress).toContain("Scanning pack objects");
    expect(progress).toContain("Resolving deltas");
    expect(progress).toContain("Writing pack index");
    expect(progress).toContain("Writing pack reference index");
    expect(decoded.reportStatus).toEqual(["unpack ok", "ok refs/heads/main"]);
    expect(decoded.fatal).toEqual([]);

    const catalog = await callStubWithRetry(seeded.getStub, (stub) => stub.getActivePackCatalog());
    const receivedPack = catalog.find((row) => row.packKey.includes("/pack-rx-"));
    if (!receivedPack) throw new Error("expected a committed receive pack");
    await expect(env.REPO_BUCKET.head(packRefsKey(receivedPack.packKey))).resolves.toBeTruthy();
  });

  it("keeps the final status and suppresses progress for quiet sideband", async () => {
    const seeded = await seedReceiveRepo("stream-receive-sideband-quiet");
    const push = await buildStreamingReceiveBody({
      parentOid: seeded.nextCommit.oid,
      nextText: "quiet progress\n",
      commitMessage: "quiet progress",
      capabilities: "report-status side-band-64k quiet ofs-delta agent=test",
    });
    const response = await postReceivePack(seeded.pushUrl, streamBody(push.body));
    expect(response.status).toBe(200);
    expect(decodeReceiveSideband(new Uint8Array(await response.arrayBuffer()))).toEqual({
      progress: [],
      reportStatus: ["unpack ok", "ok refs/heads/main"],
      fatal: [],
    });
  });

  it("validates a lightweight tag without publishing a zero-object pack", async () => {
    const seeded = await seedReceiveRepo("existing-target");
    const before = await seeded.getStub().getActivePackCatalog();
    const ref = "refs/tags/existing";
    const pack = await buildPack([]);
    const create = (newOid: string) =>
      postReceivePack(seeded.pushUrl, buildReceiveBody([{ oldOid: zero40(), newOid, ref }], pack));
    await expectReportStatus(await create("a".repeat(40)), [
      "unpack ok",
      `ng ${ref} missing-objects`,
    ]);
    await expectReportStatus(await create(seeded.nextCommit.oid), ["unpack ok", `ok ${ref}`]);
    expect(await seeded.getStub().listRefs()).toContainEqual({
      name: ref,
      oid: seeded.nextCommit.oid,
    });
    expect(await seeded.getStub().getActivePackCatalog()).toEqual(before);
    expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
  });

  it("deletes the requested branch without uploading another pack", async () => {
    const seeded = await seedReceiveRepo("stream-receive-delete");
    const ref = "refs/heads/feature";
    const create = await buildStreamingReceiveBody({
      ref,
      oldOid: zero40(),
      parentOid: seeded.nextCommit.oid,
      nextText: "feature branch\n",
      commitMessage: "feature commit",
    });
    const created = await postReceivePack(seeded.pushUrl, create.body);
    await expectReportStatus(created, ["unpack ok", `ok ${ref}`]);
    const before = await listReceiveArtifacts(seeded.repoId);

    const deletion = buildReceiveBody([{ oldOid: create.commit.oid, newOid: zero40(), ref }]);
    const deleted = await postReceivePack(seeded.pushUrl, deletion);
    await expectReportStatus(deleted, ["unpack ok", `ok ${ref}`]);
    expect(await listReceiveArtifacts(seeded.repoId)).toEqual(before);
    const refs = await workerExports.default.fetch(`${seeded.url}/admin/refs`, {
      headers: { Cookie: seeded.cookieHeader },
    });
    expect(refs.status).toBe(200);
    expect(await refs.json()).toEqual([{ name: "refs/heads/main", oid: seeded.nextCommit.oid }]);
  });

  it("rejects a stale old OID before staging an otherwise valid pack", async () => {
    const seeded = await seedReceiveRepo("stream-receive-stale");
    const push = await buildStreamingReceiveBody({
      oldOid: zero40(),
      parentOid: seeded.nextCommit.oid,
      nextText: "stale branch\n",
      commitMessage: "stale commit",
    });
    const response = await postReceivePack(seeded.pushUrl, streamBody(push.body));
    await expectReportStatus(response, ["unpack ok", "ng refs/heads/main stale old-oid"]);
    expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
  });

  it("uses an active thin-pack base and permits a retry after a missing base", async () => {
    const seeded = await seedReceiveRepo("stream-receive-thin");
    const good = await buildStreamingReceiveBody({
      parentOid: seeded.nextCommit.oid,
      nextText: "delta tail\n",
      commitMessage: "thin commit",
      deltaBase: { oid: seeded.nextBlob.oid, payload: new TextEncoder().encode("version two\n") },
    });
    const accepted = await postReceivePack(seeded.pushUrl, good.body);
    await expectReportStatus(accepted, ["unpack ok", "ok refs/heads/main"]);
    const before = await listReceiveArtifacts(seeded.repoId);

    const missing = await buildStreamingReceiveBody({
      parentOid: good.commit.oid,
      nextText: "missing\n",
      commitMessage: "bad thin commit",
      deltaBase: { oid: "cd".repeat(20), payload: new TextEncoder().encode("base\n") },
    });
    const rejected = await postReceivePack(seeded.pushUrl, streamBody(missing.body));
    expect(rejected.status).toBe(400);
    expect(await rejected.text()).toContain("1 objects could not be resolved");
    expect(await listReceiveArtifacts(seeded.repoId)).toEqual(before);
    expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();

    const retry = await pushStreamingUpdate(
      seeded.owner,
      seeded.repo,
      good.commit.oid,
      "cleanup retry\n"
    );
    expect(retry.commitOid).not.toBe(good.commit.oid);
  });

  it("reports a missing thin-pack base over sideband after upload progress", async () => {
    const seeded = await seedReceiveRepo("stream-receive-sideband-failure");
    const missing = await buildStreamingReceiveBody({
      parentOid: seeded.nextCommit.oid,
      nextText: "missing\n",
      commitMessage: "bad sideband commit",
      capabilities: "report-status side-band-64k ofs-delta agent=test",
      deltaBase: { oid: "cd".repeat(20), payload: new TextEncoder().encode("base\n") },
    });
    const response = await postReceivePack(seeded.pushUrl, streamBody(missing.body));
    expect(response.status).toBe(200);
    const decoded = decodeReceiveSideband(new Uint8Array(await response.arrayBuffer()));
    expect(decoded.progress.join("")).toContain("Uploading pack to object storage");
    expect(decoded.reportStatus).toEqual([
      "unpack error Error: resolve: 1 objects could not be resolved",
      "ng refs/heads/main unpack-failed",
    ]);
    expect(decoded.fatal).toEqual([]);
    expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
    expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();
  });

  it("returns 499 and releases the lease when the client aborts after uploading a part", async () => {
    const seeded = await seedReceiveRepo("stream-receive-abort-upload");
    const push = await buildStreamingReceiveBody({
      parentOid: seeded.nextCommit.oid,
      nextText: "aborted upload\n",
      commitMessage: "aborted upload",
    });
    // Trigger the abort at the actual R2 call, independently of how quickly
    // workerd pulls the request body or opens the receive lease.
    const abort = new AbortController();
    const limiter: Limiter = {
      async run(label, fn) {
        const result = await fn();
        if (label === "r2:upload-pack-part") abort.abort();
        return result;
      },
    };
    const request = new Request(seeded.pushUrl, {
      method: "POST",
      body: streamBody(push.body),
      signal: abort.signal,
    });
    const ctx = createExecutionContext();
    const response = await handleStreamingReceivePackPOST(env, seeded.repoId, request, ctx, {
      cacheCtx: { req: request, ctx, memo: { limiter } },
    });
    expect(abort.signal.aborted).toBe(true);
    expect(response.status).toBe(499);
    expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
    expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();

    const retry = await pushStreamingUpdate(
      seeded.owner,
      seeded.repo,
      seeded.nextCommit.oid,
      "after abort\n"
    );
    expect(retry.commitOid).not.toBe(seeded.nextCommit.oid);
  });

  it("tells a competing push to retry in ten seconds", async () => {
    const seeded = await seedReceiveRepo("stream-receive-busy");
    const begin = await callStubWithRetry(
      seeded.getStub,
      async (stub) => await stub.beginReceive()
    );
    if (!begin.ok) throw new Error("expected test receive lease to be granted");
    try {
      const body = buildReceiveBody([
        { oldOid: zero40(), newOid: seeded.nextCommit.oid, ref: "refs/heads/topic" },
      ]);
      const response = await postReceivePack(seeded.pushUrl, body);
      expect(response.status).toBe(503);
      expect(response.headers.get("Retry-After")).toBe("10");
    } finally {
      await callStubWithRetry(seeded.getStub, (stub) => stub.abortReceive(begin.lease.token));
    }
  });

  it("releases the lease without staging a pack for an invalid ref", async () => {
    const seeded = await seedReceiveRepo("stream-receive-invalid-ref");
    const body = buildReceiveBody([{ oldOid: zero40(), newOid: "a".repeat(40), ref: "HEAD" }]);
    const response = await postReceivePack(seeded.pushUrl, body);
    await expectReportStatus(response, ["unpack error invalid-ref", "ng HEAD invalid"]);
    expect(await listReceiveArtifacts(seeded.repoId)).toEqual([]);
    expect(await callStubWithRetry(seeded.getStub, (stub) => stub.getRepoActivity())).toBeNull();
  });
});
