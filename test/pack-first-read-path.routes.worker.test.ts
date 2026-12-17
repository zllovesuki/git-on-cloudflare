import { describe, expect, it } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";
import { getRepoStub } from "@/worker/common";
import { asTypedStorage, objKey, type RepoStateSchema } from "@/worker/do/repo/repoState";
import { getDb, supersedePackCatalogRows } from "@/worker/do/repo/db";
import {
  buildServeUploadPackPlan,
  loadUploadPackSnapshot,
} from "@/worker/git/operations/fetch/plan";
import { selectedOids } from "./util/pack-ref-index";
import { packRefsKey } from "@/worker/keys";
import {
  deleteLooseObjectCopies,
  runDOWithRetry,
  toRequestBody,
  uniqueRepoId,
} from "./util/test-helpers";
import { setupRepoForTests } from "./util/repoSeed";
import { buildFetchBody, decodePktTextLines } from "./util/fetch-protocol";
import { seedPackFirstRepo } from "./util/pack-first";

describe("pack-first read path routes", () => {
  it("serves fetch and UI routes after deleting all loose object copies", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-read-path");
    await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const seeded = await seedPackFirstRepo(repoId);

    await deleteLooseObjectCopies(env, seeded.getStub, seeded.objectOids);

    const loaded = await loadUploadPackSnapshot(env, repoId);
    if (loaded.type !== "Ready") throw new Error(loaded.reason);
    const plan = await buildServeUploadPackPlan(
      env,
      repoId,
      loaded.snapshot,
      [seeded.nextCommit.oid],
      [seeded.baseCommit.oid]
    );
    expect(new Set(selectedOids(plan.snapshot.packs, plan.neededEntries))).toEqual(
      new Set([seeded.nextCommit.oid, seeded.nextTree.oid, seeded.nextBlob.oid])
    );

    const ackResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/git-upload-pack`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/x-git-upload-pack-request",
          "Git-Protocol": "version=2",
        },
        body: toRequestBody(
          buildFetchBody({
            wants: [seeded.nextCommit.oid],
            haves: [seeded.baseCommit.oid],
          })
        ),
      }
    );
    expect(ackResponse.status).toBe(200);
    const ackLines = decodePktTextLines(new Uint8Array(await ackResponse.arrayBuffer()));
    expect(ackLines).toEqual(["acknowledgments", `ACK ${seeded.baseCommit.oid}`]);

    const fetchResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/git-upload-pack`,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/x-git-upload-pack-request",
          "Git-Protocol": "version=2",
        },
        body: toRequestBody(
          buildFetchBody({
            wants: [seeded.nextCommit.oid],
            haves: [seeded.baseCommit.oid],
            done: true,
          })
        ),
      }
    );
    expect(fetchResponse.status).toBe(200);
    const fetchBytes = new Uint8Array(await fetchResponse.arrayBuffer());
    expect(new TextDecoder().decode(fetchBytes.subarray(4, 13))).toBe("packfile\n");

    const treeResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/tree?ref=main`
    );
    expect(treeResponse.status).toBe(200);
    expect(await treeResponse.text()).toContain("README.md");

    const blobResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/blob?ref=main&path=${encodeURIComponent("README.md")}`
    );
    expect(blobResponse.status).toBe(200);
    expect(await blobResponse.text()).toContain("version two");

    const rawResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/raw?oid=${seeded.nextBlob.oid}&name=README.md`
    );
    expect(rawResponse.status).toBe(200);
    expect(await rawResponse.text()).toBe("version two\n");

    const commitResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/commit/${seeded.nextCommit.oid}`
    );
    expect(commitResponse.status).toBe(200);
    const commitHtml = await commitResponse.text();
    expect(commitHtml).toContain("second commit");
    expect(commitHtml).toContain("README.md");

    const diffResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/commit/${seeded.nextCommit.oid}/diff?path=${encodeURIComponent("README.md")}`
    );
    expect(diffResponse.status).toBe(200);
    const diffJson = (await diffResponse.json()) as { patch?: string; skipReason?: string };
    expect(diffJson.skipReason).toBeUndefined();
    expect(diffJson.patch).toContain("-version one");
    expect(diffJson.patch).toContain("+version two");
  });

  it("reports commit and OID diagnostics from the active packs without loose copies", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-debug-contract");
    const seededRepo = await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const seeded = await seedPackFirstRepo(repoId);
    await deleteLooseObjectCopies(env, seeded.getStub, seeded.objectOids);

    const commitResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin/debug-commit/${seeded.nextCommit.oid}`,
      { headers: { Cookie: seededRepo.cookieHeader } }
    );
    expect(commitResponse.status).toBe(200);
    expect(await commitResponse.json()).toEqual({
      commit: {
        oid: seeded.nextCommit.oid,
        tree: seeded.nextTree.oid,
        parents: [seeded.baseCommit.oid],
      },
      presence: { hasLooseCommit: false, hasLooseTree: false, hasR2LooseTree: false },
      membership: { [seeded.packKeys[0]]: { hasCommit: true, hasTree: true } },
    });

    const oidResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin/debug-oid/${seeded.nextBlob.oid}`,
      { headers: { Cookie: seededRepo.cookieHeader } }
    );
    expect(oidResponse.status).toBe(200);
    expect(await oidResponse.json()).toEqual({
      oid: seeded.nextBlob.oid,
      presence: { hasLoose: false, hasR2Loose: false },
      inPacks: [seeded.packKeys[0]],
    });
  });

  it("keeps legacy DO-only commit diagnostics for an opaque storage name", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-debug-loose");
    const { cookieHeader, doName } = await setupRepoForTests(env, owner, repo, {
      doName: `repo:${crypto.randomUUID()}`,
    });
    const { commitOid, treeOid } = await getRepoStub(env, doName).seedMinimalRepo(false);
    const response = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin/debug-commit/${commitOid.toUpperCase()}`,
      { headers: { Cookie: cookieHeader } }
    );
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({
      commit: { oid: commitOid, tree: treeOid, parents: [] },
      presence: { hasLooseCommit: true, hasLooseTree: true, hasR2LooseTree: false },
      membership: {},
    });
  });

  it("reports superseded membership but only decodes active or loose commits", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-debug-old");
    const { cookieHeader, doName } = await setupRepoForTests(env, owner, repo);
    const seeded = await seedPackFirstRepo(doName);
    const oid = seeded.nextCommit.oid;
    await runDOWithRetry(seeded.getStub, async (_instance, state) => {
      await supersedePackCatalogRows(getDb(state.storage), seeded.packKeys);
      // Only R2 has a loose commit. Both stores still have the loose tree.
      await state.storage.delete(objKey(oid));
    });
    const url = `https://example.com/${owner}/${repo}/admin/debug-commit/${oid}`;
    const headers = { Cookie: cookieHeader };
    const loose = await workerExports.default.fetch(url, { headers });
    expect(loose.status).toBe(200);
    expect(await loose.json()).toEqual({
      commit: { oid, tree: seeded.nextTree.oid, parents: [seeded.baseCommit.oid] },
      presence: { hasLooseCommit: false, hasLooseTree: true, hasR2LooseTree: true },
      membership: { [seeded.packKeys[0]]: { hasCommit: true, hasTree: true } },
    });

    await deleteLooseObjectCopies(env, seeded.getStub, seeded.objectOids);
    const superseded = await workerExports.default.fetch(url, { headers });
    expect(superseded.status).toBe(200);
    expect(await superseded.json()).toEqual({
      commit: { oid, parents: [] },
      presence: { hasLooseCommit: false, hasLooseTree: false, hasR2LooseTree: false },
      membership: { [seeded.packKeys[0]]: { hasCommit: true, hasTree: false } },
    });
  });

  it("renders pack .refs sidecar status on the admin page", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-admin-refs-sidecar");
    const seededRepo = await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const seeded = await seedPackFirstRepo(repoId);
    const packKey = seeded.packKeys[0];
    if (!packKey) throw new Error("missing seeded pack key");

    const presentResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin`,
      { headers: { Cookie: seededRepo.cookieHeader } }
    );
    expect(presentResponse.status).toBe(200);
    const presentHtml = await presentResponse.text();
    expect(presentHtml).toContain("Reference sidecar is present in R2");

    await env.REPO_BUCKET.delete(packRefsKey(packKey));

    const missingResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin`,
      { headers: { Cookie: seededRepo.cookieHeader } }
    );
    expect(missingResponse.status).toBe(200);
    const missingHtml = await missingResponse.text();
    expect(missingHtml).toContain("Reference sidecar is missing from R2");
  });

  it("rejects deleting an active pack through the admin route", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-delete-guard");
    const seededRepo = await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const seeded = await seedPackFirstRepo(repoId);
    const activePackName = seeded.packKeys[0]?.split("/").pop();
    if (!activePackName) throw new Error("missing active pack name");

    const stateResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin/debug-state`,
      { headers: { Cookie: seededRepo.cookieHeader } }
    );
    expect(stateResponse.status).toBe(200);
    const stateJson = (await stateResponse.json()) as {
      activePacks?: Array<{ key: string }>;
      packCatalogVersion?: number;
    };
    expect(stateJson.activePacks?.[0]?.key).toBe(seeded.packKeys[0]);
    expect(typeof stateJson.packCatalogVersion).toBe("number");

    const deleteResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin/pack/${encodeURIComponent(activePackName)}`,
      {
        method: "DELETE",
        headers: { Cookie: seededRepo.cookieHeader, Origin: "https://example.com" },
      }
    );
    expect(deleteResponse.status).toBe(409);
    const deleteJson = (await deleteResponse.json()) as { error?: string; rejected?: string };
    expect(deleteJson.rejected).toBe("active-pack");
    expect(deleteJson.error).toContain("Active packs");
  });

  it("rejects deleting a pack that is not superseded", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-delete-non-superseded");
    const seededRepo = await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    await seedPackFirstRepo(repoId);

    const deleteResponse = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin/pack/${encodeURIComponent("pack-missing.pack")}`,
      {
        method: "DELETE",
        headers: { Cookie: seededRepo.cookieHeader, Origin: "https://example.com" },
      }
    );
    expect(deleteResponse.status).toBe(409);
    const deleteJson = (await deleteResponse.json()) as {
      error?: string;
      rejected?: string;
      packState?: string;
    };
    expect(deleteJson.rejected).toBe("non-superseded-pack");
    expect(deleteJson.packState).toBe("unknown");
    expect(deleteJson.error).toContain("Only superseded packs");
  });

  it("renders receiving state on the admin page when a receive lease is active", async () => {
    const owner = "o";
    const repo = uniqueRepoId("pack-admin-receiving");
    const seededRepo = await setupRepoForTests(env, owner, repo);
    const repoId = `${owner}/${repo}`;
    const seeded = await seedPackFirstRepo(repoId);

    await runDOWithRetry(seeded.getStub, async (_instance, state) => {
      const store = asTypedStorage<RepoStateSchema>(state.storage);
      const now = Date.now();
      await store.put("receiveLease", {
        token: "test-receive-lease",
        createdAt: now,
        expiresAt: now + 60_000,
      });
    });

    const response = await workerExports.default.fetch(
      `https://example.com/${owner}/${repo}/admin`,
      { headers: { Cookie: seededRepo.cookieHeader } }
    );
    expect(response.status).toBe(200);
    const html = await response.text();
    expect(html).toContain("Receiving push...");
    expect(html).toContain("receive lease is active");
  });
});
