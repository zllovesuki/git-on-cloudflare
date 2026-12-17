import { beforeAll, describe, expect, it } from "vitest";
import { env, exports as workerExports } from "cloudflare:workers";

import type { CommitFilePatchResult } from "@/shared/git/types";
import {
  buildCacheKeyFrom,
  buildObjectCacheKey,
  cacheGetJSON,
  cachePutJSON,
  cachePutObject,
} from "@/worker/cache";
import { newPrefixedId } from "@/worker/common";
import { createDb } from "@/worker/db/d1/client";
import { loadHeadAndRefsCached } from "@/worker/routes/ui/helpers";
import { insertUserIfNew, claimNamespace, insertMembershipIfMissing } from "@/worker/db/d1/dal";

import { ensureD1Migrations } from "./util/d1Setup";
import { mintSessionCookie, seedRepo } from "./util/repoSeed";
import { createTestCacheContext, seedPackFirstRepo } from "./util/pack-first";

beforeAll(async () => {
  await ensureD1Migrations(env);
});

async function makeMember(
  namespaceSlug: string
): Promise<{ userId: string; cookieHeader: string }> {
  const db = createDb(env.DB);
  const userId = newPrefixedId("user");
  const namespaceId = newPrefixedId("ns");
  const now = Date.now();
  await insertUserIfNew(db, { id: userId, tesseraSub: `t-${userId}`, createdAt: now });
  const claimed = await claimNamespace(db, {
    id: namespaceId,
    slug: namespaceSlug,
    createdBy: userId,
    createdAt: now,
  });
  if (!claimed) throw new Error(`namespace ${namespaceSlug} already exists`);
  await insertMembershipIfMissing(db, {
    namespaceId: claimed.id,
    userId,
    createdAt: now,
  });
  return { userId, cookieHeader: await mintSessionCookie(env, userId) };
}

it("only shares anonymous owner listings, even when all repositories are public", async () => {
  const ns = `cp-owner-${Math.random().toString(36).slice(2, 8)}`;
  const member = await makeMember(ns);
  await seedRepo(env, { namespaceSlug: ns, repoSlug: "site", userId: member.userId });
  const url = `https://example.com/${ns}`;
  const anonymous = await workerExports.default.fetch(url);
  expect(anonymous.status).toBe(200);
  expect(anonymous.headers.get("Cache-Control")).toContain("public");
  expect(anonymous.headers.get("Vary")).toContain("Cookie");
  const personalized = await workerExports.default.fetch(url, {
    headers: { Cookie: member.cookieHeader },
  });
  expect(personalized.status).toBe(200);
  expect(personalized.headers.get("Cache-Control")).toBe("no-store");
});

it("keeps an unavailable ref snapshot distinct from an empty repository", async () => {
  const repoId = `o/cp-refs-${Math.random().toString(36).slice(2, 8)}`;
  const cacheCtx = createTestCacheContext(`https://example.com/${repoId}/api/refs`);
  cacheCtx.memo = {
    limiter: {
      run: async () => {
        throw new Error("RPC unavailable");
      },
    },
  };
  await expect(loadHeadAndRefsCached(env, cacheCtx, repoId)).rejects.toMatchObject({ status: 503 });
  const key = buildCacheKeyFrom(cacheCtx.req, "/_cache/refs", { repo: repoId });
  expect(await cacheGetJSON(key)).toBeNull();
});

// The /commit/:oid/diff?path= endpoint stores a `CommitFilePatchResult`
// under `/_cache/commit-patch` keyed by repo+oid+path+v. The fixture
// `seedPackFirstRepo` creates a real README.md change, so the loader,
// when invoked, returns `{ path, changeType: "M", patch: <text>, ... }`
// with `skipped` undefined. Tests that prove cache bypass therefore poison
// with a clearly-distinct sentinel and assert the loader-shape result on
// the response.
describe("cache-policy: private repos bypass shared cache", () => {
  it("private commit-diff endpoint does not write to /_cache/commit-patch", async () => {
    const ns = `cp-diff-${Math.random().toString(36).slice(2, 8)}`;
    const member = await makeMember(ns);
    const repoSlug = "site";
    await seedRepo(env, {
      namespaceSlug: ns,
      repoSlug,
      userId: member.userId,
      visibility: "private",
    });
    const repoId = `${ns}/${repoSlug}`;
    const seeded = await seedPackFirstRepo(repoId);

    const cacheKey = buildCacheKeyFrom(
      new Request(
        `https://example.com/${ns}/${repoSlug}/commit/${seeded.nextCommit.oid}/diff?path=README.md`
      ),
      "/_cache/commit-patch",
      { repo: repoId, oid: seeded.nextCommit.oid, path: "README.md", v: "2" }
    );
    // Pre-clear in case a previous test seeded it.
    expect(await cacheGetJSON(cacheKey)).toBeNull();

    const res = await workerExports.default.fetch(
      `https://example.com/${ns}/${repoSlug}/commit/${seeded.nextCommit.oid}/diff?path=README.md`,
      { headers: { Cookie: member.cookieHeader } }
    );
    expect(res.status).toBe(200);
    const body = (await res.json()) as CommitFilePatchResult;
    // Loader actually ran: real diff present, no skip sentinel.
    expect(body.path).toBe("README.md");
    expect(body.skipped).not.toBe(true);
    expect(typeof body.patch).toBe("string");
    // The private path must NOT have written the patch into shared cache.
    expect(await cacheGetJSON(cacheKey)).toBeNull();
  });

  it("public-then-private flip: pre-warmed commit-patch cache is NOT served on subsequent private read", async () => {
    const ns = `cp-flip-${Math.random().toString(36).slice(2, 8)}`;
    const member = await makeMember(ns);
    const repoSlug = "site";
    const seedRow = await seedRepo(env, {
      namespaceSlug: ns,
      repoSlug,
      userId: member.userId,
      visibility: "public",
    });
    const repoId = `${ns}/${repoSlug}`;
    const seeded = await seedPackFirstRepo(repoId);

    // Public read primes the typed cache shape (loader executes, response
    // is well-formed). We then overwrite the cache entry with a poisoned
    // body so we can detect bypass on the subsequent private read.
    const publicRes = await workerExports.default.fetch(
      `https://example.com/${ns}/${repoSlug}/commit/${seeded.nextCommit.oid}/diff?path=README.md`
    );
    expect(publicRes.status).toBe(200);
    const cacheKey = buildCacheKeyFrom(
      new Request(
        `https://example.com/${ns}/${repoSlug}/commit/${seeded.nextCommit.oid}/diff?path=README.md`
      ),
      "/_cache/commit-patch",
      { repo: repoId, oid: seeded.nextCommit.oid, path: "README.md", v: "2" }
    );
    // Workers Cache writes are best-effort in vitest pool workers; the
    // assertion below confirms the poison body is what we'd serve if cache
    // bypass were broken. If the prime didn't take, the test still
    // exercises the bypass write-side via the second read's cache state.
    const poisoned: CommitFilePatchResult = {
      path: "README.md",
      changeType: "M",
      skipped: true,
      skipReason: "binary",
    };
    await cachePutJSON(cacheKey, poisoned, 86400);
    const primed = await cacheGetJSON<CommitFilePatchResult>(cacheKey);
    expect(primed?.skipReason).toBe("binary");

    // Flip to private.
    const flipRes = await workerExports.default.fetch(
      `https://example.com/auth/api/repositories/${encodeURIComponent(seedRow.repositoryId)}`,
      {
        method: "PATCH",
        headers: {
          "Content-Type": "application/json",
          Origin: "https://example.com",
          Cookie: member.cookieHeader,
        },
        body: JSON.stringify({ visibility: "private" }),
      }
    );
    expect(flipRes.status).toBe(200);

    // Member read after flip MUST NOT serve the poisoned cache; the
    // bypassed loader returns the real diff with `patch` set and no skip
    // sentinel. We also confirm the response's `Cache-Control` is
    // `no-store` so downstream caches do not reuse the body.
    const privateRes = await workerExports.default.fetch(
      `https://example.com/${ns}/${repoSlug}/commit/${seeded.nextCommit.oid}/diff?path=README.md`,
      { headers: { Cookie: member.cookieHeader } }
    );
    expect(privateRes.status).toBe(200);
    expect(privateRes.headers.get("Cache-Control")).toContain("no-store");
    const body = (await privateRes.json()) as CommitFilePatchResult;
    expect(body.path).toBe("README.md");
    expect(body.skipped).not.toBe(true);
    expect(body.skipReason).not.toBe("binary");
    expect(typeof body.patch).toBe("string");

    // Raw reads must also bypass public bytes cached before a visibility flip.
    const rawUrl = `https://example.com/${repoId}/raw?oid=${seeded.nextBlob.oid}`;
    await cachePutObject(
      buildObjectCacheKey(new Request(rawUrl), repoId, seeded.nextBlob.oid),
      "blob",
      new TextEncoder().encode("stale")
    );
    const raw = await workerExports.default.fetch(rawUrl, {
      headers: { Cookie: member.cookieHeader },
    });
    expect(raw.headers.get("Cache-Control")).toBe("no-store");
    expect(await raw.text()).toBe("version two\n");
  });
});
