import type { HeadInfo, Ref } from "@/worker/git";
import { isTreeMode, readBlob, readPath } from "@/worker/git";
import { classifyRef, formatRefOption, shortRefName } from "@/shared/git/ref-display";
import { isValidOwnerRepo, bytesToText } from "@/shared/web";
import { buildCacheKeyFrom, cacheOrLoadJSONForRequest } from "@/worker/cache";
import { findNamespaceBySlug } from "@/worker/db/d1/dal/namespaces";
import { listRepositoriesForNamespace } from "@/worker/db/d1/dal/repositories";
import { loadViewer } from "@/worker/auth/session";
import {
  badRequest,
  loadHeadAndRefsCached,
  loadUiRepoActivity,
  notFound,
  resolveUiRepoAccess,
} from "./helpers";
import type { AppContext } from "../hono";
import { renderUiDocumentResponse } from "../uiResponse";

export async function handleOwnerOverview(c: AppContext<"/:owner">) {
  const env = c.env;
  const owner = c.req.param("owner");
  if (!isValidOwnerRepo(owner)) {
    return badRequest(env, "Invalid owner", "Owner contains invalid characters or length");
  }
  const db = c.var.db;
  const namespace = await findNamespaceBySlug(db, owner);
  if (!namespace) {
    // Namespace rows are the owner-listing authority.
    return await notFound(c);
  }
  const viewer = await loadViewer(c);
  const repos = await listRepositoriesForNamespace(db, namespace.id, viewer?.userId ?? null);
  const includesPrivate = repos.some((row) => row.visibility === "private");
  return renderUiDocumentResponse(
    env,
    "owner",
    {
      title: `${owner} · Repositories`,
      owner,
      repos: repos.map((row) => ({
        slug: row.slug,
        visibility: row.visibility,
      })),
    },
    {
      // Public-only listings cache briefly per-colo. As soon as a private
      // row enters the response, we must not cache (membership-derived).
      cacheControl: includesPrivate ? "no-store" : "public, max-age=60",
      failureBody: "Failed to render view",
      viewer,
    }
  );
}

export async function handleRepoOverview(c: AppContext<"/:owner/:repo">) {
  const env = c.env;
  const owner = c.req.param("owner");
  const repo = c.req.param("repo");
  const access = await resolveUiRepoAccess(c, owner, repo);
  if (access.kind === "response") return access.response;
  const { route, cacheCtx, viewer } = access;
  const repoId = route.doName;

  const refsData = await loadHeadAndRefsCached(env, cacheCtx, repoId);
  const head: HeadInfo | undefined = refsData?.head;
  const refs: Ref[] = refsData?.refs || [];

  const defaultRef = head?.target || (refs[0]?.name ?? "refs/heads/main");
  const refShort = shortRefName(defaultRef);
  const refEnc = encodeURIComponent(defaultRef);
  const tip = refs.find((ref) => ref.name === defaultRef)?.oid;
  const branchesData = refs
    .filter((ref) => classifyRef(ref.name) === "branch")
    .map(formatRefOption);
  const tagsData = refs.filter((ref) => classifyRef(ref.name) === "tag").map(formatRefOption);

  // Use the same refs snapshot as the branch list. A branch may move while
  // the page is rendering, and an unborn HEAD has no tree to inspect.
  const readReadme = async (): Promise<{ md: string } | null> => {
    if (!tip) return null;
    try {
      const root = await readPath(env, repoId, tip, "", cacheCtx);
      if (root.type !== "tree") return null;
      const candidates = ["README.md", "README.MD", "Readme.md", "README", "readme.md"];
      for (const name of candidates) {
        const entry = root.entries.find((item) => item.name === name);
        if (!entry || isTreeMode(entry.mode) || entry.mode === "160000") continue;
        const blob = await readBlob(env, repoId, entry.oid, cacheCtx);
        if (blob.type === "blob" && blob.content) return { md: bytesToText(blob.content) };
      }
      return null;
    } catch (error) {
      c.var
        .logFor({ service: "RepoOverview", repoId })
        .warn("overview:readme-unavailable", { tip, error: String(error) });
      return null;
    }
  };

  const cacheKeyReadme = buildCacheKeyFrom(c.req.raw, "/_cache/readme", {
    repo: repoId,
    oid: tip,
  });
  const readmeData = await cacheOrLoadJSONForRequest<{ md: string }>(
    cacheCtx,
    cacheKeyReadme,
    readReadme,
    300
  );
  const readmeMd = readmeData?.md || "";
  const progress = await loadUiRepoActivity(env, access);

  return renderUiDocumentResponse(
    env,
    "overview",
    {
      title: `${owner}/${repo}`,
      owner,
      repo,
      cloneUrl: new URL(`/${owner}/${repo}`, c.req.url).href,
      refShort,
      refEnc,
      branches: branchesData,
      tags: tagsData,
      readmeMd,
      progress,
    },
    {
      cacheControl: route.visibility === "private" ? "no-store" : undefined,
      failureBody: "Failed to render view",
      viewer,
    }
  );
}
