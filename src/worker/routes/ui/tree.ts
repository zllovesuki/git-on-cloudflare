import type { TreeEntry } from "@/worker/git";
import { isSymlinkMode, isTreeMode, readPath } from "@/worker/git";
import {
  isValidRef,
  isValidPath,
  isHttpError,
  getFileIconName,
  type FileIconName,
} from "@/shared/web";
import { renderUiView } from "@/client/server/render";
import { handleError } from "@/client/server/error";
import { buildCacheKeyFrom, cacheOrLoadJSONForRequestWithTTL } from "@/worker/cache";
import {
  badRequest,
  buildPathNavigation,
  isRequestPrivate,
  loadUiRepoActivity,
  resolveUiRepoAccess,
} from "./helpers";
import type { AppContext } from "../hono";
import { renderUiDocumentResponse } from "../uiResponse";
import type { ReadPathResult } from "@/worker/git";
import { renderBlobPreview } from "./blob";

export async function handleTree(c: AppContext<"/:owner/:repo/tree">) {
  const env = c.env;
  const owner = c.req.param("owner");
  const repo = c.req.param("repo");
  const access = await resolveUiRepoAccess(c, owner, repo);
  if (access.kind === "response") return access.response;
  const { route, cacheCtx } = access;
  const repoId = route.doName;
  const isPrivate = isRequestPrivate(cacheCtx);
  const u = new URL(c.req.url);
  const ref = u.searchParams.get("ref") || "main";
  const path = u.searchParams.get("path") || "";
  if (!isValidRef(ref)) {
    return badRequest(env, "Invalid ref", "Ref format not allowed", {
      owner,
      repo,
      refEnc: encodeURIComponent(ref),
      path,
    });
  }
  if (path && !isValidPath(path)) {
    return badRequest(env, "Invalid path", "Path contains invalid characters or is too long", {
      owner,
      repo,
      refEnc: encodeURIComponent(ref),
      path,
    });
  }

  const loadTree = async (): Promise<ReadPathResult | null> => {
    try {
      return await readPath(env, repoId, ref, path, cacheCtx);
    } catch (error) {
      if (isHttpError(error)) throw error;
      return null;
    }
  };
  const cacheKeyTree = buildCacheKeyFrom(c.req.raw, "/_cache/tree", {
    repo: repoId,
    ref,
    path,
    v: "2",
  });
  const result = await cacheOrLoadJSONForRequestWithTTL<ReadPathResult | null>(
    cacheCtx,
    cacheKeyTree,
    loadTree,
    // Blob bytes already have a binary cache. JSON would lose the Uint8Array.
    (value) => (value?.type === "tree" ? 60 : 0)
  );

  // Handle missing tree/blob result gracefully (path not found inside an
  // existing repo). Repo-not-found is already handled by `resolveUiRepoAccess`
  // upstream.
  if (!result) {
    try {
      const errHtml = await renderUiView(
        env,
        "error",
        {
          title: `${owner}/${repo} · Tree`,
          message: "Not found",
          owner,
          repo,
          refEnc: encodeURIComponent(ref),
          path,
        },
        { viewer: access.viewer }
      );
      if (errHtml) {
        return new Response(errHtml, {
          status: 404,
          headers: {
            "Content-Type": "text/html; charset=utf-8",
            "Cache-Control": isPrivate ? "no-store" : "no-store, no-cache, must-revalidate",
          },
        });
      }
    } catch {}
    return new Response("Not found\n", { status: 404 });
  }

  try {
    if (result.type === "tree") {
      // Format tree entries as structured data
      let entries: Array<{
        name: string;
        href: string;
        isDir: boolean;
        isSymlink: boolean;
        iconName: FileIconName;
        shortOid: string;
        size: string;
      }> = [];
      if (result.type === "tree" && result.entries) {
        const sorted = result.entries.sort((a: TreeEntry, b: TreeEntry) => {
          const aIsDir = isTreeMode(a.mode);
          const bIsDir = isTreeMode(b.mode);
          if (aIsDir !== bIsDir) return aIsDir ? -1 : 1;
          return a.name.localeCompare(b.name);
        });
        entries = sorted.map((e: TreeEntry) => {
          const isDir = isTreeMode(e.mode);
          // Git stores symlinks as blobs with mode 120000. Keep their file-like
          // navigation behavior, but give browsers a distinct tree icon.
          const isSymlink = isSymlinkMode(e.mode);
          return {
            name: e.name,
            href: isDir
              ? `/${owner}/${repo}/tree?ref=${encodeURIComponent(ref)}&path=${encodeURIComponent(
                  (path ? path + "/" : "") + e.name
                )}`
              : `/${owner}/${repo}/blob?ref=${encodeURIComponent(ref)}&path=${encodeURIComponent(
                  (path ? path + "/" : "") + e.name
                )}`,
            isDir,
            isSymlink,
            iconName: isSymlink ? "symlink" : isDir ? "folder" : getFileIconName(e.name),
            shortOid: e.oid ? e.oid.slice(0, 7) : "",
            size: "", // Size not available in tree entries, would need separate lookup
          };
        });
      }
      const progress = await loadUiRepoActivity(env, access);
      const viewer = access.viewer;
      return renderUiDocumentResponse(
        env,
        "tree",
        {
          title: `${path || "root"} · ${owner}/${repo}`,
          owner,
          repo,
          refEnc: encodeURIComponent(ref),
          progress,
          ...buildPathNavigation(owner, repo, ref, path),
          entries,
        },
        {
          cacheControl: isPrivate ? "no-store" : undefined,
          failureBody: "Failed to render view",
          viewer,
        }
      );
    } else {
      return renderBlobPreview(env, access, ref, path, result);
    }
  } catch (e) {
    return handleError(env, e, `${owner}/${repo} · Tree`, {
      owner,
      repo,
      refEnc: encodeURIComponent(ref),
      path,
    });
  }
}
