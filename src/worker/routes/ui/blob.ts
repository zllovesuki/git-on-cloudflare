import { readPath, type ReadPathResult } from "@/worker/git";
import {
  isValidRef,
  isValidPath,
  formatSize,
  detectBinary,
  bytesToText,
  getHighlightLangsForBlobSmart,
} from "@/shared/web";
import { handleError } from "@/client/server/error";
import {
  badRequest,
  buildPathNavigation,
  isRequestPrivate,
  resolveUiRepoAccess,
  type UiRepoAccess,
} from "./helpers";
import type { AppContext } from "../hono";
import { renderUiDocumentResponse } from "../uiResponse";

export async function handleBlob(c: AppContext<"/:owner/:repo/blob">) {
  const env = c.env;
  const owner = c.req.param("owner");
  const repo = c.req.param("repo");
  const access = await resolveUiRepoAccess(c, owner, repo);
  if (access.kind === "response") return access.response;
  const { route, cacheCtx } = access;
  const repoId = route.doName;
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
  try {
    const result = await readPath(env, repoId, ref, path, cacheCtx);
    if (result.type !== "blob") return new Response("Not a blob\n", { status: 400 });
    return renderBlobPreview(env, access, ref, path, result);
  } catch (e) {
    return handleError(env, e, `Error · ${owner}/${repo}`, {
      owner,
      repo,
      refEnc: encodeURIComponent(ref),
      path,
    });
  }
}

// A tree URL may also resolve to a file, for example after switching refs.
// It must honor the same binary, Markdown and oversized-preview behavior.
export function renderBlobPreview(
  env: Env,
  access: Extract<UiRepoAccess, { kind: "ok" }>,
  ref: string,
  path: string,
  result: Extract<ReadPathResult, { type: "blob" }>
) {
  const { routeNamespaceSlug: owner, routeRepoSlug: repo } = access.route;
  const isPrivate = isRequestPrivate(access.cacheCtx);
  const fileName = path || result.oid;
  const viewer = access.viewer;

  const size = result.content.byteLength;
  const viewRawHref = `/${owner}/${repo}/raw?oid=${encodeURIComponent(result.oid)}&view=1&name=${encodeURIComponent(fileName)}`;
  const rawHref = `/${owner}/${repo}/raw?oid=${encodeURIComponent(result.oid)}&download=1&name=${encodeURIComponent(fileName)}`;
  const templateData: Record<string, unknown> = {
    title: `${fileName} · ${owner}/${repo}`,
    owner,
    repo,
    refEnc: encodeURIComponent(ref),
    fileName,
    viewRawHref,
    ...buildPathNavigation(owner, repo, ref, path),
    rawHref,
  };

  if (result.tooLarge) {
    templateData.tooLarge = true;
    templateData.sizeStr = formatSize(result.size ?? 0);
  } else if (detectBinary(result.content)) {
    const ext = (fileName.split(".").pop() || "").toLowerCase();
    const isImage = ["png", "jpg", "jpeg", "gif", "webp", "bmp", "ico", "svg"].includes(ext);
    const isPdf = ext === "pdf";
    if ((isImage || isPdf) && path) {
      const name = encodeURIComponent(fileName);
      const mediaSrc = `/${owner}/${repo}/rawpath?ref=${encodeURIComponent(ref)}&path=${encodeURIComponent(path)}&name=${name}`;
      templateData.isImage = isImage;
      templateData.isPdf = isPdf;
      templateData.mediaSrc = mediaSrc;
      templateData.sizeStr = formatSize(size);
    } else {
      templateData.isBinary = true;
      templateData.sizeStr = formatSize(size);
    }
  } else {
    const text = bytesToText(result.content);
    const lineCount = text === "" ? 0 : text.split(/\r?\n/).length;
    const isMd =
      fileName.toLowerCase().endsWith(".md") || fileName.toLowerCase().endsWith(".markdown");
    if (isMd) {
      const baseDir = (path || "").split("/").filter(Boolean).slice(0, -1).join("/");
      templateData.isMarkdown = true;
      templateData.markdownRaw = text;
      templateData.lineCount = lineCount;
      templateData.mdOwner = owner;
      templateData.mdRepo = repo;
      templateData.mdRef = ref;
      templateData.mdBase = baseDir;
    } else {
      const langs = getHighlightLangsForBlobSmart(fileName, text);
      const codeLang = langs[0] || null;
      templateData.codeText = text;
      templateData.codeLang = codeLang;
      templateData.lineCount = lineCount;
      if (!codeLang) {
        templateData.sizeStr = formatSize(size);
      }
    }
  }

  return renderUiDocumentResponse(env, "blob", templateData, {
    cacheControl: isPrivate ? "no-store" : undefined,
    failureBody: "Failed to render view",
    viewer,
  });
}
