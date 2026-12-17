import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";

import { MergeExpanderIsland } from "@/client/islands/merge-expander";
import { buildRefLinkBase, RefPickerIsland } from "@/client/islands/ref-picker";
import { TokensIsland } from "@/client/islands/tokens";
import { formatRefOption } from "@/shared/git/ref-display";

describe("repository ref picker", () => {
  it("keeps a matching branch and tag distinct, including the full searchable label", () => {
    const name = "release/long-running-project/stable";
    const branch = formatRefOption({ name: `refs/heads/${name}` });
    const tag = formatRefOption({ name: `refs/tags/${name}` });
    const base = buildRefLinkBase(
      "https://example.com/alice/demo/blob?ref=main&path=src%2Fa.ts#L2"
    );
    expect(branch.displayName).toBe(name);
    expect(tag.displayName).toBe(name);
    const branchUrl = new URL(base + branch.name);
    const tagUrl = new URL(base + tag.name);
    expect(branchUrl.searchParams.get("ref")).toBe(`refs/heads/${name}`);
    expect(tagUrl.searchParams.get("ref")).toBe(`refs/tags/${name}`);
    expect(tagUrl.pathname).toBe("/alice/demo/blob");
    expect(tagUrl.searchParams.get("path")).toBe("src/a.ts");
    expect(tagUrl.hash).toBe("");
  });

  it("switches from a pinned commit to history and resets history pagination", () => {
    const tag = formatRefOption({ name: "refs/tags/v1" });
    const repo = "https://example.com/alice/demo";
    const detail = `${repo}/commit/${"a".repeat(40)}`;
    expect(buildRefLinkBase(detail) + tag.name).toBe(`${repo}/commits?ref=refs%2Ftags%2Fv1`);

    const history = `${repo}/commits?ref=main&per_page=50&page=3&cursor=old`;
    const next = new URL(buildRefLinkBase(history) + tag.name);
    expect(Object.fromEntries(next.searchParams)).toEqual({ ref: "refs/tags/v1", per_page: "50" });
  });

  it("shows the short label and a working server-rendered link before refs load", () => {
    const html = renderToStaticMarkup(
      createElement(RefPickerIsland, {
        owner: "alice",
        repo: "demo",
        currentRef: "refs/tags/v1",
      })
    );
    expect(html).toContain(">v1</span>");
    expect(html).toContain('<a href="/alice/demo">Browse branches and tags</a>');
    expect(html).not.toContain("Loading...");
  });
});

describe("account and history controls", () => {
  it("shows the active namespace and waits for an explicit repository selection", () => {
    const html = renderToStaticMarkup(
      createElement(TokensIsland, {
        primaryNamespaceSlug: "alice",
        repositories: [],
        tokens: [],
      })
    );
    expect(html).toContain("@alice");
    expect(html).toContain("Select a repository");
    expect(html).not.toContain("rachel");
  });

  it("keeps the merge commit link separate from its disclosure button", () => {
    const oid = "b".repeat(40);
    const html = renderToStaticMarkup(
      createElement(MergeExpanderIsland, {
        owner: "alice",
        repo: "demo",
        commits: [
          {
            oid,
            shortOid: oid.slice(0, 7),
            firstLine: "Merge topic",
            authorName: "Alice",
            when: "yesterday",
            isMerge: true,
          },
        ],
      })
    );
    expect(html).toContain(`<a href="/alice/demo/commit/${oid}">bbbbbbb</a>`);
    expect(html).toMatch(/<button[^>]*aria-expanded="false"[^>]*>Merge<\/button>/);
    expect(html).not.toMatch(/<tr[^>]*(role="button"|tabindex)/i);
  });
});
