/// <reference lib="dom" />

import { useEffect, useMemo, useRef, useState } from "react";
import { Check, GitBranch, Tag } from "lucide-react";

import { hydrateIsland } from "@/client/hydrate";
import { buttonClasses } from "@/client/components/ui/button";
import { shortRefName, type RefOption } from "@/shared/git/ref-display";
import { OID_RE } from "@/shared/web/validation";

type RefApiResponse = {
  branches: RefOption[];
  tags: RefOption[];
};

export type RefPickerProps = {
  owner: string;
  repo: string;
  currentRef: string;
};

function formatRefLabel(ref: string): string {
  return OID_RE.test(ref) ? `${ref.slice(0, 7)}...` : shortRefName(ref) || "...";
}

// A commit detail is pinned to its path OID. Switching refs there opens
// history. Keep the browsing path or page size, but drop the old revision's
// cursor, page number and line anchor. Each option already has an encoded ref.
export function buildRefLinkBase(currentUrl: string): string {
  const url = new URL(currentUrl);
  const [, owner, repo, view] = url.pathname.split("/");
  const history = view === "commit" || view === "commits";
  const key = history ? "per_page" : "path";
  const value = url.searchParams.get(key);
  if (history) url.pathname = `/${owner}/${repo}/commits`;
  url.hash = "";
  url.search = "";
  if (value) url.searchParams.set(key, value);
  url.searchParams.set("ref", "");
  return url.toString();
}

function RefPickerSection({
  title,
  kind,
  currentItem,
  baseHref,
  items,
}: {
  title: string;
  kind: "branch" | "tag";
  currentItem?: RefOption;
  baseHref: string;
  items: RefOption[];
}) {
  if (!items.length) {
    return null;
  }

  const Icon = kind === "branch" ? GitBranch : Tag;

  return (
    <>
      <div className="mt-1 px-2 py-1 text-xs font-semibold uppercase text-zinc-500 dark:text-zinc-400">
        {title}
      </div>
      {items.map((item) => {
        return item.name === currentItem?.name ? (
          <span
            key={`${title}-${item.name}`}
            aria-current="true"
            className="flex items-center gap-2 rounded border border-accent-200 bg-accent-50 px-2 py-1.5 text-accent-700 dark:border-accent-800 dark:bg-accent-900/20 dark:text-accent-300"
          >
            <Check className="h-4 w-4 flex-shrink-0" aria-hidden="true" />
            <Icon
              className="h-4 w-4 flex-shrink-0 text-zinc-400 dark:text-zinc-500"
              aria-hidden="true"
            />
            <span className="font-medium wrap-anywhere">{item.displayName}</span>
          </span>
        ) : (
          <a
            key={`${title}-${item.name}`}
            href={baseHref + item.name}
            className="flex items-center gap-2 rounded px-2 py-1.5 text-zinc-700 transition-colors hover:bg-zinc-100 dark:text-zinc-300 dark:hover:bg-zinc-700"
          >
            <span className="h-4 w-4 flex-shrink-0"></span>
            <Icon
              className="h-4 w-4 flex-shrink-0 text-zinc-400 dark:text-zinc-500"
              aria-hidden="true"
            />
            <span className="wrap-anywhere">{item.displayName}</span>
          </a>
        );
      })}
    </>
  );
}

export function RefPickerIsland({ owner, repo, currentRef }: RefPickerProps) {
  const rootRef = useRef<HTMLDivElement | null>(null);
  const filterRef = useRef<HTMLInputElement | null>(null);
  const [baseHref, setBaseHref] = useState("");
  const open = Boolean(baseHref);
  const [query, setQuery] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [data, setData] = useState<RefApiResponse | null>(null);

  useEffect(() => {
    // Keep the first successful result for this page. Closing during a
    // request cancels it, and reopening after a failure retries.
    if (!open || data) return;
    const controller = new AbortController();

    async function loadRefs() {
      setError(null);

      try {
        const response = await fetch(`/${owner}/${repo}/api/refs`, { signal: controller.signal });
        if (!response.ok) {
          throw new Error(`HTTP ${response.status}`);
        }

        const nextData: RefApiResponse = await response.json();
        if (!controller.signal.aborted) setData(nextData);
      } catch (err) {
        if (!controller.signal.aborted) {
          setError(err instanceof Error ? err.message : "Failed to load refs");
        }
      }
    }

    void loadRefs();
    return () => controller.abort();
  }, [open, data, owner, repo]);

  useEffect(() => {
    if (!open) {
      return;
    }

    const timeout = window.setTimeout(() => {
      filterRef.current?.focus();
      filterRef.current?.select();
    }, 0);

    function onPointerDown(event: MouseEvent) {
      if (event.target instanceof Node && !rootRef.current?.contains(event.target)) {
        setBaseHref("");
      }
    }

    function onKeyDown(event: KeyboardEvent) {
      if (event.key === "Escape") {
        setBaseHref("");
        rootRef.current?.querySelector("summary")?.focus();
      }
    }

    document.addEventListener("mousedown", onPointerDown);
    document.addEventListener("keydown", onKeyDown);

    return () => {
      window.clearTimeout(timeout);
      document.removeEventListener("mousedown", onPointerDown);
      document.removeEventListener("keydown", onKeyDown);
    };
  }, [open]);

  const currentItem = useMemo(() => {
    if (!data || currentRef === "HEAD" || OID_RE.test(currentRef)) return;
    // Existing short URLs resolve branches before tags, like resolveRef.
    const encoded = encodeURIComponent(currentRef);
    const matches = (item: RefOption) =>
      currentRef.startsWith("refs/") ? item.name === encoded : item.displayName === currentRef;
    return data.branches.find(matches) ?? data.tags.find(matches);
  }, [data, currentRef]);
  const queryLower = query.trim().toLowerCase();
  const matchesQuery = (item: RefOption) => item.displayName.toLowerCase().includes(queryLower);
  const branches = open && data ? data.branches.filter(matchesQuery) : [];
  const tags = open && data ? data.tags.filter(matchesQuery) : [];
  const showCurrentChip =
    !currentItem && currentRef && currentRef.toLowerCase().includes(queryLower);

  return (
    <div ref={rootRef} className="relative">
      <details className="ref-menu relative" open={open}>
        <summary
          className={buttonClasses("secondary", "sm")}
          onClick={(event) => {
            event.preventDefault();
            setBaseHref(open ? "" : buildRefLinkBase(window.location.href));
          }}
        >
          <span title={currentRef} className="max-w-32 truncate">
            {formatRefLabel(currentRef)}
          </span>
        </summary>
        <div className="fixed inset-x-0 z-20 mx-3 mt-2 rounded-xl border border-zinc-200 bg-white p-3 shadow-xl dark:border-zinc-800/60 dark:bg-zinc-900 sm:absolute sm:right-0 sm:left-auto sm:mx-0 sm:w-72 sm:p-2 sm:shadow-md">
          <input
            ref={filterRef}
            type="text"
            aria-label="Filter branches and tags"
            placeholder="Filter branches/tags"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            className="w-full rounded-lg border border-zinc-300 bg-white px-2 py-1.5 text-sm dark:border-zinc-700 dark:bg-zinc-900"
            autoComplete="off"
          />
          <div className="mt-2 max-h-48 overflow-y-auto text-sm sm:max-h-64 [&::-webkit-scrollbar]:hidden [-ms-overflow-style:none] [scrollbar-width:none]">
            {!open ? <a href={`/${owner}/${repo}`}>Browse branches and tags</a> : null}
            {open && !data && !error ? (
              <div className="text-zinc-500 dark:text-zinc-400 px-2 py-2">Loading...</div>
            ) : null}
            {open && error ? (
              <div className="text-zinc-500 dark:text-zinc-400 px-2 py-2">{error}</div>
            ) : null}
            {open && data ? (
              <>
                {showCurrentChip ? (
                  <>
                    <div className="px-2 py-1 text-xs uppercase text-zinc-500 dark:text-zinc-400">
                      Current
                    </div>
                    <span className="flex items-center gap-2 rounded border border-accent-200 bg-accent-50 px-2 py-1.5 text-accent-700 dark:border-accent-800 dark:bg-accent-900/20 dark:text-accent-300">
                      <Check className="h-4 w-4 flex-shrink-0" aria-hidden="true" />
                      <span className="font-medium">
                        {OID_RE.test(currentRef)
                          ? `Commit: ${formatRefLabel(currentRef)}`
                          : currentRef}
                      </span>
                    </span>
                    <div className="my-1 border-t border-zinc-200 dark:border-zinc-700"></div>
                  </>
                ) : null}
                <RefPickerSection
                  title="Branches"
                  kind="branch"
                  currentItem={currentItem}
                  baseHref={baseHref}
                  items={branches}
                />
                <RefPickerSection
                  title="Tags"
                  kind="tag"
                  currentItem={currentItem}
                  baseHref={baseHref}
                  items={tags}
                />
                {!showCurrentChip && !branches.length && !tags.length ? (
                  <div className="text-zinc-500 dark:text-zinc-400 px-2 py-2">No refs</div>
                ) : null}
              </>
            ) : null}
          </div>
        </div>
      </details>
    </div>
  );
}

export function initRefPicker() {
  hydrateIsland<RefPickerProps>("ref-picker", RefPickerIsland);
}
