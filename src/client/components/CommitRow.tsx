import type { MouseEvent } from "react";

export type CommitView = {
  oid: string;
  shortOid: string;
  firstLine: string;
  authorName: string;
  when: string;
  isMerge?: boolean;
};

type CommitRowProps = {
  owner: string;
  repo: string;
  commit: CommitView;
  compact?: boolean;
  rowClass?: string;
  mergeOf?: string;
  mergeExpanded?: boolean;
  onToggle?: () => void;
};

export function CommitRow({
  owner,
  repo,
  commit,
  compact,
  rowClass,
  mergeOf,
  mergeExpanded,
  onToggle,
}: CommitRowProps) {
  const classes = [
    compact
      ? "text-sm subrow bg-accent-50/20 dark:bg-accent-900/10 border-l-2 border-b border-b-zinc-200 border-l-accent-400 dark:border-b-zinc-800 dark:border-l-accent-700"
      : "",
    rowClass || "",
  ]
    .filter(Boolean)
    .join(" ");

  function onRowClick(event: MouseEvent<HTMLTableRowElement>) {
    // Keep the whole row clickable with a pointer. The link and disclosure
    // button each handle their own clicks, including keyboard activation.
    if (event.target instanceof Element && event.target.closest("a, button")) return;
    onToggle?.();
  }

  return (
    <tr
      className={classes || undefined}
      data-merge-of={mergeOf || undefined}
      data-merge-oid={onToggle ? commit.oid : undefined}
      onClick={onToggle ? onRowClick : undefined}
    >
      <td>
        <a href={`/${owner}/${repo}/commit/${commit.oid}`}>{commit.shortOid}</a>
      </td>
      <td className={compact ? "pl-6" : undefined}>
        {onToggle ? (
          <button
            type="button"
            onClick={onToggle}
            aria-expanded={mergeExpanded}
            aria-label={`Merge history for ${commit.shortOid}`}
            className={`merge-badge mr-2 inline-block rounded px-2 py-0.5 text-xs ${
              mergeExpanded
                ? "bg-amber-200 text-amber-900 dark:border dark:border-amber-500/40 dark:bg-amber-900/40 dark:text-amber-200"
                : "bg-sky-100 text-sky-900 dark:border dark:border-sky-500/40 dark:bg-sky-500/20 dark:text-sky-300"
            }`}
          >
            Merge
          </button>
        ) : null}
        {commit.firstLine}
      </td>
      <td className="text-zinc-500 dark:text-zinc-400">{commit.authorName}</td>
      <td className="text-zinc-500 dark:text-zinc-400">{commit.when}</td>
    </tr>
  );
}
