import React, { memo, useCallback, useDeferredValue, useMemo, useState } from "react";
import { parse as losslessParse, stringify as losslessStringify } from "lossless-json";
import { ChevronDown, ChevronRight, Copy, Search, X } from "lucide-react";
import { useAppStore } from "@/stores/appStore";
import { t } from "@/i18n";

interface LosslessNumLike {
  isLosslessNumber: true;
  value: string;
}

function isLosslessNum(value: unknown): value is LosslessNumLike {
  return (
    typeof value === "object" &&
    value !== null &&
    "isLosslessNumber" in value &&
    (value as { isLosslessNumber?: unknown }).isLosslessNumber === true &&
    typeof (value as { value?: unknown }).value === "string"
  );
}

function isContainer(value: unknown): value is Record<string, unknown> | unknown[] {
  return typeof value === "object" && value !== null && !isLosslessNum(value);
}

function serializeValue(value: unknown): string {
  if (typeof value === "string") return value;
  if (isLosslessNum(value)) return value.value;
  if (value === null) return "null";
  if (typeof value === "boolean" || typeof value === "number") return String(value);
  return losslessStringify(value, undefined, 2) ?? String(value);
}

function formatChildPath(parentPath: string, key: string | number): string {
  if (typeof key === "number") return `${parentPath}[${key}]`;
  if (/^[A-Za-z_$][A-Za-z0-9_$]*$/.test(key)) return `${parentPath}.${key}`;
  return `${parentPath}[${JSON.stringify(key)}]`;
}

/** Children rendered per container before a "show more" control (keeps huge arrays cheap). */
const CHILD_RENDER_STEP = 200;
/** Non-root containers bigger than this start collapsed. */
const AUTO_EXPAND_MAX_ENTRIES = 50;

function containerEntries(value: Record<string, unknown> | unknown[]): [string | number, unknown][] {
  return Array.isArray(value) ? value.map((item, idx) => [idx, item]) : Object.entries(value);
}

/**
 * Single O(N) pass: returns the set of node paths that are visible for `queryLower`
 * (a node is visible when its key or primitive value matches, or any descendant is visible).
 */
function buildSearchMatchSet(root: unknown, queryLower: string): Set<string> {
  const visible = new Set<string>();
  const visit = (value: unknown, keyLabel: string | undefined, path: string): boolean => {
    let hit = keyLabel !== undefined && keyLabel.toLowerCase().includes(queryLower);
    if (isContainer(value)) {
      for (const [k, v] of containerEntries(value)) {
        if (visit(v, String(k), formatChildPath(path, k))) hit = true;
      }
    } else if (!hit) {
      hit = serializeValue(value).toLowerCase().includes(queryLower);
    }
    if (hit) visible.add(path);
    return hit;
  };
  visit(root, undefined, "$");
  return visible;
}

function renderHighlightedText(text: string, query: string): React.ReactNode {
  if (!query) return text;
  const lower = text.toLowerCase();
  const qLower = query.toLowerCase();
  const idx = lower.indexOf(qLower);
  if (idx === -1) return text;
  return (
    <>
      {text.slice(0, idx)}
      <mark className="rounded bg-amber-400/30 px-0.5 text-inherit">
        {text.slice(idx, idx + query.length)}
      </mark>
      {text.slice(idx + query.length)}
    </>
  );
}

interface TreeNodeProps {
  keyName?: string | number;
  value: unknown;
  path: string;
  depth: number;
  expandAllSignal: { mode: "default" | "expand" | "collapse"; version: number };
  searchQuery: string;
  /** Visible paths for the active search; null when no search is active. */
  matchSet: Set<string> | null;
  onCopy: (text: string, label: string) => void;
  copyPathLabel: string;
  copyValueLabel: string;
  showMoreLabel: string;
}

const JsonTreeNode = memo(function JsonTreeNode({
  keyName,
  value,
  path,
  depth,
  expandAllSignal,
  searchQuery,
  matchSet,
  onCopy,
  copyPathLabel,
  copyValueLabel,
  showMoreLabel,
}: TreeNodeProps) {
  const [localExpanded, setLocalExpanded] = useState<boolean>(
    () =>
      depth === 0 ||
      (depth < 2 &&
        isContainer(value) &&
        (Array.isArray(value) ? value.length : Object.keys(value).length) <=
          AUTO_EXPAND_MAX_ENTRIES)
  );
  const [renderLimit, setRenderLimit] = useState(CHILD_RENDER_STEP);
  const [lastSignalVersion, setLastSignalVersion] = useState<number>(expandAllSignal.version);

  if (expandAllSignal.version !== lastSignalVersion) {
    setLastSignalVersion(expandAllSignal.version);
    if (expandAllSignal.mode === "expand") {
      setLocalExpanded(true);
    } else if (expandAllSignal.mode === "collapse") {
      setLocalExpanded(depth === 0);
    }
  }

  const keyLabel = keyName !== undefined ? String(keyName) : undefined;

  if (matchSet && !matchSet.has(path)) {
    return null;
  }

  const container = isContainer(value);
  const expanded = matchSet ? true : localExpanded;

  const renderPrimitive = (v: unknown) => {
    if (v === null) {
      return <span className="italic text-rose-500 dark:text-rose-400">null</span>;
    }
    if (isLosslessNum(v)) {
      return (
        <span className="text-amber-600 dark:text-amber-300">
          {renderHighlightedText(v.value, searchQuery)}
        </span>
      );
    }
    if (typeof v === "number") {
      return (
        <span className="text-amber-600 dark:text-amber-300">
          {renderHighlightedText(String(v), searchQuery)}
        </span>
      );
    }
    if (typeof v === "boolean") {
      return (
        <span className="text-violet-600 dark:text-violet-400">
          {renderHighlightedText(String(v), searchQuery)}
        </span>
      );
    }
    if (typeof v === "string") {
      return (
        <span className="break-all text-emerald-700 dark:text-emerald-400">
          &quot;{renderHighlightedText(v, searchQuery)}&quot;
        </span>
      );
    }
    return <span>{String(v)}</span>;
  };

  if (!container) {
    return (
      <div
        className="group flex items-start gap-1 rounded px-1 py-0.5 hover:bg-muted/50"
        style={{ paddingLeft: `${depth * 14 + 4}px` }}
      >
        <span className="w-3.5 shrink-0" />
        <div className="min-w-0 flex-1 break-all">
          {keyLabel !== undefined && (
            <>
              <span className="text-sky-600 dark:text-sky-400">
                {typeof keyName === "number" ? (
                  <span className="text-muted-foreground">[{keyLabel}]</span>
                ) : (
                  <>&quot;{renderHighlightedText(keyLabel, searchQuery)}&quot;</>
                )}
              </span>
              <span className="text-muted-foreground">: </span>
            </>
          )}
          {renderPrimitive(value)}
        </div>
        <div className="ml-2 flex shrink-0 items-center gap-1 opacity-0 transition-opacity group-hover:opacity-100">
          <button
            type="button"
            onClick={() => onCopy(path, path)}
            title={`${copyPathLabel}: ${path}`}
            className="rounded px-1 py-0.5 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            $
          </button>
          <button
            type="button"
            onClick={() => onCopy(serializeValue(value), copyValueLabel)}
            title={copyValueLabel}
            className="rounded p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            <Copy className="h-2.5 w-2.5" />
          </button>
        </div>
      </div>
    );
  }

  const isArr = Array.isArray(value);
  const entries = containerEntries(value);
  // Under search only visible children count towards the render cap.
  const shownEntries =
    expanded && matchSet
      ? entries.filter(([k]) => matchSet.has(formatChildPath(path, k)))
      : entries;
  const openBracket = isArr ? "[" : "{";
  const closeBracket = isArr ? "]" : "}";

  return (
    <div>
      <div
        className="group flex items-center gap-1 rounded px-1 py-0.5 hover:bg-muted/50"
        style={{ paddingLeft: `${depth * 14 + 4}px` }}
      >
        <button
          type="button"
          onClick={() => setLocalExpanded((prev) => !prev)}
          aria-label={expanded ? "Collapse node" : "Expand node"}
          className="flex h-3.5 w-3.5 shrink-0 items-center justify-center rounded text-muted-foreground hover:bg-muted hover:text-foreground"
        >
          {expanded ? (
            <ChevronDown className="h-3 w-3" />
          ) : (
            <ChevronRight className="h-3 w-3" />
          )}
        </button>

        <div
          onClick={() => setLocalExpanded((prev) => !prev)}
          className="min-w-0 flex-1 cursor-pointer truncate"
        >
          {keyLabel !== undefined && (
            <>
              <span className="text-sky-600 dark:text-sky-400">
                {typeof keyName === "number" ? (
                  <span className="text-muted-foreground">[{keyLabel}]</span>
                ) : (
                  <>&quot;{renderHighlightedText(keyLabel, searchQuery)}&quot;</>
                )}
              </span>
              <span className="text-muted-foreground">: </span>
            </>
          )}
          <span className="text-muted-foreground">
            {openBracket}
            {!expanded && (
              <>
                <span className="mx-1 text-[10px] opacity-80">
                  {entries.length} {isArr ? "items" : "keys"}
                </span>
                {closeBracket}
              </>
            )}
            {expanded && entries.length === 0 && closeBracket}
          </span>
        </div>

        <div className="ml-2 flex shrink-0 items-center gap-1 opacity-0 transition-opacity group-hover:opacity-100">
          <button
            type="button"
            onClick={() => onCopy(path, path)}
            title={`${copyPathLabel}: ${path}`}
            className="rounded px-1 py-0.5 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            $
          </button>
          <button
            type="button"
            onClick={() => onCopy(serializeValue(value), copyValueLabel)}
            title={copyValueLabel}
            className="rounded p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            <Copy className="h-2.5 w-2.5" />
          </button>
        </div>
      </div>

      {expanded && entries.length > 0 && (
        <>
          {shownEntries.slice(0, renderLimit).map(([childKey, childVal]) => (
            <JsonTreeNode
              key={String(childKey)}
              keyName={childKey}
              value={childVal}
              path={formatChildPath(path, childKey)}
              depth={depth + 1}
              expandAllSignal={expandAllSignal}
              searchQuery={searchQuery}
              matchSet={matchSet}
              onCopy={onCopy}
              copyPathLabel={copyPathLabel}
              copyValueLabel={copyValueLabel}
              showMoreLabel={showMoreLabel}
            />
          ))}
          {shownEntries.length > renderLimit && (
            <div style={{ paddingLeft: `${depth * 14 + 22}px` }} className="py-0.5">
              <button
                type="button"
                onClick={() => setRenderLimit((n) => n + CHILD_RENDER_STEP)}
                className="rounded border border-border px-1.5 py-0.5 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground"
              >
                {showMoreLabel} ({(shownEntries.length - renderLimit).toLocaleString()})
              </button>
            </div>
          )}
          <div
            className="px-1 py-0.5 text-muted-foreground"
            style={{ paddingLeft: `${depth * 14 + 22}px` }}
          >
            {closeBracket}
          </div>
        </>
      )}
    </div>
  );
});

function renderHighlightedJsonRaw(formatted: string): React.ReactNode {
  const tokenRegex =
    /("(?:\\u[a-fA-F0-9]{4}|\\[^u]|[^\\"])*"(\s*:)?|\b(?:true|false|null)\b|-?\d+(?:\.\d*)?(?:[eE][+-]?\d+)?)/g;
  const nodes: React.ReactNode[] = [];
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let keyIdx = 0;

  while ((match = tokenRegex.exec(formatted)) !== null) {
    if (match.index > lastIndex) {
      nodes.push(formatted.slice(lastIndex, match.index));
    }
    const token = match[0];
    let cls = "text-amber-600 dark:text-amber-300";
    if (token.startsWith('"')) {
      cls = match[2]
        ? "text-sky-600 dark:text-sky-400"
        : "text-emerald-700 dark:text-emerald-400";
    } else if (token === "true" || token === "false") {
      cls = "text-violet-600 dark:text-violet-400";
    } else if (token === "null") {
      cls = "italic text-rose-500 dark:text-rose-400";
    }
    nodes.push(
      <span key={keyIdx++} className={cls}>
        {token}
      </span>
    );
    lastIndex = match.index + token.length;
  }

  if (lastIndex < formatted.length) {
    nodes.push(formatted.slice(lastIndex));
  }
  return nodes;
}

interface JsonPayloadViewerProps {
  raw: string | null | undefined;
  isJsonHint?: boolean;
}

export const JsonPayloadViewer = memo(function JsonPayloadViewer({
  raw,
  isJsonHint = false,
}: JsonPayloadViewerProps) {
  const locale = useAppStore((s) => s.locale);
  const showToast = useAppStore((s) => s.showToast);
  const [viewMode, setViewMode] = useState<"tree" | "raw">("tree");
  const [searchQuery, setSearchQuery] = useState("");
  const [expandAllSignal, setExpandAllSignal] = useState<{
    mode: "default" | "expand" | "collapse";
    version: number;
  }>({ mode: "default", version: 0 });

  const parsedResult = useMemo(() => {
    if (raw === null || raw === undefined) return { ok: false as const };
    const trimmed = raw.trim();
    if (!trimmed) return { ok: false as const };
    const looksLikeJson =
      isJsonHint || trimmed.startsWith("{") || trimmed.startsWith("[");
    if (!looksLikeJson) return { ok: false as const };
    try {
      const parsed = losslessParse(trimmed);
      const formatted = losslessStringify(parsed, undefined, 2) ?? raw;
      return { ok: true as const, parsed, formatted };
    } catch {
      return { ok: false as const };
    }
  }, [raw, isJsonHint]);

  // Search is applied with a deferred value and one precomputed match set per (data, query).
  const deferredQuery = useDeferredValue(searchQuery);
  const trimmedQuery = deferredQuery.trim();
  const matchSet = useMemo(() => {
    if (!parsedResult.ok || !trimmedQuery) return null;
    return buildSearchMatchSet(parsedResult.parsed, trimmedQuery.toLowerCase());
  }, [parsedResult, trimmedQuery]);

  // Tokenizing the raw view is only done when it is shown, and once per payload.
  const rawNodes = useMemo(
    () =>
      viewMode === "raw" && parsedResult.ok ? renderHighlightedJsonRaw(parsedResult.formatted) : null,
    [viewMode, parsedResult]
  );

  const handleCopy = useCallback(
    (text: string, detail: string) => {
      navigator.clipboard?.writeText(text);
      showToast("success", t(locale, "copiedToClipboard"), detail);
    },
    [locale, showToast]
  );

  if (raw === null || raw === undefined) {
    return (
      <pre className="rounded border border-border bg-background p-2.5 font-mono text-[11px] italic text-rose-500 dark:text-rose-400">
        null (Tombstone)
      </pre>
    );
  }

  if (!parsedResult.ok) {
    return (
      <pre className="max-h-96 overflow-auto rounded border border-border bg-background p-2.5 font-mono text-[11px] whitespace-pre-wrap break-all">
        {raw}
      </pre>
    );
  }

  return (
    <div className="overflow-hidden rounded border border-border bg-background">
      <div className="flex flex-wrap items-center justify-between gap-1.5 border-b border-border/70 bg-card/60 px-2 py-1 text-[11px]">
        <div className="flex rounded border border-border bg-background p-0.5">
          <button
            type="button"
            onClick={() => setViewMode("tree")}
            className={`rounded px-2 py-0.5 text-[10px] font-medium ${
              viewMode === "tree"
                ? "bg-primary text-primary-foreground"
                : "text-muted-foreground hover:text-foreground"
            }`}
          >
            {t(locale, "jsonTree")}
          </button>
          <button
            type="button"
            onClick={() => setViewMode("raw")}
            className={`rounded px-2 py-0.5 text-[10px] font-medium ${
              viewMode === "raw"
                ? "bg-primary text-primary-foreground"
                : "text-muted-foreground hover:text-foreground"
            }`}
          >
            {t(locale, "jsonRaw")}
          </button>
        </div>

        {viewMode === "tree" && (
          <div className="flex flex-1 items-center justify-end gap-1.5 min-w-[160px]">
            <div className="relative flex-1 max-w-[180px]">
              <Search className="pointer-events-none absolute left-1.5 top-1.5 h-3 w-3 text-muted-foreground" />
              <input
                value={searchQuery}
                onChange={(e) => setSearchQuery(e.target.value)}
                placeholder={t(locale, "searchJsonPlaceholder")}
                className="w-full rounded border border-border bg-background py-0.5 pl-6 pr-5 text-[11px] outline-none focus:border-primary"
              />
              {searchQuery && (
                <button
                  type="button"
                  onClick={() => setSearchQuery("")}
                  aria-label="Clear JSON search"
                  className="absolute right-1 top-1 rounded p-0.5 text-muted-foreground hover:text-foreground"
                >
                  <X className="h-2.5 w-2.5" />
                </button>
              )}
            </div>
            <button
              type="button"
              onClick={() =>
                setExpandAllSignal((s) => ({ mode: "expand", version: s.version + 1 }))
              }
              className="rounded border border-border px-1.5 py-0.5 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground"
            >
              {t(locale, "expandAll")}
            </button>
            <button
              type="button"
              onClick={() =>
                setExpandAllSignal((s) => ({ mode: "collapse", version: s.version + 1 }))
              }
              className="rounded border border-border px-1.5 py-0.5 text-[10px] text-muted-foreground hover:bg-muted hover:text-foreground"
            >
              {t(locale, "collapseAll")}
            </button>
          </div>
        )}
      </div>

      {viewMode === "tree" ? (
        <div className="max-h-96 overflow-auto p-2 font-mono text-[11px]">
          <JsonTreeNode
            value={parsedResult.parsed}
            path="$"
            depth={0}
            expandAllSignal={expandAllSignal}
            searchQuery={trimmedQuery}
            matchSet={matchSet}
            onCopy={handleCopy}
            copyPathLabel={t(locale, "copyPath")}
            copyValueLabel={t(locale, "copyValue")}
            showMoreLabel={t(locale, "showMore")}
          />
        </div>
      ) : (
        <pre className="max-h-96 overflow-auto p-2.5 font-mono text-[11px] whitespace-pre-wrap break-all">
          {rawNodes}
        </pre>
      )}
    </div>
  );
});
