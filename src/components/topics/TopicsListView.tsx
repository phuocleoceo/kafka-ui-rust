import React, { useEffect, useMemo, useRef, useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { AlertTriangle, Plus, RefreshCw, Search, Star, X } from "lucide-react";
import { api, extractErrorMessage, type ClusterProfileView, type WorkspaceData } from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { useEscapeKey } from "@/hooks/useModalDismiss";
import { TableSkeletonRows } from "@/components/ui/Skeleton";
import { t } from "@/i18n";

/** Rows rendered per page: keeps the DOM small on clusters with thousands of topics. */
const PAGE_SIZE = 100;

interface Props {
  clusterView: ClusterProfileView;
  workspace?: WorkspaceData;
  onUpdateWorkspace: (next: WorkspaceData) => void;
}

export const TopicsListView: React.FC<Props> = ({
  clusterView,
  workspace,
  onUpdateWorkspace,
}) => {
  const cluster = clusterView.profile;
  const openTab = useAppStore((s) => s.openTab);
  const showToast = useAppStore((s) => s.showToast);
  const locale = useAppStore((s) => s.locale);

  const [search, setSearch] = useState("");
  const [debouncedSearch, setDebouncedSearch] = useState("");
  const [includeInternal, setIncludeInternal] = useState(false);
  const [sortBy, setSortBy] = useState<"name" | "partitions" | "messages">("name");
  const [createOpen, setCreateOpen] = useState(false);
  const [newName, setNewName] = useState("");
  const [newParts, setNewParts] = useState(3);
  const [newRf, setNewRf] = useState(1);
  const [newPolicy, setNewPolicy] = useState("delete");
  const [newRetentionMs, setNewRetentionMs] = useState("604800000");

  useEscapeKey(createOpen, () => setCreateOpen(false));

  useEffect(() => {
    const timer = setTimeout(() => {
      setDebouncedSearch(search);
    }, 250);
    return () => clearTimeout(timer);
  }, [search]);

  // The backend caches the full topic scan for a few seconds; search/toggle only filter it.
  // The Refresh button sets this flag so the next fetch bypasses that cache.
  const forceRefreshRef = useRef(false);
  const topicsQ = useQuery({
    queryKey: ["topics", cluster.id, debouncedSearch, includeInternal],
    queryFn: () => {
      const forceRefresh = forceRefreshRef.current;
      forceRefreshRef.current = false;
      return api.listTopics(cluster.id, debouncedSearch || undefined, includeInternal, forceRefresh);
    },
    // Keep showing the previous rows while a new search/toggle result loads (no skeleton flash).
    placeholderData: keepPreviousData,
  });
  const hardRefresh = () => {
    forceRefreshRef.current = true;
    void topicsQ.refetch();
  };

  const [page, setPage] = useState(0);
  useEffect(() => {
    setPage(0);
  }, [debouncedSearch, includeInternal, sortBy, cluster.id]);

  const pinned = useMemo(
    () => new Set(workspace?.pinnedTopics[cluster.id] ?? []),
    [workspace, cluster.id]
  );

  const sortedTopics = useMemo(() => {
    const list = [...(topicsQ.data ?? [])];
    list.sort((a, b) => {
      const aPin = pinned.has(a.name) ? 0 : 1;
      const bPin = pinned.has(b.name) ? 0 : 1;
      if (aPin !== bPin) return aPin - bPin;
      if (sortBy === "partitions") return b.partitionCount - a.partitionCount;
      if (sortBy === "messages") {
        return Number(BigInt(b.estimatedMessages) - BigInt(a.estimatedMessages));
      }
      return a.name.localeCompare(b.name);
    });
    return list;
  }, [topicsQ.data, pinned, sortBy]);

  const pageCount = Math.max(1, Math.ceil(sortedTopics.length / PAGE_SIZE));
  const safePage = Math.min(page, pageCount - 1);
  const pageTopics = useMemo(
    () => sortedTopics.slice(safePage * PAGE_SIZE, (safePage + 1) * PAGE_SIZE),
    [sortedTopics, safePage]
  );

  const togglePin = (topicName: string) => {
    const current = new Set(workspace?.pinnedTopics[cluster.id] ?? []);
    if (current.has(topicName)) current.delete(topicName);
    else current.add(topicName);
    onUpdateWorkspace({
      pinnedTopics: {
        ...(workspace?.pinnedTopics ?? {}),
        [cluster.id]: Array.from(current),
      },
      savedFilters: workspace?.savedFilters ?? [],
      savedPayloads: workspace?.savedPayloads ?? [],
    });
  };

  const handleCreateTopic = async () => {
    if (!newName.trim()) return;
    try {
      await api.createTopic(cluster.id, {
        name: newName.trim(),
        partitions: newParts,
        replicationFactor: newRf,
        configs: {
          "cleanup.policy": newPolicy,
          "retention.ms": newRetentionMs,
        },
      });
      showToast("success", `Topic '${newName}' created`);
      setCreateOpen(false);
      setNewName("");
      topicsQ.refetch();
    } catch (e) {
      showToast("error", "Create topic failed", extractErrorMessage(e).message);
    }
  };

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border px-5 py-3">
        <div className="flex items-center gap-2.5">
          <div className="relative">
            <Search className="pointer-events-none absolute left-2.5 top-2 h-3.5 w-3.5 text-muted-foreground" />
            <input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder={t(locale, "searchTopics")}
              className="w-72 rounded-md border border-border bg-background pl-8 pr-7 py-1.5 text-xs outline-none focus:border-primary"
            />
            {search && (
              <button
                type="button"
                onClick={() => {
                  setSearch("");
                  setDebouncedSearch("");
                }}
                aria-label={t(locale, "clearFilter")}
                title={t(locale, "clearFilter")}
                className="absolute right-1.5 top-1.5 rounded p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground"
              >
                <X className="h-3 w-3" />
              </button>
            )}
          </div>
          <label className="flex items-center gap-1.5 text-xs text-muted-foreground cursor-pointer select-none">
            <input
              type="checkbox"
              checked={includeInternal}
              onChange={(e) => setIncludeInternal(e.target.checked)}
            />
            {t(locale, "internalTopics")}
          </label>
          <select
            value={sortBy}
            onChange={(e) => setSortBy(e.target.value as typeof sortBy)}
            className="rounded border border-border bg-background px-2 py-1 text-xs"
          >
            <option value="name">Sort: Name</option>
            <option value="partitions">Sort: Partitions</option>
            <option value="messages">Sort: Est. Messages</option>
          </select>
        </div>

        <div className="flex items-center gap-2">
          <button
            onClick={hardRefresh}
            className="flex items-center gap-1 rounded border border-border px-2.5 py-1.5 text-xs hover:bg-muted"
          >
            <RefreshCw className={`h-3 w-3 ${topicsQ.isFetching ? "animate-spin" : ""}`} />
            {t(locale, "refresh")}
          </button>
          <button
            disabled={cluster.readOnly}
            title={cluster.readOnly ? "Read-Only cluster" : t(locale, "createTopic")}
            onClick={() => setCreateOpen(true)}
            className="flex items-center gap-1 rounded bg-primary px-3 py-1.5 text-xs font-medium text-primary-foreground disabled:opacity-40"
          >
            <Plus className="h-3.5 w-3.5" /> {t(locale, "createTopic")}
          </button>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto px-5 py-2">
        {topicsQ.error && (
          <div className="my-2 rounded border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-300">
            {extractErrorMessage(topicsQ.error).message}
          </div>
        )}

        <table className="w-full text-left text-xs">
          <thead className="sticky top-0 bg-background border-b border-border text-muted-foreground">
            <tr>
              <th className="w-8 py-2" />
              <th className="py-2 pr-4">Topic Name</th>
              <th className="py-2 pr-4">Partitions</th>
              <th className="py-2 pr-4">RF</th>
              <th className="py-2 pr-4" title="Estimated as sum(latest - earliest)">
                Est. Messages
              </th>
              <th className="py-2">Health</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-border/50">
            {topicsQ.isLoading ? (
              <TableSkeletonRows columns={6} rows={8} />
            ) : sortedTopics.length === 0 ? (
              <tr>
                <td colSpan={6} className="py-12 text-center text-muted-foreground">
                  <p>{t(locale, "noTopicsFound")}</p>
                  {search && (
                    <button
                      type="button"
                      onClick={() => {
                        setSearch("");
                        setDebouncedSearch("");
                      }}
                      className="mt-2 rounded border border-border px-2.5 py-1 text-xs text-foreground hover:bg-muted"
                    >
                      {t(locale, "clearFilter")}
                    </button>
                  )}
                </td>
              </tr>
            ) : (
              pageTopics.map((topic) => (
              <tr
                key={topic.name}
                onClick={() =>
                  openTab({
                    clusterId: cluster.id,
                    clusterName: cluster.name,
                    environment: cluster.environment,
                    kind: "topic_detail",
                    title: topic.name,
                    topicName: topic.name,
                  })
                }
                className="cursor-pointer hover:bg-muted/35"
              >
                <td
                  className="py-2"
                  onClick={(e) => {
                    e.stopPropagation();
                    togglePin(topic.name);
                  }}
                >
                  <Star
                    className={`h-3.5 w-3.5 ${
                      pinned.has(topic.name)
                        ? "fill-amber-400 text-amber-400"
                        : "text-muted-foreground/40 hover:text-amber-400"
                    }`}
                  />
                </td>
                <td className="py-2 pr-4 font-mono font-medium">
                  {topic.name}
                  {topic.isInternal && (
                    <span className="ml-2 rounded bg-muted px-1.5 py-0.5 text-[10px] text-muted-foreground">
                      internal
                    </span>
                  )}
                </td>
                <td className="py-2 pr-4 font-mono">{topic.partitionCount}</td>
                <td className="py-2 pr-4 font-mono">{topic.replicationFactor}</td>
                <td className="py-2 pr-4 font-mono text-muted-foreground">
                  ~{Number(topic.estimatedMessages).toLocaleString()}
                </td>
                <td className="py-2">
                  {topic.offlinePartitions > 0 || topic.underReplicatedPartitions > 0 ? (
                    <span className="inline-flex items-center gap-1 text-amber-400">
                      <AlertTriangle className="h-3 w-3" />
                      {topic.underReplicatedPartitions} URP / {topic.offlinePartitions} Offline
                    </span>
                  ) : (
                    <span className="text-emerald-400">OK</span>
                  )}
                </td>
              </tr>
              ))
            )}
          </tbody>
        </table>
        {sortedTopics.length > PAGE_SIZE && (
          <div className="flex items-center justify-end gap-2 py-3 text-xs text-muted-foreground">
            <span className="font-mono">
              {(safePage * PAGE_SIZE + 1).toLocaleString()}–
              {Math.min((safePage + 1) * PAGE_SIZE, sortedTopics.length).toLocaleString()} /{" "}
              {sortedTopics.length.toLocaleString()}
            </span>
            <button
              type="button"
              disabled={safePage === 0}
              onClick={() => setPage(safePage - 1)}
              aria-label="Previous page"
              className="rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
            >
              ‹
            </button>
            <span className="font-mono">
              {safePage + 1} / {pageCount}
            </span>
            <button
              type="button"
              disabled={safePage >= pageCount - 1}
              onClick={() => setPage(safePage + 1)}
              aria-label="Next page"
              className="rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
            >
              ›
            </button>
          </div>
        )}
      </div>

      {createOpen && (
        <div
          onClick={() => setCreateOpen(false)}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-xs"
        >
          <div
            onClick={(e) => e.stopPropagation()}
            className="w-full max-w-md rounded-xl border border-border bg-card p-5 shadow-2xl space-y-3 text-xs"
          >
            <h3 className="text-sm font-semibold">Create Topic</h3>
            <div>
              <label className="text-muted-foreground">Topic Name</label>
              <input
                autoFocus
                value={newName}
                onChange={(e) => setNewName(e.target.value)}
                placeholder="orders.events.v1"
                className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
              />
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div>
                <label className="text-muted-foreground">Partitions</label>
                <input
                  type="number"
                  min={1}
                  value={newParts}
                  onChange={(e) => setNewParts(Number(e.target.value))}
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                />
              </div>
              <div>
                <label className="text-muted-foreground">Replication Factor</label>
                <input
                  type="number"
                  min={1}
                  value={newRf}
                  onChange={(e) => setNewRf(Number(e.target.value))}
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                />
              </div>
            </div>
            <div className="grid grid-cols-2 gap-3">
              <div>
                <label className="text-muted-foreground">cleanup.policy</label>
                <select
                  value={newPolicy}
                  onChange={(e) => setNewPolicy(e.target.value)}
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                >
                  <option value="delete">delete</option>
                  <option value="compact">compact</option>
                  <option value="compact,delete">compact,delete</option>
                </select>
              </div>
              <div>
                <label className="text-muted-foreground">retention.ms</label>
                <input
                  value={newRetentionMs}
                  onChange={(e) => setNewRetentionMs(e.target.value)}
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                />
              </div>
            </div>
            <div className="flex justify-end gap-2 pt-2">
              <button
                onClick={() => setCreateOpen(false)}
                className="rounded border border-border px-3 py-1.5 hover:bg-muted"
              >
                Cancel
              </button>
              <button
                onClick={handleCreateTopic}
                className="rounded bg-primary px-3.5 py-1.5 font-medium text-primary-foreground"
              >
                Create
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
