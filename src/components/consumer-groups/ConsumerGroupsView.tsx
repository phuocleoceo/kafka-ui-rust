import React, { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { RefreshCw, RotateCcw, Trash2, Users } from "lucide-react";
import {
  api,
  extractErrorMessage,
  type ClusterProfileView,
  type ResetOffsetsResult,
} from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { useEscapeKey } from "@/hooks/useModalDismiss";
import { ConfirmDangerDialog } from "@/components/layout/ConfirmDangerDialog";
import { SkeletonBlock } from "@/components/ui/Skeleton";

interface Props {
  clusterView: ClusterProfileView;
}

const STATE_BADGE: Record<string, string> = {
  STABLE: "bg-emerald-500/15 text-emerald-400",
  EMPTY: "bg-sky-500/15 text-sky-400",
  DEAD: "bg-zinc-500/20 text-zinc-400",
  PREPARING_REBALANCE: "bg-amber-500/15 text-amber-400",
  COMPLETING_REBALANCE: "bg-amber-500/15 text-amber-400",
  ASSIGNING: "bg-indigo-500/15 text-indigo-400",
  RECONCILING: "bg-indigo-500/15 text-indigo-400",
  UNKNOWN: "bg-muted text-muted-foreground",
};

export const ConsumerGroupsView: React.FC<Props> = ({ clusterView }) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const [selectedGroup, setSelectedGroup] = useState<string | null>(null);
  const [search, setSearch] = useState("");
  const [deleteTarget, setDeleteTarget] = useState<string | null>(null);

  // Reset Offsets wizard state
  const [resetOpen, setResetOpen] = useState(false);
  const [resetTopic, setResetTopic] = useState("");
  const [resetStrategy, setResetStrategy] = useState<
    "EARLIEST" | "LATEST" | "TIMESTAMP" | "SPECIFIC_OFFSET" | "SHIFT_BY"
  >("EARLIEST");
  const [resetArg, setResetArg] = useState("");
  const [dryRunResult, setDryRunResult] = useState<ResetOffsetsResult | null>(null);

  useEscapeKey(resetOpen, () => setResetOpen(false));

  const groupsQ = useQuery({
    queryKey: ["consumer-groups", cluster.id],
    queryFn: () => api.listConsumerGroups(cluster.id),
  });

  const detailQ = useQuery({
    queryKey: ["consumer-group-detail", cluster.id, selectedGroup],
    queryFn: () => api.describeConsumerGroup(cluster.id, selectedGroup!),
    enabled: Boolean(selectedGroup),
  });

  const filtered = (groupsQ.data ?? []).filter((g) =>
    g.groupId.toLowerCase().includes(search.toLowerCase())
  );

  const runReset = async (dryRun: boolean) => {
    if (!selectedGroup || !resetTopic.trim()) return;
    try {
      const res = await api.resetConsumerGroupOffsets(cluster.id, {
        groupId: selectedGroup,
        topic: resetTopic.trim(),
        partitions: [],
        strategy: resetStrategy,
        timestampMs: resetStrategy === "TIMESTAMP" && resetArg ? String(new Date(resetArg).getTime()) : null,
        specificOffset: resetStrategy === "SPECIFIC_OFFSET" ? resetArg : null,
        shiftBy: resetStrategy === "SHIFT_BY" ? resetArg : null,
        dryRun,
      });
      setDryRunResult(res);
      if (!dryRun) {
        showToast("success", `Reset offsets applied for '${selectedGroup}'`);
        setResetOpen(false);
        setDryRunResult(null);
        detailQ.refetch();
      }
    } catch (e) {
      const err = extractErrorMessage(e);
      showToast("error", err.message, err.hint);
    }
  };

  return (
    <div className="flex h-full overflow-hidden text-xs">
      {/* Left list */}
      <div className="flex w-80 shrink-0 flex-col border-r border-border">
        <div className="flex items-center gap-2 border-b border-border p-3">
          <input
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Search consumer groups..."
            className="flex-1 rounded border border-border bg-background px-2.5 py-1 outline-none focus:border-primary"
          />
          <button
            onClick={() => groupsQ.refetch()}
            className="rounded border border-border p-1.5 hover:bg-muted"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${groupsQ.isFetching ? "animate-spin" : ""}`} />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto divide-y divide-border/50">
          {filtered.map((g) => (
            <div
              key={g.groupId}
              onClick={() => setSelectedGroup(g.groupId)}
              className={`cursor-pointer px-3 py-2.5 ${
                selectedGroup === g.groupId ? "bg-primary/15" : "hover:bg-muted/35"
              }`}
            >
              <div className="flex items-center justify-between gap-2">
                <span className="truncate font-mono font-medium">{g.groupId}</span>
                <span
                  className={`rounded px-1.5 py-0.5 text-[10px] font-semibold ${
                    STATE_BADGE[g.state] ?? STATE_BADGE.UNKNOWN
                  }`}
                >
                  {g.state}
                </span>
              </div>
              <div className="mt-1 flex items-center justify-between text-[11px] text-muted-foreground">
                <span>
                  {g.protocolType} · {g.membersCount} members
                </span>
              </div>
            </div>
          ))}
          {filtered.length === 0 && (
            <div className="p-6 text-center text-muted-foreground">No consumer groups found.</div>
          )}
        </div>
      </div>

      {/* Right detail */}
      <div className="flex-1 overflow-y-auto p-5">
        {!selectedGroup ? (
          <div className="flex h-full flex-col items-center justify-center text-muted-foreground">
            <Users className="h-8 w-8 opacity-40 mb-2" />
            Select a consumer group to inspect partition lag, members, and reset offsets.
          </div>
        ) : detailQ.isLoading ? (
          <div className="space-y-4">
            <SkeletonBlock className="h-6 w-56" />
            <SkeletonBlock className="h-4 w-80" />
            <SkeletonBlock className="h-36 w-full" />
          </div>
        ) : detailQ.data ? (
          <div className="space-y-5">
            <div className="flex items-center justify-between">
              <div>
                <h2 className="font-mono text-sm font-semibold">{detailQ.data.summary.groupId}</h2>
                <div className="mt-1 flex items-center gap-2 text-muted-foreground">
                  <span
                    className={`rounded px-1.5 py-0.5 text-[10px] font-semibold ${
                      STATE_BADGE[detailQ.data.summary.state] ?? STATE_BADGE.UNKNOWN
                    }`}
                  >
                    {detailQ.data.summary.state}
                  </span>
                  <span>Protocol: {detailQ.data.summary.protocolType}</span>
                  <span>Total Lag: <strong className="text-foreground">{Number(detailQ.data.summary.totalLag).toLocaleString()}</strong></span>
                </div>
              </div>
              <div className="flex gap-2">
                <button
                  disabled={cluster.readOnly}
                  onClick={() => {
                    const firstTopic = detailQ.data.offsets[0]?.topic ?? "";
                    setResetTopic(firstTopic);
                    setDryRunResult(null);
                    setResetOpen(true);
                  }}
                  className="flex items-center gap-1 rounded border border-border px-3 py-1.5 hover:bg-muted disabled:opacity-40"
                >
                  <RotateCcw className="h-3.5 w-3.5" /> Reset Offsets
                </button>
                <button
                  disabled={cluster.readOnly}
                  onClick={() => setDeleteTarget(detailQ.data.summary.groupId)}
                  className="flex items-center gap-1 rounded bg-rose-600 px-3 py-1.5 font-medium text-white hover:bg-rose-500 disabled:opacity-40"
                >
                  <Trash2 className="h-3.5 w-3.5" /> Delete Group
                </button>
              </div>
            </div>

            <div>
              <h3 className="font-semibold mb-2">Topic / Partition Offsets & Lag</h3>
              <table className="w-full text-left">
                <thead className="border-b border-border text-muted-foreground">
                  <tr>
                    <th className="py-2 pr-4">Topic</th>
                    <th className="py-2 pr-4">Partition</th>
                    <th className="py-2 pr-4">Current Offset</th>
                    <th className="py-2 pr-4">End Offset</th>
                    <th className="py-2">Lag</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-border/50 font-mono">
                  {detailQ.data.offsets.map((o) => {
                    const lagNum = o.lag !== null && o.lag !== undefined ? Number(o.lag) : null;
                    const lagColor =
                      lagNum === null
                        ? "text-muted-foreground"
                        : lagNum > 100000
                        ? "text-rose-400 font-bold"
                        : lagNum > 1000
                        ? "text-amber-400 font-semibold"
                        : "text-emerald-400";
                    return (
                      <tr key={`${o.topic}-${o.partition}`}>
                        <td className="py-1.5 pr-4">{o.topic}</td>
                        <td className="py-1.5 pr-4">{o.partition}</td>
                        <td className="py-1.5 pr-4">{o.currentOffset ?? "—"}</td>
                        <td className="py-1.5 pr-4">{o.endOffset}</td>
                        <td className={`py-1.5 ${lagColor}`}>
                          {lagNum === null ? "—" : lagNum.toLocaleString()}
                        </td>
                      </tr>
                    );
                  })}
                  {detailQ.data.offsets.length === 0 && (
                    <tr>
                      <td colSpan={5} className="py-4 text-center text-muted-foreground">
                        No committed offsets for this consumer group.
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>

            <div>
              <h3 className="font-semibold mb-2">Active Members ({detailQ.data.members.length})</h3>
              <div className="space-y-1.5">
                {detailQ.data.members.map((m) => (
                  <div
                    key={m.memberId}
                    className="rounded border border-border bg-card p-2.5 font-mono text-[11px]"
                  >
                    <div>
                      <strong>{m.clientId}</strong> ({m.clientHost})
                    </div>
                    <div className="text-muted-foreground">Member ID: {m.memberId}</div>
                  </div>
                ))}
              </div>
            </div>
          </div>
        ) : null}
      </div>

      {/* Reset Offsets Modal with Mandatory Dry-Run Preview */}
      {resetOpen && selectedGroup && (
        <div
          onClick={() => setResetOpen(false)}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-xs"
        >
          <div
            onClick={(e) => e.stopPropagation()}
            className="w-full max-w-2xl rounded-xl border border-border bg-card p-5 space-y-4 shadow-2xl"
          >
            <h3 className="text-sm font-semibold">
              Reset Offsets — <code className="font-mono">{selectedGroup}</code>
            </h3>
            <p className="text-muted-foreground">
              Group must be <strong>EMPTY</strong> or <strong>DEAD</strong>. Run a Dry-Run Preview first to verify new offsets.
            </p>
            <div className="grid grid-cols-3 gap-3">
              <div>
                <label className="text-muted-foreground">Topic</label>
                <input
                  value={resetTopic}
                  onChange={(e) => setResetTopic(e.target.value)}
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                />
              </div>
              <div>
                <label className="text-muted-foreground">Strategy</label>
                <select
                  value={resetStrategy}
                  onChange={(e) => setResetStrategy(e.target.value as typeof resetStrategy)}
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                >
                  <option value="EARLIEST">Earliest</option>
                  <option value="LATEST">Latest</option>
                  <option value="TIMESTAMP">Timestamp</option>
                  <option value="SPECIFIC_OFFSET">Specific Offset</option>
                  <option value="SHIFT_BY">Shift By (+/- N)</option>
                </select>
              </div>
              {resetStrategy !== "EARLIEST" && resetStrategy !== "LATEST" && (
                <div>
                  <label className="text-muted-foreground">
                    {resetStrategy === "TIMESTAMP" ? "Date/Time" : "Value"}
                  </label>
                  <input
                    type={resetStrategy === "TIMESTAMP" ? "datetime-local" : "text"}
                    value={resetArg}
                    onChange={(e) => setResetArg(e.target.value)}
                    placeholder={resetStrategy === "SHIFT_BY" ? "-100" : "0"}
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                  />
                </div>
              )}
            </div>

            {dryRunResult && (
              <div className="max-h-56 overflow-y-auto rounded border border-border bg-background p-2">
                <table className="w-full text-left font-mono text-[11px]">
                  <thead className="border-b border-border text-muted-foreground">
                    <tr>
                      <th className="py-1 pr-3">Part</th>
                      <th className="py-1 pr-3">Old → New</th>
                      <th className="py-1">Bounds / Warning</th>
                    </tr>
                  </thead>
                  <tbody>
                    {dryRunResult.changes.map((c) => (
                      <tr key={c.partition} className="border-b border-border/40">
                        <td className="py-1 pr-3">{c.partition}</td>
                        <td className="py-1 pr-3">
                          {c.oldOffset ?? "—"} → <strong className="text-primary">{c.newOffset}</strong>
                        </td>
                        <td className="py-1 text-muted-foreground">
                          [{c.earliestOffset}..{c.latestOffset}]{" "}
                          {c.warning && <span className="text-amber-400">{c.warning}</span>}
                        </td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              </div>
            )}

            <div className="flex justify-end gap-2">
              <button
                onClick={() => setResetOpen(false)}
                className="rounded border border-border px-3 py-1.5 hover:bg-muted"
              >
                Cancel
              </button>
              <button
                onClick={() => runReset(true)}
                className="rounded border border-primary/50 bg-primary/10 px-3 py-1.5 font-medium text-primary"
              >
                Dry-Run Preview
              </button>
              <button
                disabled={!dryRunResult}
                onClick={() => runReset(false)}
                className="rounded bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-40"
              >
                Apply Reset
              </button>
            </div>
          </div>
        </div>
      )}

      <ConfirmDangerDialog
        open={deleteTarget !== null}
        title={`Delete Consumer Group '${deleteTarget ?? ""}'`}
        description="Deletes this consumer group and its committed offsets from Kafka."
        confirmTarget={deleteTarget ?? ""}
        onCancel={() => setDeleteTarget(null)}
        onConfirm={async () => {
          if (!deleteTarget) return;
          try {
            await api.deleteConsumerGroup(cluster.id, deleteTarget);
            showToast("success", `Deleted consumer group '${deleteTarget}'`);
            setSelectedGroup(null);
            groupsQ.refetch();
          } catch (e) {
            showToast("error", "Delete failed", extractErrorMessage(e).message);
          } finally {
            setDeleteTarget(null);
          }
        }}
      />
    </div>
  );
};
