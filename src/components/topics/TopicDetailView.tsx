import React, { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import {
  BarChart3,
  Copy,
  Layers,
  MessageSquare,
  RefreshCw,
  Settings2,
  ShieldAlert,
  Trash2,
} from "lucide-react";
import {
  api,
  extractErrorMessage,
  type ClusterProfileView,
  type WorkspaceData,
} from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { ConfirmDangerDialog } from "@/components/layout/ConfirmDangerDialog";
import { MessageBrowserView } from "@/components/messages/MessageBrowserView";
import { CardSkeletonGrid } from "@/components/ui/Skeleton";

interface Props {
  clusterView: ClusterProfileView;
  allClusters: ClusterProfileView[];
  topicName: string;
  workspace?: WorkspaceData;
  onUpdateWorkspace?: (next: WorkspaceData) => Promise<void> | void;
}

function humanizeConfigValue(key: string, value?: string | null): string {
  if (!value) return "—";
  const num = Number(value);
  if (Number.isNaN(num) || num < 0) return value;
  if (key.endsWith(".ms") && num >= 60_000) {
    const days = num / 86_400_000;
    if (days >= 1) return `${value} (${days.toFixed(1)}d)`;
    return `${value} (${(num / 60_000).toFixed(0)}m)`;
  }
  if (key.endsWith(".bytes") && num >= 1024 * 1024) {
    return `${value} (${(num / (1024 * 1024)).toFixed(1)} MiB)`;
  }
  return value;
}

export const TopicDetailView: React.FC<Props> = ({
  clusterView,
  allClusters,
  topicName,
  workspace,
  onUpdateWorkspace,
}) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const [subTab, setSubTab] = useState<
    "messages" | "partitions" | "configs" | "analysis" | "producers" | "danger"
  >("messages");
  const [editKey, setEditKey] = useState("");
  const [editVal, setEditVal] = useState("");
  const [newPartitions, setNewPartitions] = useState<number>(0);
  const [cloneName, setCloneName] = useState(`${topicName}-clone`);
  const [dangerAction, setDangerAction] = useState<"delete" | "purge" | "recreate" | null>(null);

  const detailsQ = useQuery({
    queryKey: ["topic-details", cluster.id, topicName],
    queryFn: () => api.getTopicDetails(cluster.id, topicName),
  });

  const analysisQ = useQuery({
    queryKey: ["topic-analysis", cluster.id, topicName],
    queryFn: () => api.analyzeTopic(cluster.id, topicName, 5000, 15000),
    enabled: subTab === "analysis",
    // Sampling 5,000 messages is expensive: only re-run on explicit "Re-run Sample".
    staleTime: Infinity,
  });

  const producersQ = useQuery({
    queryKey: ["topic-producers", cluster.id, topicName],
    queryFn: () =>
      api.describeProducers(
        cluster.id,
        topicName,
        detailsQ.data?.partitions.map((p) => p.partition) ?? [0]
      ),
    enabled: subTab === "producers" && Boolean(detailsQ.data),
  });

  const handleAlterConfig = async () => {
    if (!editKey.trim()) return;
    try {
      await api.alterTopicConfigs(cluster.id, topicName, { [editKey.trim()]: editVal });
      showToast("success", `Updated topic config '${editKey}'`);
      setEditKey("");
      setEditVal("");
      detailsQ.refetch();
    } catch (e) {
      showToast("error", "Alter config failed", extractErrorMessage(e).message);
    }
  };

  const handleDangerConfirm = async () => {
    try {
      if (dangerAction === "delete") {
        await api.deleteTopic(cluster.id, topicName);
        showToast("success", `Deleted topic '${topicName}'`);
      } else if (dangerAction === "purge") {
        const count = await api.purgeTopicRecords(cluster.id, topicName);
        showToast("success", `Purged records across ${count} partition(s)`);
      } else if (dangerAction === "recreate") {
        await api.recreateTopic(cluster.id, topicName);
        showToast("success", `Recreated topic '${topicName}'`);
      }
      detailsQ.refetch();
    } catch (e) {
      const err = extractErrorMessage(e);
      showToast("error", err.message, err.hint);
    } finally {
      setDangerAction(null);
    }
  };

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center justify-between border-b border-border px-5 py-2.5">
        <div className="flex items-center gap-3">
          <h2 className="font-mono text-sm font-semibold">{topicName}</h2>
          {detailsQ.data && (
            <span className="text-xs text-muted-foreground">
              {detailsQ.data.summary.partitionCount} parts · RF {detailsQ.data.summary.replicationFactor} · ~
              {Number(detailsQ.data.summary.estimatedMessages).toLocaleString()} msgs
            </span>
          )}
        </div>
        <div className="flex rounded-md border border-border bg-card p-0.5 text-xs">
          {(
            [
              ["messages", "Messages", <MessageSquare className="h-3 w-3" key="m" />],
              ["partitions", "Partitions", <Layers className="h-3 w-3" key="p" />],
              ["configs", "Configs", <Settings2 className="h-3 w-3" key="c" />],
              ["analysis", "Analysis", <BarChart3 className="h-3 w-3" key="a" />],
              ["producers", "Producers", <RefreshCw className="h-3 w-3" key="pr" />],
              ["danger", "Manage", <ShieldAlert className="h-3 w-3" key="d" />],
            ] as const
          ).map(([id, label, icon]) => (
            <button
              key={id}
              onClick={() => setSubTab(id)}
              className={`flex items-center gap-1.5 rounded px-2.5 py-1 ${
                subTab === id
                  ? "bg-primary text-primary-foreground"
                  : "text-muted-foreground hover:text-foreground"
              }`}
            >
              {icon} {label}
            </button>
          ))}
        </div>
      </div>

      <div className="flex-1 overflow-hidden">
        {subTab === "messages" && (
          <MessageBrowserView
            clusterView={clusterView}
            allClusters={allClusters}
            topicName={topicName}
            partitionCount={detailsQ.data?.summary.partitionCount ?? 1}
            workspace={workspace}
            onUpdateWorkspace={onUpdateWorkspace}
          />
        )}

        {subTab === "partitions" && (
          <div className="h-full overflow-y-auto p-5">
            <table className="w-full text-left text-xs">
              <thead className="border-b border-border text-muted-foreground">
                <tr>
                  <th className="py-2 pr-4">Partition</th>
                  <th className="py-2 pr-4">Leader</th>
                  <th className="py-2 pr-4">Replicas</th>
                  <th className="py-2 pr-4">ISR</th>
                  <th className="py-2 pr-4">Earliest</th>
                  <th className="py-2 pr-4">Latest</th>
                  <th className="py-2">Est. Count</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border/50 font-mono">
                {detailsQ.data?.partitions.map((p) => (
                  <tr key={p.partition} className="hover:bg-muted/30">
                    <td className="py-2 pr-4 font-semibold">{p.partition}</td>
                    <td className="py-2 pr-4">{p.leader}</td>
                    <td className="py-2 pr-4">[{p.replicas.join(", ")}]</td>
                    <td className="py-2 pr-4">
                      {p.isr.map((r) => (
                        <span key={r} className="mr-1 rounded bg-emerald-500/15 px-1.5 text-emerald-400">
                          {r}
                        </span>
                      ))}
                      {p.outOfSyncReplicas.map((r) => (
                        <span key={r} className="mr-1 rounded bg-rose-500/20 px-1.5 text-rose-400">
                          {r} (OOS)
                        </span>
                      ))}
                    </td>
                    <td className="py-2 pr-4">{p.earliestOffset}</td>
                    <td className="py-2 pr-4">{p.latestOffset}</td>
                    <td className="py-2">~{Number(p.estimatedMessages).toLocaleString()}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {subTab === "configs" && (
          <div className="h-full overflow-y-auto p-5 space-y-4 text-xs">
            {!cluster.readOnly && (
              <div className="flex items-center gap-2 rounded border border-border bg-card p-3">
                <input
                  value={editKey}
                  onChange={(e) => setEditKey(e.target.value)}
                  placeholder="retention.ms"
                  className="w-56 rounded border border-border bg-background px-2.5 py-1 font-mono"
                />
                <input
                  value={editVal}
                  onChange={(e) => setEditVal(e.target.value)}
                  placeholder="604800000"
                  className="w-48 rounded border border-border bg-background px-2.5 py-1 font-mono"
                />
                <button
                  onClick={handleAlterConfig}
                  className="rounded bg-primary px-3 py-1 font-medium text-primary-foreground"
                >
                  Save Override
                </button>
              </div>
            )}
            <table className="w-full text-left">
              <thead className="border-b border-border text-muted-foreground">
                <tr>
                  <th className="py-2 pr-4">Key</th>
                  <th className="py-2 pr-4">Value</th>
                  <th className="py-2">Source</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border/50">
                {detailsQ.data?.configs.map((c) => (
                  <tr key={c.name} className="hover:bg-muted/25">
                    <td className="py-1.5 pr-4 font-mono">{c.name}</td>
                    <td className="py-1.5 pr-4 font-mono">{humanizeConfigValue(c.name, c.value)}</td>
                    <td className="py-1.5">
                      <span
                        className={`rounded px-1.5 py-0.5 text-[10px] ${
                          c.isDefault
                            ? "bg-muted text-muted-foreground"
                            : "bg-indigo-500/20 text-indigo-300"
                        }`}
                      >
                        {c.isDefault ? "DEFAULT" : c.source}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {subTab === "analysis" && (
          <div className="h-full overflow-y-auto p-5 space-y-4 text-xs">
            <div className="flex items-center justify-between">
              <h3 className="font-semibold">Topic Payload & Partition Skew Analysis (Phase 3)</h3>
              <button
                onClick={() => analysisQ.refetch()}
                disabled={analysisQ.isFetching}
                className="flex items-center gap-1 rounded border border-border px-2.5 py-1 hover:bg-muted disabled:opacity-50"
              >
                <RefreshCw className={`h-3 w-3 ${analysisQ.isFetching ? "animate-spin" : ""}`} />
                Re-run Sample (5,000 msgs)
              </button>
            </div>
            {analysisQ.isLoading && <CardSkeletonGrid count={4} />}
            {analysisQ.data && (
              <div className="space-y-4">
                <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                  <StatBox label="Sampled" value={analysisQ.data.messagesSampled.toLocaleString()} />
                  <StatBox label="Null Key Ratio" value={`${analysisQ.data.nullKeyRatio}%`} />
                  <StatBox label="Tombstone Ratio" value={`${analysisQ.data.tombstoneRatio}%`} />
                  <StatBox
                    label="Value Size p50 / p95 / p99"
                    value={`${analysisQ.data.valueSizeStats.p50} / ${analysisQ.data.valueSizeStats.p95} / ${analysisQ.data.valueSizeStats.p99} B`}
                  />
                </div>
                <div className="rounded border border-border bg-card p-4">
                  <div className="font-semibold mb-2">Partition Distribution Skew</div>
                  <div className="space-y-1.5">
                    {analysisQ.data.partitionStats.map((ps) => (
                      <div key={ps.partition} className="flex items-center gap-3">
                        <span className="w-16 font-mono">Part {ps.partition}</span>
                        <div className="flex-1 h-2 rounded bg-muted overflow-hidden">
                          <div
                            className="h-full bg-primary"
                            style={{ width: `${Math.min(100, ps.sharePct)}%` }}
                          />
                        </div>
                        <span className="w-28 text-right font-mono text-muted-foreground">
                          {ps.messageCount} ({ps.sharePct}%)
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              </div>
            )}
          </div>
        )}

        {subTab === "producers" && (
          <div className="h-full overflow-y-auto p-5 text-xs">
            {producersQ.error && (
              <div className="rounded border border-amber-500/30 bg-amber-500/10 p-3 text-amber-300">
                DescribeProducers unavailable: {extractErrorMessage(producersQ.error).message}
              </div>
            )}
            <table className="w-full text-left">
              <thead className="border-b border-border text-muted-foreground">
                <tr>
                  <th className="py-2 pr-4">Partition</th>
                  <th className="py-2 pr-4">Producer ID</th>
                  <th className="py-2 pr-4">Epoch</th>
                  <th className="py-2 pr-4">Last Seq</th>
                  <th className="py-2">Txn Start Offset</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border/50 font-mono">
                {producersQ.data?.map((pr, idx) => (
                  <tr key={idx}>
                    <td className="py-2 pr-4">{pr.partition}</td>
                    <td className="py-2 pr-4">{pr.producerId}</td>
                    <td className="py-2 pr-4">{pr.producerEpoch}</td>
                    <td className="py-2 pr-4">{pr.lastSequence}</td>
                    <td className="py-2">{pr.currentTxnStartOffset}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}

        {subTab === "danger" && (
          <div className="h-full overflow-y-auto p-5 space-y-4 text-xs max-w-2xl">
            {cluster.readOnly && (
              <div className="rounded border border-emerald-500/40 bg-emerald-500/10 p-3 text-emerald-300">
                Read-Only Mode (Production Guard) is active. All write actions below are blocked.
              </div>
            )}

            <div className="rounded-lg border border-border bg-card p-4 space-y-2">
              <div className="font-semibold">Increase Partitions</div>
              <p className="text-muted-foreground">
                Warning: Increasing partitions changes key hashing distribution for existing keys.
              </p>
              <div className="flex gap-2">
                <input
                  type="number"
                  min={(detailsQ.data?.summary.partitionCount ?? 1) + 1}
                  value={newPartitions || (detailsQ.data?.summary.partitionCount ?? 1) + 1}
                  onChange={(e) => setNewPartitions(Number(e.target.value))}
                  className="w-32 rounded border border-border bg-background px-2.5 py-1"
                />
                <button
                  disabled={cluster.readOnly}
                  onClick={async () => {
                    try {
                      const target = newPartitions || (detailsQ.data?.summary.partitionCount ?? 1) + 1;
                      await api.increasePartitions(cluster.id, topicName, target);
                      showToast("success", `Increased partitions to ${target}`);
                      detailsQ.refetch();
                    } catch (e) {
                      showToast("error", "Increase partitions failed", extractErrorMessage(e).message);
                    }
                  }}
                  className="rounded bg-primary px-3 py-1 font-medium text-primary-foreground disabled:opacity-40"
                >
                  Apply
                </button>
              </div>
            </div>

            <div className="rounded-lg border border-border bg-card p-4 space-y-2">
              <div className="font-semibold flex items-center gap-1.5">
                <Copy className="h-3.5 w-3.5" /> Clone Topic (Config Only)
              </div>
              <div className="flex gap-2">
                <input
                  value={cloneName}
                  onChange={(e) => setCloneName(e.target.value)}
                  className="flex-1 rounded border border-border bg-background px-2.5 py-1 font-mono"
                />
                <button
                  disabled={cluster.readOnly}
                  onClick={async () => {
                    try {
                      await api.cloneTopic(cluster.id, topicName, cloneName);
                      showToast("success", `Cloned topic to '${cloneName}'`);
                    } catch (e) {
                      showToast("error", "Clone failed", extractErrorMessage(e).message);
                    }
                  }}
                  className="rounded bg-primary px-3 py-1 font-medium text-primary-foreground disabled:opacity-40"
                >
                  Clone
                </button>
              </div>
            </div>

            <div className="rounded-lg border border-rose-500/40 bg-rose-500/5 p-4 space-y-3">
              <div className="font-semibold text-rose-400 flex items-center gap-1.5">
                <Trash2 className="h-3.5 w-3.5" /> Destructive Actions (Type-to-confirm)
              </div>
              <div className="flex flex-wrap gap-2">
                <button
                  disabled={cluster.readOnly}
                  onClick={() => setDangerAction("purge")}
                  className="rounded border border-rose-500/50 px-3 py-1.5 text-rose-400 hover:bg-rose-500/15 disabled:opacity-40"
                >
                  Purge All Records (DeleteRecords)
                </button>
                <button
                  disabled={cluster.readOnly}
                  onClick={() => setDangerAction("recreate")}
                  className="rounded border border-amber-500/50 px-3 py-1.5 text-amber-400 hover:bg-amber-500/15 disabled:opacity-40"
                >
                  Recreate Topic (Wipe Compacted)
                </button>
                <button
                  disabled={cluster.readOnly}
                  onClick={() => setDangerAction("delete")}
                  className="rounded bg-rose-600 px-3 py-1.5 font-medium text-white hover:bg-rose-500 disabled:opacity-40"
                >
                  Delete Topic
                </button>
              </div>
            </div>
          </div>
        )}
      </div>

      <ConfirmDangerDialog
        open={dangerAction !== null}
        title={
          dangerAction === "delete"
            ? `Delete Topic '${topicName}'`
            : dangerAction === "purge"
            ? `Purge All Records in '${topicName}'`
            : `Recreate Topic '${topicName}'`
        }
        description="This action permanently modifies or deletes data on the Kafka cluster and cannot be undone."
        confirmTarget={topicName}
        confirmLabel={
          dangerAction === "delete"
            ? "Delete Topic"
            : dangerAction === "purge"
            ? "Purge Records"
            : "Recreate Topic"
        }
        onCancel={() => setDangerAction(null)}
        onConfirm={handleDangerConfirm}
      />
    </div>
  );
};

const StatBox: React.FC<{ label: string; value: string }> = ({ label, value }) => (
  <div className="rounded border border-border bg-card p-3">
    <div className="text-[11px] text-muted-foreground">{label}</div>
    <div className="mt-1 font-mono text-sm font-bold">{value}</div>
  </div>
);
