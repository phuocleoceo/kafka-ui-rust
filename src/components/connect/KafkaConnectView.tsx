import React, { useMemo, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Pause, Play, Plug, RefreshCw, RotateCcw, Square, Trash2 } from "lucide-react";
import { api, extractErrorMessage, type ClusterProfileView } from "@/bindings";
import { useAppStore } from "@/stores/appStore";

interface Props {
  clusterView: ClusterProfileView;
}

export const KafkaConnectView: React.FC<Props> = ({ clusterView }) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const [connectName, setConnectName] = useState(cluster.kafkaConnect[0]?.name ?? "");
  const [statusFilter, setStatusFilter] = useState("ALL");
  const [selectedConnector, setSelectedConnector] = useState<string | null>(null);

  const infoQ = useQuery({
    queryKey: ["connect-info", cluster.id, connectName],
    queryFn: () => api.connectGetInfo(cluster.id, connectName),
    enabled: Boolean(connectName),
  });

  const connectorsQ = useQuery({
    queryKey: ["connect-list", cluster.id, connectName],
    queryFn: () => api.connectListConnectors(cluster.id, connectName),
    // No keepPreviousData: showing another Connect cluster's connectors while loading
    // could target actions at the wrong cluster.
    enabled: Boolean(connectName),
  });

  const filtered = useMemo(
    () =>
      (connectorsQ.data ?? []).filter((c) => statusFilter === "ALL" || c.state === statusFilter),
    [connectorsQ.data, statusFilter]
  );

  const detailQ = useQuery({
    queryKey: ["connect-detail", cluster.id, connectName, selectedConnector],
    queryFn: () => api.connectGetConnector(cluster.id, connectName, selectedConnector!),
    enabled: Boolean(connectName && selectedConnector),
  });

  if (cluster.kafkaConnect.length === 0) {
    return (
      <div className="flex h-full flex-col items-center justify-center text-xs text-muted-foreground">
        <Plug className="h-8 w-8 opacity-40 mb-2" />
        No Kafka Connect cluster configured for <strong>{cluster.name}</strong>.
      </div>
    );
  }

  const runAction = async (
    name: string,
    action: string,
    opts?: { taskId?: number; includeTasks?: boolean; onlyFailed?: boolean }
  ) => {
    try {
      await api.connectAction(cluster.id, connectName, name, action, opts);
      showToast("success", `Connector '${name}': ${action} succeeded`);
      connectorsQ.refetch();
      detailQ.refetch();
    } catch (e) {
      showToast("error", `Connector ${action} failed`, extractErrorMessage(e).message);
    }
  };

  return (
    <div className="flex h-full overflow-hidden text-xs">
      <div className="flex w-80 shrink-0 flex-col border-r border-border">
        <div className="space-y-2 border-b border-border p-3">
          <div className="flex gap-2">
            <select
              value={connectName}
              onChange={(e) => {
                setConnectName(e.target.value);
                setSelectedConnector(null);
              }}
              className="flex-1 rounded border border-border bg-background px-2 py-1"
            >
              {cluster.kafkaConnect.map((kc) => (
                <option key={kc.name} value={kc.name}>
                  {kc.name}
                </option>
              ))}
            </select>
            <button
              onClick={() => connectorsQ.refetch()}
              className="rounded border border-border p-1.5 hover:bg-muted"
            >
              <RefreshCw className="h-3.5 w-3.5" />
            </button>
          </div>
          <select
            value={statusFilter}
            onChange={(e) => setStatusFilter(e.target.value)}
            className="w-full rounded border border-border bg-background px-2 py-1"
          >
            <option value="ALL">All States</option>
            <option value="RUNNING">RUNNING</option>
            <option value="PAUSED">PAUSED</option>
            <option value="STOPPED">STOPPED</option>
            <option value="FAILED">FAILED</option>
          </select>
        </div>

        <div className="flex-1 overflow-y-auto divide-y divide-border/50">
          {filtered.map((c) => (
            <div
              key={c.name}
              onClick={() => setSelectedConnector(c.name)}
              className={`cursor-pointer px-3 py-2.5 ${
                selectedConnector === c.name ? "bg-primary/15" : "hover:bg-muted/35"
              }`}
            >
              <div className="flex items-center justify-between">
                <span className="truncate font-mono font-medium">{c.name}</span>
                <span
                  className={`rounded px-1.5 py-0.5 text-[10px] font-semibold ${
                    c.state === "RUNNING"
                      ? "bg-emerald-500/15 text-emerald-400"
                      : c.state === "FAILED"
                      ? "bg-rose-500/20 text-rose-400"
                      : "bg-amber-500/15 text-amber-400"
                  }`}
                >
                  {c.state}
                </span>
              </div>
              <div className="mt-1 text-[11px] text-muted-foreground">
                {c.connectorType} · Tasks: {c.tasksRunning}/{c.tasksTotal} running
                {c.tasksFailed > 0 && <span className="text-rose-400"> ({c.tasksFailed} failed)</span>}
              </div>
            </div>
          ))}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-5 space-y-4">
        {!detailQ.data ? (
          <div className="flex h-full items-center justify-center text-muted-foreground">
            Select a connector to view sanitized config, tasks, stacktraces, and lifecycle actions.
          </div>
        ) : (
          <>
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h2 className="font-mono text-sm font-semibold">{detailQ.data.summary.name}</h2>
                <div className="text-muted-foreground">
                  {detailQ.data.summary.connectorClass} · Connect v{infoQ.data?.version ?? "?"}
                </div>
              </div>
              <div className="flex flex-wrap gap-1.5">
                <button
                  disabled={cluster.readOnly}
                  onClick={() => runAction(detailQ.data.summary.name, "pause")}
                  className="flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
                >
                  <Pause className="h-3 w-3" /> Pause
                </button>
                <button
                  disabled={cluster.readOnly}
                  onClick={() => runAction(detailQ.data.summary.name, "resume")}
                  className="flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
                >
                  <Play className="h-3 w-3" /> Resume
                </button>
                <button
                  disabled={cluster.readOnly}
                  onClick={() => runAction(detailQ.data.summary.name, "stop")}
                  className="flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
                >
                  <Square className="h-3 w-3" /> Stop
                </button>
                <button
                  disabled={cluster.readOnly}
                  onClick={() =>
                    runAction(detailQ.data.summary.name, "restart", {
                      includeTasks: true,
                      onlyFailed: false,
                    })
                  }
                  className="flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
                >
                  <RotateCcw className="h-3 w-3" /> Restart (+Tasks)
                </button>
                {infoQ.data?.supportsResetOffsets && (
                  <button
                    disabled={cluster.readOnly}
                    onClick={() => runAction(detailQ.data.summary.name, "reset_offsets")}
                    className="rounded border border-amber-500/40 px-2 py-1 text-amber-400 hover:bg-amber-500/10 disabled:opacity-40"
                  >
                    Reset Offsets (KIP-875)
                  </button>
                )}
                <button
                  disabled={cluster.readOnly}
                  onClick={() => runAction(detailQ.data.summary.name, "delete")}
                  className="rounded bg-rose-600 px-2 py-1 text-white disabled:opacity-40"
                >
                  <Trash2 className="h-3 w-3" />
                </button>
              </div>
            </div>

            <div>
              <h3 className="font-semibold mb-2">Tasks ({detailQ.data.tasks.length})</h3>
              <div className="space-y-2">
                {detailQ.data.tasks.map((t) => (
                  <div key={t.id} className="rounded border border-border bg-card p-3 space-y-2">
                    <div className="flex items-center justify-between">
                      <span className="font-mono">
                        Task #{t.id} · {t.workerId} · <strong>{t.state}</strong>
                      </span>
                      <button
                        disabled={cluster.readOnly}
                        onClick={() =>
                          runAction(detailQ.data.summary.name, "restart_task", { taskId: t.id })
                        }
                        className="rounded border border-border px-2 py-0.5 hover:bg-muted disabled:opacity-40"
                      >
                        Restart Task
                      </button>
                    </div>
                    {t.trace && (
                      <pre className="max-h-40 overflow-auto rounded bg-rose-950/40 p-2 font-mono text-[10px] text-rose-300">
                        {t.trace}
                      </pre>
                    )}
                  </div>
                ))}
              </div>
            </div>

            <div>
              <h3 className="font-semibold mb-1">Topics ({detailQ.data.topics.length})</h3>
              <div className="flex flex-wrap gap-1.5">
                {detailQ.data.topics.map((tp) => (
                  <span key={tp} className="rounded bg-muted px-2 py-0.5 font-mono">
                    {tp}
                  </span>
                ))}
              </div>
            </div>

            <div>
              <h3 className="font-semibold mb-1">Config (Sanitized)</h3>
              <pre className="max-h-80 overflow-auto rounded border border-border bg-card p-3 font-mono text-[11px]">
                {JSON.stringify(detailQ.data.config, null, 2)}
              </pre>
            </div>
          </>
        )}
      </div>
    </div>
  );
};
