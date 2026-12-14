import React, { useDeferredValue, useMemo, useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { HardDrive, RefreshCw, Server, Sliders, Activity } from "lucide-react";
import { api, extractErrorMessage, type ClusterProfileView } from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { TableSkeletonRows } from "@/components/ui/Skeleton";

interface Props {
  clusterView: ClusterProfileView;
}

export const BrokersView: React.FC<Props> = ({ clusterView }) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const [subTab, setSubTab] = useState<"brokers" | "configs" | "logdirs" | "transactions">("brokers");
  const [selectedBrokerId, setSelectedBrokerId] = useState<number | null>(null);
  const [onlyOverrides, setOnlyOverrides] = useState(false);
  const [configFilter, setConfigFilter] = useState("");
  const [editKey, setEditKey] = useState("");
  const [editVal, setEditVal] = useState("");

  const brokersQ = useQuery({
    queryKey: ["brokers", cluster.id],
    queryFn: () => api.listBrokers(cluster.id),
    placeholderData: keepPreviousData,
  });

  const activeBrokerId = selectedBrokerId ?? brokersQ.data?.[0]?.id ?? null;

  const configsQ = useQuery({
    queryKey: ["broker-configs", cluster.id, activeBrokerId],
    queryFn: () => api.describeBrokerConfigs(cluster.id, activeBrokerId!),
    enabled: subTab === "configs" && activeBrokerId !== null,
  });

  const deferredConfigFilter = useDeferredValue(configFilter);
  const visibleConfigs = useMemo(() => {
    const q = deferredConfigFilter.toLowerCase();
    return (configsQ.data ?? []).filter(
      (c) => (!onlyOverrides || !c.isDefault) && c.name.toLowerCase().includes(q)
    );
  }, [configsQ.data, onlyOverrides, deferredConfigFilter]);

  const logDirsQ = useQuery({
    queryKey: ["log-dirs", cluster.id],
    queryFn: () => api.describeLogDirs(cluster.id),
    enabled: subTab === "logdirs",
    placeholderData: keepPreviousData,
  });

  const txnsQ = useQuery({
    queryKey: ["transactions", cluster.id],
    queryFn: () => api.listTransactions(cluster.id),
    enabled: subTab === "transactions",
    placeholderData: keepPreviousData,
  });

  const handleSaveBrokerConfig = async () => {
    if (!activeBrokerId || !editKey.trim()) return;
    try {
      await api.alterBrokerConfigs(cluster.id, activeBrokerId, { [editKey.trim()]: editVal });
      showToast("success", `Updated broker #${activeBrokerId} config '${editKey}'`);
      setEditKey("");
      setEditVal("");
      configsQ.refetch();
    } catch (e) {
      showToast("error", "Failed to alter broker config", extractErrorMessage(e).message);
    }
  };

  return (
    <div className="flex h-full flex-col overflow-hidden">
      <div className="flex items-center justify-between border-b border-border px-5 py-3">
        <div className="flex items-center gap-3">
          <h2 className="text-sm font-semibold">Brokers</h2>
          <div className="flex rounded-md border border-border bg-card p-0.5 text-xs">
            {(
              [
                ["brokers", "Nodes", <Server className="h-3 w-3" key="s" />],
                ["configs", "Dynamic Configs", <Sliders className="h-3 w-3" key="c" />],
                ["logdirs", "Log Dirs", <HardDrive className="h-3 w-3" key="l" />],
                ["transactions", "Transactions", <Activity className="h-3 w-3" key="t" />],
              ] as const
            ).map(([k, lbl, icon]) => (
              <button
                key={k}
                onClick={() => setSubTab(k)}
                className={`flex items-center gap-1.5 rounded px-2.5 py-1 ${
                  subTab === k ? "bg-primary text-primary-foreground" : "text-muted-foreground hover:text-foreground"
                }`}
              >
                {icon} {lbl}
              </button>
            ))}
          </div>
        </div>
        <button
          onClick={() => brokersQ.refetch()}
          className="flex items-center gap-1 rounded border border-border px-2.5 py-1 text-xs hover:bg-muted"
        >
          <RefreshCw className="h-3 w-3" /> Refresh
        </button>
      </div>

      <div className="flex-1 overflow-y-auto p-5">
        {subTab === "brokers" && (
          <table className="w-full text-left text-xs">
            <thead className="border-b border-border text-muted-foreground">
              <tr>
                <th className="py-2 pr-4">Broker ID</th>
                <th className="py-2 pr-4">Host : Port</th>
                <th className="py-2 pr-4">Role</th>
                <th className="py-2 pr-4">Leader Partitions</th>
                <th className="py-2">Replica Partitions</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-border/50">
              {brokersQ.isLoading ? (
                <TableSkeletonRows columns={5} rows={4} />
              ) : (
                brokersQ.data?.map((b) => (
                  <tr key={b.id} className="hover:bg-muted/30">
                    <td className="py-2.5 pr-4 font-mono font-semibold">#{b.id}</td>
                    <td className="py-2.5 pr-4 font-mono">
                      {b.host}:{b.port}
                    </td>
                    <td className="py-2.5 pr-4">
                      {b.isController ? (
                        <span className="rounded bg-indigo-500/20 px-2 py-0.5 text-[10px] font-semibold text-indigo-300">
                          CONTROLLER
                        </span>
                      ) : (
                        <span className="text-muted-foreground">Broker</span>
                      )}
                    </td>
                    <td className="py-2.5 pr-4 font-mono">{b.leaderPartitions}</td>
                    <td className="py-2.5 font-mono">{b.replicaPartitions}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        )}

        {subTab === "configs" && (
          <div className="space-y-4">
            <div className="flex flex-wrap items-center gap-3 text-xs">
              <select
                value={activeBrokerId ?? ""}
                onChange={(e) => setSelectedBrokerId(Number(e.target.value))}
                className="rounded border border-border bg-background px-2.5 py-1.5"
              >
                {brokersQ.data?.map((b) => (
                  <option key={b.id} value={b.id}>
                    Broker #{b.id} ({b.host}:{b.port})
                  </option>
                ))}
              </select>
              <input
                value={configFilter}
                onChange={(e) => setConfigFilter(e.target.value)}
                placeholder="Filter config key..."
                className="w-64 rounded border border-border bg-background px-2.5 py-1.5"
              />
              <label className="flex cursor-pointer items-center gap-1.5 select-none">
                <input
                  type="checkbox"
                  checked={onlyOverrides}
                  onChange={(e) => setOnlyOverrides(e.target.checked)}
                />
                Show overridden only
              </label>
            </div>

            {!cluster.readOnly && (
              <div className="flex items-center gap-2 rounded border border-border bg-card p-3 text-xs">
                <input
                  value={editKey}
                  onChange={(e) => setEditKey(e.target.value)}
                  placeholder="config.key"
                  className="w-56 rounded border border-border bg-background px-2 py-1 font-mono"
                />
                <input
                  value={editVal}
                  onChange={(e) => setEditVal(e.target.value)}
                  placeholder="value"
                  className="w-48 rounded border border-border bg-background px-2 py-1 font-mono"
                />
                <button
                  onClick={handleSaveBrokerConfig}
                  disabled={!editKey.trim()}
                  className="rounded bg-primary px-3 py-1 font-medium text-primary-foreground disabled:opacity-40"
                >
                  Apply Dynamic Config
                </button>
              </div>
            )}

            <table className="w-full text-left text-xs">
              <thead className="border-b border-border text-muted-foreground">
                <tr>
                  <th className="py-2 pr-4">Config Key</th>
                  <th className="py-2 pr-4">Value</th>
                  <th className="py-2">Source</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border/50">
                {visibleConfigs.map((c) => (
                    <tr key={c.name} className="hover:bg-muted/25">
                      <td className="py-1.5 pr-4 font-mono">{c.name}</td>
                      <td className="py-1.5 pr-4 font-mono break-all">
                        {c.value ?? <span className="text-muted-foreground">null</span>}
                      </td>
                      <td className="py-1.5">
                        <span
                          className={`rounded px-1.5 py-0.5 text-[10px] ${
                            c.isDefault
                              ? "bg-muted text-muted-foreground"
                              : "bg-indigo-500/20 text-indigo-300"
                          }`}
                        >
                          {c.source}
                        </span>
                      </td>
                    </tr>
                  ))}
              </tbody>
            </table>
          </div>
        )}

        {subTab === "logdirs" && (
          <div className="space-y-4">
            {logDirsQ.error && (
              <div className="rounded border border-amber-500/30 bg-amber-500/10 p-3 text-xs text-amber-300">
                DescribeLogDirs unavailable: {extractErrorMessage(logDirsQ.error).message}
              </div>
            )}
            {logDirsQ.data?.map((dir, i) => (
              <div key={i} className="rounded-lg border border-border bg-card p-4 text-xs">
                <div className="flex items-center justify-between font-semibold">
                  <span>
                    Broker #{dir.brokerId} — <code className="font-mono">{dir.path}</code>
                  </span>
                  <span className="text-muted-foreground">
                    Topics: {dir.topics.length}
                  </span>
                </div>
                <div className="mt-2 grid grid-cols-2 gap-2 sm:grid-cols-3">
                  {dir.topics.slice(0, 18).map((t) => {
                    const bytes = t.partitions.reduce((acc, p) => acc + p.sizeBytes, 0);
                    return (
                      <div key={t.topic} className="rounded border border-border/50 bg-background/60 px-2.5 py-1.5">
                        <div className="truncate font-mono">{t.topic}</div>
                        <div className="text-[11px] text-muted-foreground">
                          {(bytes / (1024 * 1024)).toFixed(2)} MiB ({t.partitions.length} parts)
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            ))}
          </div>
        )}

        {subTab === "transactions" && (
          <div className="space-y-3">
            {txnsQ.error && (
              <div className="rounded border border-amber-500/30 bg-amber-500/10 p-3 text-xs text-amber-300">
                ListTransactions unavailable: {extractErrorMessage(txnsQ.error).message}
              </div>
            )}
            <table className="w-full text-left text-xs">
              <thead className="border-b border-border text-muted-foreground">
                <tr>
                  <th className="py-2 pr-4">Transactional ID</th>
                  <th className="py-2 pr-4">Producer ID</th>
                  <th className="py-2">State</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border/50">
                {txnsQ.data?.map((tx) => (
                  <tr key={tx.transactionalId}>
                    <td className="py-2 pr-4 font-mono">{tx.transactionalId}</td>
                    <td className="py-2 pr-4 font-mono">{tx.producerId}</td>
                    <td className="py-2">{tx.state}</td>
                  </tr>
                ))}
                {txnsQ.data?.length === 0 && (
                  <tr>
                    <td colSpan={3} className="py-6 text-center text-muted-foreground">
                      No active transactions detected.
                    </td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
};
