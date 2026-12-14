import React, { useRef } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Database,
  RefreshCw,
  Server,
  Shield,
  XCircle,
} from "lucide-react";
import { api, extractErrorMessage, type ClusterProfileView } from "@/bindings";
import { envBadgeClass, useAppStore } from "@/stores/appStore";
import { CardSkeletonGrid } from "@/components/ui/Skeleton";

interface Props {
  clusterView: ClusterProfileView;
}

export const ClusterOverviewView: React.FC<Props> = ({ clusterView }) => {
  const cluster = clusterView.profile;
  const openTab = useAppStore((s) => s.openTab);

  // Refresh sets this flag so the single refetch bypasses the backend snapshot cache.
  const forceRefreshRef = useRef(false);
  const { data, isLoading, error, refetch, isFetching } = useQuery({
    queryKey: ["overview", cluster.id],
    queryFn: () => {
      const forceRefresh = forceRefreshRef.current;
      forceRefreshRef.current = false;
      return api.getClusterOverview(cluster.id, forceRefresh);
    },
    placeholderData: keepPreviousData,
  });

  return (
    <div className="h-full overflow-y-auto p-6 space-y-6">
      <div className="flex items-center justify-between">
        <div>
          <div className="flex items-center gap-2.5">
            <h1 className="text-lg font-semibold">{cluster.name}</h1>
            <span
              className={`rounded border px-2 py-0.5 text-[10px] font-semibold uppercase ${
                envBadgeClass[cluster.environment]
              }`}
            >
              {cluster.environment}
            </span>
            {cluster.readOnly && (
              <span className="rounded bg-emerald-500/15 px-2 py-0.5 text-[11px] font-medium text-emerald-400">
                Read-Only Guard Active
              </span>
            )}
          </div>
          <p className="mt-0.5 font-mono text-xs text-muted-foreground">
            {cluster.bootstrapServers} · {cluster.securityProtocol}
          </p>
        </div>
        <button
          onClick={() => {
            forceRefreshRef.current = true;
            void refetch();
          }}
          disabled={isFetching}
          className="flex items-center gap-1.5 rounded-md border border-border bg-card px-3 py-1.5 text-xs hover:bg-muted"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${isFetching ? "animate-spin" : ""}`} />
          Refresh Snapshot
        </button>
      </div>

      {isLoading && <CardSkeletonGrid count={4} />}

      {error && (
        <div className="rounded-lg border border-rose-500/40 bg-rose-500/10 p-4 text-xs">
          <div className="flex items-center gap-2 font-semibold text-rose-400">
            <XCircle className="h-4 w-4" /> Cluster Offline / Connection Error
          </div>
          <p className="mt-1 text-foreground">{extractErrorMessage(error).message}</p>
          {extractErrorMessage(error).hint && (
            <p className="mt-1 text-muted-foreground">Hint: {extractErrorMessage(error).hint}</p>
          )}
        </div>
      )}

      {data && (
        <>
          <div className="grid grid-cols-2 gap-4 lg:grid-cols-4">
            <KpiCard
              icon={<Activity className="h-4 w-4 text-emerald-400" />}
              label="Status & Version"
              value={data.online ? "ONLINE" : "OFFLINE"}
              sub={`Kafka ${data.kafkaVersion}`}
            />
            <KpiCard
              icon={<Server className="h-4 w-4 text-sky-400" />}
              label="Brokers"
              value={String(data.brokerCount)}
              sub={`Controller ID: ${data.controllerId ?? "—"}`}
              onClick={() =>
                openTab({
                  clusterId: cluster.id,
                  clusterName: cluster.name,
                  environment: cluster.environment,
                  kind: "brokers",
                  title: "Brokers",
                })
              }
            />
            <KpiCard
              icon={<Database className="h-4 w-4 text-indigo-400" />}
              label="Topics"
              value={String(data.topicCount)}
              sub={`+${data.internalTopicCount} internal · ${data.partitionCount} partitions`}
              onClick={() =>
                openTab({
                  clusterId: cluster.id,
                  clusterName: cluster.name,
                  environment: cluster.environment,
                  kind: "topics",
                  title: "Topics",
                })
              }
            />
            <KpiCard
              icon={
                data.underReplicatedPartitions > 0 || data.offlinePartitions > 0 ? (
                  <AlertTriangle className="h-4 w-4 text-amber-400" />
                ) : (
                  <CheckCircle2 className="h-4 w-4 text-emerald-400" />
                )
              }
              label="Partition Health"
              value={
                data.underReplicatedPartitions === 0 && data.offlinePartitions === 0
                  ? "Healthy"
                  : `${data.underReplicatedPartitions} URP / ${data.offlinePartitions} Offline`
              }
              sub={`Under MinISR: ${data.underMinIsrPartitions}`}
            />
          </div>

          <div className="rounded-lg border border-border bg-card p-4">
            <div className="flex items-center gap-2 text-xs font-semibold">
              <Shield className="h-4 w-4 text-primary" /> Detected Cluster Capabilities
            </div>
            <div className="mt-3 grid grid-cols-2 gap-2 text-xs sm:grid-cols-3">
              <FeatureBadge label="delete.topic.enable" enabled={data.features.deleteTopicEnable} />
              <FeatureBadge label="Authorizer / ACLs" enabled={data.features.hasAuthorizer} />
              <FeatureBadge
                label="IncrementalAlterConfigs"
                enabled={data.features.supportsIncrementalAlterConfigs}
              />
              <FeatureBadge label="DescribeLogDirs" enabled={data.features.supportsLogDirs} />
              <FeatureBadge label="Client Quotas" enabled={data.features.supportsQuotas} />
              <FeatureBadge label="Schema Registry" enabled={Boolean(cluster.schemaRegistry?.urls.length)} />
            </div>
          </div>
        </>
      )}
    </div>
  );
};

const KpiCard: React.FC<{
  icon: React.ReactNode;
  label: string;
  value: string;
  sub: string;
  onClick?: () => void;
}> = ({ icon, label, value, sub, onClick }) => (
  <div
    onClick={onClick}
    className={`rounded-lg border border-border bg-card p-4 ${
      onClick ? "cursor-pointer hover:border-primary/50" : ""
    }`}
  >
    <div className="flex items-center justify-between text-xs text-muted-foreground">
      <span>{label}</span>
      {icon}
    </div>
    <div className="mt-2 text-xl font-bold tracking-tight">{value}</div>
    <div className="mt-1 text-[11px] text-muted-foreground">{sub}</div>
  </div>
);

const FeatureBadge: React.FC<{ label: string; enabled: boolean }> = ({ label, enabled }) => (
  <div className="flex items-center justify-between rounded border border-border/60 bg-background/60 px-2.5 py-1.5">
    <span>{label}</span>
    <span className={enabled ? "text-emerald-400 font-medium" : "text-muted-foreground"}>
      {enabled ? "Supported" : "Unavailable"}
    </span>
  </div>
);
