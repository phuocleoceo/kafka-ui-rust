import React, { useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { Activity, Play, Terminal, Puzzle } from "lucide-react";
import {
  api,
  extractErrorMessage,
  type ClusterProfileView,
  type KsqlQueryResult,
  type MetricSeries,
} from "@/bindings";
import { useAppStore } from "@/stores/appStore";

interface Props {
  clusterView: ClusterProfileView;
}

export const EcosystemView: React.FC<Props> = ({ clusterView }) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const [subTab, setSubTab] = useState<"ksql" | "prometheus" | "wasm">("ksql");

  const [sql, setSql] = useState("SELECT * FROM ORDERS_STREAM EMIT CHANGES LIMIT 10;");
  const [ksqlResult, setKsqlResult] = useState<KsqlQueryResult | null>(null);

  const [promql, setPromql] = useState("sum(rate(kafka_server_brokertopicmetrics_messagesin_total[5m]))");
  const [metrics, setMetrics] = useState<MetricSeries[]>([]);

  const entitiesQ = useQuery({
    queryKey: ["ksql-entities", cluster.id],
    queryFn: () => api.ksqlListEntities(cluster.id),
    enabled: subTab === "ksql" && Boolean(cluster.ksqldbUrl),
    placeholderData: keepPreviousData,
  });

  const wasmQ = useQuery({
    queryKey: ["wasm-plugins"],
    queryFn: () => api.listWasmPlugins(),
    enabled: subTab === "wasm",
  });

  const runKsql = async (asStatement: boolean) => {
    try {
      if (asStatement) {
        const res = await api.ksqlExecuteStatement(cluster.id, sql);
        setKsqlResult({ columns: ["result"], rows: [[res]], rawResponse: JSON.stringify(res, null, 2) });
        entitiesQ.refetch();
      } else {
        const res = await api.ksqlExecuteQuery(cluster.id, sql);
        setKsqlResult(res);
      }
    } catch (e) {
      showToast("error", "ksqlDB execution failed", extractErrorMessage(e).message);
    }
  };

  const runPromql = async () => {
    const end = Math.floor(Date.now() / 1000);
    const start = end - 3600;
    try {
      const series = await api.prometheusQueryRange(cluster.id, promql, start, end, 60);
      setMetrics(series);
    } catch (e) {
      showToast("error", "Prometheus query failed", extractErrorMessage(e).message);
    }
  };

  return (
    <div className="flex h-full flex-col overflow-hidden text-xs">
      <div className="flex items-center gap-3 border-b border-border px-5 py-3">
        <h2 className="text-sm font-semibold">Ecosystem Extensions (Phase 3)</h2>
        <div className="flex rounded-md border border-border bg-card p-0.5">
          <button
            onClick={() => setSubTab("ksql")}
            className={`flex items-center gap-1.5 rounded px-2.5 py-1 ${
              subTab === "ksql" ? "bg-primary text-primary-foreground" : "text-muted-foreground"
            }`}
          >
            <Terminal className="h-3 w-3" /> ksqlDB Console
          </button>
          <button
            onClick={() => setSubTab("prometheus")}
            className={`flex items-center gap-1.5 rounded px-2.5 py-1 ${
              subTab === "prometheus" ? "bg-primary text-primary-foreground" : "text-muted-foreground"
            }`}
          >
            <Activity className="h-3 w-3" /> Prometheus Metrics
          </button>
          <button
            onClick={() => setSubTab("wasm")}
            className={`flex items-center gap-1.5 rounded px-2.5 py-1 ${
              subTab === "wasm" ? "bg-primary text-primary-foreground" : "text-muted-foreground"
            }`}
          >
            <Puzzle className="h-3 w-3" /> WASM SerDe Plugins
          </button>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-5 space-y-4">
        {subTab === "ksql" && (
          <>
            {!cluster.ksqldbUrl ? (
              <div className="rounded border border-border bg-card p-6 text-center text-muted-foreground">
                Configure a <strong>ksqlDB URL</strong> in Cluster Settings → Ecosystem to run pull/push queries and browse Streams & Tables.
              </div>
            ) : (
              <div className="space-y-4">
                <div className="rounded-lg border border-border bg-card p-4 space-y-2">
                  <div className="font-semibold">Streams & Tables ({entitiesQ.data?.length ?? 0})</div>
                  <div className="flex flex-wrap gap-2">
                    {entitiesQ.data?.map((e) => (
                      <span
                        key={e.name}
                        className="rounded border border-border bg-background px-2 py-1 font-mono text-[11px]"
                      >
                        <strong className="text-primary">{e.kind}</strong> {e.name} → {e.topic}
                      </span>
                    ))}
                  </div>
                </div>

                <div className="space-y-2">
                  <textarea
                    rows={5}
                    value={sql}
                    onChange={(e) => setSql(e.target.value)}
                    className="w-full rounded border border-border bg-card p-3 font-mono"
                  />
                  <div className="flex gap-2">
                    <button
                      onClick={() => runKsql(false)}
                      className="flex items-center gap-1 rounded bg-primary px-3 py-1.5 font-medium text-primary-foreground"
                    >
                      <Play className="h-3 w-3" /> Run Query
                    </button>
                    <button
                      disabled={cluster.readOnly}
                      onClick={() => runKsql(true)}
                      className="rounded border border-border px-3 py-1.5 hover:bg-muted disabled:opacity-40"
                    >
                      Execute DDL/DML Statement
                    </button>
                  </div>
                </div>

                {ksqlResult && (
                  <pre className="max-h-72 overflow-auto rounded border border-border bg-card p-3 font-mono text-[11px]">
                    {ksqlResult.rawResponse ?? JSON.stringify(ksqlResult.rows, null, 2)}
                  </pre>
                )}
              </div>
            )}
          </>
        )}

        {subTab === "prometheus" && (
          <>
            {!cluster.prometheusUrl ? (
              <div className="rounded border border-border bg-card p-6 text-center text-muted-foreground">
                Configure a <strong>Prometheus URL</strong> in Cluster Settings → Ecosystem to inspect historical broker throughput & consumer lag charts.
              </div>
            ) : (
              <div className="space-y-4">
                <div className="flex gap-2">
                  <input
                    value={promql}
                    onChange={(e) => setPromql(e.target.value)}
                    className="flex-1 rounded border border-border bg-background px-3 py-1.5 font-mono"
                  />
                  <button
                    onClick={runPromql}
                    className="rounded bg-primary px-4 py-1.5 font-medium text-primary-foreground"
                  >
                    Query (Last 1h)
                  </button>
                </div>

                <div className="space-y-3">
                  {metrics.map((series, i) => {
                    const values = series.points.map((p) => p.value);
                    const max = Math.max(...values, 1);
                    const min = Math.min(...values, 0);
                    const span = Math.max(max - min, 0.0001);
                    const path = series.points
                      .map((p, idx) => {
                        const x = (idx / Math.max(series.points.length - 1, 1)) * 560;
                        const y = 110 - ((p.value - min) / span) * 95;
                        return `${idx === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`;
                      })
                      .join(" ");
                    return (
                      <div key={i} className="rounded-lg border border-border bg-card p-4">
                        <div className="mb-2 font-mono text-[11px] text-muted-foreground">
                          {JSON.stringify(series.metric)} (min={min.toFixed(2)}, max={max.toFixed(2)})
                        </div>
                        <svg viewBox="0 0 560 120" className="h-28 w-full">
                          <path d={path} fill="none" stroke="hsl(var(--primary))" strokeWidth="2" />
                        </svg>
                      </div>
                    );
                  })}
                </div>
              </div>
            )}
          </>
        )}

        {subTab === "wasm" && (
          <div className="space-y-3">
            <p className="text-muted-foreground">
              Sandboxed WASM SerDe plugins replace Java <code>.jar</code> plugins with safe, native cross-platform serializers/deserializers.
            </p>
            {wasmQ.data?.length === 0 ? (
              <div className="rounded border border-dashed border-border p-6 text-center text-muted-foreground">
                No WASM SerDe plugins loaded. Place <code>.wasm</code> plugins in your app data directory to register custom decoders.
              </div>
            ) : (
              wasmQ.data?.map((p) => (
                <div key={p.name} className="rounded border border-border bg-card p-3">
                  <div className="font-semibold">
                    {p.name} <span className="text-muted-foreground">v{p.version}</span>
                  </div>
                  <div className="text-muted-foreground">{p.description}</div>
                </div>
              ))
            )}
          </div>
        )}
      </div>
    </div>
  );
};
