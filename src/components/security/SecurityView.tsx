import React, { useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { Shield, Gauge, Sparkles } from "lucide-react";
import { api, extractErrorMessage, type AclBinding, type ClusterProfileView } from "@/bindings";
import { useAppStore } from "@/stores/appStore";

interface Props {
  clusterView: ClusterProfileView;
}

export const SecurityView: React.FC<Props> = ({ clusterView }) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const [subTab, setSubTab] = useState<"acls" | "quotas">("acls");

  // ACL Preset builder
  const [preset, setPreset] = useState<"consumer" | "producer" | "streams">("consumer");
  const [principal, setPrincipal] = useState("User:app-service");
  const [topic, setTopic] = useState("orders");
  const [group, setGroup] = useState("orders-group");
  const [appId, setAppId] = useState("orders-streams-app");
  const [generatedAcls, setGeneratedAcls] = useState<AclBinding[]>([]);
  const [csvText, setCsvText] = useState("");
  const [syncDiff, setSyncDiff] = useState<{
    toCreate: AclBinding[];
    toDelete: AclBinding[];
    unchanged: number;
  } | null>(null);

  // Client Quotas
  const quotasQ = useQuery({
    queryKey: ["quotas", cluster.id],
    queryFn: () => api.describeClientQuotas(cluster.id),
    enabled: subTab === "quotas",
    placeholderData: keepPreviousData,
  });
  const [quotaEntityType, setQuotaEntityType] = useState("client-id");
  const [quotaEntityName, setQuotaEntityName] = useState("");
  const [quotaKey, setQuotaKey] = useState("producer_byte_rate");
  const [quotaValue, setQuotaValue] = useState("1048576");

  return (
    <div className="flex h-full flex-col overflow-hidden text-xs">
      <div className="flex items-center gap-3 border-b border-border px-5 py-3">
        <h2 className="text-sm font-semibold">Security — ACLs & Client Quotas</h2>
        <div className="flex rounded-md border border-border bg-card p-0.5">
          <button
            onClick={() => setSubTab("acls")}
            className={`flex items-center gap-1.5 rounded px-2.5 py-1 ${
              subTab === "acls" ? "bg-primary text-primary-foreground" : "text-muted-foreground"
            }`}
          >
            <Shield className="h-3 w-3" /> ACL Presets & CSV Sync
          </button>
          <button
            onClick={() => setSubTab("quotas")}
            className={`flex items-center gap-1.5 rounded px-2.5 py-1 ${
              subTab === "quotas" ? "bg-primary text-primary-foreground" : "text-muted-foreground"
            }`}
          >
            <Gauge className="h-3 w-3" /> Client Quotas
          </button>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-5 space-y-5">
        {subTab === "acls" && (
          <>
            <div className="rounded-lg border border-border bg-card p-4 space-y-3">
              <div className="font-semibold flex items-center gap-1.5">
                <Sparkles className="h-3.5 w-3.5 text-primary" /> ACL Preset Generator (Consumer / Producer / Kafka Streams)
              </div>
              <div className="grid grid-cols-2 gap-3 sm:grid-cols-4">
                <select
                  value={preset}
                  onChange={(e) => setPreset(e.target.value as typeof preset)}
                  className="rounded border border-border bg-background px-2 py-1.5"
                >
                  <option value="consumer">Consumer Preset</option>
                  <option value="producer">Producer Preset</option>
                  <option value="streams">Kafka Streams App</option>
                </select>
                <input
                  value={principal}
                  onChange={(e) => setPrincipal(e.target.value)}
                  placeholder="User:alice"
                  className="rounded border border-border bg-background px-2 py-1.5 font-mono"
                />
                <input
                  value={topic}
                  onChange={(e) => setTopic(e.target.value)}
                  placeholder="Topic name"
                  className="rounded border border-border bg-background px-2 py-1.5 font-mono"
                />
                {preset === "consumer" && (
                  <input
                    value={group}
                    onChange={(e) => setGroup(e.target.value)}
                    placeholder="Consumer group"
                    className="rounded border border-border bg-background px-2 py-1.5 font-mono"
                  />
                )}
                {preset === "streams" && (
                  <input
                    value={appId}
                    onChange={(e) => setAppId(e.target.value)}
                    placeholder="application.id"
                    className="rounded border border-border bg-background px-2 py-1.5 font-mono"
                  />
                )}
              </div>
              <button
                onClick={async () => {
                  try {
                    const acls = await api.expandAclPreset({
                      preset,
                      principal,
                      host: "*",
                      topic,
                      topicPatternType: "LITERAL",
                      consumerGroup: preset === "consumer" ? group : undefined,
                      idempotent: preset === "producer",
                      applicationId: preset === "streams" ? appId : undefined,
                    });
                    setGeneratedAcls(acls);
                    const csv = await api.exportAclsCsv(acls);
                    setCsvText(csv);
                  } catch (e) {
                    showToast("error", "Preset error", extractErrorMessage(e).message);
                  }
                }}
                className="rounded bg-primary px-3 py-1.5 font-medium text-primary-foreground"
              >
                Expand Preset & Export CSV
              </button>

              {generatedAcls.length > 0 && (
                <table className="w-full text-left font-mono text-[11px]">
                  <thead className="border-b border-border text-muted-foreground">
                    <tr>
                      <th className="py-1 pr-3">Principal</th>
                      <th className="py-1 pr-3">Resource</th>
                      <th className="py-1 pr-3">Pattern</th>
                      <th className="py-1 pr-3">Operation</th>
                      <th className="py-1">Permission</th>
                    </tr>
                  </thead>
                  <tbody>
                    {generatedAcls.map((a, i) => (
                      <tr key={i} className="border-b border-border/40">
                        <td className="py-1 pr-3">{a.principal}</td>
                        <td className="py-1 pr-3">
                          {a.resourceType}:{a.resourceName}
                        </td>
                        <td className="py-1 pr-3">{a.patternType}</td>
                        <td className="py-1 pr-3">{a.operation}</td>
                        <td className="py-1 text-emerald-400">{a.permission}</td>
                      </tr>
                    ))}
                  </tbody>
                </table>
              )}
            </div>

            <div className="rounded-lg border border-border bg-card p-4 space-y-2">
              <div className="font-semibold">ACL CSV Sync Diff Preview</div>
              <textarea
                rows={5}
                value={csvText}
                onChange={(e) => setCsvText(e.target.value)}
                placeholder="Principal,ResourceType,PatternType,ResourceName,Operation,Permission,Host"
                className="w-full rounded border border-border bg-background p-2 font-mono text-[11px]"
              />
              <button
                onClick={async () => {
                  try {
                    const diff = await api.previewAclsCsvSync(generatedAcls, csvText);
                    setSyncDiff(diff);
                  } catch (e) {
                    showToast("error", "CSV parse error", extractErrorMessage(e).message);
                  }
                }}
                className="rounded border border-border px-3 py-1 hover:bg-muted"
              >
                Preview Diff
              </button>
              {syncDiff && (
                <div className="text-[11px]">
                  To create: <strong className="text-emerald-400">{syncDiff.toCreate.length}</strong> · To
                  delete: <strong className="text-rose-400">{syncDiff.toDelete.length}</strong> · Unchanged:{" "}
                  <strong>{syncDiff.unchanged}</strong>
                </div>
              )}
            </div>
          </>
        )}

        {subTab === "quotas" && (
          <div className="space-y-4">
            {!cluster.readOnly && (
              <div className="flex flex-wrap items-center gap-2 rounded-lg border border-border bg-card p-3">
                <select
                  value={quotaEntityType}
                  onChange={(e) => setQuotaEntityType(e.target.value)}
                  className="rounded border border-border bg-background px-2 py-1"
                >
                  <option value="user">user</option>
                  <option value="client-id">client-id</option>
                  <option value="ip">ip</option>
                </select>
                <input
                  value={quotaEntityName}
                  onChange={(e) => setQuotaEntityName(e.target.value)}
                  placeholder="Entity name (empty = default)"
                  className="w-44 rounded border border-border bg-background px-2 py-1 font-mono"
                />
                <select
                  value={quotaKey}
                  onChange={(e) => setQuotaKey(e.target.value)}
                  className="rounded border border-border bg-background px-2 py-1"
                >
                  <option value="producer_byte_rate">producer_byte_rate</option>
                  <option value="consumer_byte_rate">consumer_byte_rate</option>
                  <option value="request_percentage">request_percentage</option>
                  <option value="controller_mutation_rate">controller_mutation_rate</option>
                </select>
                <input
                  value={quotaValue}
                  onChange={(e) => setQuotaValue(e.target.value)}
                  className="w-28 rounded border border-border bg-background px-2 py-1 font-mono"
                />
                <button
                  onClick={async () => {
                    try {
                      await api.alterClientQuotas(
                        cluster.id,
                        [{ entityType: quotaEntityType, entityName: quotaEntityName || null }],
                        [[quotaKey, Number(quotaValue)]],
                        false
                      );
                      showToast("success", "Client quota updated");
                      quotasQ.refetch();
                    } catch (e) {
                      showToast("error", "Quota update failed", extractErrorMessage(e).message);
                    }
                  }}
                  className="rounded bg-primary px-3 py-1 font-medium text-primary-foreground"
                >
                  Set Quota
                </button>
              </div>
            )}

            {quotasQ.error && (
              <div className="rounded border border-amber-500/40 bg-amber-500/10 p-3 text-amber-300">
                DescribeClientQuotas unavailable: {extractErrorMessage(quotasQ.error).message}
              </div>
            )}

            <table className="w-full text-left">
              <thead className="border-b border-border text-muted-foreground">
                <tr>
                  <th className="py-2 pr-4">Entities</th>
                  <th className="py-2">Quota Values</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-border/50 font-mono">
                {quotasQ.data?.map((q, idx) => (
                  <tr key={idx}>
                    <td className="py-2 pr-4">
                      {q.entities.map((e) => `${e.entityType}=${e.entityName ?? "<default>"}`).join(", ")}
                    </td>
                    <td className="py-2">{JSON.stringify(q.values)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
};
