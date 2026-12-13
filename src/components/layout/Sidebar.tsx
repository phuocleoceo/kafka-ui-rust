import React from "react";
import {
  Activity,
  Database,
  FileJson,
  History,
  Lock,
  Pencil,
  Plug,
  Plus,
  Server,
  Settings,
  Shield,
  Terminal,
  Upload,
  Users,
  Copy,
  Trash2,
} from "lucide-react";
import type { ClusterProfileView } from "@/bindings";
import { envBadgeClass, envBarClass, useAppStore, type TabViewKind } from "@/stores/appStore";
import { t } from "@/i18n";

interface Props {
  clusters: ClusterProfileView[];
  onAddCluster: () => void;
  onEditCluster: (c: ClusterProfileView) => void;
  onDuplicateCluster: (id: string) => void;
  onDeleteCluster: (c: ClusterProfileView) => void;
  onImportExport: () => void;
}

export const Sidebar: React.FC<Props> = ({
  clusters,
  onAddCluster,
  onEditCluster,
  onDuplicateCluster,
  onDeleteCluster,
  onImportExport,
}) => {
  const activeClusterId = useAppStore((s) => s.activeClusterId);
  const setActiveCluster = useAppStore((s) => s.setActiveCluster);
  const openTab = useAppStore((s) => s.openTab);
  const locale = useAppStore((s) => s.locale);

  const navItems: { kind: TabViewKind; labelKey: string; icon: React.ReactNode }[] = [
    { kind: "overview", labelKey: "overview", icon: <Activity className="h-3.5 w-3.5" /> },
    { kind: "brokers", labelKey: "brokers", icon: <Server className="h-3.5 w-3.5" /> },
    { kind: "topics", labelKey: "topics", icon: <Database className="h-3.5 w-3.5" /> },
    { kind: "consumer_groups", labelKey: "consumerGroups", icon: <Users className="h-3.5 w-3.5" /> },
    { kind: "schemas", labelKey: "schemas", icon: <FileJson className="h-3.5 w-3.5" /> },
    { kind: "connect", labelKey: "connect", icon: <Plug className="h-3.5 w-3.5" /> },
    { kind: "security", labelKey: "security", icon: <Shield className="h-3.5 w-3.5" /> },
    { kind: "ecosystem", labelKey: "ecosystem", icon: <Terminal className="h-3.5 w-3.5" /> },
  ];

  return (
    <aside className="flex h-full w-60 shrink-0 flex-col border-r border-border bg-card select-none">
      {/* Header */}
      <div className="flex items-center justify-between border-b border-border px-3 py-2.5">
        <div className="flex items-center gap-2 font-semibold tracking-tight">
          <div className="flex h-6 w-6 items-center justify-center rounded-md bg-primary text-xs font-bold text-primary-foreground">
            K
          </div>
          <span>Kafka UI</span>
        </div>
        <div className="flex items-center gap-1">
          <button
            title={t(locale, "importClusters")}
            onClick={onImportExport}
            className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            <Upload className="h-3.5 w-3.5" />
          </button>
          <button
            title={t(locale, "addCluster")}
            onClick={onAddCluster}
            className="rounded bg-primary/15 p-1 text-primary hover:bg-primary/25"
          >
            <Plus className="h-3.5 w-3.5" />
          </button>
        </div>
      </div>

      {/* Clusters list */}
      <div className="flex-1 overflow-y-auto p-2 space-y-2">
        <div className="px-1.5 text-[10px] font-semibold uppercase tracking-wider text-muted-foreground">
          {t(locale, "clusters")} ({clusters.length})
        </div>

        {clusters.length === 0 && (
          <div className="rounded-md border border-dashed border-border p-3 text-center text-xs text-muted-foreground">
            <p>No clusters configured.</p>
            <button
              onClick={onAddCluster}
              className="mt-2 rounded bg-primary px-2.5 py-1 text-xs font-medium text-primary-foreground"
            >
              + {t(locale, "addCluster")}
            </button>
          </div>
        )}

        {clusters.map((view) => {
          const c = view.profile;
          const isSelected = c.id === activeClusterId;
          return (
            <div
              key={c.id}
              className={`rounded-md border transition-colors ${
                isSelected ? "border-primary/40 bg-background/80" : "border-transparent hover:bg-muted/40"
              }`}
            >
              <div
                onClick={() => {
                  setActiveCluster(c.id);
                  openTab({
                    clusterId: c.id,
                    clusterName: c.name,
                    environment: c.environment,
                    kind: "overview",
                    title: t(locale, "overview"),
                  });
                }}
                className="group flex cursor-pointer items-center gap-2 px-2 py-1.5"
              >
                <span className={`h-2 w-2 shrink-0 rounded-full ${envBarClass[c.environment]}`} />
                <span className="truncate text-xs font-medium flex-1">{c.name}</span>
                {c.readOnly && (
                  <span title="Read-Only Mode" className="text-emerald-400">
                    <Lock className="h-3 w-3" />
                  </span>
                )}
                <span
                  className={`rounded border px-1 text-[9px] font-semibold uppercase ${
                    envBadgeClass[c.environment]
                  }`}
                >
                  {c.environment}
                </span>
              </div>

              {isSelected && (
                <div className="border-t border-border/60 px-1.5 py-1">
                  <div className="flex items-center justify-end gap-1 pb-1">
                    <button
                      title="Edit Cluster"
                      onClick={() => onEditCluster(view)}
                      className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
                    >
                      <Pencil className="h-3 w-3" />
                    </button>
                    <button
                      title="Duplicate Cluster"
                      onClick={() => onDuplicateCluster(c.id)}
                      className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
                    >
                      <Copy className="h-3 w-3" />
                    </button>
                    <button
                      title="Delete Cluster"
                      onClick={() => onDeleteCluster(view)}
                      className="rounded p-1 text-muted-foreground hover:bg-rose-500/20 hover:text-rose-400"
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>
                  <div className="space-y-0.5">
                    {navItems.map((item) => (
                      <button
                        key={item.kind}
                        onClick={() =>
                          openTab({
                            clusterId: c.id,
                            clusterName: c.name,
                            environment: c.environment,
                            kind: item.kind,
                            title: t(locale, item.labelKey),
                          })
                        }
                        className="flex w-full items-center gap-2 rounded px-2 py-1.5 text-left text-xs text-muted-foreground hover:bg-muted hover:text-foreground"
                      >
                        {item.icon}
                        <span>{t(locale, item.labelKey)}</span>
                      </button>
                    ))}
                  </div>
                </div>
              )}
            </div>
          );
        })}
      </div>

      {/* Footer global tools */}
      <div className="border-t border-border p-2 space-y-1">
        <button
          onClick={() =>
            openTab({
              clusterId: "__global__",
              clusterName: "App",
              environment: "local",
              kind: "activity",
              title: t(locale, "activityLog"),
            })
          }
          className="flex w-full items-center gap-2 rounded px-2 py-1.5 text-xs text-muted-foreground hover:bg-muted hover:text-foreground"
        >
          <History className="h-3.5 w-3.5" /> {t(locale, "activityLog")}
        </button>
        <button
          onClick={() =>
            openTab({
              clusterId: "__global__",
              clusterName: "App",
              environment: "local",
              kind: "settings",
              title: t(locale, "settings"),
            })
          }
          className="flex w-full items-center gap-2 rounded px-2 py-1.5 text-xs text-muted-foreground hover:bg-muted hover:text-foreground"
        >
          <Settings className="h-3.5 w-3.5" /> {t(locale, "settings")}
        </button>
      </div>
    </aside>
  );
};
