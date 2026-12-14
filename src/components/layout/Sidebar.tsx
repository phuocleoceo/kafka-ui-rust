import React, { useEffect, useState } from "react";
import {
  Activity,
  Copy,
  Database,
  FileJson,
  History,
  Lock,
  PanelLeftClose,
  PanelLeftOpen,
  Pencil,
  Plug,
  Plus,
  Server,
  Settings,
  Shield,
  Terminal,
  Trash2,
  Upload,
  Users,
} from "lucide-react";
import type { ClusterProfileView } from "@/bindings";
import {
  envBadgeClass,
  envBarClass,
  useAppStore,
  type TabViewKind,
} from "@/stores/appStore";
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
  const tabs = useAppStore((s) => s.tabs);
  const activeTabId = useAppStore((s) => s.activeTabId);
  const activeClusterId = useAppStore((s) => s.activeClusterId);
  const sidebarCollapsed = useAppStore((s) => s.sidebarCollapsed);
  const sidebarWidth = useAppStore((s) => s.sidebarWidth);
  const setActiveCluster = useAppStore((s) => s.setActiveCluster);
  const openTab = useAppStore((s) => s.openTab);
  const toggleSidebar = useAppStore((s) => s.toggleSidebar);
  const setSidebarWidth = useAppStore((s) => s.setSidebarWidth);
  const locale = useAppStore((s) => s.locale);

  const [resizing, setResizing] = useState(false);

  const activeTab = tabs.find((tb) => tb.id === activeTabId) ?? null;

  useEffect(() => {
    if (!resizing) return;

    // Update state while dragging; write localStorage once on release.
    const handleMouseMove = (e: MouseEvent) => {
      setSidebarWidth(e.clientX, { persist: false });
    };
    const handleMouseUp = () => {
      setSidebarWidth(useAppStore.getState().sidebarWidth);
      setResizing(false);
    };

    document.body.style.cursor = "col-resize";
    window.addEventListener("mousemove", handleMouseMove);
    window.addEventListener("mouseup", handleMouseUp);

    return () => {
      document.body.style.cursor = "";
      window.removeEventListener("mousemove", handleMouseMove);
      window.removeEventListener("mouseup", handleMouseUp);
    };
  }, [resizing, setSidebarWidth]);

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

  if (sidebarCollapsed) {
    return (
      <aside className="flex h-full w-12 shrink-0 flex-col items-center border-r border-border bg-card py-2 select-none">
        <button
          type="button"
          onClick={toggleSidebar}
          title={t(locale, "expandSidebar")}
          aria-label={t(locale, "expandSidebar")}
          className="rounded p-1.5 text-muted-foreground hover:bg-muted hover:text-foreground"
        >
          <PanelLeftOpen className="h-4 w-4" />
        </button>

        <button
          type="button"
          title={t(locale, "addCluster")}
          aria-label={t(locale, "addCluster")}
          onClick={onAddCluster}
          className="mt-2 rounded bg-primary/15 p-1.5 text-primary hover:bg-primary/25"
        >
          <Plus className="h-3.5 w-3.5" />
        </button>

        <div className="my-2 w-6 border-t border-border" />

        <div className="flex flex-1 flex-col items-center gap-1.5 overflow-y-auto py-1">
          {clusters.map((view) => {
            const c = view.profile;
            const isSelected = c.id === activeClusterId;
            return (
              <button
                key={c.id}
                type="button"
                title={`${c.name} (${c.environment.toUpperCase()})`}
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
                className={`relative flex h-8 w-8 items-center justify-center rounded-md border text-[11px] font-semibold uppercase transition-colors ${
                  isSelected
                    ? "border-primary/50 bg-primary/15 text-primary"
                    : "border-transparent text-muted-foreground hover:bg-muted hover:text-foreground"
                }`}
              >
                {c.name.slice(0, 2)}
                <span
                  className={`absolute bottom-0.5 right-0.5 h-1.5 w-1.5 rounded-full ${envBarClass[c.environment]}`}
                />
              </button>
            );
          })}
        </div>

        <div className="mt-auto flex flex-col items-center gap-1 border-t border-border pt-2">
          <button
            type="button"
            title={t(locale, "activityLog")}
            aria-label={t(locale, "activityLog")}
            onClick={() =>
              openTab({
                clusterId: "__global__",
                clusterName: "App",
                environment: "local",
                kind: "activity",
                title: t(locale, "activityLog"),
              })
            }
            className={`rounded p-1.5 transition-colors ${
              activeTab?.kind === "activity"
                ? "bg-primary/15 text-primary"
                : "text-muted-foreground hover:bg-muted hover:text-foreground"
            }`}
          >
            <History className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            title={t(locale, "settings")}
            aria-label={t(locale, "settings")}
            onClick={() =>
              openTab({
                clusterId: "__global__",
                clusterName: "App",
                environment: "local",
                kind: "settings",
                title: t(locale, "settings"),
              })
            }
            className={`rounded p-1.5 transition-colors ${
              activeTab?.kind === "settings"
                ? "bg-primary/15 text-primary"
                : "text-muted-foreground hover:bg-muted hover:text-foreground"
            }`}
          >
            <Settings className="h-3.5 w-3.5" />
          </button>
        </div>
      </aside>
    );
  }

  return (
    <aside
      style={{ width: `${sidebarWidth}px` }}
      className="relative flex h-full shrink-0 flex-col border-r border-border bg-card select-none"
    >
      {/* Header */}
      <div className="flex items-center justify-between border-b border-border px-3 py-2.5">
        <div className="flex items-center gap-2 font-semibold tracking-tight min-w-0">
          <div className="flex h-6 w-6 shrink-0 items-center justify-center rounded-md bg-primary text-xs font-bold text-primary-foreground">
            K
          </div>
          <span className="truncate">Kafka UI</span>
        </div>
        <div className="flex items-center gap-1 shrink-0">
          <button
            type="button"
            title={t(locale, "importClusters")}
            onClick={onImportExport}
            className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            <Upload className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            title={t(locale, "addCluster")}
            onClick={onAddCluster}
            className="rounded bg-primary/15 p-1 text-primary hover:bg-primary/25"
          >
            <Plus className="h-3.5 w-3.5" />
          </button>
          <button
            type="button"
            title={t(locale, "collapseSidebar")}
            aria-label={t(locale, "collapseSidebar")}
            onClick={toggleSidebar}
            className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            <PanelLeftClose className="h-3.5 w-3.5" />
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
              type="button"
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
                      type="button"
                      title="Edit Cluster"
                      onClick={() => onEditCluster(view)}
                      className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
                    >
                      <Pencil className="h-3 w-3" />
                    </button>
                    <button
                      type="button"
                      title="Duplicate Cluster"
                      onClick={() => onDuplicateCluster(c.id)}
                      className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
                    >
                      <Copy className="h-3 w-3" />
                    </button>
                    <button
                      type="button"
                      title="Delete Cluster"
                      onClick={() => onDeleteCluster(view)}
                      className="rounded p-1 text-muted-foreground hover:bg-rose-500/20 hover:text-rose-400"
                    >
                      <Trash2 className="h-3 w-3" />
                    </button>
                  </div>
                  <div className="space-y-0.5">
                    {navItems.map((item) => {
                      const isNavActive =
                        activeTab?.clusterId === c.id &&
                        (activeTab.kind === item.kind ||
                          (item.kind === "topics" && activeTab.kind === "topic_detail"));
                      return (
                        <button
                          key={item.kind}
                          type="button"
                          onClick={() =>
                            openTab({
                              clusterId: c.id,
                              clusterName: c.name,
                              environment: c.environment,
                              kind: item.kind,
                              title: t(locale, item.labelKey),
                            })
                          }
                          className={`flex w-full items-center gap-2 rounded px-2 py-1.5 text-left text-xs transition-colors ${
                            isNavActive
                              ? "bg-primary/15 font-medium text-primary"
                              : "text-muted-foreground hover:bg-muted hover:text-foreground"
                          }`}
                        >
                          {item.icon}
                          <span className="truncate">{t(locale, item.labelKey)}</span>
                        </button>
                      );
                    })}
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
          type="button"
          onClick={() =>
            openTab({
              clusterId: "__global__",
              clusterName: "App",
              environment: "local",
              kind: "activity",
              title: t(locale, "activityLog"),
            })
          }
          className={`flex w-full items-center gap-2 rounded px-2 py-1.5 text-xs transition-colors ${
            activeTab?.kind === "activity"
              ? "bg-primary/15 font-medium text-primary"
              : "text-muted-foreground hover:bg-muted hover:text-foreground"
          }`}
        >
          <History className="h-3.5 w-3.5" /> {t(locale, "activityLog")}
        </button>
        <button
          type="button"
          onClick={() =>
            openTab({
              clusterId: "__global__",
              clusterName: "App",
              environment: "local",
              kind: "settings",
              title: t(locale, "settings"),
            })
          }
          className={`flex w-full items-center gap-2 rounded px-2 py-1.5 text-xs transition-colors ${
            activeTab?.kind === "settings"
              ? "bg-primary/15 font-medium text-primary"
              : "text-muted-foreground hover:bg-muted hover:text-foreground"
          }`}
        >
          <Settings className="h-3.5 w-3.5" /> {t(locale, "settings")}
        </button>
      </div>

      {/* Resize handle */}
      <div
        role="separator"
        aria-orientation="vertical"
        aria-label="Resize sidebar"
        onMouseDown={(e) => {
          e.preventDefault();
          setResizing(true);
        }}
        className={`absolute inset-y-0 right-0 w-1 cursor-col-resize transition-colors hover:bg-primary/50 ${
          resizing ? "bg-primary/60" : "bg-transparent"
        }`}
      />
    </aside>
  );
};
