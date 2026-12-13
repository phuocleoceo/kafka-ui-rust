import React from "react";
import { Command } from "cmdk";
import {
  Activity,
  Database,
  FileJson,
  HardDrive,
  Lock,
  PanelLeft,
  Plug,
  RotateCcw,
  Server,
  Settings,
  Terminal,
  Users,
  ZoomIn,
  ZoomOut,
} from "lucide-react";
import type { ClusterProfileView } from "@/bindings";
import { useAppStore, type TabViewKind } from "@/stores/appStore";
import { useEscapeKey } from "@/hooks/useModalDismiss";

interface Props {
  clusters: ClusterProfileView[];
  onOpenAddCluster: () => void;
}

export const CommandPalette: React.FC<Props> = ({ clusters, onOpenAddCluster }) => {
  const open = useAppStore((s) => s.commandPaletteOpen);
  const setOpen = useAppStore((s) => s.setCommandPaletteOpen);
  const openTab = useAppStore((s) => s.openTab);
  const activeClusterId = useAppStore((s) => s.activeClusterId);
  const setTheme = useAppStore((s) => s.setTheme);
  const theme = useAppStore((s) => s.theme);
  const uiZoom = useAppStore((s) => s.uiZoom);
  const zoomIn = useAppStore((s) => s.zoomIn);
  const zoomOut = useAppStore((s) => s.zoomOut);
  const resetZoom = useAppStore((s) => s.resetZoom);
  const toggleSidebar = useAppStore((s) => s.toggleSidebar);
  const reopenClosedTab = useAppStore((s) => s.reopenClosedTab);
  const closedTabsCount = useAppStore((s) => s.closedTabs.length);

  useEscapeKey(open, () => setOpen(false));

  if (!open) return null;

  const activeCluster = clusters.find((c) => c.profile.id === activeClusterId) ?? clusters[0];

  const navTo = (kind: TabViewKind, title: string, cluster?: ClusterProfileView) => {
    const target = cluster ?? activeCluster;
    if (!target) return;
    openTab({
      clusterId: target.profile.id,
      clusterName: target.profile.name,
      environment: target.profile.environment,
      kind,
      title,
    });
    setOpen(false);
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-start justify-center bg-black/60 pt-24 backdrop-blur-xs"
      onClick={() => setOpen(false)}
    >
      <div
        className="w-full max-w-xl overflow-hidden rounded-xl border border-border bg-card shadow-2xl"
        onClick={(e) => e.stopPropagation()}
      >
        <Command className="w-full">
          <div className="border-b border-border px-3 py-2.5">
            <Command.Input
              autoFocus
              placeholder="Jump to cluster, view, or run an action..."
              className="w-full bg-transparent text-sm outline-none placeholder:text-muted-foreground"
            />
          </div>
          <Command.List className="max-h-80 overflow-y-auto p-2 text-xs">
            <Command.Empty className="py-6 text-center text-muted-foreground">
              No matching commands.
            </Command.Empty>

            {activeCluster && (
              <Command.Group heading={`Current Cluster: ${activeCluster.profile.name}`}>
                <Command.Item
                  onSelect={() => navTo("overview", "Overview")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <Activity className="h-3.5 w-3.5 text-primary" /> Overview Dashboard
                </Command.Item>
                <Command.Item
                  onSelect={() => navTo("topics", "Topics")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <Database className="h-3.5 w-3.5 text-primary" /> Topics & Message Browser
                </Command.Item>
                <Command.Item
                  onSelect={() => navTo("brokers", "Brokers")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <Server className="h-3.5 w-3.5 text-primary" /> Brokers & Log Dirs
                </Command.Item>
                <Command.Item
                  onSelect={() => navTo("consumer_groups", "Consumer Groups")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <Users className="h-3.5 w-3.5 text-primary" /> Consumer Groups & Lag
                </Command.Item>
                <Command.Item
                  onSelect={() => navTo("schemas", "Schema Registry")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <FileJson className="h-3.5 w-3.5 text-primary" /> Schema Registry
                </Command.Item>
                <Command.Item
                  onSelect={() => navTo("connect", "Kafka Connect")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <Plug className="h-3.5 w-3.5 text-primary" /> Kafka Connect
                </Command.Item>
                <Command.Item
                  onSelect={() => navTo("security", "ACLs & Quotas")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <Lock className="h-3.5 w-3.5 text-primary" /> ACLs & Client Quotas
                </Command.Item>
                <Command.Item
                  onSelect={() => navTo("ecosystem", "ksqlDB & Metrics")}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <Terminal className="h-3.5 w-3.5 text-primary" /> ksqlDB & Prometheus Metrics
                </Command.Item>
              </Command.Group>
            )}

            <Command.Group heading="Switch Cluster">
              {clusters.map((c) => (
                <Command.Item
                  key={c.profile.id}
                  onSelect={() => navTo("overview", "Overview", c)}
                  className="flex cursor-pointer items-center justify-between rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <span className="flex items-center gap-2">
                    <HardDrive className="h-3.5 w-3.5 text-muted-foreground" />
                    {c.profile.name}
                  </span>
                  <span className="font-mono text-[10px] uppercase text-muted-foreground">
                    {c.profile.environment}
                  </span>
                </Command.Item>
              ))}
            </Command.Group>

            <Command.Group heading="Application">
              <Command.Item
                onSelect={() => {
                  setOpen(false);
                  onOpenAddCluster();
                }}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
              >
                + Add New Cluster Profile
              </Command.Item>
              <Command.Item
                onSelect={() => {
                  setTheme(theme === "dark" ? "light" : "dark", { persist: true });
                  setOpen(false);
                }}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
              >
                Toggle Theme ({theme === "dark" ? "Switch to Light" : "Switch to Dark"})
              </Command.Item>
              <Command.Item
                onSelect={() => {
                  toggleSidebar();
                  setOpen(false);
                }}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
              >
                <PanelLeft className="h-3.5 w-3.5" /> Toggle Sidebar (⌘/Ctrl + B)
              </Command.Item>
              {closedTabsCount > 0 && (
                <Command.Item
                  onSelect={() => {
                    reopenClosedTab();
                    setOpen(false);
                  }}
                  className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
                >
                  <RotateCcw className="h-3.5 w-3.5" /> Reopen Last Closed Tab (⌘/Ctrl + Shift + T)
                </Command.Item>
              )}
              <Command.Item
                onSelect={() => {
                  zoomIn();
                  setOpen(false);
                }}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
              >
                <ZoomIn className="h-3.5 w-3.5" /> Zoom In (Current: {Math.round(uiZoom * 100)}%)
              </Command.Item>
              <Command.Item
                onSelect={() => {
                  zoomOut();
                  setOpen(false);
                }}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
              >
                <ZoomOut className="h-3.5 w-3.5" /> Zoom Out (Current: {Math.round(uiZoom * 100)}%)
              </Command.Item>
              <Command.Item
                onSelect={() => {
                  resetZoom();
                  setOpen(false);
                }}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
              >
                <RotateCcw className="h-3.5 w-3.5" /> Reset Zoom to 100%
              </Command.Item>
              <Command.Item
                onSelect={() => {
                  openTab({
                    clusterId: "__global__",
                    clusterName: "App",
                    environment: "local",
                    kind: "settings",
                    title: "Settings",
                  });
                  setOpen(false);
                }}
                className="flex cursor-pointer items-center gap-2 rounded-md px-2.5 py-2 aria-selected:bg-muted"
              >
                <Settings className="h-3.5 w-3.5" /> Open Settings
              </Command.Item>
            </Command.Group>
          </Command.List>
        </Command>
      </div>
    </div>
  );
};
