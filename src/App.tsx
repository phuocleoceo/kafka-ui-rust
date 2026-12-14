import React, { useEffect, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { useHotkeys } from "react-hotkeys-hook";
import { Database, Lock, Plus, ShieldAlert, Upload } from "lucide-react";
import {
  api,
  extractErrorMessage,
  type ClusterProfileView,
  type WorkspaceData,
} from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { t } from "@/i18n";
import { Sidebar } from "@/components/layout/Sidebar";
import { TabBar } from "@/components/layout/TabBar";
import { StatusBar } from "@/components/layout/StatusBar";
import { CommandPalette } from "@/components/layout/CommandPalette";
import { ShortcutsModal } from "@/components/layout/ShortcutsModal";
import { ConfirmDangerDialog } from "@/components/layout/ConfirmDangerDialog";
import { ToastStack } from "@/components/layout/ToastStack";
import { ClusterOverviewView } from "@/components/clusters/ClusterOverviewView";
import { ClusterFormModal } from "@/components/clusters/ClusterFormModal";
import { ImportExportModal } from "@/components/clusters/ImportExportModal";
import { BrokersView } from "@/components/brokers/BrokersView";
import { TopicsListView } from "@/components/topics/TopicsListView";
import { TopicDetailView } from "@/components/topics/TopicDetailView";
import { ConsumerGroupsView } from "@/components/consumer-groups/ConsumerGroupsView";
import { SchemaRegistryView } from "@/components/schemas/SchemaRegistryView";
import { KafkaConnectView } from "@/components/connect/KafkaConnectView";
import { SecurityView } from "@/components/security/SecurityView";
import { EcosystemView } from "@/components/ecosystem/EcosystemView";
import { ActivityLogView, SettingsView } from "@/components/settings/SettingsView";

export const App: React.FC = () => {
  const qc = useQueryClient();
  const tabs = useAppStore((s) => s.tabs);
  const activeTabId = useAppStore((s) => s.activeTabId);
  const activeClusterId = useAppStore((s) => s.activeClusterId);
  const closeTab = useAppStore((s) => s.closeTab);
  const toggleSidebar = useAppStore((s) => s.toggleSidebar);
  const reopenClosedTab = useAppStore((s) => s.reopenClosedTab);
  const setCommandPaletteOpen = useAppStore((s) => s.setCommandPaletteOpen);
  const setShortcutsOpen = useAppStore((s) => s.setShortcutsOpen);
  const showToast = useAppStore((s) => s.showToast);
  const locale = useAppStore((s) => s.locale);

  const [clusterModalOpen, setClusterModalOpen] = useState(false);
  const [editingCluster, setEditingCluster] = useState<ClusterProfileView | null>(null);
  const [importModalOpen, setImportModalOpen] = useState(false);
  const [deleteClusterTarget, setDeleteClusterTarget] = useState<ClusterProfileView | null>(null);
  const [lockingProd, setLockingProd] = useState(false);

  const clustersQ = useQuery({
    queryKey: ["clusters"],
    queryFn: () => api.listClusters(),
    retry: false,
  });

  const pathsQ = useQuery({
    queryKey: ["app-paths"],
    queryFn: () => api.getAppPathsInfo(),
    retry: false,
  });

  const workspaceQ = useQuery({
    queryKey: ["workspace"],
    queryFn: () => api.getWorkspaceData(),
    retry: false,
  });

  const clusters = clustersQ.data ?? [];
  const activeTab = tabs.find((tb) => tb.id === activeTabId) ?? null;
  const activeCluster = clusters.find((c) => c.profile.id === (activeTab?.clusterId ?? activeClusterId));

  // Global desktop hotkeys
  useHotkeys("meta+k, ctrl+k", (e) => {
    e.preventDefault();
    setCommandPaletteOpen(true);
  });
  useHotkeys("meta+w, ctrl+w", (e) => {
    if (activeTabId) {
      e.preventDefault();
      closeTab(activeTabId);
    }
  });
  useHotkeys("meta+b, ctrl+b", (e) => {
    e.preventDefault();
    toggleSidebar();
  });
  useHotkeys("meta+shift+t, ctrl+shift+t", (e) => {
    e.preventDefault();
    reopenClosedTab();
  });
  useHotkeys("shift+/", () => setShortcutsOpen(true));

  // Global UI zoom hotkeys (Cmd/Ctrl + =/+, -, 0), Cmd/Ctrl + 1..9 tab switching, and Cmd/Ctrl + wheel
  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if (!(e.metaKey || e.ctrlKey) || e.altKey) return;
      if (e.key === "=" || e.key === "+" || e.code === "NumpadAdd") {
        e.preventDefault();
        useAppStore.getState().zoomIn();
      } else if (e.key === "-" || e.key === "_" || e.code === "NumpadSubtract") {
        e.preventDefault();
        useAppStore.getState().zoomOut();
      } else if (!e.shiftKey && (e.key === "0" || e.code === "Numpad0")) {
        e.preventDefault();
        useAppStore.getState().resetZoom();
      } else if (!e.shiftKey && e.key >= "1" && e.key <= "9") {
        const currentTabs = useAppStore.getState().tabs;
        if (currentTabs.length === 0) return;
        e.preventDefault();
        const digit = Number(e.key);
        const target =
          digit === 9 ? currentTabs[currentTabs.length - 1] : currentTabs[digit - 1];
        if (target) {
          useAppStore.getState().setActiveTab(target.id);
        }
      }
    };

    let lastWheelZoomAt = 0;
    const onWheel = (e: WheelEvent) => {
      if (!(e.metaKey || e.ctrlKey)) return;
      e.preventDefault();
      const now = Date.now();
      if (now - lastWheelZoomAt < 80 || Math.abs(e.deltaY) < 2) return;
      lastWheelZoomAt = now;
      if (e.deltaY < 0) {
        useAppStore.getState().zoomIn();
      } else if (e.deltaY > 0) {
        useAppStore.getState().zoomOut();
      }
    };

    window.addEventListener("keydown", onKeyDown);
    window.addEventListener("wheel", onWheel, { passive: false });
    return () => {
      window.removeEventListener("keydown", onKeyDown);
      window.removeEventListener("wheel", onWheel);
    };
  }, []);

  // Hydrate persisted theme, locale, and UI zoom on startup
  useEffect(() => {
    const initialZoom = useAppStore.getState().uiZoom;
    useAppStore.getState().setUiZoom(initialZoom, { persist: false });

    api
      .getAppSettings()
      .then((loaded) => {
        const store = useAppStore.getState();
        if (loaded.theme === "dark" || loaded.theme === "light") {
          store.setTheme(loaded.theme);
        }
        if (loaded.locale === "en" || loaded.locale === "vi") {
          store.setLocale(loaded.locale);
        }
        if (typeof loaded.uiZoom === "number") {
          store.setUiZoom(loaded.uiZoom, { persist: false });
        }
      })
      .catch(() => {});
  }, []);

  const refreshClusters = () => qc.invalidateQueries({ queryKey: ["clusters"] });

  const handleUpdateWorkspace = async (next: WorkspaceData) => {
    await api.saveWorkspaceData(next);
    qc.invalidateQueries({ queryKey: ["workspace"] });
  };

  const handleEnableProdReadOnly = async () => {
    if (!activeCluster || lockingProd) return;
    setLockingProd(true);
    try {
      await api.saveCluster({
        profile: { ...activeCluster.profile, readOnly: true },
      });
      await refreshClusters();
      showToast("success", t(locale, "enabledReadOnlyToast"), activeCluster.profile.name);
    } catch (e) {
      showToast("error", "Failed to enable Read-Only", extractErrorMessage(e).message);
    } finally {
      setLockingProd(false);
    }
  };

  const renderActiveContent = () => {
    if (!activeTab) {
      return (
        <div className="flex h-full flex-col items-center justify-center p-8 text-center">
          <div className="rounded-2xl bg-primary/10 p-4 text-primary mb-4">
            <Database className="h-10 w-10" />
          </div>
          <h1 className="text-lg font-semibold">Kafka UI Desktop</h1>
          <p className="mt-1 max-w-md text-xs text-muted-foreground">
            {t(locale, "noClusterSelected")}. Native Rust + Tauri v2 — zero JVM, zero Docker overhead, Read-Only Production Guard enabled by default for Prod.
          </p>
          <div className="mt-5 flex gap-2.5 text-xs">
            <button
              onClick={() => {
                setEditingCluster(null);
                setClusterModalOpen(true);
              }}
              className="flex items-center gap-1.5 rounded-md bg-primary px-4 py-2 font-medium text-primary-foreground"
            >
              <Plus className="h-4 w-4" /> {t(locale, "addCluster")}
            </button>
            <button
              onClick={() => setImportModalOpen(true)}
              className="flex items-center gap-1.5 rounded-md border border-border bg-card px-4 py-2 hover:bg-muted"
            >
              <Upload className="h-4 w-4" /> Import YAML / CLI Properties
            </button>
          </div>
        </div>
      );
    }

    if (activeTab.kind === "settings") {
      return <SettingsView pathsInfo={pathsQ.data} />;
    }
    if (activeTab.kind === "activity") {
      return <ActivityLogView />;
    }

    const tabCluster = clusters.find((c) => c.profile.id === activeTab.clusterId);
    if (!tabCluster) {
      return (
        <div className="p-8 text-xs text-muted-foreground">
          Cluster not found. It may have been deleted.
        </div>
      );
    }

    switch (activeTab.kind) {
      case "overview":
        return <ClusterOverviewView clusterView={tabCluster} />;
      case "brokers":
        return <BrokersView clusterView={tabCluster} />;
      case "topics":
        return (
          <TopicsListView
            clusterView={tabCluster}
            workspace={workspaceQ.data}
            onUpdateWorkspace={handleUpdateWorkspace}
          />
        );
      case "topic_detail":
        return (
          <TopicDetailView
            clusterView={tabCluster}
            allClusters={clusters}
            topicName={activeTab.topicName ?? ""}
            workspace={workspaceQ.data}
            onUpdateWorkspace={handleUpdateWorkspace}
          />
        );
      case "consumer_groups":
        return <ConsumerGroupsView clusterView={tabCluster} />;
      case "schemas":
        return <SchemaRegistryView clusterView={tabCluster} />;
      case "connect":
        return <KafkaConnectView clusterView={tabCluster} />;
      case "security":
        return <SecurityView clusterView={tabCluster} />;
      case "ecosystem":
        return <EcosystemView clusterView={tabCluster} />;
      default:
        return null;
    }
  };

  return (
    <div className="flex h-screen w-screen flex-col overflow-hidden bg-background text-foreground">
      <div className="flex flex-1 overflow-hidden">
        <Sidebar
          clusters={clusters}
          onAddCluster={() => {
            setEditingCluster(null);
            setClusterModalOpen(true);
          }}
          onEditCluster={(c) => {
            setEditingCluster(c);
            setClusterModalOpen(true);
          }}
          onDuplicateCluster={async (id) => {
            try {
              await api.duplicateCluster(id);
              showToast("success", "Cluster duplicated");
              refreshClusters();
            } catch (e) {
              showToast("error", "Duplicate failed", extractErrorMessage(e).message);
            }
          }}
          onDeleteCluster={(c) => setDeleteClusterTarget(c)}
          onImportExport={() => setImportModalOpen(true)}
        />

        <main className="flex flex-1 flex-col overflow-hidden">
          <TabBar />
          {activeTab &&
            activeTab.clusterId !== "__global__" &&
            activeCluster &&
            activeCluster.profile.environment === "prod" &&
            !activeCluster.profile.readOnly && (
              <div className="flex flex-wrap items-center justify-between gap-2 border-b border-rose-500/40 bg-rose-500/15 px-4 py-1.5 text-[11px] text-rose-700 dark:text-rose-200">
                <div className="flex items-center gap-2">
                  <ShieldAlert className="h-3.5 w-3.5 shrink-0 text-rose-500 dark:text-rose-400" />
                  <span>
                    <strong className="text-rose-800 dark:text-rose-300">
                      {t(locale, "prodWritableWarning")} {activeCluster.profile.name}
                    </strong>{" "}
                    — {t(locale, "prodWritableHint")}
                  </span>
                </div>
                <button
                  type="button"
                  disabled={lockingProd}
                  onClick={handleEnableProdReadOnly}
                  className="flex items-center gap-1 rounded border border-rose-400/50 bg-rose-600/80 px-2 py-0.5 text-[11px] font-medium text-white hover:bg-rose-600 disabled:opacity-50"
                >
                  <Lock className="h-3 w-3" /> {t(locale, "enableReadOnly")}
                </button>
              </div>
            )}
          {/* Keyed by tab id: switching between two tabs of the same kind (e.g. two topics) must
              remount the view so per-tab state and running streams don't leak across tabs. */}
          <div key={activeTab?.id ?? "__none__"} className="flex-1 overflow-hidden">
            {renderActiveContent()}
          </div>
        </main>
      </div>

      <StatusBar activeCluster={activeCluster} pathsInfo={pathsQ.data} />

      <CommandPalette
        clusters={clusters}
        onOpenAddCluster={() => {
          setEditingCluster(null);
          setClusterModalOpen(true);
        }}
      />
      <ShortcutsModal />

      {clusterModalOpen && (
        <ClusterFormModal
          open={clusterModalOpen}
          editing={editingCluster}
          onClose={() => setClusterModalOpen(false)}
          onSaved={refreshClusters}
        />
      )}

      <ImportExportModal
        open={importModalOpen}
        onClose={() => setImportModalOpen(false)}
        onImported={refreshClusters}
      />

      <ConfirmDangerDialog
        open={deleteClusterTarget !== null}
        title={`Remove Cluster Profile '${deleteClusterTarget?.profile.name ?? ""}'`}
        description="Removes this connection profile and deletes its saved secrets from OS Keychain. Does NOT affect the Kafka cluster itself."
        confirmTarget={deleteClusterTarget?.profile.name ?? ""}
        confirmLabel="Remove Profile"
        onCancel={() => setDeleteClusterTarget(null)}
        onConfirm={async () => {
          if (!deleteClusterTarget) return;
          await api.deleteCluster(deleteClusterTarget.profile.id);
          showToast("success", `Removed cluster '${deleteClusterTarget.profile.name}'`);
          setDeleteClusterTarget(null);
          refreshClusters();
        }}
      />

      <ToastStack />
    </div>
  );
};

export default App;
