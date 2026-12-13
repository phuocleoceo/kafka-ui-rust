import { create } from "zustand";
import type { EnvironmentTag, KafkaMessageDto } from "@/bindings";
import type { Locale } from "@/i18n";

export type TabViewKind =
  | "overview"
  | "brokers"
  | "topics"
  | "topic_detail"
  | "consumer_groups"
  | "schemas"
  | "connect"
  | "security"
  | "ecosystem"
  | "activity"
  | "settings";

export interface AppTab {
  id: string;
  clusterId: string;
  clusterName: string;
  environment: EnvironmentTag;
  kind: TabViewKind;
  title: string;
  topicName?: string;
  initialSubTab?: string;
}

interface AppStoreState {
  tabs: AppTab[];
  activeTabId: string | null;
  activeClusterId: string | null;
  theme: "dark" | "light";
  locale: Locale;
  commandPaletteOpen: boolean;
  shortcutsOpen: boolean;
  diffMessages: [KafkaMessageDto | null, KafkaMessageDto | null];
  toast: { type: "success" | "error" | "info"; title: string; detail?: string } | null;

  openTab: (tab: Omit<AppTab, "id">) => void;
  closeTab: (id: string) => void;
  setActiveTab: (id: string) => void;
  setActiveCluster: (clusterId: string | null) => void;
  setTheme: (theme: "dark" | "light") => void;
  setLocale: (locale: Locale) => void;
  setCommandPaletteOpen: (open: boolean) => void;
  setShortcutsOpen: (open: boolean) => void;
  setDiffSlot: (slot: 0 | 1, msg: KafkaMessageDto | null) => void;
  showToast: (type: "success" | "error" | "info", title: string, detail?: string) => void;
  clearToast: () => void;
}

export const envBadgeClass: Record<EnvironmentTag, string> = {
  local: "bg-emerald-500/15 text-emerald-400 border-emerald-500/30",
  dev: "bg-sky-500/15 text-sky-400 border-sky-500/30",
  staging: "bg-amber-500/15 text-amber-400 border-amber-500/30",
  prod: "bg-rose-500/20 text-rose-400 border-rose-500/40",
};

export const envBarClass: Record<EnvironmentTag, string> = {
  local: "bg-emerald-500",
  dev: "bg-sky-500",
  staging: "bg-amber-500",
  prod: "bg-rose-500",
};

export const useAppStore = create<AppStoreState>((set) => ({
  tabs: [],
  activeTabId: null,
  activeClusterId: null,
  theme: "dark",
  locale: "en",
  commandPaletteOpen: false,
  shortcutsOpen: false,
  diffMessages: [null, null],
  toast: null,

  openTab: (tab) =>
    set((state) => {
      const existing = state.tabs.find(
        (t) =>
          t.clusterId === tab.clusterId &&
          t.kind === tab.kind &&
          t.topicName === tab.topicName
      );
      if (existing) {
        return { activeTabId: existing.id, activeClusterId: existing.clusterId };
      }
      const id = `${tab.clusterId}:${tab.kind}:${tab.topicName ?? "root"}:${Date.now()}`;
      const newTab: AppTab = { ...tab, id };
      return {
        tabs: [...state.tabs, newTab],
        activeTabId: id,
        activeClusterId: tab.clusterId,
      };
    }),

  closeTab: (id) =>
    set((state) => {
      const idx = state.tabs.findIndex((t) => t.id === id);
      if (idx === -1) return state;
      const nextTabs = state.tabs.filter((t) => t.id !== id);
      let nextActive = state.activeTabId;
      if (state.activeTabId === id) {
        nextActive = nextTabs[Math.max(0, idx - 1)]?.id ?? null;
      }
      return { tabs: nextTabs, activeTabId: nextActive };
    }),

  setActiveTab: (id) =>
    set((state) => {
      const tab = state.tabs.find((t) => t.id === id);
      return {
        activeTabId: id,
        activeClusterId: tab ? tab.clusterId : state.activeClusterId,
      };
    }),

  setActiveCluster: (clusterId) => set({ activeClusterId: clusterId }),

  setTheme: (theme) => {
    if (typeof document !== "undefined") {
      document.documentElement.classList.toggle("dark", theme === "dark");
    }
    set({ theme });
  },

  setLocale: (locale) => set({ locale }),
  setCommandPaletteOpen: (open) => set({ commandPaletteOpen: open }),
  setShortcutsOpen: (open) => set({ shortcutsOpen: open }),

  setDiffSlot: (slot, msg) =>
    set((state) => {
      const next: [KafkaMessageDto | null, KafkaMessageDto | null] = [...state.diffMessages];
      next[slot] = msg;
      return { diffMessages: next };
    }),

  showToast: (type, title, detail) => set({ toast: { type, title, detail } }),
  clearToast: () => set({ toast: null }),
}));
