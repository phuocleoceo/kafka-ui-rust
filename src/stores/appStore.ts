import { create } from "zustand";
import {
  api,
  applyWebviewZoom,
  isTauriRuntime,
  type EnvironmentTag,
  type KafkaMessageDto,
} from "@/bindings";
import type { Locale } from "@/i18n";

export const MIN_UI_ZOOM = 0.7;
export const MAX_UI_ZOOM = 2.0;
export const UI_ZOOM_STEP = 0.1;
export const DEFAULT_UI_ZOOM = 1.0;

export const MIN_SIDEBAR_WIDTH = 190;
export const MAX_SIDEBAR_WIDTH = 420;
export const DEFAULT_SIDEBAR_WIDTH = 240;

const ZOOM_STORAGE_KEY = "kafka-ui.uiZoom";
const TABS_STORAGE_KEY = "kafka-ui.openTabs";
const SIDEBAR_STORAGE_KEY = "kafka-ui.sidebar";
const MAX_CLOSED_TABS = 20;
const MAX_TOASTS = 4;

let zoomPersistTimer: ReturnType<typeof setTimeout> | null = null;
let toastSeq = 0;

export function clampUiZoom(value: number): number {
  if (!Number.isFinite(value)) return DEFAULT_UI_ZOOM;
  const clamped = Math.min(MAX_UI_ZOOM, Math.max(MIN_UI_ZOOM, value));
  return Math.round(clamped * 100) / 100;
}

export function clampSidebarWidth(value: number): number {
  if (!Number.isFinite(value)) return DEFAULT_SIDEBAR_WIDTH;
  return Math.round(Math.min(MAX_SIDEBAR_WIDTH, Math.max(MIN_SIDEBAR_WIDTH, value)));
}

function readStoredZoom(): number {
  if (typeof window === "undefined") return DEFAULT_UI_ZOOM;
  try {
    const raw = window.localStorage.getItem(ZOOM_STORAGE_KEY);
    if (raw) return clampUiZoom(Number(raw));
  } catch {
    // Ignore localStorage access failures
  }
  return DEFAULT_UI_ZOOM;
}

function writeStoredZoom(zoom: number): void {
  if (typeof window === "undefined") return;
  try {
    window.localStorage.setItem(ZOOM_STORAGE_KEY, String(zoom));
  } catch {
    // Ignore localStorage access failures
  }
}

function persistZoomToSettings(zoom: number): void {
  if (!isTauriRuntime()) return;
  if (zoomPersistTimer !== null) {
    clearTimeout(zoomPersistTimer);
  }
  zoomPersistTimer = setTimeout(() => {
    zoomPersistTimer = null;
    api
      .getAppSettings()
      .then((current) => {
        if (Math.abs((current.uiZoom ?? DEFAULT_UI_ZOOM) - zoom) < 0.001) return;
        return api.saveAppSettings({ ...current, uiZoom: zoom });
      })
      .catch(() => {});
  }, 400);
}

function persistAppPreference(patch: { theme?: "dark" | "light"; locale?: Locale }): void {
  if (!isTauriRuntime()) return;
  api
    .getAppSettings()
    .then((current) => api.saveAppSettings({ ...current, ...patch }))
    .catch(() => {});
}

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
  pinned?: boolean;
}

export interface ToastItem {
  id: string;
  type: "success" | "error" | "info";
  title: string;
  detail?: string;
  createdAt: number;
}

function readStoredTabs(): { tabs: AppTab[]; activeTabId: string | null; activeClusterId: string | null } {
  if (typeof window === "undefined") {
    return { tabs: [], activeTabId: null, activeClusterId: null };
  }
  try {
    const raw = window.localStorage.getItem(TABS_STORAGE_KEY);
    if (!raw) return { tabs: [], activeTabId: null, activeClusterId: null };
    const parsed = JSON.parse(raw) as { tabs?: unknown; activeTabId?: unknown };
    if (!Array.isArray(parsed.tabs)) {
      return { tabs: [], activeTabId: null, activeClusterId: null };
    }
    const validTabs = parsed.tabs.filter(
      (item): item is AppTab =>
        typeof item === "object" &&
        item !== null &&
        typeof (item as AppTab).id === "string" &&
        typeof (item as AppTab).clusterId === "string" &&
        typeof (item as AppTab).clusterName === "string" &&
        typeof (item as AppTab).kind === "string" &&
        typeof (item as AppTab).title === "string"
    );
    const activeTabId =
      typeof parsed.activeTabId === "string" && validTabs.some((tb) => tb.id === parsed.activeTabId)
        ? parsed.activeTabId
        : (validTabs[0]?.id ?? null);
    const activeTab = validTabs.find((tb) => tb.id === activeTabId) ?? null;
    return {
      tabs: validTabs,
      activeTabId,
      activeClusterId: activeTab && activeTab.clusterId !== "__global__" ? activeTab.clusterId : null,
    };
  } catch {
    return { tabs: [], activeTabId: null, activeClusterId: null };
  }
}

function writeStoredTabs(tabs: AppTab[], activeTabId: string | null): void {
  if (typeof window === "undefined") return;
  try {
    window.localStorage.setItem(TABS_STORAGE_KEY, JSON.stringify({ tabs, activeTabId }));
  } catch {
    // Ignore localStorage access failures
  }
}

function readStoredSidebar(): { collapsed: boolean; width: number } {
  if (typeof window === "undefined") {
    return { collapsed: false, width: DEFAULT_SIDEBAR_WIDTH };
  }
  try {
    const raw = window.localStorage.getItem(SIDEBAR_STORAGE_KEY);
    if (!raw) return { collapsed: false, width: DEFAULT_SIDEBAR_WIDTH };
    const parsed = JSON.parse(raw) as { collapsed?: unknown; width?: unknown };
    return {
      collapsed: typeof parsed.collapsed === "boolean" ? parsed.collapsed : false,
      width: typeof parsed.width === "number" ? clampSidebarWidth(parsed.width) : DEFAULT_SIDEBAR_WIDTH,
    };
  } catch {
    return { collapsed: false, width: DEFAULT_SIDEBAR_WIDTH };
  }
}

function writeStoredSidebar(collapsed: boolean, width: number): void {
  if (typeof window === "undefined") return;
  try {
    window.localStorage.setItem(SIDEBAR_STORAGE_KEY, JSON.stringify({ collapsed, width }));
  } catch {
    // Ignore localStorage access failures
  }
}

function appendClosedTabs(existing: AppTab[], closed: AppTab[]): AppTab[] {
  if (closed.length === 0) return existing;
  const normalized = closed.map((tb) => ({ ...tb, pinned: false }));
  const filteredExisting = existing.filter(
    (e) =>
      !normalized.some(
        (c) => c.clusterId === e.clusterId && c.kind === e.kind && c.topicName === e.topicName
      )
  );
  return [...normalized, ...filteredExisting].slice(0, MAX_CLOSED_TABS);
}

interface AppStoreState {
  tabs: AppTab[];
  closedTabs: AppTab[];
  activeTabId: string | null;
  activeClusterId: string | null;
  sidebarCollapsed: boolean;
  sidebarWidth: number;
  theme: "dark" | "light";
  locale: Locale;
  uiZoom: number;
  commandPaletteOpen: boolean;
  shortcutsOpen: boolean;
  diffMessages: [KafkaMessageDto | null, KafkaMessageDto | null];
  toasts: ToastItem[];
  toast: ToastItem | null;

  openTab: (tab: Omit<AppTab, "id">) => void;
  closeTab: (id: string) => void;
  closeOtherTabs: (id: string) => void;
  closeTabsToLeft: (id: string) => void;
  closeTabsToRight: (id: string) => void;
  closeClusterTabs: (clusterId: string) => void;
  closeAllTabs: () => void;
  togglePinTab: (id: string) => void;
  reorderTabs: (fromId: string, toId: string) => void;
  reopenClosedTab: () => void;
  setActiveTab: (id: string) => void;
  setActiveCluster: (clusterId: string | null) => void;
  toggleSidebar: () => void;
  setSidebarCollapsed: (collapsed: boolean) => void;
  /** `persist: false` updates state only (used while dragging); persist on drag end. */
  setSidebarWidth: (width: number, opts?: { persist?: boolean }) => void;
  setTheme: (theme: "dark" | "light", opts?: { persist?: boolean }) => void;
  setLocale: (locale: Locale, opts?: { persist?: boolean }) => void;
  setUiZoom: (zoom: number, opts?: { persist?: boolean }) => void;
  zoomIn: () => void;
  zoomOut: () => void;
  resetZoom: () => void;
  setCommandPaletteOpen: (open: boolean) => void;
  setShortcutsOpen: (open: boolean) => void;
  setDiffSlot: (slot: 0 | 1, msg: KafkaMessageDto | null) => void;
  showToast: (type: "success" | "error" | "info", title: string, detail?: string) => void;
  dismissToast: (id: string) => void;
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

const initialTabsState = readStoredTabs();
const initialSidebarState = readStoredSidebar();

export const useAppStore = create<AppStoreState>((set, get) => ({
  tabs: initialTabsState.tabs,
  closedTabs: [],
  activeTabId: initialTabsState.activeTabId,
  activeClusterId: initialTabsState.activeClusterId,
  sidebarCollapsed: initialSidebarState.collapsed,
  sidebarWidth: initialSidebarState.width,
  theme: "dark",
  locale: "en",
  uiZoom: readStoredZoom(),
  commandPaletteOpen: false,
  shortcutsOpen: false,
  diffMessages: [null, null],
  toasts: [],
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
        writeStoredTabs(state.tabs, existing.id);
        return {
          activeTabId: existing.id,
          activeClusterId: existing.clusterId === "__global__" ? state.activeClusterId : existing.clusterId,
        };
      }
      const id = `${tab.clusterId}:${tab.kind}:${tab.topicName ?? "root"}:${Date.now()}`;
      const newTab: AppTab = { ...tab, id };
      const nextTabs = tab.pinned
        ? [
            ...state.tabs.filter((tb) => tb.pinned),
            newTab,
            ...state.tabs.filter((tb) => !tb.pinned),
          ]
        : [...state.tabs, newTab];
      writeStoredTabs(nextTabs, id);
      return {
        tabs: nextTabs,
        activeTabId: id,
        activeClusterId: tab.clusterId === "__global__" ? state.activeClusterId : tab.clusterId,
      };
    }),

  closeTab: (id) =>
    set((state) => {
      const idx = state.tabs.findIndex((t) => t.id === id);
      if (idx === -1) return state;
      const removed = state.tabs[idx];
      const nextTabs = state.tabs.filter((t) => t.id !== id);
      let nextActive = state.activeTabId;
      let nextClusterId = state.activeClusterId;
      if (state.activeTabId === id) {
        const fallback = nextTabs[Math.max(0, idx - 1)] ?? null;
        nextActive = fallback?.id ?? null;
        if (fallback && fallback.clusterId !== "__global__") {
          nextClusterId = fallback.clusterId;
        }
      }
      writeStoredTabs(nextTabs, nextActive);
      return {
        tabs: nextTabs,
        closedTabs: appendClosedTabs(state.closedTabs, [removed]),
        activeTabId: nextActive,
        activeClusterId: nextClusterId,
      };
    }),

  closeOtherTabs: (id) =>
    set((state) => {
      const target = state.tabs.find((t) => t.id === id);
      if (!target) return state;
      const closed = state.tabs.filter((t) => t.id !== id && !t.pinned);
      if (closed.length === 0) return state;
      const nextTabs = state.tabs.filter((t) => t.id === id || Boolean(t.pinned));
      const activeStillOpen = nextTabs.some((t) => t.id === state.activeTabId);
      const nextActive = activeStillOpen ? state.activeTabId : target.id;
      const nextClusterId = activeStillOpen
        ? state.activeClusterId
        : target.clusterId === "__global__"
        ? state.activeClusterId
        : target.clusterId;
      writeStoredTabs(nextTabs, nextActive);
      return {
        tabs: nextTabs,
        closedTabs: appendClosedTabs(state.closedTabs, closed),
        activeTabId: nextActive,
        activeClusterId: nextClusterId,
      };
    }),

  closeTabsToLeft: (id) =>
    set((state) => {
      const idx = state.tabs.findIndex((t) => t.id === id);
      if (idx <= 0) return state;
      const closed = state.tabs.slice(0, idx).filter((t) => !t.pinned);
      if (closed.length === 0) return state;
      const nextTabs = [
        ...state.tabs.slice(0, idx).filter((t) => Boolean(t.pinned)),
        ...state.tabs.slice(idx),
      ];
      const activeStillOpen = nextTabs.some((t) => t.id === state.activeTabId);
      const target = state.tabs[idx];
      const nextActive = activeStillOpen ? state.activeTabId : target.id;
      const nextClusterId = activeStillOpen
        ? state.activeClusterId
        : target.clusterId === "__global__"
        ? state.activeClusterId
        : target.clusterId;
      writeStoredTabs(nextTabs, nextActive);
      return {
        tabs: nextTabs,
        closedTabs: appendClosedTabs(state.closedTabs, closed),
        activeTabId: nextActive,
        activeClusterId: nextClusterId,
      };
    }),

  closeTabsToRight: (id) =>
    set((state) => {
      const idx = state.tabs.findIndex((t) => t.id === id);
      if (idx === -1 || idx >= state.tabs.length - 1) return state;
      const closed = state.tabs.slice(idx + 1).filter((t) => !t.pinned);
      if (closed.length === 0) return state;
      const nextTabs = [
        ...state.tabs.slice(0, idx + 1),
        ...state.tabs.slice(idx + 1).filter((t) => Boolean(t.pinned)),
      ];
      const activeStillOpen = nextTabs.some((t) => t.id === state.activeTabId);
      const target = state.tabs[idx];
      const nextActive = activeStillOpen ? state.activeTabId : target.id;
      const nextClusterId = activeStillOpen
        ? state.activeClusterId
        : target.clusterId === "__global__"
        ? state.activeClusterId
        : target.clusterId;
      writeStoredTabs(nextTabs, nextActive);
      return {
        tabs: nextTabs,
        closedTabs: appendClosedTabs(state.closedTabs, closed),
        activeTabId: nextActive,
        activeClusterId: nextClusterId,
      };
    }),

  closeClusterTabs: (clusterId) =>
    set((state) => {
      const closed = state.tabs.filter((t) => t.clusterId === clusterId && !t.pinned);
      if (closed.length === 0) return state;
      const nextTabs = state.tabs.filter((t) => t.clusterId !== clusterId || Boolean(t.pinned));
      const activeStillOpen = nextTabs.some((t) => t.id === state.activeTabId);
      if (activeStillOpen) {
        writeStoredTabs(nextTabs, state.activeTabId);
        return {
          tabs: nextTabs,
          closedTabs: appendClosedTabs(state.closedTabs, closed),
        };
      }
      const prevIdx = state.tabs.findIndex((t) => t.id === state.activeTabId);
      const fallback = nextTabs[Math.min(Math.max(0, prevIdx), nextTabs.length - 1)] ?? null;
      const nextActive = fallback?.id ?? null;
      writeStoredTabs(nextTabs, nextActive);
      return {
        tabs: nextTabs,
        closedTabs: appendClosedTabs(state.closedTabs, closed),
        activeTabId: nextActive,
        activeClusterId:
          fallback && fallback.clusterId !== "__global__"
            ? fallback.clusterId
            : state.activeClusterId,
      };
    }),

  closeAllTabs: () =>
    set((state) => {
      const closed = state.tabs.filter((t) => !t.pinned);
      if (closed.length === 0) return state;
      const nextTabs = state.tabs.filter((t) => Boolean(t.pinned));
      const activeStillOpen = nextTabs.some((t) => t.id === state.activeTabId);
      const nextActive = activeStillOpen ? state.activeTabId : (nextTabs[0]?.id ?? null);
      writeStoredTabs(nextTabs, nextActive);
      return {
        tabs: nextTabs,
        closedTabs: appendClosedTabs(state.closedTabs, closed),
        activeTabId: nextActive,
      };
    }),

  togglePinTab: (id) =>
    set((state) => {
      const idx = state.tabs.findIndex((t) => t.id === id);
      if (idx === -1) return state;
      const updated = { ...state.tabs[idx], pinned: !state.tabs[idx].pinned };
      const remaining = state.tabs.filter((t) => t.id !== id);
      const pinnedList = remaining.filter((t) => Boolean(t.pinned));
      const unpinnedList = remaining.filter((t) => !t.pinned);
      const nextTabs = [...pinnedList, updated, ...unpinnedList];
      writeStoredTabs(nextTabs, state.activeTabId);
      return { tabs: nextTabs };
    }),

  reorderTabs: (fromId, toId) =>
    set((state) => {
      if (fromId === toId) return state;
      const fromIdx = state.tabs.findIndex((t) => t.id === fromId);
      const toIdx = state.tabs.findIndex((t) => t.id === toId);
      if (fromIdx === -1 || toIdx === -1) return state;
      const fromTab = state.tabs[fromIdx];
      const toTab = state.tabs[toIdx];
      // Keep pinned tabs strictly in the pinned zone and unpinned tabs in the unpinned zone
      if (Boolean(fromTab.pinned) !== Boolean(toTab.pinned)) return state;
      const nextTabs = [...state.tabs];
      const [moved] = nextTabs.splice(fromIdx, 1);
      nextTabs.splice(toIdx, 0, moved);
      writeStoredTabs(nextTabs, state.activeTabId);
      return { tabs: nextTabs };
    }),

  reopenClosedTab: () =>
    set((state) => {
      if (state.closedTabs.length === 0) return state;
      const [latest, ...rest] = state.closedTabs;
      const existing = state.tabs.find(
        (t) =>
          t.clusterId === latest.clusterId &&
          t.kind === latest.kind &&
          t.topicName === latest.topicName
      );
      if (existing) {
        writeStoredTabs(state.tabs, existing.id);
        return {
          closedTabs: rest,
          activeTabId: existing.id,
          activeClusterId:
            existing.clusterId === "__global__" ? state.activeClusterId : existing.clusterId,
        };
      }
      const reopened: AppTab = {
        ...latest,
        id: `${latest.clusterId}:${latest.kind}:${latest.topicName ?? "root"}:${Date.now()}`,
        pinned: false,
      };
      const nextTabs = [...state.tabs, reopened];
      writeStoredTabs(nextTabs, reopened.id);
      return {
        tabs: nextTabs,
        closedTabs: rest,
        activeTabId: reopened.id,
        activeClusterId:
          reopened.clusterId === "__global__" ? state.activeClusterId : reopened.clusterId,
      };
    }),

  setActiveTab: (id) =>
    set((state) => {
      const tab = state.tabs.find((t) => t.id === id);
      writeStoredTabs(state.tabs, id);
      return {
        activeTabId: id,
        activeClusterId:
          tab && tab.clusterId !== "__global__" ? tab.clusterId : state.activeClusterId,
      };
    }),

  setActiveCluster: (clusterId) => set({ activeClusterId: clusterId }),

  toggleSidebar: () =>
    set((state) => {
      const next = !state.sidebarCollapsed;
      writeStoredSidebar(next, state.sidebarWidth);
      return { sidebarCollapsed: next };
    }),

  setSidebarCollapsed: (collapsed) =>
    set((state) => {
      writeStoredSidebar(collapsed, state.sidebarWidth);
      return { sidebarCollapsed: collapsed };
    }),

  setSidebarWidth: (width, opts) =>
    set((state) => {
      const clamped = clampSidebarWidth(width);
      if (opts?.persist !== false) writeStoredSidebar(state.sidebarCollapsed, clamped);
      return clamped === state.sidebarWidth ? {} : { sidebarWidth: clamped };
    }),

  setTheme: (theme, opts) => {
    if (typeof document !== "undefined") {
      document.documentElement.classList.toggle("dark", theme === "dark");
    }
    if (opts?.persist) {
      persistAppPreference({ theme });
    }
    set({ theme });
  },

  setLocale: (locale, opts) => {
    if (opts?.persist) {
      persistAppPreference({ locale });
    }
    set({ locale });
  },

  setUiZoom: (zoom, opts) => {
    const clamped = clampUiZoom(zoom);
    writeStoredZoom(clamped);
    void applyWebviewZoom(clamped);
    if (opts?.persist !== false) {
      persistZoomToSettings(clamped);
    }
    set({ uiZoom: clamped });
  },

  zoomIn: () => {
    get().setUiZoom(get().uiZoom + UI_ZOOM_STEP);
  },

  zoomOut: () => {
    get().setUiZoom(get().uiZoom - UI_ZOOM_STEP);
  },

  resetZoom: () => {
    get().setUiZoom(DEFAULT_UI_ZOOM);
  },

  setCommandPaletteOpen: (open) => set({ commandPaletteOpen: open }),
  setShortcutsOpen: (open) => set({ shortcutsOpen: open }),

  setDiffSlot: (slot, msg) =>
    set((state) => {
      const next: [KafkaMessageDto | null, KafkaMessageDto | null] = [...state.diffMessages];
      next[slot] = msg;
      return { diffMessages: next };
    }),

  showToast: (type, title, detail) =>
    set((state) => {
      toastSeq += 1;
      const item: ToastItem = {
        id: `toast-${Date.now()}-${toastSeq}`,
        type,
        title,
        detail,
        createdAt: Date.now(),
      };
      const nextToasts = [...state.toasts, item].slice(-MAX_TOASTS);
      return { toasts: nextToasts, toast: item };
    }),

  dismissToast: (id) =>
    set((state) => {
      const nextToasts = state.toasts.filter((t) => t.id !== id);
      return {
        toasts: nextToasts,
        toast: nextToasts[nextToasts.length - 1] ?? null,
      };
    }),

  clearToast: () => set({ toasts: [], toast: null }),
}));
