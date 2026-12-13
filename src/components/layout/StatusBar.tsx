import React from "react";
import {
  HelpCircle,
  Moon,
  PanelLeft,
  Search,
  ShieldAlert,
  ShieldCheck,
  Sun,
  ZoomIn,
  ZoomOut,
} from "lucide-react";
import type { AppPathsInfo, ClusterProfileView } from "@/bindings";
import {
  envBadgeClass,
  MAX_UI_ZOOM,
  MIN_UI_ZOOM,
  useAppStore,
} from "@/stores/appStore";
import { t } from "@/i18n";

interface Props {
  activeCluster?: ClusterProfileView;
  pathsInfo?: AppPathsInfo;
}

export const StatusBar: React.FC<Props> = ({ activeCluster, pathsInfo }) => {
  const locale = useAppStore((s) => s.locale);
  const theme = useAppStore((s) => s.theme);
  const sidebarCollapsed = useAppStore((s) => s.sidebarCollapsed);
  const uiZoom = useAppStore((s) => s.uiZoom);
  const zoomIn = useAppStore((s) => s.zoomIn);
  const zoomOut = useAppStore((s) => s.zoomOut);
  const resetZoom = useAppStore((s) => s.resetZoom);
  const toggleSidebar = useAppStore((s) => s.toggleSidebar);
  const setTheme = useAppStore((s) => s.setTheme);
  const setLocale = useAppStore((s) => s.setLocale);
  const setCommandPaletteOpen = useAppStore((s) => s.setCommandPaletteOpen);
  const setShortcutsOpen = useAppStore((s) => s.setShortcutsOpen);

  return (
    <div className="flex h-7 items-center justify-between border-t border-border bg-card px-3 text-[11px] text-muted-foreground select-none">
      <div className="flex items-center gap-2.5 min-w-0">
        <button
          type="button"
          onClick={toggleSidebar}
          title={t(locale, sidebarCollapsed ? "expandSidebar" : "collapseSidebar")}
          aria-label={t(locale, sidebarCollapsed ? "expandSidebar" : "collapseSidebar")}
          className="rounded p-0.5 hover:bg-muted hover:text-foreground"
        >
          <PanelLeft className="h-3.5 w-3.5" />
        </button>

        {activeCluster ? (
          <>
            <span
              className={`rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase ${
                envBadgeClass[activeCluster.profile.environment]
              }`}
            >
              {activeCluster.profile.environment}
            </span>
            <span className="truncate font-medium text-foreground">
              {activeCluster.profile.name}
            </span>
            <span className="hidden md:inline truncate font-mono text-[10px] opacity-75">
              {activeCluster.profile.bootstrapServers}
            </span>
            {activeCluster.profile.readOnly ? (
              <span className="flex shrink-0 items-center gap-1 rounded bg-emerald-500/15 px-1.5 py-0.5 text-[10px] text-emerald-400">
                <ShieldCheck className="h-3 w-3" /> {t(locale, "readOnly")} (Production Guard)
              </span>
            ) : (
              <span className="flex shrink-0 items-center gap-1 rounded bg-amber-500/15 px-1.5 py-0.5 text-[10px] text-amber-400">
                <ShieldAlert className="h-3 w-3" /> {t(locale, "writable")}
              </span>
            )}
          </>
        ) : (
          <span>Kafka UI Desktop v0.1.0</span>
        )}
      </div>

      <div className="flex items-center gap-2.5 shrink-0">
        {pathsInfo && (
          <span className="hidden lg:inline opacity-75">
            Secrets: {pathsInfo.secretBackend} {pathsInfo.isPortable ? "· Portable" : ""}
          </span>
        )}

        <button
          type="button"
          onClick={() => setTheme(theme === "dark" ? "light" : "dark", { persist: true })}
          title={t(locale, theme === "dark" ? "switchThemeLight" : "switchThemeDark")}
          aria-label={t(locale, theme === "dark" ? "switchThemeLight" : "switchThemeDark")}
          className="rounded p-1 hover:bg-muted hover:text-foreground"
        >
          {theme === "dark" ? <Sun className="h-3 w-3" /> : <Moon className="h-3 w-3" />}
        </button>

        <button
          type="button"
          onClick={() => setLocale(locale === "en" ? "vi" : "en", { persist: true })}
          title={t(locale, "switchLanguage")}
          aria-label={t(locale, "switchLanguage")}
          className="rounded border border-border/70 bg-background/60 px-1.5 py-0.5 font-mono text-[10px] font-semibold uppercase hover:bg-muted hover:text-foreground"
        >
          {locale}
        </button>

        <div className="flex items-center gap-0.5 rounded border border-border/70 bg-background/60 px-1 py-0.5">
          <button
            type="button"
            onClick={zoomOut}
            disabled={uiZoom <= MIN_UI_ZOOM}
            title="Zoom Out (⌘/Ctrl -)"
            className="rounded p-0.5 hover:bg-muted hover:text-foreground disabled:opacity-35"
          >
            <ZoomOut className="h-3 w-3" />
          </button>
          <button
            type="button"
            onClick={resetZoom}
            title="Reset Zoom to 100% (⌘/Ctrl 0)"
            className="min-w-[36px] rounded px-1 font-mono text-[10px] hover:bg-muted hover:text-foreground"
          >
            {Math.round(uiZoom * 100)}%
          </button>
          <button
            type="button"
            onClick={zoomIn}
            disabled={uiZoom >= MAX_UI_ZOOM}
            title="Zoom In (⌘/Ctrl +)"
            className="rounded p-0.5 hover:bg-muted hover:text-foreground disabled:opacity-35"
          >
            <ZoomIn className="h-3 w-3" />
          </button>
        </div>

        <button
          type="button"
          onClick={() => setCommandPaletteOpen(true)}
          className="flex items-center gap-1 hover:text-foreground"
        >
          <Search className="h-3 w-3" /> {t(locale, "commandPaletteHint")}
        </button>
        <button
          type="button"
          onClick={() => setShortcutsOpen(true)}
          className="flex items-center gap-1 hover:text-foreground"
        >
          <HelpCircle className="h-3 w-3" /> {t(locale, "shortcutsHint")}
        </button>
      </div>
    </div>
  );
};
