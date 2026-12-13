import React from "react";
import { ShieldCheck, ShieldAlert, Search, HelpCircle } from "lucide-react";
import type { AppPathsInfo, ClusterProfileView } from "@/bindings";
import { envBadgeClass, useAppStore } from "@/stores/appStore";
import { t } from "@/i18n";

interface Props {
  activeCluster?: ClusterProfileView;
  pathsInfo?: AppPathsInfo;
}

export const StatusBar: React.FC<Props> = ({ activeCluster, pathsInfo }) => {
  const locale = useAppStore((s) => s.locale);
  const setCommandPaletteOpen = useAppStore((s) => s.setCommandPaletteOpen);
  const setShortcutsOpen = useAppStore((s) => s.setShortcutsOpen);

  return (
    <div className="flex h-7 items-center justify-between border-t border-border bg-card px-3 text-[11px] text-muted-foreground select-none">
      <div className="flex items-center gap-3">
        {activeCluster ? (
          <>
            <span
              className={`rounded border px-1.5 py-0.5 text-[10px] font-semibold uppercase ${
                envBadgeClass[activeCluster.profile.environment]
              }`}
            >
              {activeCluster.profile.environment}
            </span>
            <span className="font-medium text-foreground">{activeCluster.profile.name}</span>
            <span className="font-mono text-[10px] opacity-75">
              {activeCluster.profile.bootstrapServers}
            </span>
            {activeCluster.profile.readOnly ? (
              <span className="flex items-center gap-1 rounded bg-emerald-500/15 px-1.5 py-0.5 text-[10px] text-emerald-400">
                <ShieldCheck className="h-3 w-3" /> {t(locale, "readOnly")} (Production Guard)
              </span>
            ) : (
              <span className="flex items-center gap-1 rounded bg-amber-500/15 px-1.5 py-0.5 text-[10px] text-amber-400">
                <ShieldAlert className="h-3 w-3" /> {t(locale, "writable")}
              </span>
            )}
          </>
        ) : (
          <span>Kafka UI Desktop v0.1.0</span>
        )}
      </div>

      <div className="flex items-center gap-3">
        {pathsInfo && (
          <span className="hidden sm:inline opacity-75">
            Secrets: {pathsInfo.secretBackend} {pathsInfo.isPortable ? "· Portable" : ""}
          </span>
        )}
        <button
          onClick={() => setCommandPaletteOpen(true)}
          className="flex items-center gap-1 hover:text-foreground"
        >
          <Search className="h-3 w-3" /> {t(locale, "commandPaletteHint")}
        </button>
        <button
          onClick={() => setShortcutsOpen(true)}
          className="flex items-center gap-1 hover:text-foreground"
        >
          <HelpCircle className="h-3 w-3" /> {t(locale, "shortcutsHint")}
        </button>
      </div>
    </div>
  );
};
