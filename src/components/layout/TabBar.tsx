import React from "react";
import { X } from "lucide-react";
import { envBarClass, useAppStore } from "@/stores/appStore";

export const TabBar: React.FC = () => {
  const tabs = useAppStore((s) => s.tabs);
  const activeTabId = useAppStore((s) => s.activeTabId);
  const setActiveTab = useAppStore((s) => s.setActiveTab);
  const closeTab = useAppStore((s) => s.closeTab);

  if (tabs.length === 0) {
    return (
      <div className="flex h-9 items-center border-b border-border bg-card/50 px-4 text-xs text-muted-foreground">
        No open tabs
      </div>
    );
  }

  return (
    <div className="flex h-9 items-center overflow-x-auto border-b border-border bg-card/60">
      {tabs.map((tab) => {
        const active = tab.id === activeTabId;
        return (
          <div
            key={tab.id}
            onClick={() => setActiveTab(tab.id)}
            className={`group relative flex h-full min-w-[140px] max-w-[230px] cursor-pointer items-center gap-2 border-r border-border px-3 text-xs transition-colors ${
              active
                ? "bg-background text-foreground font-medium"
                : "text-muted-foreground hover:bg-muted/40 hover:text-foreground"
            }`}
          >
            <span
              className={`absolute inset-x-0 top-0 h-[2px] ${
                active ? envBarClass[tab.environment] : "bg-transparent"
              }`}
            />
            <span className={`h-1.5 w-1.5 shrink-0 rounded-full ${envBarClass[tab.environment]}`} />
            <span className="truncate">
              <span className="text-[10px] text-muted-foreground mr-1">{tab.clusterName} /</span>
              {tab.title}
            </span>
            <button
              onClick={(e) => {
                e.stopPropagation();
                closeTab(tab.id);
              }}
              className="ml-auto rounded p-0.5 opacity-60 hover:bg-muted hover:opacity-100"
              aria-label={`Close ${tab.title}`}
            >
              <X className="h-3 w-3" />
            </button>
          </div>
        );
      })}
    </div>
  );
};
