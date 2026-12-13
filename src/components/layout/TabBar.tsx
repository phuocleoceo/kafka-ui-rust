import React, { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import {
  ArrowLeftToLine,
  ArrowRightToLine,
  Copy,
  Layers,
  Trash2,
  X,
  XCircle,
} from "lucide-react";
import { envBarClass, useAppStore } from "@/stores/appStore";
import { t } from "@/i18n";

interface ContextMenuState {
  tabId: string;
  x: number;
  y: number;
}

export const TabBar: React.FC = () => {
  const tabs = useAppStore((s) => s.tabs);
  const activeTabId = useAppStore((s) => s.activeTabId);
  const locale = useAppStore((s) => s.locale);
  const setActiveTab = useAppStore((s) => s.setActiveTab);
  const closeTab = useAppStore((s) => s.closeTab);
  const closeOtherTabs = useAppStore((s) => s.closeOtherTabs);
  const closeTabsToLeft = useAppStore((s) => s.closeTabsToLeft);
  const closeTabsToRight = useAppStore((s) => s.closeTabsToRight);
  const closeClusterTabs = useAppStore((s) => s.closeClusterTabs);
  const closeAllTabs = useAppStore((s) => s.closeAllTabs);
  const showToast = useAppStore((s) => s.showToast);

  const [contextMenu, setContextMenu] = useState<ContextMenuState | null>(null);
  const [menuPosition, setMenuPosition] = useState<{ left: number; top: number } | null>(null);
  const menuRef = useRef<HTMLDivElement | null>(null);

  const targetIndex = contextMenu ? tabs.findIndex((tb) => tb.id === contextMenu.tabId) : -1;
  const targetTab = targetIndex >= 0 ? tabs[targetIndex] : null;

  const closeContextMenu = useCallback(() => {
    setContextMenu(null);
  }, []);

  useEffect(() => {
    if (contextMenu && targetIndex === -1) {
      setContextMenu(null);
    }
  }, [contextMenu, targetIndex]);

  useLayoutEffect(() => {
    if (!contextMenu || !targetTab) {
      setMenuPosition(null);
      return;
    }
    const menuEl = menuRef.current;
    const padding = 8;
    const width = menuEl?.offsetWidth ?? 220;
    const height = menuEl?.offsetHeight ?? 240;
    const maxLeft = Math.max(padding, window.innerWidth - width - padding);
    const maxTop = Math.max(padding, window.innerHeight - height - padding);
    setMenuPosition({
      left: Math.min(Math.max(padding, contextMenu.x), maxLeft),
      top: Math.min(Math.max(padding, contextMenu.y), maxTop),
    });
  }, [contextMenu, targetTab]);

  useEffect(() => {
    if (!contextMenu) return;

    const handlePointerDown = (e: MouseEvent) => {
      if (menuRef.current && menuRef.current.contains(e.target as Node)) {
        return;
      }
      setContextMenu(null);
    };

    const handleContextMenu = (e: MouseEvent) => {
      if (menuRef.current && menuRef.current.contains(e.target as Node)) {
        e.preventDefault();
        return;
      }
      setContextMenu(null);
    };

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault();
        setContextMenu(null);
        return;
      }
      if (!menuRef.current) return;
      const items = Array.from(
        menuRef.current.querySelectorAll<HTMLButtonElement>(
          'button[role="menuitem"]:not(:disabled)'
        )
      );
      if (items.length === 0) return;

      const currentIdx = items.indexOf(document.activeElement as HTMLButtonElement);
      if (e.key === "ArrowDown") {
        e.preventDefault();
        const nextIdx = currentIdx < 0 ? 0 : (currentIdx + 1) % items.length;
        items[nextIdx]?.focus();
      } else if (e.key === "ArrowUp") {
        e.preventDefault();
        const nextIdx =
          currentIdx < 0 ? items.length - 1 : (currentIdx - 1 + items.length) % items.length;
        items[nextIdx]?.focus();
      } else if (e.key === "Home") {
        e.preventDefault();
        items[0]?.focus();
      } else if (e.key === "End") {
        e.preventDefault();
        items[items.length - 1]?.focus();
      }
    };

    const handleWindowDismiss = () => setContextMenu(null);

    window.addEventListener("mousedown", handlePointerDown, true);
    window.addEventListener("contextmenu", handleContextMenu, true);
    window.addEventListener("keydown", handleKeyDown);
    window.addEventListener("blur", handleWindowDismiss);
    window.addEventListener("resize", handleWindowDismiss);

    return () => {
      window.removeEventListener("mousedown", handlePointerDown, true);
      window.removeEventListener("contextmenu", handleContextMenu, true);
      window.removeEventListener("keydown", handleKeyDown);
      window.removeEventListener("blur", handleWindowDismiss);
      window.removeEventListener("resize", handleWindowDismiss);
    };
  }, [contextMenu]);

  if (tabs.length === 0) {
    return (
      <div className="flex h-9 items-center border-b border-border bg-card/50 px-4 text-xs text-muted-foreground select-none">
        {t(locale, "noOpenTabs")}
      </div>
    );
  }

  const hasOthers = tabs.length > 1;
  const hasLeft = targetIndex > 0;
  const hasRight = targetIndex >= 0 && targetIndex < tabs.length - 1;
  const hasOtherClusters = targetTab
    ? tabs.some((tb) => tb.clusterId !== targetTab.clusterId)
    : false;
  const showCloseCluster = Boolean(
    targetTab && targetTab.clusterId !== "__global__" && hasOtherClusters
  );

  const menuItemClass =
    "flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-foreground transition-colors outline-none hover:bg-muted focus-visible:bg-muted disabled:opacity-40 disabled:hover:bg-transparent";
  const dangerMenuItemClass =
    "flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-foreground transition-colors outline-none hover:bg-rose-500/15 hover:text-rose-400 focus-visible:bg-rose-500/15 focus-visible:text-rose-400 disabled:opacity-40 disabled:hover:bg-transparent disabled:hover:text-foreground";

  return (
    <>
      <div
        role="tablist"
        onScroll={closeContextMenu}
        className="flex h-9 items-center overflow-x-auto border-b border-border bg-card/60 select-none"
      >
        {tabs.map((tab) => {
          const active = tab.id === activeTabId;
          const isMenuTarget = contextMenu?.tabId === tab.id;
          return (
            <div
              key={tab.id}
              role="tab"
              aria-selected={active}
              title={`${tab.clusterName} / ${tab.title}`}
              onClick={() => setActiveTab(tab.id)}
              onMouseDown={(e) => {
                if (e.button === 1) {
                  e.preventDefault();
                }
              }}
              onAuxClick={(e) => {
                if (e.button === 1) {
                  e.preventDefault();
                  closeTab(tab.id);
                }
              }}
              onContextMenu={(e) => {
                e.preventDefault();
                e.stopPropagation();
                setContextMenu({ tabId: tab.id, x: e.clientX, y: e.clientY });
              }}
              className={`group relative flex h-full min-w-[140px] max-w-[230px] cursor-pointer items-center gap-2 border-r border-border px-3 text-xs transition-colors ${
                active
                  ? "bg-background text-foreground font-medium"
                  : "text-muted-foreground hover:bg-muted/40 hover:text-foreground"
              } ${isMenuTarget ? "ring-1 ring-inset ring-primary/60" : ""}`}
            >
              <span
                className={`absolute inset-x-0 top-0 h-[2px] ${
                  active ? envBarClass[tab.environment] : "bg-transparent"
                }`}
              />
              <span
                className={`h-1.5 w-1.5 shrink-0 rounded-full ${envBarClass[tab.environment]}`}
              />
              <span className="truncate">
                <span className="mr-1 text-[10px] text-muted-foreground">{tab.clusterName} /</span>
                {tab.title}
              </span>
              <button
                type="button"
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

      {contextMenu &&
        targetTab &&
        typeof document !== "undefined" &&
        createPortal(
          <div
            ref={menuRef}
            role="menu"
            aria-label={`Tab actions for ${targetTab.title}`}
            style={{
              left: `${menuPosition?.left ?? contextMenu.x}px`,
              top: `${menuPosition?.top ?? contextMenu.y}px`,
            }}
            className="fixed z-50 min-w-[210px] rounded-lg border border-border bg-card p-1 text-card-foreground shadow-xl select-none"
          >
            <button
              type="button"
              role="menuitem"
              onClick={() => {
                closeTab(targetTab.id);
                closeContextMenu();
              }}
              className={menuItemClass}
            >
              <X className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
              <span className="flex-1">{t(locale, "tabClose")}</span>
            </button>

            <button
              type="button"
              role="menuitem"
              disabled={!hasOthers}
              onClick={() => {
                closeOtherTabs(targetTab.id);
                closeContextMenu();
              }}
              className={menuItemClass}
            >
              <XCircle className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
              <span className="flex-1">{t(locale, "tabCloseOthers")}</span>
            </button>

            <button
              type="button"
              role="menuitem"
              disabled={!hasLeft}
              onClick={() => {
                closeTabsToLeft(targetTab.id);
                closeContextMenu();
              }}
              className={menuItemClass}
            >
              <ArrowLeftToLine className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
              <span className="flex-1">{t(locale, "tabCloseToLeft")}</span>
            </button>

            <button
              type="button"
              role="menuitem"
              disabled={!hasRight}
              onClick={() => {
                closeTabsToRight(targetTab.id);
                closeContextMenu();
              }}
              className={menuItemClass}
            >
              <ArrowRightToLine className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
              <span className="flex-1">{t(locale, "tabCloseToRight")}</span>
            </button>

            {targetTab.topicName && (
              <>
                <div role="separator" className="my-1 border-t border-border" />
                <button
                  type="button"
                  role="menuitem"
                  onClick={() => {
                    if (targetTab.topicName) {
                      navigator.clipboard?.writeText(targetTab.topicName);
                      showToast("success", t(locale, "tabCopiedTopicName"), targetTab.topicName);
                    }
                    closeContextMenu();
                  }}
                  className={menuItemClass}
                >
                  <Copy className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  <span className="flex-1 truncate">{t(locale, "tabCopyTopicName")}</span>
                </button>
              </>
            )}

            <div role="separator" className="my-1 border-t border-border" />

            {showCloseCluster && (
              <button
                type="button"
                role="menuitem"
                onClick={() => {
                  closeClusterTabs(targetTab.clusterId);
                  closeContextMenu();
                }}
                className={menuItemClass}
              >
                <Layers className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                <span className="flex-1 truncate">
                  {t(locale, "tabCloseCluster")} ({targetTab.clusterName})
                </span>
              </button>
            )}

            <button
              type="button"
              role="menuitem"
              onClick={() => {
                closeAllTabs();
                closeContextMenu();
              }}
              className={dangerMenuItemClass}
            >
              <Trash2 className="h-3.5 w-3.5 shrink-0" />
              <span className="flex-1">{t(locale, "tabCloseAll")}</span>
            </button>
          </div>,
          document.body
        )}
    </>
  );
};
