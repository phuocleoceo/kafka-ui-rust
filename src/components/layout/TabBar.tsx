import React, { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import { createPortal } from "react-dom";
import {
  ArrowLeftToLine,
  ArrowRightToLine,
  Copy,
  Layers,
  Pin,
  PinOff,
  RotateCcw,
  Trash2,
  X,
  XCircle,
} from "lucide-react";
import { envBarClass, useAppStore } from "@/stores/appStore";
import { t } from "@/i18n";

interface ContextMenuState {
  tabId: string | null;
  x: number;
  y: number;
}

export const TabBar: React.FC = () => {
  const tabs = useAppStore((s) => s.tabs);
  const closedTabs = useAppStore((s) => s.closedTabs);
  const activeTabId = useAppStore((s) => s.activeTabId);
  const locale = useAppStore((s) => s.locale);
  const setActiveTab = useAppStore((s) => s.setActiveTab);
  const closeTab = useAppStore((s) => s.closeTab);
  const closeOtherTabs = useAppStore((s) => s.closeOtherTabs);
  const closeTabsToLeft = useAppStore((s) => s.closeTabsToLeft);
  const closeTabsToRight = useAppStore((s) => s.closeTabsToRight);
  const closeClusterTabs = useAppStore((s) => s.closeClusterTabs);
  const closeAllTabs = useAppStore((s) => s.closeAllTabs);
  const togglePinTab = useAppStore((s) => s.togglePinTab);
  const reorderTabs = useAppStore((s) => s.reorderTabs);
  const reopenClosedTab = useAppStore((s) => s.reopenClosedTab);
  const showToast = useAppStore((s) => s.showToast);

  const [contextMenu, setContextMenu] = useState<ContextMenuState | null>(null);
  const [menuPosition, setMenuPosition] = useState<{ left: number; top: number } | null>(null);
  const [draggingTabId, setDraggingTabId] = useState<string | null>(null);
  const [dragOverTabId, setDragOverTabId] = useState<string | null>(null);
  const menuRef = useRef<HTMLDivElement | null>(null);

  const targetIndex =
    contextMenu && contextMenu.tabId
      ? tabs.findIndex((tb) => tb.id === contextMenu.tabId)
      : -1;
  const targetTab = targetIndex >= 0 ? tabs[targetIndex] : null;
  const isBarContextMenu = Boolean(contextMenu && contextMenu.tabId === null);

  const closeContextMenu = useCallback(() => {
    setContextMenu(null);
  }, []);

  useEffect(() => {
    if (contextMenu && contextMenu.tabId !== null && targetIndex === -1) {
      setContextMenu(null);
    }
  }, [contextMenu, targetIndex]);

  useLayoutEffect(() => {
    if (!contextMenu || (!targetTab && !isBarContextMenu)) {
      setMenuPosition(null);
      return;
    }
    const menuEl = menuRef.current;
    const padding = 8;
    const width = menuEl?.offsetWidth ?? 220;
    const height = menuEl?.offsetHeight ?? 260;
    const maxLeft = Math.max(padding, window.innerWidth - width - padding);
    const maxTop = Math.max(padding, window.innerHeight - height - padding);
    setMenuPosition({
      left: Math.min(Math.max(padding, contextMenu.x), maxLeft),
      top: Math.min(Math.max(padding, contextMenu.y), maxTop),
    });
  }, [contextMenu, targetTab, isBarContextMenu]);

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

  const hasClosedHistory = closedTabs.length > 0;
  const hasAnyUnpinned = tabs.some((tb) => !tb.pinned);
  const hasOtherUnpinned = targetTab
    ? tabs.some((tb) => tb.id !== targetTab.id && !tb.pinned)
    : false;
  const hasLeftUnpinned =
    targetIndex > 0 ? tabs.slice(0, targetIndex).some((tb) => !tb.pinned) : false;
  const hasRightUnpinned =
    targetIndex >= 0 && targetIndex < tabs.length - 1
      ? tabs.slice(targetIndex + 1).some((tb) => !tb.pinned)
      : false;
  const hasOtherClusters = targetTab
    ? tabs.some((tb) => tb.clusterId !== targetTab.clusterId)
    : false;
  const hasClusterUnpinned = targetTab
    ? tabs.some((tb) => tb.clusterId === targetTab.clusterId && !tb.pinned)
    : false;
  const showCloseCluster = Boolean(
    targetTab && targetTab.clusterId !== "__global__" && hasOtherClusters
  );

  const menuItemClass =
    "flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-foreground transition-colors outline-none hover:bg-muted focus-visible:bg-muted disabled:opacity-40 disabled:hover:bg-transparent";
  const dangerMenuItemClass =
    "flex w-full items-center gap-2 rounded-md px-2.5 py-1.5 text-left text-xs text-foreground transition-colors outline-none hover:bg-rose-500/15 hover:text-rose-400 focus-visible:bg-rose-500/15 focus-visible:text-rose-400 disabled:opacity-40 disabled:hover:bg-transparent disabled:hover:text-foreground";

  const draggingTab = draggingTabId ? tabs.find((tb) => tb.id === draggingTabId) ?? null : null;

  return (
    <>
      {tabs.length === 0 ? (
        <div
          onContextMenu={(e) => {
            if (!hasClosedHistory) return;
            e.preventDefault();
            setContextMenu({ tabId: null, x: e.clientX, y: e.clientY });
          }}
          className="flex h-9 items-center justify-between border-b border-border bg-card/50 px-4 text-xs text-muted-foreground select-none"
        >
          <span>{t(locale, "noOpenTabs")}</span>
          {hasClosedHistory && (
            <button
              type="button"
              onClick={reopenClosedTab}
              className="flex items-center gap-1 rounded px-2 py-0.5 text-[11px] text-muted-foreground hover:bg-muted hover:text-foreground"
            >
              <RotateCcw className="h-3 w-3" /> {t(locale, "tabReopenClosed")}
            </button>
          )}
        </div>
      ) : (
        <div
          role="tablist"
          onScroll={closeContextMenu}
          onContextMenu={(e) => {
            if (e.target !== e.currentTarget) return;
            e.preventDefault();
            setContextMenu({ tabId: null, x: e.clientX, y: e.clientY });
          }}
          className="flex h-9 items-center overflow-x-auto border-b border-border bg-card/60 select-none"
        >
          {tabs.map((tab) => {
            const active = tab.id === activeTabId;
            const isMenuTarget = contextMenu?.tabId === tab.id;
            const isDragging = draggingTabId === tab.id;
            const canDropHere =
              Boolean(draggingTab) &&
              draggingTab?.id !== tab.id &&
              Boolean(draggingTab?.pinned) === Boolean(tab.pinned);
            const isDragOver = dragOverTabId === tab.id && canDropHere;

            return (
              <div
                key={tab.id}
                role="tab"
                aria-selected={active}
                draggable
                title={`${tab.clusterName} / ${tab.title}${tab.pinned ? " (Pinned)" : ""}`}
                onClick={() => setActiveTab(tab.id)}
                onMouseDown={(e) => {
                  if (e.button === 1) {
                    e.preventDefault();
                  }
                }}
                onAuxClick={(e) => {
                  if (e.button === 1 && !tab.pinned) {
                    e.preventDefault();
                    closeTab(tab.id);
                  }
                }}
                onContextMenu={(e) => {
                  e.preventDefault();
                  e.stopPropagation();
                  setContextMenu({ tabId: tab.id, x: e.clientX, y: e.clientY });
                }}
                onDragStart={(e) => {
                  setDraggingTabId(tab.id);
                  e.dataTransfer.effectAllowed = "move";
                  e.dataTransfer.setData("text/plain", tab.id);
                }}
                onDragOver={(e) => {
                  if (!canDropHere) return;
                  e.preventDefault();
                  e.dataTransfer.dropEffect = "move";
                  if (dragOverTabId !== tab.id) {
                    setDragOverTabId(tab.id);
                  }
                }}
                onDragLeave={() => {
                  if (dragOverTabId === tab.id) {
                    setDragOverTabId(null);
                  }
                }}
                onDrop={(e) => {
                  e.preventDefault();
                  const sourceId = draggingTabId ?? e.dataTransfer.getData("text/plain");
                  if (sourceId && sourceId !== tab.id) {
                    reorderTabs(sourceId, tab.id);
                  }
                  setDraggingTabId(null);
                  setDragOverTabId(null);
                }}
                onDragEnd={() => {
                  setDraggingTabId(null);
                  setDragOverTabId(null);
                }}
                className={`group relative flex h-full cursor-pointer items-center gap-1.5 border-r border-border px-2.5 text-xs transition-colors ${
                  tab.pinned ? "min-w-[115px] max-w-[190px]" : "min-w-[140px] max-w-[230px]"
                } ${
                  active
                    ? "bg-background text-foreground font-medium"
                    : "text-muted-foreground hover:bg-muted/40 hover:text-foreground"
                } ${isMenuTarget ? "ring-1 ring-inset ring-primary/60" : ""} ${
                  isDragging ? "opacity-50" : ""
                } ${isDragOver ? "border-l-2 border-l-primary" : ""}`}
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
                  <span className="mr-1 text-[10px] text-muted-foreground">
                    {tab.clusterName} /
                  </span>
                  {tab.title}
                </span>
                {tab.pinned ? (
                  <button
                    type="button"
                    onClick={(e) => {
                      e.stopPropagation();
                      togglePinTab(tab.id);
                    }}
                    title={t(locale, "tabUnpin")}
                    aria-label={`${t(locale, "tabUnpin")} ${tab.title}`}
                    className="ml-auto rounded p-0.5 text-primary opacity-80 hover:bg-muted hover:opacity-100"
                  >
                    <Pin className="h-3 w-3" />
                  </button>
                ) : (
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
                )}
              </div>
            );
          })}
        </div>
      )}

      {contextMenu &&
        (targetTab || isBarContextMenu) &&
        typeof document !== "undefined" &&
        createPortal(
          <div
            ref={menuRef}
            role="menu"
            aria-label={targetTab ? `Tab actions for ${targetTab.title}` : "Tab bar actions"}
            style={{
              left: `${menuPosition?.left ?? contextMenu.x}px`,
              top: `${menuPosition?.top ?? contextMenu.y}px`,
            }}
            className="fixed z-50 min-w-[220px] rounded-lg border border-border bg-card p-1 text-card-foreground shadow-xl select-none"
          >
            {targetTab ? (
              <>
                <button
                  type="button"
                  role="menuitem"
                  onClick={() => {
                    togglePinTab(targetTab.id);
                    closeContextMenu();
                  }}
                  className={menuItemClass}
                >
                  {targetTab.pinned ? (
                    <PinOff className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  ) : (
                    <Pin className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  )}
                  <span className="flex-1">
                    {t(locale, targetTab.pinned ? "tabUnpin" : "tabPin")}
                  </span>
                </button>

                <div role="separator" className="my-1 border-t border-border" />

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
                  disabled={!hasOtherUnpinned}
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
                  disabled={!hasLeftUnpinned}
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
                  disabled={!hasRightUnpinned}
                  onClick={() => {
                    closeTabsToRight(targetTab.id);
                    closeContextMenu();
                  }}
                  className={menuItemClass}
                >
                  <ArrowRightToLine className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  <span className="flex-1">{t(locale, "tabCloseToRight")}</span>
                </button>

                <div role="separator" className="my-1 border-t border-border" />

                <button
                  type="button"
                  role="menuitem"
                  disabled={!hasClosedHistory}
                  onClick={() => {
                    reopenClosedTab();
                    closeContextMenu();
                  }}
                  className={menuItemClass}
                >
                  <RotateCcw className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  <span className="flex-1">{t(locale, "tabReopenClosed")}</span>
                  <span className="font-mono text-[10px] text-muted-foreground">⇧⌘T</span>
                </button>

                {targetTab.topicName && (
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
                )}

                <div role="separator" className="my-1 border-t border-border" />

                {showCloseCluster && (
                  <button
                    type="button"
                    role="menuitem"
                    disabled={!hasClusterUnpinned}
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
                  disabled={!hasAnyUnpinned}
                  onClick={() => {
                    closeAllTabs();
                    closeContextMenu();
                  }}
                  className={dangerMenuItemClass}
                >
                  <Trash2 className="h-3.5 w-3.5 shrink-0" />
                  <span className="flex-1">{t(locale, "tabCloseAll")}</span>
                </button>
              </>
            ) : (
              <>
                <button
                  type="button"
                  role="menuitem"
                  disabled={!hasClosedHistory}
                  onClick={() => {
                    reopenClosedTab();
                    closeContextMenu();
                  }}
                  className={menuItemClass}
                >
                  <RotateCcw className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                  <span className="flex-1">{t(locale, "tabReopenClosed")}</span>
                  <span className="font-mono text-[10px] text-muted-foreground">⇧⌘T</span>
                </button>
                {tabs.length > 0 && (
                  <>
                    <div role="separator" className="my-1 border-t border-border" />
                    <button
                      type="button"
                      role="menuitem"
                      disabled={!hasAnyUnpinned}
                      onClick={() => {
                        closeAllTabs();
                        closeContextMenu();
                      }}
                      className={dangerMenuItemClass}
                    >
                      <Trash2 className="h-3.5 w-3.5 shrink-0" />
                      <span className="flex-1">{t(locale, "tabCloseAll")}</span>
                    </button>
                  </>
                )}
              </>
            )}
          </div>,
          document.body
        )}
    </>
  );
};
