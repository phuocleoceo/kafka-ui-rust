import React from "react";
import { Keyboard, X } from "lucide-react";
import { useAppStore } from "@/stores/appStore";
import { useEscapeKey } from "@/hooks/useModalDismiss";

const SHORTCUTS = [
  { keys: "⌘ / Ctrl + K", desc: "Open Command Palette" },
  { keys: "⌘ / Ctrl + B", desc: "Toggle Sidebar collapse" },
  { keys: "⌘ / Ctrl + W", desc: "Close active tab" },
  { keys: "⌘ / Ctrl + Shift + T", desc: "Reopen last closed tab" },
  { keys: "⌘ / Ctrl + 1–9", desc: "Switch to tab 1–8 (9 = last tab)" },
  { keys: "Right-Click Tab", desc: "Pin, close others / left / right / all" },
  { keys: "Middle-Click Tab", desc: "Quickly close unpinned tab" },
  { keys: "↑ / ↓", desc: "Navigate messages in Message Browser" },
  { keys: "⌘ / Ctrl + =", desc: "Zoom In (increase UI scale)" },
  { keys: "⌘ / Ctrl + -", desc: "Zoom Out (decrease UI scale)" },
  { keys: "⌘ / Ctrl + 0", desc: "Reset UI Zoom to 100%" },
  { keys: "⌘ / Ctrl + Scroll", desc: "Zoom In / Out with mouse wheel" },
  { keys: "?", desc: "Toggle Keyboard Shortcuts" },
  { keys: "Esc", desc: "Close modal / dialog / message inspector" },
  { keys: "Enter", desc: "Run Message Browser query / filter" },
];

export const ShortcutsModal: React.FC = () => {
  const open = useAppStore((s) => s.shortcutsOpen);
  const setOpen = useAppStore((s) => s.setShortcutsOpen);

  useEscapeKey(open, () => setOpen(false));

  if (!open) return null;

  return (
    <div
      onClick={() => setOpen(false)}
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-xs"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="flex max-h-[85vh] w-full max-w-md flex-col rounded-lg border border-border bg-card p-5 shadow-2xl"
      >
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2 font-semibold">
            <Keyboard className="h-4 w-4 text-primary" />
            Keyboard Shortcuts
          </div>
          <button
            type="button"
            onClick={() => setOpen(false)}
            className="rounded p-1 hover:bg-muted"
            aria-label="Close shortcuts"
          >
            <X className="h-4 w-4" />
          </button>
        </div>
        <div className="mt-4 flex-1 overflow-y-auto space-y-2 pr-1">
          {SHORTCUTS.map((s) => (
            <div
              key={s.keys}
              className="flex items-center justify-between rounded border border-border/60 bg-background/60 px-3 py-2 text-xs"
            >
              <span className="text-muted-foreground">{s.desc}</span>
              <kbd className="rounded border border-border bg-muted px-2 py-0.5 font-mono text-[11px]">
                {s.keys}
              </kbd>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
};
