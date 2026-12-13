import React from "react";
import { X, Keyboard } from "lucide-react";
import { useAppStore } from "@/stores/appStore";

const SHORTCUTS = [
  { keys: "⌘ / Ctrl + K", desc: "Open Command Palette" },
  { keys: "⌘ / Ctrl + W", desc: "Close active tab" },
  { keys: "⌘ / Ctrl + =", desc: "Zoom In (increase UI scale)" },
  { keys: "⌘ / Ctrl + -", desc: "Zoom Out (decrease UI scale)" },
  { keys: "⌘ / Ctrl + 0", desc: "Reset UI Zoom to 100%" },
  { keys: "⌘ / Ctrl + Scroll", desc: "Zoom In / Out with mouse wheel" },
  { keys: "?", desc: "Toggle Keyboard Shortcuts" },
  { keys: "Esc", desc: "Close modal / dialog" },
  { keys: "Enter", desc: "Run Message Browser query / filter" },
];

export const ShortcutsModal: React.FC = () => {
  const open = useAppStore((s) => s.shortcutsOpen);
  const setOpen = useAppStore((s) => s.setShortcutsOpen);

  if (!open) return null;

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-xs">
      <div className="w-full max-w-md rounded-lg border border-border bg-card p-5 shadow-2xl">
        <div className="flex items-center justify-between">
          <div className="flex items-center gap-2 font-semibold">
            <Keyboard className="h-4 w-4 text-primary" />
            Keyboard Shortcuts
          </div>
          <button onClick={() => setOpen(false)} className="rounded p-1 hover:bg-muted">
            <X className="h-4 w-4" />
          </button>
        </div>
        <div className="mt-4 space-y-2">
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
