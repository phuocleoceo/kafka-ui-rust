import React, { useEffect, useRef, useState } from "react";
import { Check, CheckCircle2, Copy, Info, X, XCircle } from "lucide-react";
import { useAppStore, type ToastItem } from "@/stores/appStore";

const ToastCard: React.FC<{
  item: ToastItem;
  onDismiss: (id: string) => void;
}> = ({ item, onDismiss }) => {
  const durationMs = item.type === "error" ? 7000 : 4500;
  const [paused, setPaused] = useState(false);
  const [copied, setCopied] = useState(false);
  const remainingRef = useRef<number>(durationMs);
  const startedAtRef = useRef<number>(Date.now());

  useEffect(() => {
    if (paused) return;
    startedAtRef.current = Date.now();
    const timer = setTimeout(() => {
      onDismiss(item.id);
    }, Math.max(0, remainingRef.current));
    return () => {
      clearTimeout(timer);
      const elapsed = Date.now() - startedAtRef.current;
      remainingRef.current = Math.max(0, remainingRef.current - elapsed);
    };
  }, [paused, item.id, onDismiss]);

  const handleCopy = () => {
    const text = item.detail ? `${item.title}\n${item.detail}` : item.title;
    navigator.clipboard?.writeText(text);
    setCopied(true);
    setTimeout(() => setCopied(false), 1500);
  };

  const containerClass =
    item.type === "error"
      ? "border-rose-500/50 bg-rose-950/95 text-rose-100"
      : item.type === "success"
      ? "border-emerald-500/50 bg-emerald-950/95 text-emerald-100"
      : "border-primary/50 bg-card text-foreground";

  return (
    <div
      role="status"
      onMouseEnter={() => setPaused(true)}
      onMouseLeave={() => setPaused(false)}
      className={`flex w-80 max-w-[calc(100vw-2rem)] items-start gap-2.5 rounded-lg border px-3.5 py-2.5 text-xs shadow-xl backdrop-blur-xs transition-all ${containerClass}`}
    >
      <div className="mt-0.5 shrink-0">
        {item.type === "error" ? (
          <XCircle className="h-4 w-4 text-rose-400" />
        ) : item.type === "success" ? (
          <CheckCircle2 className="h-4 w-4 text-emerald-400" />
        ) : (
          <Info className="h-4 w-4 text-primary" />
        )}
      </div>
      <div className="min-w-0 flex-1">
        <div className="font-semibold break-words">{item.title}</div>
        {item.detail && (
          <div className="mt-0.5 max-h-24 overflow-y-auto break-words text-[11px] opacity-85">
            {item.detail}
          </div>
        )}
      </div>
      <div className="flex shrink-0 items-center gap-0.5">
        <button
          type="button"
          onClick={handleCopy}
          title="Copy message"
          aria-label="Copy notification"
          className="rounded p-1 opacity-70 hover:bg-white/10 hover:opacity-100"
        >
          {copied ? <Check className="h-3 w-3" /> : <Copy className="h-3 w-3" />}
        </button>
        <button
          type="button"
          onClick={() => onDismiss(item.id)}
          title="Dismiss"
          aria-label="Dismiss notification"
          className="rounded p-1 opacity-70 hover:bg-white/10 hover:opacity-100"
        >
          <X className="h-3 w-3" />
        </button>
      </div>
    </div>
  );
};

export const ToastStack: React.FC = () => {
  const toasts = useAppStore((s) => s.toasts);
  const dismissToast = useAppStore((s) => s.dismissToast);

  if (toasts.length === 0) return null;

  return (
    <div className="fixed bottom-9 right-4 z-50 flex flex-col gap-2">
      {toasts.map((item) => (
        <ToastCard key={item.id} item={item} onDismiss={dismissToast} />
      ))}
    </div>
  );
};
