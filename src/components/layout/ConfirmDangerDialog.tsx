import React, { useState } from "react";
import { AlertTriangle } from "lucide-react";
import { useEscapeKey } from "@/hooks/useModalDismiss";

interface Props {
  open: boolean;
  title: string;
  description: string;
  confirmTarget: string;
  confirmLabel?: string;
  onCancel: () => void;
  onConfirm: () => Promise<void> | void;
}

/**
 * Production Guard confirmation modal:
 * Destructive actions require re-typing the exact target name (topic / group / cluster).
 */
export const ConfirmDangerDialog: React.FC<Props> = ({
  open,
  title,
  description,
  confirmTarget,
  confirmLabel = "Confirm Delete",
  onCancel,
  onConfirm,
}) => {
  const [typed, setTyped] = useState("");
  const [busy, setBusy] = useState(false);

  const handleCancel = () => {
    if (busy) return;
    setTyped("");
    onCancel();
  };

  useEscapeKey(open, handleCancel);

  if (!open) return null;

  const matched = typed === confirmTarget;

  const handleConfirm = async () => {
    if (!matched || busy) return;
    setBusy(true);
    try {
      await onConfirm();
      setTyped("");
    } finally {
      setBusy(false);
    }
  };

  return (
    <div
      onClick={handleCancel}
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-xs"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="w-full max-w-md rounded-lg border border-rose-500/40 bg-card p-5 shadow-2xl"
      >
        <div className="flex items-start gap-3">
          <div className="rounded-md bg-rose-500/15 p-2 text-rose-400">
            <AlertTriangle className="h-5 w-5" />
          </div>
          <div className="flex-1">
            <h3 className="text-sm font-semibold text-foreground">{title}</h3>
            <p className="mt-1 text-xs text-muted-foreground">{description}</p>
          </div>
        </div>

        <div className="mt-4">
          <label className="block text-xs text-muted-foreground">
            Type <code className="rounded bg-muted px-1.5 py-0.5 font-mono text-rose-400">{confirmTarget}</code> to confirm:
          </label>
          <input
            type="text"
            autoFocus
            value={typed}
            onChange={(e) => setTyped(e.target.value)}
            placeholder={confirmTarget}
            className="mt-1.5 w-full rounded-md border border-border bg-background px-3 py-1.5 font-mono text-xs outline-none focus:border-rose-500"
          />
        </div>

        <div className="mt-5 flex justify-end gap-2">
          <button
            onClick={() => {
              setTyped("");
              onCancel();
            }}
            className="rounded-md border border-border px-3 py-1.5 text-xs hover:bg-muted"
          >
            Cancel
          </button>
          <button
            disabled={!matched || busy}
            onClick={handleConfirm}
            className="rounded-md bg-rose-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-rose-500 disabled:cursor-not-allowed disabled:opacity-40"
          >
            {busy ? "Processing..." : confirmLabel}
          </button>
        </div>
      </div>
    </div>
  );
};
