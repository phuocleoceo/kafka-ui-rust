import React, { useMemo } from "react";
import { X } from "lucide-react";
import { formatJsonLossless, type KafkaMessageDto } from "@/bindings";
import { useEscapeKey } from "@/hooks/useModalDismiss";

interface Props {
  open: boolean;
  left: KafkaMessageDto | null;
  right: KafkaMessageDto | null;
  onClose: () => void;
}

export const DiffMessagesModal: React.FC<Props> = ({ open, left, right, onClose }) => {
  useEscapeKey(open, onClose);

  // Formatting is memoized per message so parent re-renders (e.g. stream batches) don't re-parse.
  const leftValue = open ? left?.value : undefined;
  const rightValue = open ? right?.value : undefined;
  const leftLines = useMemo(
    () => (leftValue ? formatJsonLossless(leftValue) : "null").split("\n"),
    [leftValue]
  );
  const rightLines = useMemo(
    () => (rightValue ? formatJsonLossless(rightValue) : "null").split("\n"),
    [rightValue]
  );

  if (!open) return null;

  const maxLen = Math.max(leftLines.length, rightLines.length);

  return (
    <div
      onClick={onClose}
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/70 backdrop-blur-xs"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="flex max-h-[85vh] w-full max-w-5xl flex-col rounded-xl border border-border bg-card shadow-2xl"
      >
        <div className="flex items-center justify-between border-b border-border px-5 py-3">
          <h3 className="text-sm font-semibold">Side-by-Side Message Diff</h3>
          <button onClick={onClose} className="rounded p-1 hover:bg-muted">
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="grid grid-cols-2 border-b border-border bg-muted/30 px-4 py-1.5 font-mono text-xs">
          <div>
            A: {left ? `P${left.partition} @ ${left.offset} (key=${left.key ?? "null"})` : "Not selected"}
          </div>
          <div>
            B: {right ? `P${right.partition} @ ${right.offset} (key=${right.key ?? "null"})` : "Not selected"}
          </div>
        </div>

        <div className="flex-1 overflow-y-auto font-mono text-[11px]">
          {Array.from({ length: maxLen }, (_, i) => {
            const l = leftLines[i] ?? "";
            const r = rightLines[i] ?? "";
            const diff = l !== r;
            return (
              <div key={i} className="grid grid-cols-2 border-b border-border/30">
                <div className={`px-3 py-0.5 whitespace-pre-wrap break-all ${diff ? "bg-rose-500/15" : ""}`}>
                  <span className="mr-2 select-none text-muted-foreground/50">{i + 1}</span>
                  {l}
                </div>
                <div
                  className={`border-l border-border px-3 py-0.5 whitespace-pre-wrap break-all ${
                    diff ? "bg-emerald-500/15" : ""
                  }`}
                >
                  <span className="mr-2 select-none text-muted-foreground/50">{i + 1}</span>
                  {r}
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
};
