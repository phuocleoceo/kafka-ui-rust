import React, { useState } from "react";
import { Send, X } from "lucide-react";
import { api, extractErrorMessage } from "@/bindings";
import { useAppStore } from "@/stores/appStore";

interface Props {
  open: boolean;
  clusterId: string;
  topicName: string;
  partitionCount: number;
  onClose: () => void;
  onProduced: () => void;
}

export const ProduceModal: React.FC<Props> = ({
  open,
  clusterId,
  topicName,
  partitionCount,
  onClose,
  onProduced,
}) => {
  const showToast = useAppStore((s) => s.showToast);
  const [mode, setMode] = useState<"single" | "batch">("single");
  const [partition, setPartition] = useState<string>("auto");
  const [key, setKey] = useState("");
  const [tombstone, setTombstone] = useState(false);
  const [value, setValue] = useState('{\n  "event": "test",\n  "ts": 1700000000000\n}');
  const [headersText, setHeadersText] = useState("");
  const [keySerde, setKeySerde] = useState("string");
  const [valueSerde, setValueSerde] = useState("json");
  const [batchContent, setBatchContent] = useState(
    '{"key": "k1", "value": {"id": 1}}\n{"key": "k2", "value": {"id": 2}}'
  );
  const [sending, setSending] = useState(false);

  if (!open) return null;

  const handleSend = async () => {
    setSending(true);
    try {
      if (mode === "single") {
        const headers: Record<string, string> = {};
        for (const line of headersText.split("\n")) {
          const idx = line.indexOf("=");
          if (idx > 0) headers[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
        }
        const res = await api.produceMessage(clusterId, {
          topic: topicName,
          partition: partition === "auto" ? null : Number(partition),
          key: key.length > 0 ? key : null,
          value: tombstone ? null : value,
          keySerde,
          valueSerde,
          headers,
        });
        showToast("success", `Produced to P${res.partition} @ offset ${res.offset}`);
      } else {
        const res = await api.produceBatch(clusterId, topicName, batchContent, keySerde, valueSerde);
        showToast(
          res.failed === 0 ? "success" : "info",
          `Batch complete: ${res.succeeded}/${res.total} succeeded (${res.failed} failed)`
        );
      }
      onProduced();
      onClose();
    } catch (e) {
      showToast("error", "Produce failed", extractErrorMessage(e).message);
    } finally {
      setSending(false);
    }
  };

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-xs">
      <div className="flex max-h-[85vh] w-full max-w-2xl flex-col rounded-xl border border-border bg-card shadow-2xl text-xs">
        <div className="flex items-center justify-between border-b border-border px-5 py-3">
          <div className="flex items-center gap-3">
            <h3 className="text-sm font-semibold">Produce to {topicName}</h3>
            <div className="flex rounded border border-border p-0.5">
              <button
                onClick={() => setMode("single")}
                className={`rounded px-2 py-0.5 ${
                  mode === "single" ? "bg-primary text-primary-foreground" : "text-muted-foreground"
                }`}
              >
                Single
              </button>
              <button
                onClick={() => setMode("batch")}
                className={`rounded px-2 py-0.5 ${
                  mode === "batch" ? "bg-primary text-primary-foreground" : "text-muted-foreground"
                }`}
              >
                Batch (JSONL / JSON Array)
              </button>
            </div>
          </div>
          <button onClick={onClose} className="rounded p-1 hover:bg-muted">
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto p-5 space-y-3">
          <div className="grid grid-cols-3 gap-3">
            {mode === "single" && (
              <div>
                <label className="text-muted-foreground">Partition</label>
                <select
                  value={partition}
                  onChange={(e) => setPartition(e.target.value)}
                  className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5"
                >
                  <option value="auto">Auto (by key hash)</option>
                  {Array.from({ length: partitionCount }, (_, i) => (
                    <option key={i} value={String(i)}>
                      Partition {i}
                    </option>
                  ))}
                </select>
              </div>
            )}
            <div>
              <label className="text-muted-foreground">Key SerDe</label>
              <select
                value={keySerde}
                onChange={(e) => setKeySerde(e.target.value)}
                className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5"
              >
                <option value="string">String</option>
                <option value="json">JSON</option>
                <option value="int64">Int64</option>
                <option value="uuid">UUID Binary</option>
              </select>
            </div>
            <div>
              <label className="text-muted-foreground">Value SerDe</label>
              <select
                value={valueSerde}
                onChange={(e) => setValueSerde(e.target.value)}
                className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5"
              >
                <option value="json">JSON</option>
                <option value="string">String</option>
                <option value="msgpack">MessagePack</option>
                <option value="hex">Hex</option>
              </select>
            </div>
          </div>

          {mode === "single" ? (
            <>
              <div>
                <label className="text-muted-foreground">Key (optional)</label>
                <input
                  value={key}
                  onChange={(e) => setKey(e.target.value)}
                  placeholder="order-123"
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                />
              </div>
              <div>
                <div className="flex items-center justify-between">
                  <label className="text-muted-foreground">Value</label>
                  <label className="flex items-center gap-1.5 text-rose-400 cursor-pointer">
                    <input
                      type="checkbox"
                      checked={tombstone}
                      onChange={(e) => setTombstone(e.target.checked)}
                    />
                    Send Tombstone (null value)
                  </label>
                </div>
                {!tombstone && (
                  <textarea
                    rows={7}
                    value={value}
                    onChange={(e) => setValue(e.target.value)}
                    className="mt-1 w-full rounded border border-border bg-background p-2.5 font-mono"
                  />
                )}
              </div>
              <div>
                <label className="text-muted-foreground">Headers (key=value per line)</label>
                <textarea
                  rows={3}
                  value={headersText}
                  onChange={(e) => setHeadersText(e.target.value)}
                  placeholder="region=ap-southeast-1"
                  className="mt-1 w-full rounded border border-border bg-background p-2 font-mono"
                />
              </div>
            </>
          ) : (
            <div>
              <label className="text-muted-foreground">
                JSONL or JSON Array (each item: <code>{"{\"key\":..., \"value\":..., \"headers\":{}}"}</code>)
              </label>
              <textarea
                rows={10}
                value={batchContent}
                onChange={(e) => setBatchContent(e.target.value)}
                className="mt-1 w-full rounded border border-border bg-background p-2.5 font-mono"
              />
            </div>
          )}
        </div>

        <div className="flex justify-end gap-2 border-t border-border px-5 py-3">
          <button onClick={onClose} className="rounded border border-border px-3 py-1.5 hover:bg-muted">
            Cancel
          </button>
          <button
            onClick={handleSend}
            disabled={sending}
            className="flex items-center gap-1.5 rounded bg-primary px-4 py-1.5 font-medium text-primary-foreground disabled:opacity-40"
          >
            <Send className="h-3.5 w-3.5" /> {sending ? "Sending..." : "Produce"}
          </button>
        </div>
      </div>
    </div>
  );
};
