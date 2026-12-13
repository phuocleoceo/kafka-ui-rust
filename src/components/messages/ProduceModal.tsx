import React, { useState } from "react";
import { Bookmark, Send, Trash2, X } from "lucide-react";
import { api, extractErrorMessage, type WorkspaceData } from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { useEscapeKey } from "@/hooks/useModalDismiss";
import { t } from "@/i18n";

interface Props {
  open: boolean;
  clusterId: string;
  topicName: string;
  partitionCount: number;
  workspace?: WorkspaceData;
  onUpdateWorkspace?: (next: WorkspaceData) => Promise<void> | void;
  onClose: () => void;
  onProduced: () => void;
}

export const ProduceModal: React.FC<Props> = ({
  open,
  clusterId,
  topicName,
  partitionCount,
  workspace,
  onUpdateWorkspace,
  onClose,
  onProduced,
}) => {
  const showToast = useAppStore((s) => s.showToast);
  const locale = useAppStore((s) => s.locale);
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
  const [savingPayload, setSavingPayload] = useState(false);
  const [payloadName, setPayloadName] = useState("");

  useEscapeKey(open, onClose);

  if (!open) return null;

  const clusterPayloads = (workspace?.savedPayloads ?? []).filter(
    (p) => p.clusterId === clusterId && (!p.topic || p.topic === topicName)
  );

  const parseHeaders = (): Record<string, string> => {
    const headers: Record<string, string> = {};
    for (const line of headersText.split("\n")) {
      const idx = line.indexOf("=");
      if (idx > 0) headers[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
    }
    return headers;
  };

  const handleSavePayloadTemplate = async () => {
    const trimmed = payloadName.trim();
    if (!trimmed || !onUpdateWorkspace) return;
    const entry = {
      id: `payload-${Date.now()}`,
      clusterId,
      topic: topicName,
      name: trimmed,
      key: key.length > 0 ? key : null,
      value: tombstone ? null : value,
      headers: parseHeaders(),
    };
    try {
      await onUpdateWorkspace({
        pinnedTopics: workspace?.pinnedTopics ?? {},
        savedFilters: workspace?.savedFilters ?? [],
        savedPayloads: [...(workspace?.savedPayloads ?? []), entry],
      });
      setPayloadName("");
      setSavingPayload(false);
      showToast("success", `Saved payload template '${trimmed}'`);
    } catch (e) {
      showToast("error", "Failed to save template", extractErrorMessage(e).message);
    }
  };

  const handleDeletePayloadTemplate = async (id: string) => {
    if (!onUpdateWorkspace) return;
    try {
      await onUpdateWorkspace({
        pinnedTopics: workspace?.pinnedTopics ?? {},
        savedFilters: workspace?.savedFilters ?? [],
        savedPayloads: (workspace?.savedPayloads ?? []).filter((p) => p.id !== id),
      });
    } catch (e) {
      showToast("error", "Failed to delete template", extractErrorMessage(e).message);
    }
  };

  const handleApplyPayloadTemplate = (tpl: WorkspaceData["savedPayloads"][number]) => {
    setKey(tpl.key ?? "");
    if (tpl.value === null || tpl.value === undefined) {
      setTombstone(true);
    } else {
      setTombstone(false);
      setValue(tpl.value);
    }
    setHeadersText(
      Object.entries(tpl.headers ?? {})
        .map(([k, v]) => `${k}=${v}`)
        .join("\n")
    );
  };

  const handleSend = async () => {
    setSending(true);
    try {
      if (mode === "single") {
        const headers = parseHeaders();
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
    <div
      onClick={onClose}
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-xs"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="flex max-h-[85vh] w-full max-w-2xl flex-col rounded-xl border border-border bg-card shadow-2xl text-xs"
      >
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
              {onUpdateWorkspace && (
                <div className="rounded-md border border-border/70 bg-background/50 p-2.5 space-y-2">
                  <div className="flex items-center justify-between gap-2">
                    <span className="flex items-center gap-1.5 font-medium text-muted-foreground">
                      <Bookmark className="h-3 w-3 text-primary" />
                      {t(locale, "savedPayloads")} ({clusterPayloads.length})
                    </span>
                    {!savingPayload ? (
                      <button
                        type="button"
                        onClick={() => setSavingPayload(true)}
                        className="rounded border border-border px-2 py-0.5 text-[11px] hover:bg-muted"
                      >
                        + {t(locale, "savePayload")}
                      </button>
                    ) : (
                      <div className="flex items-center gap-1.5">
                        <input
                          value={payloadName}
                          onChange={(e) => setPayloadName(e.target.value)}
                          onKeyDown={(e) => e.key === "Enter" && handleSavePayloadTemplate()}
                          placeholder={t(locale, "payloadNamePlaceholder")}
                          autoFocus
                          className="w-40 rounded border border-border bg-background px-2 py-0.5 text-[11px] outline-none focus:border-primary"
                        />
                        <button
                          type="button"
                          disabled={!payloadName.trim()}
                          onClick={handleSavePayloadTemplate}
                          className="rounded bg-primary px-2 py-0.5 text-[11px] font-medium text-primary-foreground disabled:opacity-40"
                        >
                          {t(locale, "save")}
                        </button>
                        <button
                          type="button"
                          onClick={() => {
                            setSavingPayload(false);
                            setPayloadName("");
                          }}
                          className="rounded border border-border px-1.5 py-0.5 text-[11px] hover:bg-muted"
                        >
                          {t(locale, "cancel")}
                        </button>
                      </div>
                    )}
                  </div>
                  {clusterPayloads.length > 0 ? (
                    <div className="flex flex-wrap gap-1.5">
                      {clusterPayloads.map((tpl) => (
                        <div
                          key={tpl.id}
                          className="inline-flex items-center rounded border border-border bg-card text-[11px]"
                        >
                          <button
                            type="button"
                            onClick={() => handleApplyPayloadTemplate(tpl)}
                            className="px-2 py-0.5 hover:bg-muted"
                          >
                            {tpl.name}
                          </button>
                          <button
                            type="button"
                            onClick={() => handleDeletePayloadTemplate(tpl.id)}
                            title={t(locale, "delete")}
                            aria-label={`Delete ${tpl.name}`}
                            className="border-l border-border px-1 py-0.5 text-muted-foreground hover:bg-rose-500/15 hover:text-rose-400"
                          >
                            <Trash2 className="h-2.5 w-2.5" />
                          </button>
                        </div>
                      ))}
                    </div>
                  ) : (
                    <div className="text-[11px] text-muted-foreground/80">
                      {t(locale, "noSavedPayloads")}
                    </div>
                  )}
                </div>
              )}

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
