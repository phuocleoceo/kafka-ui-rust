import React, { useState } from "react";
import { Download, Upload, X, AlertTriangle } from "lucide-react";
import { api, extractErrorMessage } from "@/bindings";
import { useEscapeKey } from "@/hooks/useModalDismiss";

interface Props {
  open: boolean;
  onClose: () => void;
  onImported: () => void;
}

export const ImportExportModal: React.FC<Props> = ({ open, onClose, onImported }) => {
  const [format, setFormat] = useState<"yaml" | "client_properties" | "env">("yaml");
  const [content, setContent] = useState("");
  const [defaultName, setDefaultName] = useState("Imported Cluster");
  const [exportedYaml, setExportedYaml] = useState("");
  const [warnings, setWarnings] = useState<string[]>([]);
  const [status, setStatus] = useState<string | null>(null);

  useEscapeKey(open, onClose);

  if (!open) return null;

  const handleImport = async () => {
    setStatus(null);
    setWarnings([]);
    try {
      const res = await api.importClustersFromText(format, content, defaultName);
      setWarnings(res.warnings);
      setStatus(`Successfully imported ${res.importedCount} cluster(s). Secrets stored in Keychain.`);
      onImported();
    } catch (e) {
      setStatus(`Error: ${extractErrorMessage(e).message}`);
    }
  };

  const handleExport = async () => {
    const yaml = await api.exportClustersYaml();
    setExportedYaml(yaml);
  };

  return (
    <div
      onClick={onClose}
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-xs"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="flex max-h-[85vh] w-full max-w-2xl flex-col rounded-xl border border-border bg-card shadow-2xl"
      >
        <div className="flex items-center justify-between border-b border-border px-5 py-3.5">
          <h2 className="text-sm font-semibold">Import / Export Cluster Profiles</h2>
          <button onClick={onClose} className="rounded p-1 hover:bg-muted">
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto p-5 space-y-4 text-xs">
          <div className="space-y-2">
            <div className="font-semibold flex items-center gap-1.5">
              <Upload className="h-3.5 w-3.5 text-primary" /> Import Cluster Configuration
            </div>
            <div className="flex gap-2">
              <select
                value={format}
                onChange={(e) => setFormat(e.target.value as typeof format)}
                className="rounded border border-border bg-background px-2.5 py-1.5"
              >
                <option value="yaml">Cluster Profiles YAML (clusters.yml)</option>
                <option value="client_properties">Kafka CLI client.properties</option>
                <option value="env">Environment Variables (KAFKA_CLUSTERS_0_*)</option>
              </select>
              {format === "client_properties" && (
                <input
                  value={defaultName}
                  onChange={(e) => setDefaultName(e.target.value)}
                  placeholder="Cluster Name"
                  className="flex-1 rounded border border-border bg-background px-2.5 py-1.5"
                />
              )}
            </div>
            <textarea
              rows={7}
              value={content}
              onChange={(e) => setContent(e.target.value)}
              placeholder="Paste YAML, client.properties, or env vars here..."
              className="w-full rounded border border-border bg-background p-2.5 font-mono text-xs"
            />
            <button
              onClick={handleImport}
              disabled={!content.trim()}
              className="rounded bg-primary px-3.5 py-1.5 font-medium text-primary-foreground disabled:opacity-40"
            >
              Import Clusters
            </button>
          </div>

          {status && <div className="rounded border border-border bg-muted/40 p-2.5">{status}</div>}

          {warnings.length > 0 && (
            <div className="rounded border border-amber-500/40 bg-amber-500/10 p-3 space-y-1 text-amber-300">
              <div className="flex items-center gap-1.5 font-semibold">
                <AlertTriangle className="h-3.5 w-3.5" /> Import Warnings
              </div>
              {warnings.map((w, i) => (
                <div key={i} className="text-[11px]">• {w}</div>
              ))}
            </div>
          )}

          <div className="border-t border-border pt-4 space-y-2">
            <div className="flex items-center justify-between">
              <span className="font-semibold flex items-center gap-1.5">
                <Download className="h-3.5 w-3.5 text-primary" /> Export Profiles (No Secrets Included)
              </span>
              <button
                onClick={handleExport}
                className="rounded border border-border px-2.5 py-1 hover:bg-muted"
              >
                Generate YAML
              </button>
            </div>
            {exportedYaml && (
              <textarea
                readOnly
                rows={6}
                value={exportedYaml}
                className="w-full rounded border border-border bg-background p-2.5 font-mono text-[11px]"
              />
            )}
          </div>
        </div>
      </div>
    </div>
  );
};
