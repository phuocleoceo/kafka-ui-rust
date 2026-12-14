import React, { useDeferredValue, useEffect, useMemo, useRef, useState } from "react";
import { keepPreviousData, useQuery } from "@tanstack/react-query";
import { CheckCircle2, FileJson, Plus, RefreshCw, Sparkles, Trash2 } from "lucide-react";
import { api, extractErrorMessage, formatJsonLossless, type ClusterProfileView } from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { useEscapeKey } from "@/hooks/useModalDismiss";
import { ConfirmDangerDialog } from "@/components/layout/ConfirmDangerDialog";

/** Subjects rendered before a "show more" control. */
const SUBJECTS_RENDER_STEP = 200;

function formatSchemaText(schemaType: string, schema: string): string {
  return schemaType === "PROTOBUF" ? schema : formatJsonLossless(schema);
}

interface Props {
  clusterView: ClusterProfileView;
}

const COMPAT_LEVELS = [
  "BACKWARD",
  "BACKWARD_TRANSITIVE",
  "FORWARD",
  "FORWARD_TRANSITIVE",
  "FULL",
  "FULL_TRANSITIVE",
  "NONE",
];

export const SchemaRegistryView: React.FC<Props> = ({ clusterView }) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const [search, setSearch] = useState("");
  const [selectedSubject, setSelectedSubject] = useState<string | null>(null);
  const [selectedVersion, setSelectedVersion] = useState<string>("latest");
  const [compareVersion, setCompareVersion] = useState<string>("");
  const [registerOpen, setRegisterOpen] = useState(false);
  const [newSubject, setNewSubject] = useState("");
  const [newType, setNewType] = useState("AVRO");
  const [newSchema, setNewSchema] = useState(
    '{\n  "type": "record",\n  "name": "Event",\n  "fields": [{"name": "id", "type": "string"}]\n}'
  );
  const [sampleOutput, setSampleOutput] = useState<string | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<string | null>(null);

  useEscapeKey(registerOpen, () => setRegisterOpen(false));

  const configured = Boolean(cluster.schemaRegistry?.urls.length);

  // Refresh button bypasses the backend subject cache via this flag.
  const forceRefreshRef = useRef(false);
  const subjectsQ = useQuery({
    queryKey: ["sr-subjects", cluster.id],
    queryFn: () => {
      const forceRefresh = forceRefreshRef.current;
      forceRefreshRef.current = false;
      return api.srListSubjects(cluster.id, forceRefresh);
    },
    enabled: configured,
    placeholderData: keepPreviousData,
  });
  const hardRefreshSubjects = () => {
    forceRefreshRef.current = true;
    void subjectsQ.refetch();
  };

  const versionsQ = useQuery({
    queryKey: ["sr-versions", cluster.id, selectedSubject],
    queryFn: () => api.srListVersions(cluster.id, selectedSubject!),
    enabled: configured && Boolean(selectedSubject),
  });

  const schemaQ = useQuery({
    queryKey: ["sr-schema", cluster.id, selectedSubject, selectedVersion],
    queryFn: () => api.srGetVersion(cluster.id, selectedSubject!, selectedVersion),
    enabled: configured && Boolean(selectedSubject),
  });

  const compareSchemaQ = useQuery({
    queryKey: ["sr-schema", cluster.id, selectedSubject, compareVersion],
    queryFn: () => api.srGetVersion(cluster.id, selectedSubject!, compareVersion),
    enabled: configured && Boolean(selectedSubject) && Boolean(compareVersion),
  });

  const compatQ = useQuery({
    queryKey: ["sr-compat", cluster.id, selectedSubject],
    queryFn: () => api.srGetCompatibility(cluster.id, selectedSubject ?? undefined),
    enabled: configured,
  });

  const deferredSearch = useDeferredValue(search);
  const filtered = useMemo(() => {
    const q = deferredSearch.trim().toLowerCase();
    const all = subjectsQ.data ?? [];
    return q ? all.filter((s) => s.toLowerCase().includes(q)) : all;
  }, [subjectsQ.data, deferredSearch]);
  const [renderLimit, setRenderLimit] = useState(SUBJECTS_RENDER_STEP);
  useEffect(() => {
    setRenderLimit(SUBJECTS_RENDER_STEP);
  }, [deferredSearch, cluster.id]);

  // Pretty-printing is memoized per fetched schema, not redone on every keystroke.
  const schemaData = schemaQ.data;
  const compareData = compareSchemaQ.data;
  const schemaText = useMemo(
    () => (schemaData ? formatSchemaText(schemaData.schemaType, schemaData.schema) : ""),
    [schemaData]
  );
  const compareText = useMemo(
    () => (compareData ? formatSchemaText(compareData.schemaType, compareData.schema) : ""),
    [compareData]
  );

  if (!configured) {
    return (
      <div className="flex h-full flex-col items-center justify-center p-8 text-xs text-muted-foreground">
        <FileJson className="h-8 w-8 opacity-40 mb-2" />
        <p>Schema Registry is not configured for cluster <strong>{cluster.name}</strong>.</p>
        <p className="mt-1">Edit cluster settings → Ecosystem tab to add Schema Registry URL(s).</p>
      </div>
    );
  }

  return (
    <div className="flex h-full overflow-hidden text-xs">
      <div className="flex w-72 shrink-0 flex-col border-r border-border">
        <div className="flex items-center gap-1.5 border-b border-border p-3">
          <input
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            placeholder="Filter subjects..."
            className="flex-1 rounded border border-border bg-background px-2 py-1"
          />
          <button
            onClick={hardRefreshSubjects}
            className="rounded border border-border p-1.5 hover:bg-muted"
          >
            <RefreshCw className={`h-3.5 w-3.5 ${subjectsQ.isFetching ? "animate-spin" : ""}`} />
          </button>
          <button
            disabled={cluster.readOnly}
            onClick={() => setRegisterOpen(true)}
            className="rounded bg-primary p-1.5 text-primary-foreground disabled:opacity-40"
          >
            <Plus className="h-3.5 w-3.5" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto divide-y divide-border/50">
          {filtered.slice(0, renderLimit).map((s) => (
            <div
              key={s}
              onClick={() => {
                setSelectedSubject(s);
                setSelectedVersion("latest");
                setCompareVersion("");
                setSampleOutput(null);
              }}
              className={`cursor-pointer truncate px-3 py-2 font-mono ${
                selectedSubject === s ? "bg-primary/15 text-foreground" : "hover:bg-muted/35"
              }`}
            >
              {s}
            </div>
          ))}
          {filtered.length > renderLimit && (
            <div className="p-2">
              <button
                type="button"
                onClick={() => setRenderLimit((n) => n + SUBJECTS_RENDER_STEP)}
                className="w-full rounded border border-border px-2 py-1 text-muted-foreground hover:bg-muted hover:text-foreground"
              >
                Show more ({renderLimit.toLocaleString()} / {filtered.length.toLocaleString()})
              </button>
            </div>
          )}
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-5 space-y-4">
        {!selectedSubject ? (
          <div className="flex h-full items-center justify-center text-muted-foreground">
            Select a subject to inspect versions, diff schemas, or generate sample payloads.
          </div>
        ) : (
          <>
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h2 className="font-mono text-sm font-semibold">{selectedSubject}</h2>
                {schemaQ.data && (
                  <div className="mt-1 text-muted-foreground">
                    Schema ID: <strong className="text-foreground">#{schemaQ.data.id}</strong> · Type:{" "}
                    <strong>{schemaQ.data.schemaType}</strong> · Compatibility:{" "}
                    <strong>{compatQ.data ?? "—"}</strong>
                  </div>
                )}
              </div>

              <div className="flex flex-wrap items-center gap-2">
                <select
                  value={selectedVersion}
                  onChange={(e) => setSelectedVersion(e.target.value)}
                  className="rounded border border-border bg-background px-2 py-1"
                >
                  <option value="latest">Version: latest</option>
                  {versionsQ.data?.map((v) => (
                    <option key={v} value={String(v)}>
                      v{v}
                    </option>
                  ))}
                </select>

                <select
                  value={compareVersion}
                  onChange={(e) => setCompareVersion(e.target.value)}
                  className="rounded border border-border bg-background px-2 py-1"
                >
                  <option value="">Diff with...</option>
                  {versionsQ.data?.map((v) => (
                    <option key={v} value={String(v)}>
                      Compare v{v}
                    </option>
                  ))}
                </select>

                <select
                  disabled={cluster.readOnly}
                  value={compatQ.data ?? "BACKWARD"}
                  onChange={async (e) => {
                    try {
                      await api.srSetCompatibility(cluster.id, e.target.value, selectedSubject);
                      showToast("success", `Compatibility set to ${e.target.value}`);
                      compatQ.refetch();
                    } catch (err) {
                      showToast("error", "Update failed", extractErrorMessage(err).message);
                    }
                  }}
                  className="rounded border border-border bg-background px-2 py-1"
                >
                  {COMPAT_LEVELS.map((l) => (
                    <option key={l} value={l}>
                      Compat: {l}
                    </option>
                  ))}
                </select>

                <button
                  onClick={async () => {
                    if (!schemaQ.data) return;
                    try {
                      const sample = await api.srGenerateSample(
                        schemaQ.data.schemaType,
                        schemaQ.data.schema
                      );
                      setSampleOutput(sample);
                    } catch (err) {
                      showToast("error", "Sample gen failed", extractErrorMessage(err).message);
                    }
                  }}
                  className="flex items-center gap-1 rounded border border-border px-2.5 py-1 hover:bg-muted"
                >
                  <Sparkles className="h-3.5 w-3.5 text-primary" /> Sample JSON
                </button>

                <button
                  disabled={cluster.readOnly}
                  onClick={() => setDeleteTarget(selectedSubject)}
                  className="rounded bg-rose-600 px-2.5 py-1 text-white disabled:opacity-40"
                >
                  <Trash2 className="h-3.5 w-3.5" />
                </button>
              </div>
            </div>

            {schemaQ.data && (
              <div className={compareSchemaQ.data ? "grid grid-cols-2 gap-3" : ""}>
                <div>
                  <div className="mb-1 text-[11px] font-semibold text-muted-foreground">
                    Version {schemaQ.data.version} (ID #{schemaQ.data.id})
                  </div>
                  <pre className="max-h-[420px] overflow-auto rounded-lg border border-border bg-card p-3 font-mono text-[11px]">
                    {schemaText}
                  </pre>
                </div>
                {compareSchemaQ.data && (
                  <div>
                    <div className="mb-1 text-[11px] font-semibold text-muted-foreground">
                      Compare Version {compareSchemaQ.data.version} (ID #{compareSchemaQ.data.id})
                    </div>
                    <pre className="max-h-[420px] overflow-auto rounded-lg border border-border bg-card p-3 font-mono text-[11px]">
                      {compareText}
                    </pre>
                  </div>
                )}
              </div>
            )}

            {sampleOutput && (
              <div>
                <div className="mb-1 font-semibold text-primary">Generated Sample Payload</div>
                <pre className="rounded-lg border border-primary/30 bg-card p-3 font-mono text-[11px]">
                  {sampleOutput}
                </pre>
              </div>
            )}
          </>
        )}
      </div>

      {registerOpen && (
        <div
          onClick={() => setRegisterOpen(false)}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-xs"
        >
          <div
            onClick={(e) => e.stopPropagation()}
            className="w-full max-w-xl rounded-xl border border-border bg-card p-5 space-y-3 shadow-2xl"
          >
            <h3 className="text-sm font-semibold">Register Schema</h3>
            <div className="grid grid-cols-3 gap-2">
              <input
                value={newSubject}
                onChange={(e) => setNewSubject(e.target.value)}
                placeholder="orders-value"
                className="col-span-2 rounded border border-border bg-background px-2.5 py-1.5 font-mono"
              />
              <select
                value={newType}
                onChange={(e) => setNewType(e.target.value)}
                className="rounded border border-border bg-background px-2 py-1.5"
              >
                <option value="AVRO">AVRO</option>
                <option value="JSON">JSON</option>
                <option value="PROTOBUF">PROTOBUF</option>
              </select>
            </div>
            <textarea
              rows={10}
              value={newSchema}
              onChange={(e) => setNewSchema(e.target.value)}
              className="w-full rounded border border-border bg-background p-2.5 font-mono"
            />
            <div className="flex justify-between">
              <button
                onClick={async () => {
                  try {
                    const ok = await api.srCheckCompatibility(
                      cluster.id,
                      newSubject,
                      "latest",
                      newType,
                      newSchema
                    );
                    showToast(
                      ok ? "success" : "error",
                      ok ? "Schema is compatible!" : "Schema is INCOMPATIBLE"
                    );
                  } catch (e) {
                    showToast("info", "Compatibility check", extractErrorMessage(e).message);
                  }
                }}
                className="flex items-center gap-1 rounded border border-border px-3 py-1.5 hover:bg-muted"
              >
                <CheckCircle2 className="h-3.5 w-3.5" /> Check Compatibility
              </button>
              <div className="flex gap-2">
                <button
                  onClick={() => setRegisterOpen(false)}
                  className="rounded border border-border px-3 py-1.5"
                >
                  Cancel
                </button>
                <button
                  onClick={async () => {
                    try {
                      const id = await api.srRegisterSchema(cluster.id, {
                        subject: newSubject,
                        schemaType: newType,
                        schema: newSchema,
                        references: [],
                      });
                      showToast("success", `Registered schema ID #${id}`);
                      setRegisterOpen(false);
                      hardRefreshSubjects();
                    } catch (e) {
                      showToast("error", "Register failed", extractErrorMessage(e).message);
                    }
                  }}
                  className="rounded bg-primary px-4 py-1.5 font-medium text-primary-foreground"
                >
                  Register
                </button>
              </div>
            </div>
          </div>
        </div>
      )}

      <ConfirmDangerDialog
        open={deleteTarget !== null}
        title={`Delete Schema Subject '${deleteTarget ?? ""}'`}
        description="Soft-deletes all versions under this subject."
        confirmTarget={deleteTarget ?? ""}
        onCancel={() => setDeleteTarget(null)}
        onConfirm={async () => {
          if (!deleteTarget) return;
          try {
            await api.srDeleteSubject(cluster.id, deleteTarget, false);
            showToast("success", `Deleted subject '${deleteTarget}'`);
            setSelectedSubject(null);
            hardRefreshSubjects();
          } catch (e) {
            showToast("error", "Delete failed", extractErrorMessage(e).message);
          } finally {
            setDeleteTarget(null);
          }
        }}
      />
    </div>
  );
};
