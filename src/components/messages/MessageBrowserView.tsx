import React, {
  memo,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  useSyncExternalStore,
} from "react";
import { useQuery } from "@tanstack/react-query";
import { useVirtualizer } from "@tanstack/react-virtual";
import {
  AlertTriangle,
  Bookmark,
  CheckCircle2,
  Copy,
  Download,
  FlaskConical,
  GitCompare,
  Pause,
  Play,
  Repeat,
  Send,
  Square,
  X,
} from "lucide-react";
import {
  api,
  extractErrorMessage,
  type ClusterProfileView,
  type FilterMode,
  type KafkaMessageDto,
  type PollingMode,
  type WorkspaceData,
} from "@/bindings";
import { useAppStore } from "@/stores/appStore";
import { useEscapeKey } from "@/hooks/useModalDismiss";
import { t, type Locale } from "@/i18n";
import { ProduceModal } from "./ProduceModal";
import { DiffMessagesModal } from "./DiffMessagesModal";
import { JsonPayloadViewer } from "./JsonPayloadViewer";

interface Props {
  clusterView: ClusterProfileView;
  allClusters: ClusterProfileView[];
  topicName: string;
  partitionCount: number;
  workspace?: WorkspaceData;
  onUpdateWorkspace?: (next: WorkspaceData) => Promise<void> | void;
}

const MAX_RING_BUFFER = 5000;
/** Values are truncated in the stream (cheap IPC); the inspector fetches the full value on demand. */
const STREAM_VALUE_TRUNCATE_BYTES = 2048;
/** Row previews only need the first few hundred characters. */
const ROW_PREVIEW_CHARS = 300;

interface TelemetryState {
  phase: string;
  consumed: string;
  matched: string;
  errors: string;
  rate: number;
}

const INITIAL_TELEMETRY: TelemetryState = {
  phase: "Ready",
  consumed: "0",
  matched: "0",
  errors: "0",
  rate: 0,
};

/**
 * Tiny external store for high-frequency stream telemetry (phase + counters), so updates
 * re-render only the telemetry strip instead of the whole browser + inspector.
 */
function createTelemetryStore() {
  let state = INITIAL_TELEMETRY;
  const listeners = new Set<() => void>();
  return {
    get: () => state,
    set: (patch: Partial<TelemetryState>) => {
      state = { ...state, ...patch };
      listeners.forEach((l) => l());
    },
    subscribe: (listener: () => void) => {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
  };
}
type TelemetryStore = ReturnType<typeof createTelemetryStore>;

const TelemetryStats: React.FC<{ store: TelemetryStore }> = ({ store }) => {
  const s = useSyncExternalStore(store.subscribe, store.get);
  return (
    <div className="flex items-center gap-3">
      <span>
        Phase: <strong className="text-foreground">{s.phase}</strong>
      </span>
      <span>Scanned: {s.consumed}</span>
      <span>Matched: {s.matched}</span>
      <span>Rate: {s.rate} msg/s</span>
      {Number(s.errors) > 0 && <span className="text-amber-400">Filter Errors: {s.errors}</span>}
    </div>
  );
};

export const MessageBrowserView: React.FC<Props> = ({
  clusterView,
  allClusters,
  topicName,
  partitionCount,
  workspace,
  onUpdateWorkspace,
}) => {
  const cluster = clusterView.profile;
  const showToast = useAppStore((s) => s.showToast);
  const locale = useAppStore((s) => s.locale);
  const diffMessages = useAppStore((s) => s.diffMessages);
  const setDiffSlot = useAppStore((s) => s.setDiffSlot);

  const [mode, setMode] = useState<PollingMode>("LATEST");
  const [pageSize, setPageSize] = useState(100);
  const [partitionFilter, setPartitionFilter] = useState<string>("all");
  const [offsetInput, setOffsetInput] = useState("0");
  const [timestampInput, setTimestampInput] = useState("");
  const [keySerde, setKeySerde] = useState(cluster.defaultKeySerde || "auto");
  const [valueSerde, setValueSerde] = useState(cluster.defaultValueSerde || "auto");
  const [isolationLevel, setIsolationLevel] = useState("read_uncommitted");

  const [filterMode, setFilterMode] = useState<FilterMode>("substring");
  const [filterExpr, setFilterExpr] = useState("");
  const [testFilterMsg, setTestFilterMsg] = useState<string | null>(null);

  const [messages, setMessages] = useState<KafkaMessageDto[]>([]);
  const [selectedMsg, setSelectedMsg] = useState<KafkaMessageDto | null>(null);
  const [streaming, setStreaming] = useState(false);
  const [paused, setPaused] = useState(false);
  const [telemetry] = useState(createTelemetryStore);
  // SerDes used by the current result set (the selects may change after fetching).
  const [streamSerdes, setStreamSerdes] = useState({ key: keySerde, value: valueSerde });
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [reachedLimit, setReachedLimit] = useState(false);

  const [produceOpen, setProduceOpen] = useState(false);
  const [diffOpen, setDiffOpen] = useState(false);
  const [replayOpen, setReplayOpen] = useState(false);
  const [replayTargetCluster, setReplayTargetCluster] = useState(cluster.id);
  const [replayTargetTopic, setReplayTargetTopic] = useState(topicName);
  const [drawerWidth, setDrawerWidth] = useState(460);
  const [resizingDrawer, setResizingDrawer] = useState(false);
  const [savingFilter, setSavingFilter] = useState(false);
  const [filterNameInput, setFilterNameInput] = useState("");

  const streamIdRef = useRef<string | null>(null);
  // Incremented per stream start/stop: events from superseded streams are ignored.
  const streamGenRef = useRef(0);
  const listParentRef = useRef<HTMLDivElement>(null);
  const messagesRef = useRef(messages);
  messagesRef.current = messages;
  const selectedMsgRef = useRef(selectedMsg);
  selectedMsgRef.current = selectedMsg;

  // Streamed values are truncated; load the full message for the inspector (cached per offset).
  const needsFull = Boolean(selectedMsg?.valueTruncated);
  const fullQ = useQuery({
    queryKey: [
      "message-full",
      cluster.id,
      topicName,
      selectedMsg?.partition,
      selectedMsg?.offset,
      streamSerdes.key,
      streamSerdes.value,
    ],
    queryFn: () =>
      api.getMessageFull(
        cluster.id,
        topicName,
        selectedMsg!.partition,
        selectedMsg!.offset,
        streamSerdes.key,
        streamSerdes.value
      ),
    enabled: needsFull,
    staleTime: Infinity,
    gcTime: 60_000,
    retry: false,
  });
  /** The selected message with its full value, or null while it is still loading. */
  const detailMsg: KafkaMessageDto | null = !selectedMsg
    ? null
    : needsFull
    ? fullQ.data ?? null
    : selectedMsg;

  useEscapeKey(replayOpen, () => setReplayOpen(false));

  const rowVirtualizer = useVirtualizer({
    count: messages.length,
    getScrollElement: () => listParentRef.current,
    estimateSize: () => 34,
    overscan: 15,
  });

  useEffect(() => {
    if (!resizingDrawer) return;
    const handleMouseMove = (e: MouseEvent) => {
      const maxWidth = Math.max(420, window.innerWidth - 320);
      const next = Math.min(maxWidth, Math.max(320, window.innerWidth - e.clientX));
      setDrawerWidth(Math.round(next));
    };
    const handleMouseUp = () => setResizingDrawer(false);
    document.body.style.cursor = "col-resize";
    window.addEventListener("mousemove", handleMouseMove);
    window.addEventListener("mouseup", handleMouseUp);
    return () => {
      document.body.style.cursor = "";
      window.removeEventListener("mousemove", handleMouseMove);
      window.removeEventListener("mouseup", handleMouseUp);
    };
  }, [resizingDrawer]);

  useEffect(() => {
    if (produceOpen || diffOpen || replayOpen) return;

    // Reads messages/selection from refs so the listener is not re-registered per stream batch.
    const handleKeyDown = (e: KeyboardEvent) => {
      const msgs = messagesRef.current;
      if (msgs.length === 0) return;
      const target = e.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === "INPUT" ||
          target.tagName === "TEXTAREA" ||
          target.tagName === "SELECT" ||
          target.isContentEditable)
      ) {
        return;
      }

      const current = selectedMsgRef.current;
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        const currentIdx = current
          ? msgs.findIndex((m) => m.partition === current.partition && m.offset === current.offset)
          : -1;
        const nextIdx =
          e.key === "ArrowDown"
            ? currentIdx < 0
              ? 0
              : Math.min(msgs.length - 1, currentIdx + 1)
            : currentIdx < 0
            ? 0
            : Math.max(0, currentIdx - 1);
        const nextMsg = msgs[nextIdx];
        if (nextMsg) {
          setSelectedMsg(nextMsg);
          rowVirtualizer.scrollToIndex(nextIdx, { align: "auto" });
        }
      } else if (e.key === "Escape" && current) {
        e.preventDefault();
        setSelectedMsg(null);
      }
    };

    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [produceOpen, diffOpen, replayOpen, rowVirtualizer]);

  const savedFilters = useMemo(
    () =>
      (workspace?.savedFilters ?? []).filter(
        (f) => f.clusterId === cluster.id && (!f.topic || f.topic === topicName)
      ),
    [workspace, cluster.id, topicName]
  );

  const handleSaveFilter = async () => {
    const name = filterNameInput.trim();
    if (!name || !filterExpr.trim() || !onUpdateWorkspace) return;
    const entry = {
      id: `filter-${Date.now()}`,
      clusterId: cluster.id,
      topic: topicName,
      name,
      filterType: filterMode,
      expression: filterExpr,
    };
    try {
      await onUpdateWorkspace({
        pinnedTopics: workspace?.pinnedTopics ?? {},
        savedFilters: [...(workspace?.savedFilters ?? []), entry],
        savedPayloads: workspace?.savedPayloads ?? [],
      });
      setFilterNameInput("");
      setSavingFilter(false);
      showToast("success", `Saved filter '${name}'`);
    } catch (e) {
      showToast("error", "Failed to save filter", extractErrorMessage(e).message);
    }
  };

  const handleDeleteSavedFilter = async (id: string) => {
    if (!onUpdateWorkspace) return;
    try {
      await onUpdateWorkspace({
        pinnedTopics: workspace?.pinnedTopics ?? {},
        savedFilters: (workspace?.savedFilters ?? []).filter((f) => f.id !== id),
        savedPayloads: workspace?.savedPayloads ?? [],
      });
    } catch (e) {
      showToast("error", "Failed to delete filter", extractErrorMessage(e).message);
    }
  };

  useEffect(() => {
    return () => {
      streamGenRef.current += 1;
      if (streamIdRef.current) {
        api.cancelMessageStream(streamIdRef.current).catch(() => {});
        streamIdRef.current = null;
      }
    };
  }, []);

  const stopStream = async () => {
    streamGenRef.current += 1;
    if (streamIdRef.current) {
      const sid = streamIdRef.current;
      streamIdRef.current = null;
      await api.cancelMessageStream(sid).catch(() => {});
    }
    setStreaming(false);
    setPaused(false);
    telemetry.set({ phase: "Stopped" });
  };

  const runBrowse = async (cursorId?: string | null) => {
    await stopStream();
    if (!cursorId) {
      setMessages([]);
      setSelectedMsg(null);
      setNextCursor(null);
    }
    const gen = ++streamGenRef.current;
    const isCurrent = () => streamGenRef.current === gen;
    setStreaming(true);
    setPaused(false);
    setReachedLimit(false);
    setStreamSerdes({ key: keySerde, value: valueSerde });
    telemetry.set({ phase: "Starting stream..." });

    const parts = partitionFilter === "all" ? [] : [Number(partitionFilter)];
    const partitionOffsets: Record<number, string> = {};
    if (mode === "FROM_OFFSET" || mode === "TO_OFFSET") {
      const targetParts =
        parts.length > 0 ? parts : Array.from({ length: partitionCount }, (_, i) => i);
      for (const p of targetParts) {
        partitionOffsets[p] = offsetInput || "0";
      }
    }

    try {
      const sid = await api.startMessageStream(
        cluster.id,
        {
          topic: topicName,
          mode,
          pageSize,
          partitions: parts,
          partitionOffsets,
          timestampMs:
            (mode === "FROM_TIMESTAMP" || mode === "TO_TIMESTAMP") && timestampInput
              ? String(new Date(timestampInput).getTime())
              : null,
          cursorId: cursorId ?? null,
          filter: {
            mode: filterExpr.trim() ? filterMode : "none",
            expression: filterExpr,
            caseSensitive: false,
            searchKey: true,
            searchValue: true,
            searchHeaders: true,
          },
          keySerde,
          valueSerde,
          isolationLevel,
          valueTruncateBytes: STREAM_VALUE_TRUNCATE_BYTES,
          maxScanMessages: 100000,
          maxScanMs: 30000,
        },
        (evt) => {
          if (!isCurrent()) return;
          if (evt.kind === "phase") {
            telemetry.set({ phase: evt.name });
          } else if (evt.kind === "messages") {
            setMessages((prev) => {
              const merged = [...prev, ...evt.messages];
              return merged.length > MAX_RING_BUFFER
                ? merged.slice(merged.length - MAX_RING_BUFFER)
                : merged;
            });
          } else if (evt.kind === "consuming") {
            telemetry.set({
              consumed: evt.messages_consumed,
              matched: evt.matched_count,
              errors: evt.filter_apply_errors,
              rate: evt.msg_per_sec,
            });
          } else if (evt.kind === "done") {
            setStreaming(false);
            setNextCursor(evt.next_cursor ?? null);
            setReachedLimit(evt.reached_scan_limit);
            telemetry.set({ phase: "Done" });
            streamIdRef.current = null;
          } else if (evt.kind === "error") {
            setStreaming(false);
            telemetry.set({ phase: `Error: ${evt.error.message}` });
            showToast("error", evt.error.message, evt.error.hint ?? undefined);
            streamIdRef.current = null;
          }
        }
      );
      if (!isCurrent()) {
        // Stopped, restarted or unmounted while the stream was starting: don't leak it.
        api.cancelMessageStream(sid).catch(() => {});
        return;
      }
      streamIdRef.current = sid;
    } catch (e) {
      if (!isCurrent()) return;
      setStreaming(false);
      showToast("error", "Stream failed", extractErrorMessage(e).message);
    }
  };

  const handleTogglePause = async () => {
    if (!streamIdRef.current) return;
    const next = !paused;
    await api.pauseMessageStream(streamIdRef.current, next);
    setPaused(next);
  };

  const handleTestFilter = async () => {
    const sample = detailMsg ?? selectedMsg ?? messages[0];
    const res = await api.testMessageFilter(
      {
        mode: filterMode,
        expression: filterExpr,
        caseSensitive: false,
        searchKey: true,
        searchValue: true,
        searchHeaders: true,
      },
      sample?.key ?? "sample-key",
      sample?.value ?? '{"status":"FAILED"}',
      sample?.headers.map((h) => [h.key, h.value ?? ""]) ?? []
    );
    if (!res.valid) {
      setTestFilterMsg(`Syntax error: ${res.error}`);
    } else if (res.error) {
      setTestFilterMsg(`Eval error: ${res.error}`);
    } else {
      setTestFilterMsg(res.matched ? "Matched sample message!" : "Did NOT match sample message.");
    }
  };

  const handleExport = async (format: "json" | "jsonl" | "csv") => {
    if (messages.length === 0) return;
    const outPath = `/tmp/${topicName}-${Date.now()}.${format}`;
    try {
      const count = await api.exportMessages(messages, format, outPath);
      // Export uses the streamed rows, whose values are truncated to keep IPC cheap.
      const truncated = messages.reduce((n, m) => n + (m.valueTruncated ? 1 : 0), 0);
      showToast(
        "success",
        `Exported ${count} messages to ${outPath}`,
        truncated > 0
          ? `${truncated} ${t(locale, "exportTruncatedValues")} (${STREAM_VALUE_TRUNCATE_BYTES} B)`
          : undefined
      );
    } catch (e) {
      showToast("error", "Export failed", extractErrorMessage(e).message);
    }
  };

  // Stable callbacks so the memoized inspector doesn't re-render on every stream batch.
  const refetchFull = fullQ.refetch;
  const retryFull = useCallback(() => {
    void refetchFull();
  }, [refetchFull]);
  const startResize = useCallback(() => setResizingDrawer(true), []);
  const closeInspector = useCallback(() => setSelectedMsg(null), []);
  const openReplay = useCallback(() => setReplayOpen(true), []);
  const handleDiffA = useCallback(
    (m: KafkaMessageDto) => {
      setDiffSlot(0, m);
      showToast("info", "Set as Diff Left (A)");
    },
    [setDiffSlot, showToast]
  );
  const handleDiffB = useCallback(
    (m: KafkaMessageDto) => {
      setDiffSlot(1, m);
      setDiffOpen(true);
    },
    [setDiffSlot]
  );
  const handleCopyValue = useCallback(
    (m: KafkaMessageDto) => {
      navigator.clipboard?.writeText(m.value ?? "");
      showToast("success", "Copied value to clipboard");
    },
    [showToast]
  );

  return (
    <div className="flex h-full flex-col overflow-hidden text-xs">
      {/* Toolbar Row 1: Polling & SerDe Controls */}
      <div className="flex flex-wrap items-center gap-2 border-b border-border bg-card/50 px-4 py-2">
        <select
          value={mode}
          onChange={(e) => setMode(e.target.value as PollingMode)}
          className="rounded border border-border bg-background px-2 py-1"
        >
          <option value="LATEST">Latest (Backward)</option>
          <option value="EARLIEST">Earliest (Forward)</option>
          <option value="FROM_OFFSET">From Offset</option>
          <option value="TO_OFFSET">To Offset</option>
          <option value="FROM_TIMESTAMP">From Timestamp</option>
          <option value="TO_TIMESTAMP">To Timestamp</option>
          <option value="TAILING">Live Tail</option>
        </select>

        {(mode === "FROM_OFFSET" || mode === "TO_OFFSET") && (
          <input
            value={offsetInput}
            onChange={(e) => setOffsetInput(e.target.value)}
            placeholder="Offset"
            className="w-24 rounded border border-border bg-background px-2 py-1 font-mono"
          />
        )}

        {(mode === "FROM_TIMESTAMP" || mode === "TO_TIMESTAMP") && (
          <input
            type="datetime-local"
            value={timestampInput}
            onChange={(e) => setTimestampInput(e.target.value)}
            className="rounded border border-border bg-background px-2 py-1"
          />
        )}

        <select
          value={partitionFilter}
          onChange={(e) => setPartitionFilter(e.target.value)}
          className="rounded border border-border bg-background px-2 py-1"
        >
          <option value="all">All Partitions ({partitionCount})</option>
          {Array.from({ length: partitionCount }, (_, i) => (
            <option key={i} value={String(i)}>
              Partition {i}
            </option>
          ))}
        </select>

        <select
          value={pageSize}
          onChange={(e) => setPageSize(Number(e.target.value))}
          className="rounded border border-border bg-background px-2 py-1"
        >
          {[50, 100, 250, 500].map((n) => (
            <option key={n} value={n}>
              Limit: {n}
            </option>
          ))}
        </select>

        <select
          value={keySerde}
          onChange={(e) => setKeySerde(e.target.value)}
          title="Key SerDe"
          className="rounded border border-border bg-background px-2 py-1"
        >
          <option value="auto">Key: Auto</option>
          <option value="string">Key: String</option>
          <option value="json">Key: JSON</option>
          <option value="int64">Key: Int64</option>
          <option value="uuid">Key: UUID</option>
          <option value="hex">Key: Hex</option>
          <option value="schema_registry">Key: Schema Registry</option>
        </select>

        <select
          value={valueSerde}
          onChange={(e) => setValueSerde(e.target.value)}
          title="Value SerDe"
          className="rounded border border-border bg-background px-2 py-1"
        >
          <option value="auto">Val: Auto</option>
          <option value="json">Val: JSON</option>
          <option value="string">Val: String</option>
          <option value="schema_registry">Val: Schema Registry</option>
          <option value="protobuf_raw">Val: Protobuf Raw</option>
          <option value="msgpack">Val: MessagePack</option>
          <option value="avro_embedded">Val: Avro Embedded</option>
          <option value="hex">Val: Hex</option>
        </select>

        <select
          value={isolationLevel}
          onChange={(e) => setIsolationLevel(e.target.value)}
          className="rounded border border-border bg-background px-2 py-1"
        >
          <option value="read_uncommitted">read_uncommitted</option>
          <option value="read_committed">read_committed</option>
        </select>

        <div className="ml-auto flex items-center gap-1.5">
          {!streaming ? (
            <button
              onClick={() => runBrowse(null)}
              className="flex items-center gap-1 rounded bg-primary px-3 py-1 font-medium text-primary-foreground"
            >
              <Play className="h-3 w-3" /> {mode === "TAILING" ? "Start Tail" : "Fetch"}
            </button>
          ) : (
            <>
              <button
                onClick={handleTogglePause}
                className="flex items-center gap-1 rounded border border-border px-2.5 py-1 hover:bg-muted"
              >
                {paused ? <Play className="h-3 w-3" /> : <Pause className="h-3 w-3" />}
                {paused ? "Resume" : "Pause"}
              </button>
              <button
                onClick={stopStream}
                className="flex items-center gap-1 rounded bg-rose-600 px-2.5 py-1 text-white"
              >
                <Square className="h-3 w-3" /> Stop
              </button>
            </>
          )}

          <button
            disabled={cluster.readOnly}
            onClick={() => setProduceOpen(true)}
            className="flex items-center gap-1 rounded border border-primary/50 bg-primary/10 px-2.5 py-1 font-medium text-primary hover:bg-primary/20 disabled:opacity-40"
          >
            <Send className="h-3 w-3" /> Produce
          </button>
        </div>
      </div>

      {/* Toolbar Row 2: Substring / Regex / CEL Smart Filter + Export + Diff */}
      <div className="flex flex-wrap items-center gap-2 border-b border-border px-4 py-1.5">
        <select
          value={filterMode}
          onChange={(e) => setFilterMode(e.target.value as FilterMode)}
          className="rounded border border-border bg-background px-2 py-1"
        >
          <option value="substring">Substring (Unicode-safe)</option>
          <option value="regex">Regex</option>
          <option value="cel">Smart Filter (CEL)</option>
        </select>
        <input
          value={filterExpr}
          onChange={(e) => setFilterExpr(e.target.value)}
          onKeyDown={(e) => e.key === "Enter" && runBrowse(null)}
          placeholder={
            filterMode === "cel"
              ? 'record.value.status == "FAILED" && record.headers["region"] == "ap-southeast-1"'
              : "Filter key, value, or headers..."
          }
          className="flex-1 min-w-[240px] rounded border border-border bg-background px-2.5 py-1 font-mono outline-none focus:border-primary"
        />
        <button
          onClick={handleTestFilter}
          disabled={!filterExpr.trim()}
          className="flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
        >
          <FlaskConical className="h-3 w-3" /> Test Filter
        </button>

        {onUpdateWorkspace &&
          (!savingFilter ? (
            <button
              type="button"
              onClick={() => setSavingFilter(true)}
              disabled={!filterExpr.trim()}
              title={t(locale, "saveFilter")}
              className="flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
            >
              <Bookmark className="h-3 w-3" /> {t(locale, "saveFilter")}
            </button>
          ) : (
            <div className="flex items-center gap-1">
              <input
                value={filterNameInput}
                onChange={(e) => setFilterNameInput(e.target.value)}
                onKeyDown={(e) => e.key === "Enter" && handleSaveFilter()}
                placeholder={t(locale, "filterNamePlaceholder")}
                autoFocus
                className="w-32 rounded border border-border bg-background px-2 py-1 text-xs outline-none focus:border-primary"
              />
              <button
                type="button"
                disabled={!filterNameInput.trim()}
                onClick={handleSaveFilter}
                className="rounded bg-primary px-2 py-1 font-medium text-primary-foreground disabled:opacity-40"
              >
                {t(locale, "save")}
              </button>
              <button
                type="button"
                onClick={() => {
                  setSavingFilter(false);
                  setFilterNameInput("");
                }}
                className="rounded border border-border px-1.5 py-1 hover:bg-muted"
              >
                {t(locale, "cancel")}
              </button>
            </div>
          ))}

        <button
          disabled={!diffMessages[0] && !diffMessages[1]}
          onClick={() => setDiffOpen(true)}
          className="flex items-center gap-1 rounded border border-border px-2 py-1 hover:bg-muted disabled:opacity-40"
        >
          <GitCompare className="h-3 w-3" /> Diff ({Number(Boolean(diffMessages[0])) + Number(Boolean(diffMessages[1]))}/2)
        </button>

        <div className="flex items-center gap-1">
          <Download className="h-3 w-3 text-muted-foreground" />
          {(["json", "jsonl", "csv"] as const).map((fmt) => (
            <button
              key={fmt}
              disabled={messages.length === 0}
              onClick={() => handleExport(fmt)}
              title={t(locale, "exportTruncatedHint")}
              className="rounded border border-border px-1.5 py-0.5 uppercase hover:bg-muted disabled:opacity-40"
            >
              {fmt}
            </button>
          ))}
        </div>
      </div>

      {savedFilters.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5 border-b border-border/70 bg-card/30 px-4 py-1 text-[11px]">
          <span className="flex items-center gap-1 text-muted-foreground">
            <Bookmark className="h-3 w-3 text-primary" /> {t(locale, "savedFilters")}:
          </span>
          {savedFilters.map((sf) => (
            <div
              key={sf.id}
              className="inline-flex items-center rounded border border-border bg-background text-[11px]"
            >
              <button
                type="button"
                title={`${sf.filterType}: ${sf.expression}`}
                onClick={() => {
                  if (
                    sf.filterType === "substring" ||
                    sf.filterType === "regex" ||
                    sf.filterType === "cel"
                  ) {
                    setFilterMode(sf.filterType);
                  }
                  setFilterExpr(sf.expression);
                }}
                className="px-2 py-0.5 hover:bg-muted"
              >
                <span className="mr-1 font-mono text-[10px] uppercase text-muted-foreground">
                  {sf.filterType}
                </span>
                {sf.name}
              </button>
              {onUpdateWorkspace && (
                <button
                  type="button"
                  onClick={() => handleDeleteSavedFilter(sf.id)}
                  aria-label={`Delete filter ${sf.name}`}
                  className="border-l border-border px-1 py-0.5 text-muted-foreground hover:bg-rose-500/15 hover:text-rose-400"
                >
                  <X className="h-2.5 w-2.5" />
                </button>
              )}
            </div>
          ))}
        </div>
      )}

      {testFilterMsg && (
        <div className="border-b border-border bg-muted/40 px-4 py-1 text-[11px] flex items-center justify-between">
          <span>{testFilterMsg}</span>
          <button onClick={() => setTestFilterMsg(null)} className="text-muted-foreground hover:text-foreground">
            Dismiss
          </button>
        </div>
      )}

      {/* Telemetry Strip */}
      <div className="flex items-center justify-between border-b border-border bg-card/30 px-4 py-1 text-[11px] text-muted-foreground">
        <TelemetryStats store={telemetry} />
        <div className="flex items-center gap-2">
          {reachedLimit && <span className="text-amber-400">Scan limit reached</span>}
          {nextCursor && !streaming && (
            <button
              onClick={() => runBrowse(nextCursor)}
              className="rounded bg-primary/20 px-2 py-0.5 font-medium text-primary hover:bg-primary/30"
            >
              Scan Next Page →
            </button>
          )}
        </div>
      </div>

      {/* Main Split: Virtualized Message List + Detail Drawer */}
      <div className="flex flex-1 overflow-hidden">
        <div ref={listParentRef} className="flex-1 overflow-y-auto">
          <div className="sticky top-0 z-10 grid grid-cols-[60px_90px_145px_150px_1fr] border-b border-border bg-card px-3 py-1.5 font-semibold text-muted-foreground">
            <span>Part</span>
            <span>Offset</span>
            <span>Timestamp</span>
            <span>Key</span>
            <span>Value Preview</span>
          </div>
          <div style={{ height: `${rowVirtualizer.getTotalSize()}px`, position: "relative" }}>
            {rowVirtualizer.getVirtualItems().map((vRow) => {
              const m = messages[vRow.index];
              const isSelected =
                selectedMsg?.partition === m.partition && selectedMsg?.offset === m.offset;
              return (
                <div
                  key={`${m.partition}-${m.offset}`}
                  onClick={() => setSelectedMsg(m)}
                  style={{
                    position: "absolute",
                    top: 0,
                    left: 0,
                    width: "100%",
                    height: `${vRow.size}px`,
                    transform: `translateY(${vRow.start}px)`,
                  }}
                  className={`grid cursor-pointer grid-cols-[60px_90px_145px_150px_1fr] items-center border-b border-border/40 px-3 font-mono text-[11px] ${
                    isSelected ? "bg-primary/15" : "hover:bg-muted/35"
                  }`}
                >
                  <span>{m.partition}</span>
                  <span>{m.offset}</span>
                  <span className="truncate text-muted-foreground">
                    {Number(m.timestampMs) > 0
                      ? new Date(Number(m.timestampMs)).toISOString().replace("T", " ").slice(0, 19)
                      : "—"}
                  </span>
                  <span className="truncate pr-2">
                    {m.key === null || m.key === undefined ? (
                      <em className="text-muted-foreground/60">null</em>
                    ) : (
                      m.key
                    )}
                  </span>
                  <span className="truncate">
                    {m.value === null || m.value === undefined ? (
                      <span className="rounded bg-rose-500/15 px-1 text-[10px] text-rose-400">
                        TOMBSTONE (null)
                      </span>
                    ) : (
                      m.value.slice(0, ROW_PREVIEW_CHARS).replace(/\s+/g, " ")
                    )}
                  </span>
                </div>
              );
            })}
          </div>
          {messages.length === 0 && !streaming && (
            <div className="py-16 text-center text-muted-foreground">
              Click <strong>Fetch</strong> or <strong>Start Tail</strong> to inspect messages (strictly read-only, never commits offsets).
            </div>
          )}
        </div>

        {/* Detail Inspector */}
        {selectedMsg && (
          <MessageInspector
            msg={selectedMsg}
            detailMsg={detailMsg}
            fullLoading={needsFull && fullQ.isFetching && !fullQ.data}
            fullError={fullQ.error ? extractErrorMessage(fullQ.error).message : null}
            onRetryFull={retryFull}
            locale={locale}
            width={drawerWidth}
            resizing={resizingDrawer}
            onStartResize={startResize}
            onClose={closeInspector}
            onDiffA={handleDiffA}
            onDiffB={handleDiffB}
            onReplay={openReplay}
            onCopyValue={handleCopyValue}
          />
        )}
      </div>

      <ProduceModal
        open={produceOpen}
        clusterId={cluster.id}
        topicName={topicName}
        partitionCount={partitionCount}
        workspace={workspace}
        onUpdateWorkspace={onUpdateWorkspace}
        onClose={() => setProduceOpen(false)}
        onProduced={() => runBrowse(null)}
      />

      <DiffMessagesModal
        open={diffOpen}
        left={diffMessages[0]}
        right={diffMessages[1]}
        onClose={() => setDiffOpen(false)}
      />

      {replayOpen && detailMsg && (
        <div
          onClick={() => setReplayOpen(false)}
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-xs"
        >
          <div
            onClick={(e) => e.stopPropagation()}
            className="w-full max-w-md rounded-xl border border-border bg-card p-5 space-y-3 shadow-2xl"
          >
            <h3 className="text-sm font-semibold">Replay Message</h3>
            <p className="text-muted-foreground">
              Copies key, value, and headers to the target cluster/topic. Target cluster Production Guard applies.
            </p>
            <div>
              <label className="text-muted-foreground">Target Cluster</label>
              <select
                value={replayTargetCluster}
                onChange={(e) => setReplayTargetCluster(e.target.value)}
                className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
              >
                {allClusters.map((c) => (
                  <option key={c.profile.id} value={c.profile.id}>
                    {c.profile.name} ({c.profile.environment}
                    {c.profile.readOnly ? " · READ-ONLY" : ""})
                  </option>
                ))}
              </select>
            </div>
            <div>
              <label className="text-muted-foreground">Target Topic</label>
              <input
                value={replayTargetTopic}
                onChange={(e) => setReplayTargetTopic(e.target.value)}
                className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
              />
            </div>
            <div className="flex justify-end gap-2 pt-2">
              <button
                onClick={() => setReplayOpen(false)}
                className="rounded border border-border px-3 py-1.5"
              >
                Cancel
              </button>
              <button
                onClick={async () => {
                  try {
                    const res = await api.replayMessage({
                      targetClusterId: replayTargetCluster,
                      targetTopic: replayTargetTopic,
                      key: detailMsg.key ?? null,
                      value: detailMsg.value ?? null,
                      headers: detailMsg.headers.map((h) => [h.key, h.value ?? null]),
                    });
                    showToast(
                      "success",
                      `Replayed to ${replayTargetTopic} [P${res.partition}@${res.offset}]`
                    );
                    setReplayOpen(false);
                  } catch (e) {
                    showToast("error", "Replay blocked/failed", extractErrorMessage(e).message);
                  }
                }}
                className="flex items-center gap-1 rounded bg-primary px-3.5 py-1.5 font-medium text-primary-foreground"
              >
                <CheckCircle2 className="h-3.5 w-3.5" /> Replay Now
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};

interface MessageInspectorProps {
  /** Streamed (possibly truncated) message: used for the header and metadata. */
  msg: KafkaMessageDto;
  /** Same message with its full value, or null while loading. */
  detailMsg: KafkaMessageDto | null;
  fullLoading: boolean;
  fullError: string | null;
  onRetryFull: () => void;
  locale: Locale;
  width: number;
  resizing: boolean;
  onStartResize: () => void;
  onClose: () => void;
  onDiffA: (m: KafkaMessageDto) => void;
  onDiffB: (m: KafkaMessageDto) => void;
  onReplay: () => void;
  onCopyValue: (m: KafkaMessageDto) => void;
}

const MessageInspector = memo(function MessageInspector({
  msg,
  detailMsg,
  fullLoading,
  fullError,
  onRetryFull,
  locale,
  width,
  resizing,
  onStartResize,
  onClose,
  onDiffA,
  onDiffB,
  onReplay,
  onCopyValue,
}: MessageInspectorProps) {
  const m = detailMsg ?? msg;
  const actionsDisabled = detailMsg === null;
  return (
    <div
      style={{ width: `${width}px` }}
      className="relative flex shrink-0 flex-col border-l border-border bg-card/50 overflow-hidden"
    >
      <div
        role="separator"
        aria-orientation="vertical"
        aria-label="Resize detail inspector"
        onMouseDown={(e) => {
          e.preventDefault();
          onStartResize();
        }}
        className={`absolute inset-y-0 left-0 z-10 w-1 cursor-col-resize transition-colors hover:bg-primary/50 ${
          resizing ? "bg-primary/60" : "bg-transparent"
        }`}
      />
      <div className="flex items-center justify-between border-b border-border px-3 py-2">
        <div className="flex items-center gap-2 min-w-0">
          <span className="font-mono font-semibold truncate">
            P{msg.partition} @ {msg.offset}
          </span>
          <span className="hidden xl:inline text-[10px] text-muted-foreground">
            {t(locale, "keyboardNavHint")}
          </span>
        </div>
        <div className="flex items-center gap-1.5 shrink-0">
          <button
            type="button"
            disabled={actionsDisabled}
            onClick={() => detailMsg && onDiffA(detailMsg)}
            className="rounded border border-border px-1.5 py-0.5 hover:bg-muted disabled:opacity-40"
          >
            Diff A
          </button>
          <button
            type="button"
            disabled={actionsDisabled}
            onClick={() => detailMsg && onDiffB(detailMsg)}
            className="rounded border border-border px-1.5 py-0.5 hover:bg-muted disabled:opacity-40"
          >
            Diff B
          </button>
          <button
            type="button"
            disabled={actionsDisabled}
            onClick={onReplay}
            className="flex items-center gap-1 rounded border border-border px-1.5 py-0.5 hover:bg-muted disabled:opacity-40"
          >
            <Repeat className="h-3 w-3" /> Replay
          </button>
          <button
            type="button"
            disabled={actionsDisabled}
            onClick={() => detailMsg && onCopyValue(detailMsg)}
            title={t(locale, "copyValue")}
            className="rounded border border-border p-1 hover:bg-muted disabled:opacity-40"
          >
            <Copy className="h-3 w-3" />
          </button>
          <button
            type="button"
            onClick={onClose}
            title="Close inspector (Esc)"
            aria-label="Close detail inspector"
            className="rounded p-1 text-muted-foreground hover:bg-muted hover:text-foreground"
          >
            <X className="h-3.5 w-3.5" />
          </button>
        </div>
      </div>

      <div className="flex-1 overflow-y-auto p-3 space-y-3">
        {m.warning && (
          <div className="flex items-start gap-1.5 rounded border border-amber-500/40 bg-amber-500/10 p-2 text-[11px] text-amber-300">
            <AlertTriangle className="h-3.5 w-3.5 shrink-0 mt-0.5" />
            <span>{m.warning}</span>
          </div>
        )}

        <div className="grid grid-cols-2 gap-1.5 rounded border border-border/60 bg-background/60 p-2 text-[11px]">
          <div>Timestamp: <span className="font-mono">{m.timestampMs} ({m.timestampType})</span></div>
          <div>Sizes: <span className="font-mono">K={m.keySize}B · V={m.valueSize}B</span></div>
          <div>Key SerDe: <span className="font-mono">{m.keySerde}</span></div>
          <div>Val SerDe: <span className="font-mono">{m.valueSerde}{m.valueSchemaId ? ` (#${m.valueSchemaId})` : ""}</span></div>
        </div>

        <div>
          <div className="text-[11px] font-semibold text-muted-foreground mb-1">Key</div>
          <pre className="rounded border border-border bg-background p-2 font-mono text-[11px] whitespace-pre-wrap break-all">
            {m.key ?? "null"}
          </pre>
        </div>

        <div>
          <div className="flex items-center justify-between mb-1">
            <span className="text-[11px] font-semibold text-muted-foreground">Value</span>
          </div>
          {detailMsg ? (
            <JsonPayloadViewer raw={detailMsg.value} isJsonHint={detailMsg.valueFormat === "json"} />
          ) : fullError && !fullLoading ? (
            <div className="space-y-1.5">
              <div className="flex items-center justify-between gap-2 rounded border border-rose-500/40 bg-rose-500/10 p-2 text-[11px] text-rose-400">
                <span>
                  {t(locale, "loadFullValueFailed")}: {fullError}
                </span>
                <button
                  type="button"
                  onClick={onRetryFull}
                  className="shrink-0 rounded border border-border px-1.5 py-0.5 text-foreground hover:bg-muted"
                >
                  {t(locale, "retry")}
                </button>
              </div>
              <div className="text-[10px] text-amber-400">
                {t(locale, "truncatedPreview")} ({msg.valueSize} B)
              </div>
              <pre className="max-h-96 overflow-auto rounded border border-border bg-background p-2.5 font-mono text-[11px] whitespace-pre-wrap break-all">
                {msg.value ?? "null"}
              </pre>
            </div>
          ) : (
            <div className="rounded border border-border bg-background p-2.5 text-[11px] text-muted-foreground animate-pulse">
              {t(locale, "loadingFullValue")} ({msg.valueSize} B)…
            </div>
          )}
        </div>

        <div>
          <div className="text-[11px] font-semibold text-muted-foreground mb-1">
            Headers ({m.headers.length})
          </div>
          {m.headers.length === 0 ? (
            <div className="text-[11px] text-muted-foreground">No headers</div>
          ) : (
            <div className="space-y-1">
              {m.headers.map((h, i) => (
                <div
                  key={i}
                  className="flex items-center justify-between rounded border border-border/50 bg-background px-2 py-1 font-mono text-[11px]"
                >
                  <span className="font-semibold text-primary">{h.key}</span>
                  <span className="truncate ml-2">
                    {h.value ?? "null"}{" "}
                    {h.isBinary && (
                      <span className="rounded bg-amber-500/20 px-1 text-[9px] text-amber-300">
                        base64
                      </span>
                    )}
                  </span>
                </div>
              ))}
            </div>
          )}
        </div>
      </div>
    </div>
  );
});
