import React, { useEffect, useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { KeyRound, Save, CheckCircle2, XCircle, ZoomIn, ZoomOut, RotateCcw } from "lucide-react";
import { api, extractErrorMessage, type AppPathsInfo, type AppSettings } from "@/bindings";
import { MAX_UI_ZOOM, MIN_UI_ZOOM, useAppStore } from "@/stores/appStore";
import type { Locale } from "@/i18n";

interface SettingsProps {
  pathsInfo?: AppPathsInfo;
}

export const SettingsView: React.FC<SettingsProps> = ({ pathsInfo }) => {
  const theme = useAppStore((s) => s.theme);
  const setTheme = useAppStore((s) => s.setTheme);
  const locale = useAppStore((s) => s.locale);
  const setLocale = useAppStore((s) => s.setLocale);
  const uiZoom = useAppStore((s) => s.uiZoom);
  const setUiZoom = useAppStore((s) => s.setUiZoom);
  const zoomIn = useAppStore((s) => s.zoomIn);
  const zoomOut = useAppStore((s) => s.zoomOut);
  const resetZoom = useAppStore((s) => s.resetZoom);
  const showToast = useAppStore((s) => s.showToast);

  const [settings, setSettings] = useState<AppSettings>({
    version: 2,
    theme: "dark",
    locale: "en",
    defaultPageSize: 100,
    maxBufferMessages: 5000,
    valueTruncateBytes: 65536,
    timezone: "local",
    defaultTimeoutMs: 30000,
    idleDisconnectMinutes: 15,
    lagWarningThreshold: 1000,
    lagCriticalThreshold: 100000,
    updateChannel: "stable",
    uiZoom: 1.0,
  });
  const [vaultPassword, setVaultPassword] = useState("");

  useEffect(() => {
    api
      .getAppSettings()
      .then((loaded) => setSettings(loaded))
      .catch(() => {});
  }, []);

  const handleSave = async () => {
    try {
      const next = { ...settings, theme, locale, uiZoom };
      await api.saveAppSettings(next);
      showToast("success", "Settings saved");
    } catch (e) {
      showToast("error", "Save failed", extractErrorMessage(e).message);
    }
  };

  return (
    <div className="h-full overflow-y-auto p-6 max-w-2xl space-y-6 text-xs">
      <div className="flex items-center justify-between">
        <h1 className="text-base font-semibold">Application Settings</h1>
        <button
          onClick={handleSave}
          className="flex items-center gap-1.5 rounded bg-primary px-3.5 py-1.5 font-medium text-primary-foreground"
        >
          <Save className="h-3.5 w-3.5" /> Save Settings
        </button>
      </div>

      <div className="grid grid-cols-2 gap-4 rounded-lg border border-border bg-card p-4">
        <div>
          <label className="text-muted-foreground">Theme</label>
          <select
            value={theme}
            onChange={(e) => setTheme(e.target.value as "dark" | "light")}
            className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
          >
            <option value="dark">Dark (VS Code / Linear)</option>
            <option value="light">Light</option>
          </select>
        </div>

        <div>
          <label className="text-muted-foreground">Language / Ngôn ngữ</label>
          <select
            value={locale}
            onChange={(e) => setLocale(e.target.value as Locale)}
            className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
          >
            <option value="en">English (Default)</option>
            <option value="vi">Tiếng Việt</option>
          </select>
        </div>

        <div>
          <label className="text-muted-foreground">Default Page Size</label>
          <input
            type="number"
            value={settings.defaultPageSize}
            onChange={(e) => setSettings({ ...settings, defaultPageSize: Number(e.target.value) })}
            className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
          />
        </div>

        <div>
          <label className="text-muted-foreground">Max Ring Buffer Messages (FE)</label>
          <input
            type="number"
            value={settings.maxBufferMessages}
            onChange={(e) => setSettings({ ...settings, maxBufferMessages: Number(e.target.value) })}
            className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
          />
        </div>

        <div>
          <label className="text-muted-foreground">Value Truncate Threshold (bytes)</label>
          <input
            type="number"
            value={settings.valueTruncateBytes}
            onChange={(e) => setSettings({ ...settings, valueTruncateBytes: Number(e.target.value) })}
            className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
          />
        </div>

        <div>
          <label className="text-muted-foreground">Timezone Display</label>
          <select
            value={settings.timezone}
            onChange={(e) => setSettings({ ...settings, timezone: e.target.value })}
            className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
          >
            <option value="local">Local Time</option>
            <option value="utc">UTC</option>
          </select>
        </div>

        <div className="col-span-2 pt-1 border-t border-border/60">
          <div className="flex items-center justify-between">
            <label className="text-muted-foreground">
              UI Scale / Zoom <span className="opacity-70">(⌘/Ctrl + / - / 0 / Scroll)</span>
            </label>
            <span className="font-mono font-semibold text-foreground">
              {Math.round(uiZoom * 100)}%
            </span>
          </div>
          <div className="mt-2 flex items-center gap-2">
            <button
              type="button"
              onClick={zoomOut}
              disabled={uiZoom <= MIN_UI_ZOOM}
              title="Zoom Out"
              className="rounded border border-border bg-background p-1.5 hover:bg-muted disabled:opacity-40"
            >
              <ZoomOut className="h-3.5 w-3.5" />
            </button>
            <input
              type="range"
              min={Math.round(MIN_UI_ZOOM * 100)}
              max={Math.round(MAX_UI_ZOOM * 100)}
              step={5}
              value={Math.round(uiZoom * 100)}
              onChange={(e) => setUiZoom(Number(e.target.value) / 100)}
              className="flex-1 accent-indigo-500 cursor-pointer"
            />
            <button
              type="button"
              onClick={zoomIn}
              disabled={uiZoom >= MAX_UI_ZOOM}
              title="Zoom In"
              className="rounded border border-border bg-background p-1.5 hover:bg-muted disabled:opacity-40"
            >
              <ZoomIn className="h-3.5 w-3.5" />
            </button>
            <button
              type="button"
              onClick={resetZoom}
              disabled={Math.abs(uiZoom - 1) < 0.001}
              title="Reset to 100%"
              className="flex items-center gap-1 rounded border border-border bg-background px-2.5 py-1.5 hover:bg-muted disabled:opacity-40"
            >
              <RotateCcw className="h-3 w-3" /> 100%
            </button>
          </div>
        </div>
      </div>

      {/* Encrypted Vault Fallback */}
      <div className="rounded-lg border border-border bg-card p-4 space-y-2">
        <div className="font-semibold flex items-center gap-1.5">
          <KeyRound className="h-3.5 w-3.5 text-primary" /> Encrypted Secret Vault Fallback
        </div>
        <p className="text-muted-foreground">
          Current backend: <strong className="text-foreground">{pathsInfo?.secretBackend ?? "os_keychain"}</strong>.
          On headless Linux/WSL without Secret Service, unlock an AES-256-GCM vault with a master password.
        </p>
        <div className="flex gap-2">
          <input
            type="password"
            value={vaultPassword}
            onChange={(e) => setVaultPassword(e.target.value)}
            placeholder="Master password"
            className="flex-1 rounded border border-border bg-background px-2.5 py-1.5"
          />
          <button
            disabled={!vaultPassword}
            onClick={async () => {
              try {
                const kind = await api.unlockEncryptedVault(vaultPassword);
                showToast("success", `Switched secret backend to ${kind}`);
                setVaultPassword("");
              } catch (e) {
                showToast("error", "Unlock failed", extractErrorMessage(e).message);
              }
            }}
            className="rounded border border-border px-3 py-1.5 hover:bg-muted disabled:opacity-40"
          >
            Unlock / Create Vault
          </button>
        </div>
      </div>

      {pathsInfo && (
        <div className="rounded-lg border border-border bg-card p-4 space-y-1 font-mono text-[11px] text-muted-foreground">
          <div>Config Dir: {pathsInfo.configDir}</div>
          <div>Data Dir: {pathsInfo.dataDir}</div>
          <div>Log Dir: {pathsInfo.logDir}</div>
          <div>Mode: {pathsInfo.isPortable ? "Portable Mode" : "OS Standard AppData"}</div>
        </div>
      )}
    </div>
  );
};

export const ActivityLogView: React.FC = () => {
  const activityQ = useQuery({
    queryKey: ["activity-log"],
    queryFn: () => api.listActivityLog(200),
  });

  return (
    <div className="h-full overflow-y-auto p-6 space-y-4 text-xs">
      <div className="flex items-center justify-between">
        <div>
          <h1 className="text-base font-semibold">Local Write Activity Log</h1>
          <p className="text-muted-foreground">
            Records all local write mutations performed from this workstation (stored privately on disk).
          </p>
        </div>
        <button
          onClick={() => activityQ.refetch()}
          className="rounded border border-border px-3 py-1 hover:bg-muted"
        >
          Refresh
        </button>
      </div>

      <table className="w-full text-left">
        <thead className="border-b border-border text-muted-foreground">
          <tr>
            <th className="py-2 pr-4">Time (UTC)</th>
            <th className="py-2 pr-4">Cluster</th>
            <th className="py-2 pr-4">Action</th>
            <th className="py-2 pr-4">Target</th>
            <th className="py-2 pr-4">Details</th>
            <th className="py-2">Status</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-border/50 font-mono text-[11px]">
          {activityQ.data?.map((e) => (
            <tr key={e.id}>
              <td className="py-2 pr-4 text-muted-foreground">
                {e.timestamp.replace("T", " ").slice(0, 19)}
              </td>
              <td className="py-2 pr-4">{e.clusterName}</td>
              <td className="py-2 pr-4 font-semibold">{e.action}</td>
              <td className="py-2 pr-4">{e.target}</td>
              <td className="py-2 pr-4 text-muted-foreground">{e.details ?? "—"}</td>
              <td className="py-2">
                {e.success ? (
                  <CheckCircle2 className="h-3.5 w-3.5 text-emerald-400" />
                ) : (
                  <XCircle className="h-3.5 w-3.5 text-rose-400" />
                )}
              </td>
            </tr>
          ))}
          {activityQ.data?.length === 0 && (
            <tr>
              <td colSpan={6} className="py-8 text-center text-muted-foreground">
                No write operations logged yet.
              </td>
            </tr>
          )}
        </tbody>
      </table>
    </div>
  );
};
