import React, { useState } from "react";
import { CheckCircle2, Loader2, ShieldAlert, X, XCircle } from "lucide-react";
import {
  api,
  type ClusterProfile,
  type ClusterProfileView,
  type EnvironmentTag,
  type SaslMechanism,
  type SecurityProtocol,
  type TestConnectionResult,
} from "@/bindings";
import { useEscapeKey } from "@/hooks/useModalDismiss";

interface Props {
  open: boolean;
  editing?: ClusterProfileView | null;
  onClose: () => void;
  onSaved: () => void;
}

function emptyProfile(): ClusterProfile {
  return {
    id: "",
    name: "",
    bootstrapServers: "localhost:9092",
    environment: "local",
    readOnly: false,
    securityProtocol: "PLAINTEXT",
    tls: null,
    sasl: null,
    sshTunnel: null,
    defaultKeySerde: "auto",
    defaultValueSerde: "auto",
    topicSerdeOverrides: {},
    pollingThrottleBytesPerSec: 0,
    adminTimeoutMs: 30000,
    metadataRefreshIntervalSec: 30,
    schemaRegistry: null,
    kafkaConnect: [],
    ksqldbUrl: null,
    prometheusUrl: null,
    advancedProperties: {},
  };
}

export const ClusterFormModal: React.FC<Props> = ({ open, editing, onClose, onSaved }) => {
  const [profile, setProfile] = useState<ClusterProfile>(() =>
    editing ? structuredClone(editing.profile) : emptyProfile()
  );
  const [saslPassword, setSaslPassword] = useState("");
  const [tlsPassphrase, setTlsPassphrase] = useState("");
  const [srPassword, setSrPassword] = useState("");
  const [srUrlsText, setSrUrlsText] = useState(
    editing?.profile.schemaRegistry?.urls.join(", ") ?? ""
  );
  const [connectUrl, setConnectUrl] = useState(editing?.profile.kafkaConnect[0]?.url ?? "");
  const [connectName, setConnectName] = useState(
    editing?.profile.kafkaConnect[0]?.name ?? "default"
  );
  const [advPropsText, setAdvPropsText] = useState(() =>
    Object.entries(editing?.profile.advancedProperties ?? {})
      .map(([k, v]) => `${k}=${v}`)
      .join("\n")
  );
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState<TestConnectionResult | null>(null);
  const [saving, setSaving] = useState(false);
  const [section, setSection] = useState<"general" | "security" | "ecosystem" | "advanced">(
    "general"
  );

  useEscapeKey(open, onClose);

  if (!open) return null;

  const buildFinalProfile = (): ClusterProfile => {
    const next = structuredClone(profile);
    const urls = srUrlsText
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean);
    if (urls.length > 0) {
      next.schemaRegistry = {
        ...(next.schemaRegistry ?? {
          urls,
          keySubjectTemplate: "%s-key",
          valueSubjectTemplate: "%s-value",
          checkSchemaExistenceForDeserialize: true,
          useFullyQualifiedNames: false,
          showNullValues: false,
        }),
        urls,
      };
    } else {
      next.schemaRegistry = null;
    }

    if (connectUrl.trim()) {
      next.kafkaConnect = [{ name: connectName.trim() || "default", url: connectUrl.trim() }];
    } else {
      next.kafkaConnect = [];
    }

    const adv: Record<string, string> = {};
    for (const line of advPropsText.split("\n")) {
      const idx = line.indexOf("=");
      if (idx > 0) {
        adv[line.slice(0, idx).trim()] = line.slice(idx + 1).trim();
      }
    }
    next.advancedProperties = adv;
    return next;
  };

  const handleTest = async () => {
    setTesting(true);
    setTestResult(null);
    try {
      const res = await api.testConnection(
        {
          profile: buildFinalProfile(),
          saslPassword: saslPassword || undefined,
          tlsPassphrase: tlsPassphrase || undefined,
        },
        10000
      );
      setTestResult(res);
    } catch (e) {
      setTestResult({
        ok: false,
        latencyMs: 0,
        brokerCount: 0,
        kafkaVersion: "unknown",
        error: { code: "ERR", message: String(e) },
      });
    } finally {
      setTesting(false);
    }
  };

  const handleSave = async () => {
    if (!profile.name.trim() || !profile.bootstrapServers.trim()) return;
    setSaving(true);
    try {
      await api.saveCluster({
        profile: buildFinalProfile(),
        saslPassword: saslPassword || undefined,
        tlsPassphrase: tlsPassphrase || undefined,
        srPassword: srPassword || undefined,
      });
      onSaved();
      onClose();
    } finally {
      setSaving(false);
    }
  };

  const needsTls = profile.securityProtocol === "SSL" || profile.securityProtocol === "SASL_SSL";
  const needsSasl =
    profile.securityProtocol === "SASL_PLAINTEXT" || profile.securityProtocol === "SASL_SSL";

  return (
    <div
      onClick={onClose}
      className="fixed inset-0 z-50 flex items-center justify-center bg-black/65 backdrop-blur-xs"
    >
      <div
        onClick={(e) => e.stopPropagation()}
        className="flex max-h-[88vh] w-full max-w-2xl flex-col rounded-xl border border-border bg-card shadow-2xl"
      >
        <div className="flex items-center justify-between border-b border-border px-5 py-3.5">
          <h2 className="text-sm font-semibold">
            {editing ? `Edit Cluster: ${editing.profile.name}` : "Add Kafka Cluster"}
          </h2>
          <button onClick={onClose} className="rounded p-1 hover:bg-muted">
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="flex border-b border-border px-5 text-xs">
          {(["general", "security", "ecosystem", "advanced"] as const).map((tab) => (
            <button
              key={tab}
              onClick={() => setSection(tab)}
              className={`border-b-2 px-3 py-2 capitalize ${
                section === tab
                  ? "border-primary text-foreground font-medium"
                  : "border-transparent text-muted-foreground hover:text-foreground"
              }`}
            >
              {tab}
            </button>
          ))}
        </div>

        <div className="flex-1 overflow-y-auto p-5 space-y-4 text-xs">
          {section === "general" && (
            <>
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block text-muted-foreground">Cluster Name *</label>
                  <input
                    value={profile.name}
                    onChange={(e) => setProfile({ ...profile, name: e.target.value })}
                    placeholder="local-kraft"
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 outline-none focus:border-primary"
                  />
                </div>
                <div>
                  <label className="block text-muted-foreground">Environment Tag</label>
                  <select
                    value={profile.environment}
                    onChange={(e) => {
                      const env = e.target.value as EnvironmentTag;
                      setProfile({
                        ...profile,
                        environment: env,
                        readOnly: env === "prod" ? true : profile.readOnly,
                      });
                    }}
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                  >
                    <option value="local">Local (Green)</option>
                    <option value="dev">Dev (Blue)</option>
                    <option value="staging">Staging (Amber)</option>
                    <option value="prod">Prod (Red — Read-Only default)</option>
                  </select>
                </div>
              </div>

              <div>
                <label className="block text-muted-foreground">Bootstrap Servers *</label>
                <input
                  value={profile.bootstrapServers}
                  onChange={(e) => setProfile({ ...profile, bootstrapServers: e.target.value })}
                  placeholder="localhost:9092,broker2:9092"
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono outline-none focus:border-primary"
                />
              </div>

              <label className="flex items-center gap-2 rounded border border-border bg-background/60 p-3 cursor-pointer">
                <input
                  type="checkbox"
                  checked={profile.readOnly}
                  onChange={(e) => setProfile({ ...profile, readOnly: e.target.checked })}
                />
                <div>
                  <div className="font-medium">Production Guard — Read-Only Mode</div>
                  <div className="text-[11px] text-muted-foreground">
                    Enforced in Rust backend. Blocks all produce, topic CRUD, purge, and offset reset commands.
                  </div>
                </div>
              </label>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block text-muted-foreground">Default Key SerDe</label>
                  <select
                    value={profile.defaultKeySerde}
                    onChange={(e) => setProfile({ ...profile, defaultKeySerde: e.target.value })}
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                  >
                    <option value="auto">Auto-detect</option>
                    <option value="string">UTF-8 String</option>
                    <option value="json">JSON</option>
                    <option value="uuid">UUID Binary</option>
                    <option value="int64">Int64</option>
                    <option value="schema_registry">Schema Registry</option>
                  </select>
                </div>
                <div>
                  <label className="block text-muted-foreground">Default Value SerDe</label>
                  <select
                    value={profile.defaultValueSerde}
                    onChange={(e) => setProfile({ ...profile, defaultValueSerde: e.target.value })}
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                  >
                    <option value="auto">Auto-detect</option>
                    <option value="json">JSON</option>
                    <option value="string">UTF-8 String</option>
                    <option value="schema_registry">Schema Registry</option>
                    <option value="protobuf_raw">Protobuf Raw</option>
                    <option value="msgpack">MessagePack</option>
                  </select>
                </div>
              </div>
            </>
          )}

          {section === "security" && (
            <>
              <div>
                <label className="block text-muted-foreground">Security Protocol</label>
                <select
                  value={profile.securityProtocol}
                  onChange={(e) => {
                    const sec = e.target.value as SecurityProtocol;
                    setProfile({
                      ...profile,
                      securityProtocol: sec,
                      tls:
                        sec === "SSL" || sec === "SASL_SSL"
                          ? profile.tls ?? { skipHostnameVerification: false }
                          : null,
                      sasl:
                        sec === "SASL_PLAINTEXT" || sec === "SASL_SSL"
                          ? profile.sasl ?? { mechanism: "SCRAM_SHA512", oauthExtensions: {} }
                          : null,
                    });
                  }}
                  className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                >
                  <option value="PLAINTEXT">PLAINTEXT</option>
                  <option value="SSL">SSL / mTLS</option>
                  <option value="SASL_PLAINTEXT">SASL_PLAINTEXT</option>
                  <option value="SASL_SSL">SASL_SSL</option>
                </select>
              </div>

              {needsSasl && (
                <div className="space-y-3 rounded border border-border p-3">
                  <div className="font-semibold">SASL Authentication</div>
                  <div className="grid grid-cols-2 gap-3">
                    <div>
                      <label className="block text-muted-foreground">Mechanism</label>
                      <select
                        value={profile.sasl?.mechanism ?? "SCRAM_SHA512"}
                        onChange={(e) =>
                          setProfile({
                            ...profile,
                            sasl: {
                              ...(profile.sasl ?? { mechanism: "SCRAM_SHA512", oauthExtensions: {} }),
                              mechanism: e.target.value as SaslMechanism,
                            },
                          })
                        }
                        className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5"
                      >
                        <option value="PLAIN">PLAIN</option>
                        <option value="SCRAM_SHA256">SCRAM-SHA-256</option>
                        <option value="SCRAM_SHA512">SCRAM-SHA-512</option>
                        <option value="OAUTHBEARER">OAUTHBEARER (OIDC)</option>
                        <option value="AWS_MSK_IAM">AWS MSK IAM</option>
                        <option value="GSSAPI">GSSAPI (Kerberos)</option>
                      </select>
                    </div>
                    <div>
                      <label className="block text-muted-foreground">Username / Client ID</label>
                      <input
                        value={profile.sasl?.username ?? ""}
                        onChange={(e) =>
                          setProfile({
                            ...profile,
                            sasl: {
                              ...(profile.sasl ?? { mechanism: "SCRAM_SHA512", oauthExtensions: {} }),
                              username: e.target.value,
                            },
                          })
                        }
                        className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5"
                      />
                    </div>
                  </div>
                  <div>
                    <label className="block text-muted-foreground">
                      Password / Client Secret (stored in OS Keychain)
                    </label>
                    <input
                      type="password"
                      value={saslPassword}
                      onChange={(e) => setSaslPassword(e.target.value)}
                      placeholder={
                        editing?.hasSaslPassword ? "•••••••• (leave blank to keep existing)" : ""
                      }
                      className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5"
                    />
                  </div>
                </div>
              )}

              {needsTls && (
                <div className="space-y-3 rounded border border-border p-3">
                  <div className="font-semibold">TLS / mTLS Certificates (PEM or PKCS12)</div>
                  <div className="grid grid-cols-2 gap-3">
                    <div>
                      <label className="block text-muted-foreground">CA Cert Path (PEM)</label>
                      <input
                        value={profile.tls?.caLocation ?? ""}
                        onChange={(e) =>
                          setProfile({
                            ...profile,
                            tls: {
                              ...(profile.tls ?? { skipHostnameVerification: false }),
                              caLocation: e.target.value || null,
                            },
                          })
                        }
                        placeholder="/path/to/ca.pem"
                        className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5 font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-muted-foreground">Client Cert Path (PEM)</label>
                      <input
                        value={profile.tls?.certLocation ?? ""}
                        onChange={(e) =>
                          setProfile({
                            ...profile,
                            tls: {
                              ...(profile.tls ?? { skipHostnameVerification: false }),
                              certLocation: e.target.value || null,
                            },
                          })
                        }
                        placeholder="/path/to/client.pem"
                        className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5 font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-muted-foreground">Client Key Path (PEM)</label>
                      <input
                        value={profile.tls?.keyLocation ?? ""}
                        onChange={(e) =>
                          setProfile({
                            ...profile,
                            tls: {
                              ...(profile.tls ?? { skipHostnameVerification: false }),
                              keyLocation: e.target.value || null,
                            },
                          })
                        }
                        placeholder="/path/to/client.key"
                        className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5 font-mono"
                      />
                    </div>
                    <div>
                      <label className="block text-muted-foreground">Key / PKCS12 Passphrase</label>
                      <input
                        type="password"
                        value={tlsPassphrase}
                        onChange={(e) => setTlsPassphrase(e.target.value)}
                        placeholder={editing?.hasTlsPassphrase ? "•••••••• (unchanged)" : ""}
                        className="mt-1 w-full rounded border border-border bg-background px-2 py-1.5"
                      />
                    </div>
                  </div>
                  <label className="flex cursor-pointer items-center gap-2 text-amber-400 select-none">
                    <input
                      type="checkbox"
                      checked={profile.tls?.skipHostnameVerification ?? false}
                      onChange={(e) =>
                        setProfile({
                          ...profile,
                          tls: {
                            ...(profile.tls ?? { skipHostnameVerification: false }),
                            skipHostnameVerification: e.target.checked,
                          },
                        })
                      }
                    />
                    <ShieldAlert className="h-3.5 w-3.5" />
                    Skip TLS hostname verification (not recommended for Prod)
                  </label>
                </div>
              )}
            </>
          )}

          {section === "ecosystem" && (
            <div className="space-y-4">
              <div className="rounded border border-border p-3 space-y-2">
                <div className="font-semibold">Schema Registry (Confluent / Redpanda / Apicurio)</div>
                <input
                  value={srUrlsText}
                  onChange={(e) => setSrUrlsText(e.target.value)}
                  placeholder="http://localhost:8081 (comma-separated for failover)"
                  className="w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                />
                <input
                  type="password"
                  value={srPassword}
                  onChange={(e) => setSrPassword(e.target.value)}
                  placeholder="Optional SR Password (stored in Keychain)"
                  className="w-full rounded border border-border bg-background px-2.5 py-1.5"
                />
              </div>

              <div className="rounded border border-border p-3 space-y-2">
                <div className="font-semibold">Kafka Connect</div>
                <div className="grid grid-cols-3 gap-2">
                  <input
                    value={connectName}
                    onChange={(e) => setConnectName(e.target.value)}
                    placeholder="default"
                    className="rounded border border-border bg-background px-2.5 py-1.5"
                  />
                  <input
                    value={connectUrl}
                    onChange={(e) => setConnectUrl(e.target.value)}
                    placeholder="http://localhost:8083"
                    className="col-span-2 rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                  />
                </div>
              </div>

              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block text-muted-foreground">ksqlDB URL (Phase 3)</label>
                  <input
                    value={profile.ksqldbUrl ?? ""}
                    onChange={(e) =>
                      setProfile({ ...profile, ksqldbUrl: e.target.value || null })
                    }
                    placeholder="http://localhost:8088"
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                  />
                </div>
                <div>
                  <label className="block text-muted-foreground">Prometheus URL (Phase 3)</label>
                  <input
                    value={profile.prometheusUrl ?? ""}
                    onChange={(e) =>
                      setProfile({ ...profile, prometheusUrl: e.target.value || null })
                    }
                    placeholder="http://localhost:9090"
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5 font-mono"
                  />
                </div>
              </div>
            </div>
          )}

          {section === "advanced" && (
            <div className="space-y-3">
              <div className="grid grid-cols-2 gap-3">
                <div>
                  <label className="block text-muted-foreground">
                    Polling Throttle (bytes/sec, 0 = unlimited)
                  </label>
                  <input
                    type="number"
                    value={profile.pollingThrottleBytesPerSec}
                    onChange={(e) =>
                      setProfile({
                        ...profile,
                        pollingThrottleBytesPerSec: Number(e.target.value) || 0,
                      })
                    }
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                  />
                </div>
                <div>
                  <label className="block text-muted-foreground">Admin Request Timeout (ms)</label>
                  <input
                    type="number"
                    value={profile.adminTimeoutMs}
                    onChange={(e) =>
                      setProfile({ ...profile, adminTimeoutMs: Number(e.target.value) || 30000 })
                    }
                    className="mt-1 w-full rounded border border-border bg-background px-2.5 py-1.5"
                  />
                </div>
              </div>
              <div>
                <label className="block text-muted-foreground">
                  Advanced librdkafka properties (one key=value per line)
                </label>
                <textarea
                  rows={6}
                  value={advPropsText}
                  onChange={(e) => setAdvPropsText(e.target.value)}
                  placeholder="socket.keepalive.enable=true"
                  className="mt-1 w-full rounded border border-border bg-background p-2.5 font-mono text-xs"
                />
              </div>
            </div>
          )}

          {testResult && (
            <div
              className={`rounded-lg border p-3 ${
                testResult.ok
                  ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-300"
                  : "border-rose-500/40 bg-rose-500/10 text-rose-300"
              }`}
            >
              {testResult.ok ? (
                <div className="flex items-center gap-2">
                  <CheckCircle2 className="h-4 w-4 shrink-0" />
                  <span>
                    Connected in <strong>{testResult.latencyMs} ms</strong> ·{" "}
                    {testResult.brokerCount} broker(s) · Kafka {testResult.kafkaVersion}
                  </span>
                </div>
              ) : (
                <div>
                  <div className="flex items-center gap-2 font-medium">
                    <XCircle className="h-4 w-4 shrink-0" /> {testResult.error?.message}
                  </div>
                  {testResult.error?.hint && (
                    <div className="mt-1 text-[11px] opacity-90">Hint: {testResult.error.hint}</div>
                  )}
                </div>
              )}
            </div>
          )}
        </div>

        <div className="flex items-center justify-between border-t border-border px-5 py-3">
          <button
            onClick={handleTest}
            disabled={testing}
            className="flex items-center gap-1.5 rounded-md border border-border px-3 py-1.5 text-xs hover:bg-muted"
          >
            {testing && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
            Test Connection
          </button>
          <div className="flex items-center gap-2">
            <button
              onClick={onClose}
              className="rounded-md border border-border px-3 py-1.5 text-xs hover:bg-muted"
            >
              Cancel
            </button>
            <button
              onClick={handleSave}
              disabled={saving || !profile.name.trim()}
              className="rounded-md bg-primary px-4 py-1.5 text-xs font-medium text-primary-foreground hover:opacity-90 disabled:opacity-40"
            >
              {saving ? "Saving..." : "Save Cluster"}
            </button>
          </div>
        </div>
      </div>
    </div>
  );
};
