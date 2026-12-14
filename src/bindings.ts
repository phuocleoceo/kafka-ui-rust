import { Channel, invoke } from "@tauri-apps/api/core";
import { getCurrentWebview } from "@tauri-apps/api/webview";
import { parse as losslessParse, stringify as losslessStringify } from "lossless-json";

export type EnvironmentTag = "local" | "dev" | "staging" | "prod";
export type SecurityProtocol = "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL";
export type SaslMechanism =
  | "PLAIN"
  | "SCRAM_SHA256"
  | "SCRAM_SHA512"
  | "OAUTHBEARER"
  | "AWS_MSK_IAM"
  | "GSSAPI";

export interface UiErrorPayload {
  code: string;
  message: string;
  hint?: string | null;
}

export interface TlsConfig {
  caLocation?: string | null;
  certLocation?: string | null;
  keyLocation?: string | null;
  pkcs12Location?: string | null;
  passphraseSecretRef?: string | null;
  skipHostnameVerification: boolean;
}

export interface SaslConfig {
  mechanism: SaslMechanism;
  username?: string | null;
  passwordSecretRef?: string | null;
  oauthTokenEndpoint?: string | null;
  oauthClientId?: string | null;
  oauthScope?: string | null;
  oauthExtensions: Record<string, string>;
  cloudIamProvider?: string | null;
  awsRegion?: string | null;
  kerberosServiceName?: string | null;
  kerberosPrincipal?: string | null;
  kerberosKeytab?: string | null;
}

export interface SshTunnelConfig {
  enabled: boolean;
  host: string;
  port: number;
  username: string;
  privateKeyPath?: string | null;
  passphraseSecretRef?: string | null;
  passwordSecretRef?: string | null;
  brokerRewriteMap: Record<string, string>;
}

export interface SchemaRegistryConfig {
  urls: string[];
  username?: string | null;
  passwordSecretRef?: string | null;
  bearerTokenSecretRef?: string | null;
  keySubjectTemplate: string;
  valueSubjectTemplate: string;
  checkSchemaExistenceForDeserialize: boolean;
  useFullyQualifiedNames: boolean;
  showNullValues: boolean;
}

export interface KafkaConnectClusterConfig {
  name: string;
  url: string;
  username?: string | null;
  passwordSecretRef?: string | null;
}

export interface ClusterProfile {
  id: string;
  name: string;
  bootstrapServers: string;
  environment: EnvironmentTag;
  readOnly: boolean;
  securityProtocol: SecurityProtocol;
  tls?: TlsConfig | null;
  sasl?: SaslConfig | null;
  sshTunnel?: SshTunnelConfig | null;
  defaultKeySerde: string;
  defaultValueSerde: string;
  topicSerdeOverrides: Record<string, { keySerde?: string; valueSerde?: string }>;
  pollingThrottleBytesPerSec: number;
  adminTimeoutMs: number;
  metadataRefreshIntervalSec: number;
  schemaRegistry?: SchemaRegistryConfig | null;
  kafkaConnect: KafkaConnectClusterConfig[];
  ksqldbUrl?: string | null;
  prometheusUrl?: string | null;
  advancedProperties: Record<string, string>;
}

export interface ClusterProfileView {
  profile: ClusterProfile;
  hasSaslPassword: boolean;
  hasTlsPassphrase: boolean;
  hasSrPassword: boolean;
  hasSrBearerToken: boolean;
  connected: boolean;
}

export interface SaveClusterInput {
  profile: ClusterProfile;
  saslPassword?: string | null;
  tlsPassphrase?: string | null;
  srPassword?: string | null;
  srBearerToken?: string | null;
  connectPasswords?: Record<string, string>;
}

export interface TestConnectionResult {
  ok: boolean;
  latencyMs: number;
  clusterId?: string | null;
  brokerCount: number;
  controllerId?: number | null;
  kafkaVersion: string;
  error?: UiErrorPayload | null;
}

export interface ClusterFeatures {
  kafkaVersion: string;
  deleteTopicEnable: boolean;
  hasAuthorizer: boolean;
  supportsIncrementalAlterConfigs: boolean;
  supportsLogDirs: boolean;
  supportsQuotas: boolean;
  canAlterCluster: boolean;
  canAlterConfigs: boolean;
  canCreateTopics: boolean;
  authorizedOperations: string[];
}

export interface ClusterOverview {
  clusterId: string;
  name: string;
  online: boolean;
  brokerCount: number;
  controllerId?: number | null;
  topicCount: number;
  internalTopicCount: number;
  partitionCount: number;
  underReplicatedPartitions: number;
  offlinePartitions: number;
  underMinIsrPartitions: number;
  kafkaVersion: string;
  features: ClusterFeatures;
  lastRefreshedMs: number;
}

export interface BrokerInfo {
  id: number;
  host: string;
  port: number;
  rack?: string | null;
  isController: boolean;
  leaderPartitions: number;
  replicaPartitions: number;
}

export interface ConfigItem {
  name: string;
  value?: string | null;
  isDefault: boolean;
  isReadOnly: boolean;
  isSensitive: boolean;
  source: string;
}

export interface BrokerLogDirInfo {
  brokerId: number;
  path: string;
  errorCode: number;
  totalBytes: number;
  usableBytes: number;
  topics: {
    topic: string;
    partitions: { partition: number; sizeBytes: number; offsetLag: number; isFutureKey: boolean }[];
  }[];
}

export interface PartitionInfo {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
  outOfSyncReplicas: number[];
  earliestOffset: string;
  latestOffset: string;
  estimatedMessages: string;
}

export interface TopicSummary {
  name: string;
  isInternal: boolean;
  partitionCount: number;
  replicationFactor: number;
  underReplicatedPartitions: number;
  offlinePartitions: number;
  estimatedMessages: string;
  sizeBytes?: string | null;
  cleanupPolicy?: string | null;
}

export interface TopicDetails {
  summary: TopicSummary;
  partitions: PartitionInfo[];
  configs: ConfigItem[];
}

export type PollingMode =
  | "EARLIEST"
  | "LATEST"
  | "FROM_OFFSET"
  | "TO_OFFSET"
  | "FROM_TIMESTAMP"
  | "TO_TIMESTAMP"
  | "TAILING";

export type FilterMode = "none" | "substring" | "regex" | "cel";

export interface MessageFilterSpec {
  mode: FilterMode;
  expression: string;
  caseSensitive: boolean;
  searchKey: boolean;
  searchValue: boolean;
  searchHeaders: boolean;
}

export interface BrowseRequest {
  topic: string;
  mode: PollingMode;
  pageSize: number;
  partitions: number[];
  partitionOffsets: Record<number, string>;
  timestampMs?: string | null;
  cursorId?: string | null;
  filter: MessageFilterSpec;
  keySerde: string;
  valueSerde: string;
  isolationLevel: string;
  valueTruncateBytes: number;
  maxScanMessages: number;
  maxScanMs: number;
}

export interface MessageHeaderDto {
  key: string;
  value?: string | null;
  isBinary: boolean;
}

export interface KafkaMessageDto {
  partition: number;
  offset: string;
  timestampMs: string;
  timestampType: string;
  key?: string | null;
  keyFormat: "json" | "text" | "binary" | "null";
  keySerde: string;
  keySize: number;
  keySchemaId?: number | null;
  value?: string | null;
  valueFormat: "json" | "text" | "binary" | "null";
  valueSerde: string;
  valueSize: number;
  valueSchemaId?: number | null;
  valueTruncated: boolean;
  headers: MessageHeaderDto[];
  headersSize: number;
  warning?: string | null;
}

export type MessageStreamEvent =
  | { kind: "phase"; stream_id: string; name: string }
  | { kind: "messages"; stream_id: string; messages: KafkaMessageDto[] }
  | {
      kind: "consuming";
      stream_id: string;
      bytes_consumed: string;
      messages_consumed: string;
      matched_count: string;
      elapsed_ms: string;
      filter_apply_errors: string;
      msg_per_sec: number;
    }
  | { kind: "done"; stream_id: string; next_cursor?: string | null; reached_scan_limit: boolean }
  | { kind: "error"; stream_id: string; error: UiErrorPayload };

export interface ConsumerGroupSummary {
  groupId: string;
  state: string;
  protocolType: string;
  membersCount: number;
  topicsCount: number;
  totalLag: string;
  coordinatorId?: number | null;
}

export interface ConsumerGroupLag {
  groupId: string;
  membersCount: number | null;
  topicsCount: number;
  /** 64-bit integer encoded as a string; null when unknown. */
  totalLag: string | null;
}

export interface ConsumerGroupDetails {
  summary: ConsumerGroupSummary;
  members: { memberId: string; clientId: string; clientHost: string; assignedPartitions: string[] }[];
  offsets: {
    topic: string;
    partition: number;
    currentOffset?: string | null;
    endOffset: string;
    lag?: string | null;
    consumerId?: string | null;
    clientId?: string | null;
    host?: string | null;
  }[];
}

export interface ResetOffsetsRequest {
  groupId: string;
  topic: string;
  partitions: number[];
  strategy: "EARLIEST" | "LATEST" | "TIMESTAMP" | "SPECIFIC_OFFSET" | "SHIFT_BY";
  timestampMs?: string | null;
  specificOffset?: string | null;
  shiftBy?: string | null;
  dryRun: boolean;
}

export interface ResetOffsetsResult {
  groupId: string;
  applied: boolean;
  changes: {
    topic: string;
    partition: number;
    oldOffset?: string | null;
    newOffset: string;
    earliestOffset: string;
    latestOffset: string;
    warning?: string | null;
  }[];
}

export interface SchemaVersionDto {
  subject: string;
  version: number;
  id: number;
  schemaType: string;
  schema: string;
  references: { name: string; subject: string; version: number }[];
}

export interface ConnectorSummary {
  connectCluster: string;
  name: string;
  connectorType: string;
  state: string;
  workerId: string;
  tasksTotal: number;
  tasksRunning: number;
  tasksFailed: number;
  connectorClass?: string | null;
}

export interface ConnectorDetails {
  summary: ConnectorSummary;
  config: Record<string, string>;
  tasks: { id: number; state: string; workerId: string; trace?: string | null }[];
  topics: string[];
}

export interface AclBinding {
  principal: string;
  host: string;
  resourceType: string;
  resourceName: string;
  patternType: string;
  operation: string;
  permission: string;
}

export interface ClientQuotaEntry {
  entities: { entityType: string; entityName?: string | null }[];
  values: Record<string, number>;
}

export interface TopicAnalysisReport {
  topic: string;
  messagesSampled: number;
  totalBytes: string;
  nullKeyCount: number;
  nullKeyRatio: number;
  nullValueCount: number;
  tombstoneRatio: number;
  keySizeStats: { min: number; max: number; avg: number; p50: number; p95: number; p99: number };
  valueSizeStats: { min: number; max: number; avg: number; p50: number; p95: number; p99: number };
  topKeys: { key: string; count: number; sharePct: number }[];
  partitionStats: { partition: number; messageCount: number; bytes: string; sharePct: number }[];
  elapsedMs: number;
}

export interface AppSettings {
  version: number;
  theme: string;
  locale: string;
  defaultPageSize: number;
  maxBufferMessages: number;
  valueTruncateBytes: number;
  timezone: string;
  defaultTimeoutMs: number;
  idleDisconnectMinutes: number;
  lagWarningThreshold: number;
  lagCriticalThreshold: number;
  updateChannel: string;
  uiZoom: number;
}

export interface WorkspaceData {
  pinnedTopics: Record<string, string[]>;
  savedFilters: {
    id: string;
    clusterId: string;
    topic?: string | null;
    name: string;
    filterType: string;
    expression: string;
  }[];
  savedPayloads: {
    id: string;
    clusterId: string;
    topic?: string | null;
    name: string;
    key?: string | null;
    value?: string | null;
    headers: Record<string, string>;
  }[];
}

export interface ActivityLogEntry {
  id: string;
  timestamp: string;
  clusterId: string;
  clusterName: string;
  action: string;
  target: string;
  details?: string | null;
  success: boolean;
}

export interface AppPathsInfo {
  configDir: string;
  dataDir: string;
  logDir: string;
  isPortable: boolean;
  secretBackend: "os_keychain" | "encrypted_vault" | "session_memory";
}

export interface KsqlStreamOrTable {
  name: string;
  topic: string;
  keyFormat?: string | null;
  valueFormat?: string | null;
  kind: string;
}

export interface KsqlQueryResult {
  columns: string[];
  rows: unknown[][];
  rawResponse?: string | null;
}

export interface MetricSeries {
  metric: Record<string, string>;
  points: { timestampSec: number; value: number }[];
}

export interface PartitionProducerState {
  topic: string;
  partition: number;
  producerId: number;
  producerEpoch: number;
  lastSequence: number;
  lastTimestamp: number;
  coordinatorEpoch: number;
  currentTxnStartOffset: number;
}

export interface TransactionSummary {
  transactionalId: string;
  producerId: number;
  state: string;
}

/** 64-bit safe JSON pretty formatter powered by `lossless-json` (never rounds 64-bit integers). */
export function formatJsonLossless(raw: string): string {
  try {
    const parsed = losslessParse(raw);
    return losslessStringify(parsed, undefined, 2) ?? raw;
  } catch {
    return raw;
  }
}

export function isTauriRuntime(): boolean {
  return typeof window !== "undefined" && "__TAURI_INTERNALS__" in window;
}

function applyCssZoomFallback(zoom: number): void {
  if (typeof document === "undefined") return;
  if (Math.abs(zoom - 1) < 0.001) {
    document.documentElement.style.removeProperty("zoom");
  } else {
    document.documentElement.style.setProperty("zoom", String(zoom));
  }
}

export async function applyWebviewZoom(zoom: number): Promise<void> {
  if (isTauriRuntime()) {
    try {
      await getCurrentWebview().setZoom(zoom);
      return;
    } catch {
      // Fallback to CSS zoom if platform WebView zoom is unavailable
    }
  }
  applyCssZoomFallback(zoom);
}

export function extractErrorMessage(err: unknown): { message: string; hint?: string } {
  if (typeof err === "object" && err !== null && "message" in err) {
    const e = err as UiErrorPayload;
    return { message: e.message, hint: e.hint ?? undefined };
  }
  return { message: String(err) };
}

async function call<T>(cmd: string, args?: Record<string, unknown>): Promise<T> {
  if (!isTauriRuntime()) {
    throw new Error(`Tauri IPC unavailable in browser preview for '${cmd}'`);
  }
  return invoke<T>(cmd, args);
}

export const api = {
  // Clusters & Settings
  listClusters: () => call<ClusterProfileView[]>("list_clusters"),
  saveCluster: (input: SaveClusterInput) => call<ClusterProfile>("save_cluster", { input }),
  deleteCluster: (clusterId: string) => call<void>("delete_cluster", { clusterId }),
  duplicateCluster: (clusterId: string) => call<ClusterProfile>("duplicate_cluster", { clusterId }),
  testConnection: (input: SaveClusterInput, timeoutMs?: number) =>
    call<TestConnectionResult>("test_cluster_connection", { input, timeoutMs }),
  getClusterOverview: (clusterId: string, forceRefresh?: boolean) =>
    call<ClusterOverview>("get_cluster_overview_cmd", { clusterId, forceRefresh }),
  importClustersFromText: (format: string, content: string, defaultName?: string) =>
    call<{ importedCount: number; warnings: string[] }>("import_clusters_from_text", {
      format,
      content,
      defaultName,
    }),
  exportClustersYaml: (clusterIds?: string[]) =>
    call<string>("export_clusters_yaml", { clusterIds }),
  unlockEncryptedVault: (masterPassword: string) =>
    call<string>("unlock_encrypted_vault", { masterPassword }),
  getAppSettings: () => call<AppSettings>("get_app_settings"),
  saveAppSettings: (settings: AppSettings) => call<AppSettings>("save_app_settings", { settings }),
  getWorkspaceData: () => call<WorkspaceData>("get_workspace_data"),
  saveWorkspaceData: (workspace: WorkspaceData) =>
    call<WorkspaceData>("save_workspace_data", { workspace }),
  listActivityLog: (limit?: number, clusterId?: string) =>
    call<ActivityLogEntry[]>("list_activity_log", { limit, clusterId }),
  getAppPathsInfo: () => call<AppPathsInfo>("get_app_paths_info"),

  // Brokers, LogDirs & Transactions
  listBrokers: (clusterId: string) => call<BrokerInfo[]>("list_brokers_cmd", { clusterId }),
  describeBrokerConfigs: (clusterId: string, brokerId: number) =>
    call<ConfigItem[]>("describe_broker_configs_cmd", { clusterId, brokerId }),
  alterBrokerConfigs: (clusterId: string, brokerId: number, updates: Record<string, string>) =>
    call<void>("alter_broker_configs_cmd", { clusterId, brokerId, updates }),
  describeLogDirs: (clusterId: string) =>
    call<BrokerLogDirInfo[]>("describe_log_dirs_cmd", { clusterId }),
  listTransactions: (clusterId: string) =>
    call<TransactionSummary[]>("list_transactions_cmd", { clusterId }),

  // Topics & Analysis
  listTopics: (
    clusterId: string,
    search?: string,
    includeInternal?: boolean,
    forceRefresh?: boolean
  ) => call<TopicSummary[]>("list_topics_cmd", { clusterId, search, includeInternal, forceRefresh }),
  getTopicDetails: (clusterId: string, topicName: string) =>
    call<TopicDetails>("get_topic_details_cmd", { clusterId, topicName }),
  createTopic: (
    clusterId: string,
    request: { name: string; partitions: number; replicationFactor: number; configs: Record<string, string> }
  ) => call<TopicDetails>("create_topic_cmd", { clusterId, request }),
  deleteTopic: (clusterId: string, topicName: string) =>
    call<void>("delete_topic_cmd", { clusterId, topicName }),
  increasePartitions: (clusterId: string, topicName: string, newTotalPartitions: number) =>
    call<void>("increase_partitions_cmd", { clusterId, topicName, newTotalPartitions }),
  alterTopicConfigs: (clusterId: string, topicName: string, updates: Record<string, string>) =>
    call<void>("alter_topic_configs_cmd", { clusterId, topicName, updates }),
  cloneTopic: (clusterId: string, sourceTopic: string, newTopicName: string) =>
    call<TopicDetails>("clone_topic_cmd", { clusterId, sourceTopic, newTopicName }),
  recreateTopic: (clusterId: string, topicName: string) =>
    call<TopicDetails>("recreate_topic_cmd", { clusterId, topicName }),
  planRfChange: (clusterId: string, topicName: string, targetRf: number) =>
    call<Record<number, number[]>>("plan_rf_change_cmd", { clusterId, topicName, targetRf }),
  analyzeTopic: (clusterId: string, topicName: string, maxMessages?: number, maxDurationMs?: number) =>
    call<TopicAnalysisReport>("analyze_topic_cmd", { clusterId, topicName, maxMessages, maxDurationMs }),
  describeProducers: (clusterId: string, topicName: string, partitions: number[]) =>
    call<PartitionProducerState[]>("describe_producers_cmd", { clusterId, topicName, partitions }),

  // Messages & Producer
  startMessageStream: async (
    clusterId: string,
    request: BrowseRequest,
    onEvent: (evt: MessageStreamEvent) => void
  ): Promise<string> => {
    const channel = new Channel<MessageStreamEvent>();
    channel.onmessage = onEvent;
    return call<string>("start_message_stream", { clusterId, request, onEvent: channel });
  },
  pauseMessageStream: (streamId: string, paused: boolean) =>
    call<void>("pause_message_stream", { streamId, paused }),
  cancelMessageStream: (streamId: string) =>
    call<void>("cancel_message_stream", { streamId }),
  getMessageFull: (
    clusterId: string,
    topic: string,
    partition: number,
    offset: string,
    keySerde?: string,
    valueSerde?: string
  ) =>
    call<KafkaMessageDto>("get_message_full_cmd", {
      clusterId,
      topic,
      partition,
      offset,
      keySerde,
      valueSerde,
    }),
  testMessageFilter: (
    filter: MessageFilterSpec,
    sampleKey?: string,
    sampleValue?: string,
    sampleHeaders?: [string, string][]
  ) =>
    call<{ valid: boolean; matched?: boolean | null; error?: string | null }>(
      "test_message_filter_cmd",
      { filter, sampleKey, sampleValue, sampleHeaders }
    ),
  produceMessage: (
    clusterId: string,
    request: {
      topic: string;
      partition?: number | null;
      key?: string | null;
      value?: string | null;
      keySerde: string;
      valueSerde: string;
      headers: Record<string, string>;
      timestampMs?: string | null;
    }
  ) => call<{ partition: number; offset: string }>("produce_message_cmd", { clusterId, request }),
  produceBatch: (
    clusterId: string,
    topic: string,
    content: string,
    keySerde?: string,
    valueSerde?: string
  ) =>
    call<{ total: number; succeeded: number; failed: number; lineErrors: { line: number; error: string }[] }>(
      "produce_batch_cmd",
      { clusterId, topic, content, keySerde, valueSerde }
    ),
  purgeTopicRecords: (
    clusterId: string,
    topic: string,
    partitionsToOffset?: Record<number, string>
  ) => call<number>("purge_topic_records_cmd", { clusterId, topic, partitionsToOffset }),
  replayMessage: (args: {
    targetClusterId: string;
    targetTopic: string;
    targetPartition?: number | null;
    key?: string | null;
    value?: string | null;
    headers: [string, string | null][];
    preserveTimestampMs?: string | null;
  }) => call<{ partition: number; offset: string }>("replay_message_cmd", args),
  exportMessages: (messages: KafkaMessageDto[], format: string, outputPath: string) =>
    call<number>("export_messages_cmd", { messages, format, outputPath }),
  listAvailableSerdes: () => call<string[]>("list_available_serdes_cmd"),

  // Consumer Groups
  listConsumerGroups: (clusterId: string, forceRefresh?: boolean) =>
    call<ConsumerGroupSummary[]>("list_consumer_groups_cmd", { clusterId, forceRefresh }),
  /** Per-group members/topics/lag for up to 200 group ids per call. */
  consumerGroupsLag: (clusterId: string, groupIds: string[]) =>
    call<ConsumerGroupLag[]>("consumer_groups_lag_cmd", { clusterId, groupIds }),
  describeConsumerGroup: (clusterId: string, groupId: string) =>
    call<ConsumerGroupDetails>("describe_consumer_group_cmd", { clusterId, groupId }),
  resetConsumerGroupOffsets: (clusterId: string, request: ResetOffsetsRequest) =>
    call<ResetOffsetsResult>("reset_consumer_group_offsets_cmd", { clusterId, request }),
  deleteConsumerGroup: (clusterId: string, groupId: string) =>
    call<void>("delete_consumer_group_cmd", { clusterId, groupId }),

  // Schema Registry
  srListSubjects: (clusterId: string, forceRefresh?: boolean) =>
    call<string[]>("sr_list_subjects", { clusterId, forceRefresh }),
  srListVersions: (clusterId: string, subject: string) =>
    call<number[]>("sr_list_versions", { clusterId, subject }),
  srGetVersion: (clusterId: string, subject: string, version: string) =>
    call<SchemaVersionDto>("sr_get_version", { clusterId, subject, version }),
  srGetSchemaById: (clusterId: string, schemaId: number) =>
    call<{ id: number; schemaType: string; schema: string }>("sr_get_schema_by_id", {
      clusterId,
      schemaId,
    }),
  srRegisterSchema: (
    clusterId: string,
    request: { subject: string; schemaType: string; schema: string; references: [] }
  ) => call<number>("sr_register_schema", { clusterId, request }),
  srCheckCompatibility: (
    clusterId: string,
    subject: string,
    version: string,
    schemaType: string,
    schema: string
  ) =>
    call<boolean>("sr_check_compatibility", { clusterId, subject, version, schemaType, schema }),
  srGetCompatibility: (clusterId: string, subject?: string) =>
    call<string>("sr_get_compatibility", { clusterId, subject }),
  srSetCompatibility: (clusterId: string, level: string, subject?: string) =>
    call<string>("sr_set_compatibility", { clusterId, subject, level }),
  srDeleteSubject: (clusterId: string, subject: string, permanent: boolean) =>
    call<number[]>("sr_delete_subject", { clusterId, subject, permanent }),
  srGenerateSample: (schemaType: string, rawSchema: string) =>
    call<string>("sr_generate_sample", { schemaType, rawSchema }),
  srValidateJson: (rawSchema: string, payload: string) =>
    call<string[]>("sr_validate_json", { rawSchema, payload }),

  // Kafka Connect
  connectListClusters: (clusterId: string) =>
    call<string[]>("connect_list_clusters", { clusterId }),
  connectGetInfo: (clusterId: string, connectName: string) =>
    call<{ version: string; supportsResetOffsets: boolean }>("connect_get_info", {
      clusterId,
      connectName,
    }),
  connectListConnectors: (clusterId: string, connectName: string) =>
    call<ConnectorSummary[]>("connect_list_connectors", { clusterId, connectName }),
  connectGetConnector: (clusterId: string, connectName: string, connectorName: string) =>
    call<ConnectorDetails>("connect_get_connector", { clusterId, connectName, connectorName }),
  connectListPlugins: (clusterId: string, connectName: string) =>
    call<{ class: string; type?: string; version?: string }[]>("connect_list_plugins", {
      clusterId,
      connectName,
    }),
  connectCreateConnector: (
    clusterId: string,
    connectName: string,
    name: string,
    config: Record<string, string>
  ) => call<unknown>("connect_create_connector", { clusterId, connectName, name, config }),
  connectUpdateConfig: (
    clusterId: string,
    connectName: string,
    name: string,
    config: Record<string, string>
  ) => call<unknown>("connect_update_config", { clusterId, connectName, name, config }),
  connectAction: (
    clusterId: string,
    connectName: string,
    name: string,
    action: string,
    opts?: { taskId?: number; includeTasks?: boolean; onlyFailed?: boolean }
  ) =>
    call<void>("connect_action", {
      clusterId,
      connectName,
      name,
      action,
      ...opts,
    }),

  // ACLs & Quotas
  expandAclPreset: (request: {
    preset: string;
    principal: string;
    host: string;
    topic: string;
    topicPatternType: string;
    consumerGroup?: string;
    groupPatternType?: string;
    transactionalId?: string;
    idempotent: boolean;
    applicationId?: string;
  }) => call<AclBinding[]>("expand_acl_preset_cmd", { request }),
  exportAclsCsv: (acls: AclBinding[]) => call<string>("export_acls_csv_cmd", { acls }),
  previewAclsCsvSync: (current: AclBinding[], csvContent: string) =>
    call<{ toCreate: AclBinding[]; toDelete: AclBinding[]; unchanged: number }>(
      "preview_acls_csv_sync_cmd",
      { current, csvContent }
    ),
  describeClientQuotas: (clusterId: string) =>
    call<ClientQuotaEntry[]>("describe_client_quotas_cmd", { clusterId }),
  alterClientQuotas: (
    clusterId: string,
    entities: { entityType: string; entityName?: string | null }[],
    ops: [string, number | null][],
    validateOnly?: boolean
  ) => call<void>("alter_client_quotas_cmd", { clusterId, entities, ops, validateOnly }),

  // Ecosystem Phase 3
  ksqlListEntities: (clusterId: string) =>
    call<KsqlStreamOrTable[]>("ksql_list_entities", { clusterId }),
  ksqlExecuteQuery: (clusterId: string, sql: string) =>
    call<KsqlQueryResult>("ksql_execute_query", { clusterId, sql }),
  ksqlExecuteStatement: (clusterId: string, ksql: string) =>
    call<unknown>("ksql_execute_statement", { clusterId, ksql }),
  prometheusQueryRange: (
    clusterId: string,
    promql: string,
    startSec: number,
    endSec: number,
    stepSec: number
  ) => call<MetricSeries[]>("prometheus_query_range", { clusterId, promql, startSec, endSec, stepSec }),
  listWasmPlugins: () =>
    call<{ name: string; version: string; description: string; wasmPath: string }[]>(
      "list_wasm_plugins_cmd"
    ),
};
