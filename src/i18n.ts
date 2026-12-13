export type Locale = "en" | "vi";

const dict: Record<Locale, Record<string, string>> = {
  en: {
    clusters: "Clusters",
    addCluster: "Add Cluster",
    importClusters: "Import",
    overview: "Overview",
    brokers: "Brokers",
    topics: "Topics",
    consumerGroups: "Consumer Groups",
    schemas: "Schema Registry",
    connect: "Kafka Connect",
    security: "ACLs & Quotas",
    ecosystem: "ksqlDB & Metrics",
    settings: "Settings",
    activityLog: "Activity Log",
    readOnly: "Read-Only",
    writable: "Writable",
    searchTopics: "Fuzzy search topics...",
    produceMessage: "Produce Message",
    liveTail: "Live Tail",
    commandPaletteHint: "Command Palette (⌘K)",
    shortcutsHint: "Shortcuts (?)",
    noClusterSelected: "Select or add a Kafka cluster to get started",
  },
  vi: {
    clusters: "Cụm Kafka",
    addCluster: "Thêm cụm",
    importClusters: "Nhập cấu hình",
    overview: "Tổng quan",
    brokers: "Brokers",
    topics: "Topics",
    consumerGroups: "Consumer Groups",
    schemas: "Schema Registry",
    connect: "Kafka Connect",
    security: "ACLs & Quotas",
    ecosystem: "ksqlDB & Metrics",
    settings: "Cài đặt",
    activityLog: "Nhật ký thao tác",
    readOnly: "Chỉ đọc",
    writable: "Cho phép ghi",
    searchTopics: "Tìm nhanh topic (fuzzy)...",
    produceMessage: "Gửi Message",
    liveTail: "Live Tail",
    commandPaletteHint: "Bảng lệnh (⌘K)",
    shortcutsHint: "Phím tắt (?)",
    noClusterSelected: "Chọn hoặc thêm cụm Kafka để bắt đầu",
  },
};

export function t(locale: Locale, key: string): string {
  return dict[locale]?.[key] ?? dict.en[key] ?? key;
}
