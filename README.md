# Kafka UI Desktop (`kafka-ui`)

Standalone, fast, open-source (**Apache-2.0**) native Desktop application for Apache Kafka built with **Rust + Tauri v2 + React 19 + TypeScript**. Runs natively on **macOS, Windows, and Linux** without Docker or a JVM runtime.

## Features Implemented Across All Phases

### Phase 0 — Foundation & Storage
- Cargo Workspace architecture separating pure domain crates (`app-storage`, `serde-engine`, `kafka-wire`, `kafka-core`, `schema-registry`, `kafka-connect`, `ksqldb`, `prometheus-client`) from the thin `src-tauri` desktop shell.
- OS-standard config storage (`dev.kafkaui.desktop`) with **Portable Mode** (`KAFKA_UI_CONFIG_DIR` or `portable.marker`), atomic writes with backup, schema migration, OS Keychain (`keyring`) + PBKDF2/AES-256-GCM Encrypted Vault & Session fallback, and rolling logs with secret redaction.
- VS Code / Linear-inspired Desktop UX: Multi-Tab Bar, Command Palette (`Cmd/Ctrl + K`), Keyboard Shortcuts (`?`), Dark/Light theme, and EN/VI localization.

### Phase 1 — Core Kafka & Desktop UX
- **Multi-Cluster Connection Manager**: PLAINTEXT, SSL/mTLS (PEM/PKCS12), SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER`, Cloud IAM, optional `GSSAPI`), Test Connection with actionable hints, **Production Guard** (environment color badges, backend type-state Read-Only enforcement, type-to-confirm destructive actions), and YAML (`clusters.yml`) / `KAFKA_CLUSTERS_*` env / Kafka CLI `client.properties` import & export.
- **Brokers**: Node inventory, Controller badge, Dynamic Broker Configs (sanitized via `KafkaConfigSanitizer`), Log Dirs (`kafka-wire`), and Active Transactions.
- **Topics**: Fast `nucleo-matcher` fuzzy search, internal topic toggle, pinned/favorite topics, CRUD, Increase Partitions, Clone Topic, Recreate Topic (for compacted topics), Balanced RF reassignment planner, and Partition/Config inspection.
- **Message Browser & Producer**: Strictly non-writing read-only consumer (`assign()` + `seek()`, never joins consumer groups or commits offsets), Backward/Forward/Offset/Timestamp/Live Tail modes, cursor pagination, per-cluster polling throttle, Substring (Vietnamese JSON-escape aware) / Regex / CEL Smart Filters with test runner, Built-in SerDe (`auto`, `string`, `json` 64-bit safe via `lossless-json`, `int32/64`, `uint32/64`, `uuid`, `hex`, `base64`, `msgpack`, `protobuf_raw`, `__consumer_offsets`, MirrorMaker 2), Single/Tombstone & Batch Produce, Purge Records, Side-by-Side Diff, Cross-Cluster Replay, and Rust-side JSON/JSONL/CSV Export.
- **Consumer Groups**: Classic & KIP-848 states, partition lag (`end - committed` for committed partitions), Reset Offsets wizard with mandatory Dry-Run Preview, and Group Deletion.

### Phase 2 — Kafka Ecosystem
- **Schema Registry**: Confluent / Redpanda / Apicurio ccompat REST client with multi-URL failover, Subjects/Versions/Diff, Compatibility checks, Avro/JSON Schema/Protobuf (`protox` + `prost-reflect`) dynamic SerDe, local `.proto` directory SerDe, Avro Embedded OCF, and Sample JSON Payload generator.
- **Kafka Connect**: Multi-cluster connector inventory, status filters, sanitized config, task stacktraces, Pause/Resume/Stop/Restart/Restart Task, and KIP-875 Reset Offsets.
- **ACLs & Client Quotas**: Consumer / Producer / Kafka Streams ACL Presets, CSV export & sync diff preview, and Client Quotas management (`kafka-wire`).

### Phase 3 — Extensions
- **ksqlDB Console**: Browse Streams & Tables, run Pull/Push queries and DDL/DML statements.
- **Topic Analysis**: Message size percentiles (`min/max/avg/p50/p95/p99`), null-key & tombstone ratios, top-K keys, and partition skew visualization.
- **Prometheus HTTP Metrics**: PromQL range queries and time-series charts (no JMX RMI required).
- **Active Producers & Transactions**: `DescribeProducers` and `ListTransactions` via `kafka-wire`.
- **SSH Tunnel Broker Rewrite & WASM SerDe Plugin Registry**.

## Quick Start (Development)

```bash
# 1. Start local Kafka KRaft + Schema Registry + Kafka Connect
docker compose -f docker-compose.dev.yml up -d
bash scripts/seed-dev-data.sh

# 2. Install frontend deps & run tests
npm install
npm test

# 3. Run Rust workspace tests
cargo test --workspace --exclude kafka-ui-desktop

# 4. Launch Tauri desktop app in dev mode
npm run tauri dev
```

## Versioning & Release

Use the `Makefile` (backed by `scripts/bump-version.sh`) to keep the version synchronized across `Cargo.toml`, `Cargo.lock`, `package.json`, `package-lock.json`, and `src-tauri/tauri.conf.json` so GitHub Actions (`tauri-action`) creates the release and installers with the exact same tag version.

```bash
# Update version in all project files only (no commit/tag)
make bump VERSION=1.0.0
# Or run the script directly (accepts both 1.0.0 and v1.0.0)
./scripts/bump-version.sh 1.0.0

# Bump version, commit, create tag v<VERSION>, and push branch + tag to origin
make release VERSION=1.0.0
```

> Pushing a `v*` tag triggers `.github/workflows/release.yml` to build installers for macOS (Apple Silicon & Intel), Windows, and Linux and upload them to a **Draft** GitHub Release. Review the assets on GitHub Releases and click **Publish release**.

## Note on Unsigned Preview Builds
Preview builds are currently unsigned/ad-hoc:
- **macOS**: Gatekeeper may report `"Kafka UI" is damaged and can't be opened` when downloaded via a browser. Run `xattr -cr "/Applications/Kafka UI.app"` (after dragging to Applications) or `xattr -cr ~/Downloads/Kafka.UI_*.dmg` before opening.
- **Windows**: Click **More info → Run anyway** in the Windows Defender SmartScreen prompt.
- **Linux**: Not affected by unsigned-app blocks — install directly with `sudo apt install ~/Downloads/Kafka.UI_*_amd64.deb` or `sudo dnf install ~/Downloads/Kafka.UI-*.x86_64.rpm`.
