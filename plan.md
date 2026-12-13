# Kế hoạch triển khai: Kafka UI (Rust + Tauri)

> **Mục tiêu tài liệu**: Blueprint kiến trúc, phạm vi tính năng, tech stack và lộ trình triển khai để xây dựng **Kafka UI** (`kafka-ui`) — một ứng dụng **Kafka UI Desktop độc lập**, mã nguồn mở (**Apache-2.0**), chạy native trên **macOS, Windows và Linux** bằng **Rust + Tauri v2**, không phụ thuộc Docker hay Java runtime.
>
> **Mã nguồn tham khảo nghiệp vụ**: `/Users/mac/Downloads/Code/OpenSource/kafbat` (Kafbat UI — Apache-2.0, chỉ dùng để đối chiếu hành vi Kafka, edge cases và luồng xử lý; **không copy nguyên văn code** — nếu port logic đáng kể thì ghi attribution theo giấy phép Apache-2.0).

---

## 1. Tầm nhìn & Nguyên tắc thiết kế

### 1.1. Mục tiêu sản phẩm
* **Nhẹ & Nhanh**: Bộ cài ~15–25 MB (macOS/Windows; AppImage Linux có thể lớn hơn), khởi động < 1 giây (mục tiêu 0.5 giây trên máy M-series), RAM ~50–150 MB ở trạng thái bình thường, không có GC pause khi stream lượng lớn message.
* **Độc lập hoàn toàn**: Chạy native trên **macOS (Apple Silicon & Intel)**, **Windows (x64)** và **Linux (x64/arm64)** — người dùng không cần cài Docker, JVM hay Node.js.
* **Tập trung 100% vào Kafka**: Làm sâu và mượt các tác vụ kỹ sư dữ liệu / backend / SRE dùng hằng ngày với Kafka và hệ sinh thái cốt lõi (Brokers, Topics, Messages, Consumer Groups, Schema Registry, Kafka Connect, ACLs).
* **Trải nghiệm Desktop thực thụ**: Multi-tab, Command Palette (`Cmd/Ctrl + K`), Production Guard (khóa Read-Only + phân màu môi trường), Diff/Replay message, lưu bí mật bằng OS Keychain.
* **An toàn mặc định với Production**: Ứng dụng **không bao giờ** tự tạo consumer group, commit offset hay ghi dữ liệu lên cluster khi người dùng chỉ đang "xem".
* **Riêng tư**: Không telemetry mặc định; mọi dữ liệu (config, log, filter, payload) nằm trên máy người dùng.

### 1.2. Phạm vi CẮT BỎ (Non-Goals)
Để giữ ứng dụng tinh gọn và giảm ~45–50% khối lượng phát triển không cần thiết cho Desktop App, **cắt bỏ hoàn toàn** các tính năng Web Enterprise sau:
* ❌ **App Auth / Login**: Basic Auth, OAuth2/OIDC, LDAP đăng nhập vào ứng dụng.
* ❌ **RBAC (phân quyền user dùng app)** & **Audit Logging** tập trung (vẫn giữ *local activity log* cho thao tác ghi — xem 1.6).
* ❌ **Data Masking** (thay bằng Production Guard / Read-Only mode).
* ❌ **MCP Server / AI Integration**.
* ❌ **JMX RMI Scraping** (giao thức Java RMI độc quyền; thay bằng Kafka Admin API và tùy chọn Prometheus HTTP ở giai đoạn sau).
* ❌ **OpenDataDiscovery (ODD)**, **Prometheus Pushgateway**, **Swagger UI**.
* ❌ **Custom SerDe Java `.jar` plugins**.
* ❌ **Hỗ trợ ZooKeeper trực tiếp** (chỉ nói chuyện qua Kafka protocol; vẫn kết nối được cluster ZK-mode cũ vì client không cần ZK).

### 1.3. Yêu cầu phi chức năng & Ngân sách hiệu năng (đo được, dùng làm tiêu chí nghiệm thu)
| Hạng mục | Mục tiêu |
| :--- | :--- |
| Danh sách 10.000 topics | Render + fuzzy search < 100 ms / phím gõ |
| Message Browser | Hiển thị batch đầu tiên < 1 giây (cluster LAN); Live Tail ≥ 5.000 msg/s không giật UI (đã lọc ở backend) |
| Bộ nhớ khi duyệt message | Tối đa N message trong buffer FE (mặc định 5.000, cấu hình được); RAM tổng < 500 MB ở kịch bản xấu |
| Hủy stream | Consumer dừng < 200 ms sau khi bấm Stop / đóng tab |
| Timeout mặc định | Admin request 30 s, Test Connection 10 s (cấu hình được theo cluster) |
| Tương thích Kafka | Giống Kafbat: Apache Kafka 2.3 → 4.x (ưu tiên kiểm thử 3.6 → 4.x KRaft; tự động degrade tính năng trên broker cũ), Redpanda, Confluent Cloud, AWS MSK, Aiven |

---

## 2. Tech Stack đề xuất

> **Quy ước phiên bản**: Dùng bản stable mới nhất tại thời điểm khởi tạo dự án và pin qua `Cargo.lock` / `package-lock.json`. Các số phiên bản dưới đây là mức tối thiểu tham khảo, không phải bắt buộc.

### 2.1. Lớp Desktop & Core Backend (Rust)
| Thành phần | Công nghệ / Crate | Ghi chú |
| :--- | :--- | :--- |
| **Desktop Shell** | `tauri` v2 | Cửa sổ native, OS WebView, menu, tray, IPC không cần mở HTTP port. |
| **Tauri Plugins** | `tauri-plugin-dialog`, `-fs`, `-updater`, `-window-state`, `-single-instance`, `-clipboard-manager`, `-opener` | Chọn file cert/JSONL, auto-update có ký số, nhớ kích thước cửa sổ, chặn mở 2 instance cùng ghi config. |
| **Type-safe IPC** | `specta` + `tauri-specta` | Sinh TypeScript bindings từ Rust commands & events. ⚠️ `tauri-specta` v2 còn ở giai đoạn RC — pin version chính xác; phương án dự phòng: `taurpc` hoặc `ts-rs` + wrapper `invoke` viết tay. |
| **Async Runtime** | `tokio` + `tokio-util` | `CancellationToken` để hủy stream/scan message khi đóng tab. |
| **Kafka Client (Core)** | `rdkafka` (`librdkafka` ≥ 2.4) | Consume, Produce, TLS/SASL (`PLAIN`, `SCRAM`, `OAUTHBEARER` kể cả OIDC client-credentials native), LZ4/Snappy/Zstd. |
| **Admin API mở rộng (ưu tiên 1)** | `rdkafka-sys` (FFI trực tiếp librdkafka) | librdkafka 2.x đã có nhiều Admin API mà wrapper Rust chưa bọc: `ListConsumerGroups`, `DescribeConsumerGroups`, `List/AlterConsumerGroupOffsets`, `DeleteConsumerGroupOffsets`, `DescribeCluster`, `DescribeTopics`, `ListOffsets`, `DeleteRecords`, ACLs, `IncrementalAlterConfigs`, `Describe/AlterUserScramCredentials`. Bọc lại thành API safe trong `kafka-core` — **tái sử dụng nguyên cấu hình TLS/SASL của librdkafka**. |
| **Kafka Wire Protocol (ưu tiên 2 — chỉ cho phần còn thiếu)** | `kafka-protocol` (pure Rust) + `tokio-rustls` | Chỉ dùng cho API librdkafka **không có**: `DescribeLogDirs`, `Describe/AlterClientQuotas`, `DescribeProducers`, `List/DescribeTransactions`. ⚠️ Crate này chỉ cung cấp encode/decode — phải tự viết transport (bootstrap, ApiVersions negotiation, định tuyến tới đúng broker, TLS, SASL PLAIN/SCRAM/OAUTHBEARER). Xem Rủi ro #5. |
| **HTTP Client** | `reqwest` (rustls) | REST với Schema Registry, Kafka Connect, ksqlDB, Prometheus. |
| **SerDe (MVP)** | `serde`, `serde_json` (feature `arbitrary_precision`), `rmp-serde`, `base64`, `hex`, `uuid`, `csv`, `byteorder` | JSON, String, Int/UInt, UUID, Hex, Base64, MessagePack, CSV export, giải mã `__consumer_offsets`. |
| **SerDe (Phase 2)** | `apache-avro`, `protox`, `prost-reflect`, `jsonschema` | Avro, Protobuf (`.proto` compile runtime không cần `protoc`), JSON Schema. |
| **Lọc & Tìm kiếm** | `cel-interpreter`, `regex`, `nucleo-matcher` | CEL / Regex filter; fuzzy search cho Topics, Consumer Groups, Schemas. ⚠️ Đánh giá độ hoàn thiện của `cel-interpreter` (hàm chuẩn, hiệu năng) ngay ở Phase 0. |
| **Lưu trữ cục bộ** | `directories`, `serde_yaml`(hoặc `serde_yml`) / `toml`, `keyring` | Config theo chuẩn OS AppData; secret vào OS Keychain / Credential Manager / Secret Service. |
| **Logging & Errors** | `tracing`, `tracing-subscriber`, `tracing-appender`, `thiserror` | Log file xoay vòng (rolling), **tự động che secret** trong log; mã lỗi có cấu trúc trả lên UI. |
| **Testing** | `testcontainers` (Rust), `insta` (snapshot), `proptest` | Integration test với Kafka thật; snapshot test cho SerDe/decoder. |

### 2.2. Giao diện người dùng (Frontend)
| Thành phần | Công nghệ / Package | Ghi chú |
| :--- | :--- | :--- |
| **Framework** | React 19 + TypeScript 5 + Vite (bản stable mới nhất) + `npm` | Phổ biến, build nhanh, hệ sinh thái mạnh. |
| **Styling & UI Kit** | Tailwind CSS v4 + shadcn/ui (Radix UI) | Dark/Light mode, giao diện Desktop hiện đại (VS Code / Linear style). |
| **State & Data** | TanStack Query v5 + Zustand v5 | Query cache cho Tauri `invoke`; Zustand quản lý tabs, active cluster, bộ lọc đang mở. |
| **Table & Virtualization** | TanStack Table v8 + TanStack Virtual | Cuộn mượt hàng chục nghìn topics / messages. |
| **Code / JSON Editor** | CodeMirror 6 (`@codemirror/*`, `@codemirror/merge` cho Diff) | Nhẹ hơn Monaco, JSON highlight, folding, search, side-by-side Diff. |
| **JSON 64-bit Safety** | `lossless-json` | Tránh mất độ chính xác số nguyên 64-bit trong JavaScript. |
| **Desktop UX** | `cmdk` (Command Palette), `lucide-react`, `react-hotkeys-hook` | Điều hướng bàn phím, icon nhẹ, phím tắt toàn cục. |
| **Form & Validation** | `react-hook-form` + `zod` | Form kết nối cluster, tạo topic, produce, reset offset. |
| **Testing** | Vitest + Testing Library; Playwright chạy trên Vite dev server với IPC được mock | Test UI không cần Tauri; E2E thật dùng `tauri-driver` (chỉ Linux/Windows — macOS không có WebDriver cho WKWebView). |

---

## 3. Kiến trúc hệ thống & Cấu trúc thư mục

Tổ chức theo mô hình **Cargo Workspace** tách biệt hoàn toàn lớp logic Kafka khỏi lớp Tauri UI. Toàn bộ core chạy unit test và integration test bằng `cargo test` mà không cần WebView.

```text
kafka-ui-rust/
├── plan.md
├── docs/adr/                       # Architecture Decision Records (mỗi quyết định lớn 1 file)
├── Cargo.toml                      # Cargo workspace root
├── package.json                    # Frontend (npm)
├── deny.toml                       # cargo-deny: license & security advisories
├── docker-compose.dev.yml          # Dev: Kafka KRaft (SASL_SSL + PLAINTEXT listeners), Schema Registry, Kafka Connect
├── scripts/                        # Sinh cert TLS dev, seed dữ liệu test (JSON/Avro/Protobuf, tombstone, headers)
├── .github/workflows/              # CI lint/test + release matrix
│
├── crates/
│   ├── kafka-core/                 # Cluster manager, admin, message browser, producer, consumer groups
│   │   └── src/
│   │       ├── cluster.rs          # Connection config, TLS/SASL builder, ClusterHandle / WritableCluster (Read-Only guard)
│   │       ├── admin/              # Brokers, Topics, Partitions, Configs, ACLs (rdkafka + rdkafka-sys FFI)
│   │       ├── browser/            # Message Browser: forward.rs, backward.rs, tailing.rs, seek.rs (assign-only, không join group)
│   │       ├── producer.rs         # Single & batch produce, replay
│   │       ├── consumer_groups.rs  # Lag calculation, members, offset reset (dry-run + apply)
│   │       ├── filter.rs           # Substring, Regex & CEL message filtering
│   │       └── error.rs            # Error taxonomy (map librdkafka error codes → mã lỗi UI)
│   │
│   ├── kafka-wire/                 # Client tối giản dựa trên `kafka-protocol` cho API librdkafka thiếu (LogDirs, Quotas, Producers)
│   ├── serde-engine/               # Registry các Serializer/Deserializer
│   │   └── src/
│   │       ├── builtin/            # String, JSON, Int/UInt, UUID, Hex, Base64, MsgPack, ConsumerOffsets
│   │       ├── avro.rs             # Phase 2: Confluent Avro wire format
│   │       ├── protobuf.rs         # Phase 2: Confluent Protobuf wire format (protox + prost-reflect)
│   │       └── json_schema.rs      # Phase 2: JSON Schema validation & sample generator
│   │
│   ├── schema-registry/            # Phase 2: Client REST cho Confluent / Redpanda / Apicurio (ccompat API)
│   ├── kafka-connect/              # Phase 2: Client REST cho Kafka Connect clusters
│   └── app-storage/                # Config, OS Keychain, saved filters/payloads, migration schema config
│
├── src-tauri/                      # Tauri v2 thin adapter layer
│   ├── Cargo.toml
│   ├── tauri.conf.json             # CSP chặt, bundle identifier cố định
│   ├── capabilities/               # Tauri v2 permissions — least privilege (chỉ mở fs/dialog cần thiết)
│   └── src/
│       ├── main.rs
│       ├── state.rs                # AppState: ClusterPool (lazy connect + idle close), ActiveStreams (CancellationToken map)
│       └── commands/               # #[tauri::command] + tauri-specta export
│           ├── clusters.rs
│           ├── brokers.rs
│           ├── topics.rs
│           ├── messages.rs         # tauri::ipc::Channel<MessageStreamEvent>
│           ├── consumer_groups.rs
│           ├── schemas.rs
│           └── connect.rs
│
└── src/                            # Frontend React + TypeScript
    ├── bindings.ts                 # Auto-generated bởi tauri-specta (commit vào repo, CI kiểm tra không bị lệch)
    ├── stores/                     # Zustand (tabs, workspace, theme, active cluster)
    ├── hooks/                      # TanStack Query hooks + stream subscriptions
    ├── components/
    │   ├── layout/                 # Sidebar, Multi-Tab Bar, Status Bar, Command Palette (Cmd+K)
    │   ├── clusters/
    │   ├── brokers/
    │   ├── topics/
    │   ├── messages/               # Browser, Filter bar, JSON/Tree/Raw viewer, Diff modal, Producer
    │   ├── consumer-groups/
    │   ├── settings/
    │   ├── schemas/                # Phase 2
    │   └── connect/                # Phase 2
    └── App.tsx
```

### Luồng dữ liệu & Quản lý trạng thái quan trọng
1. **Không mở HTTP port nội bộ**: Frontend gọi Rust qua Tauri IPC (`invoke`). Khi stream message, Rust đẩy dữ liệu qua `tauri::ipc::Channel<MessageStreamEvent>`. Mô hình event học theo Kafbat (`TopicMessageEventDTO`): `Phase` (đang tạo consumer / đang poll partition nào), `Messages` (batch), `Consuming` (bytesConsumed, messagesConsumed, elapsedMs, **filterApplyErrors**), `Done` (kèm `next_cursor` nếu còn dữ liệu).
   * **Gom batch & throttle**: Gửi theo lô (ví dụ mỗi 100 ms hoặc 500 message, cái nào đến trước) thay vì từng message, để tránh nghẽn IPC/serialize.
   * **Cắt value lớn**: Value > ngưỡng (mặc định 64 KB) chỉ gửi bản preview + cờ `truncated`; FE gọi `get_message_full(partition, offset)` khi người dùng mở chi tiết.
   * **Backpressure**: Nếu FE chưa xử lý kịp (Pause / tab ẩn), backend tạm dừng poll (`pause()` partition) thay vì dồn RAM. (Kafbat giới hạn cứng Live Tail 20 msg/s lên UI — ta làm tốt hơn nhờ gom batch.)
   * **Polling throttle theo cluster** (học từ `PollingThrottler`): tùy chọn giới hạn bytes/giây khi đọc message, chia sẻ giữa mọi phiên đọc của cùng cluster — bảo vệ broker Prod khỏi bị "hút" băng thông khi quét lớn.
2. **Quản lý vòng đời Stream (`CancellationToken`)**: Mỗi phiên đọc message gán 1 `stream_id` lưu trong `AppState`. Khi Stop / đổi tab / đóng cửa sổ, FE gọi `cancel_stream(stream_id)`; backend cũng tự hủy khi `Channel` bị drop (FE reload) và có timeout tối đa cho mỗi phiên scan.
3. **Message Browser không được "ghi" lên cluster**: Consumer dùng `assign()` + `seek()` (không `subscribe()`), `enable.auto.commit=false`, `enable.auto.offset.store=false`, `allow.auto.create.topics=false`, không gọi `commit`, không join group → **không tạo consumer group rác, không commit offset, không vô tình tạo topic trên Prod**. Đặt `client.id` nhận diện được (`kafka-ui-browser-<ts>`, admin: `kafka-ui-admin-<ts>-<seq>`) để SRE biết kết nối đến từ đâu. Cho phép chọn `isolation.level` (`read_uncommitted` mặc định / `read_committed`). Đây đúng là cách Kafbat làm (`ConsumerGroupService.createConsumer`, `EnhancedConsumer` ném lỗi nếu gọi `subscribe`).
4. **Production Guard tại tầng Backend Rust (type-state)**: Command ghi chỉ nhận được `WritableCluster` qua `cluster.writable()?` (trả lỗi `ReadOnlyCluster` nếu bật Read-Only). Như vậy **không thể quên** kiểm tra — compiler bắt buộc. Áp dụng cho mọi thao tác ghi: topic/partition/config, produce/replay, purge/delete records, reset/xóa offsets, xóa consumer group, ACL/quota/SCRAM, Schema Registry, Kafka Connect. Với Replay sang cluster khác, guard kiểm tra **cluster đích**.
5. **Bí mật không bao giờ đi lên Frontend**: FE chỉ nhận `has_password: true`; khi sửa profile, ô mật khẩu để trống = giữ nguyên. Log, export config, hiển thị broker/topic/connector config luôn che secret theo pattern của `KafkaConfigSanitizer`: `sasl.jaas.config`, `ssl.*password`, `basic.auth.user.info`, `password`, `secret`, `token`, `key`, `.*credentials.*`, `passphrase`, `aws.access.*`, `aws.secret.*`, `aws.session.*`, `connection.uri` (không phân biệt hoa thường; pattern không phải regex được khớp dạng hậu tố). **Ngoại lệ**: giá trị là tham chiếu config provider `${provider:path:key}` thì không che (vì không chứa secret thật).
6. **Metadata cache nền** (học từ `StatisticsCache` + `ClustersStatisticsScheduler`): mỗi cluster đang mở có 1 task nền refresh định kỳ (mặc định 30 s, cấu hình được) snapshot gồm brokers, topics, partition offsets (earliest/latest), consumer group offsets. Danh sách Topics/Consumer Groups/Lag đọc từ snapshot → hiển thị tức thì; thao tác ghi thì invalidate snapshot liên quan. Chỉ refresh cluster đang có tab mở để không tạo tải vô ích.
7. **Phát hiện năng lực cluster** (học từ `ReactiveAdminClient.SupportedFeature` + `FeatureService`): khi kết nối, xác định một lần: phiên bản Kafka, `delete.topic.enable`, có authorizer không, quota management, `IncrementalAlterConfigs`, và **authorized operations** của user hiện tại (`DescribeCluster(includeAuthorizedOperations)`). UI dùng tập `ClusterFeatures` này để ẩn/disable nút kèm tooltip, thay vì để người dùng bấm rồi nhận lỗi. Các lời gọi gặp `TopicAuthorizationException` / `ClusterAuthorizationException` / `UnsupportedVersion` được bỏ qua mềm (trả rỗng) chứ không làm hỏng cả màn hình.
8. **Lưu trữ theo chuẩn từng HĐH (`directories::ProjectDirs`)**:
   * Bundle identifier cố định: `dev.kafkaui.desktop` (app slug `kafka-ui`, Keychain service `dev.kafkaui.desktop`).
   * macOS: `~/Library/Application Support/dev.kafkaui.desktop/` · Windows: `%APPDATA%\kafka-ui\config\` · Linux: `~/.config/kafka-ui/`.
   * **Portable mode [P2, tùy chọn nhẹ]**: mặc định dùng thư mục chuẩn OS; nếu có biến môi trường `KAFKA_UI_CONFIG_DIR` hoặc file `portable.marker` nằm cạnh binary thì đọc/ghi config tại thư mục đó (không ảnh hưởng độ phức tạp kiến trúc).
   * File config có trường `version` để migrate khi schema thay đổi; ghi file theo kiểu atomic (ghi file tạm rồi rename) + giữ 1 bản backup.
   * **Secrets** (SASL password, keystore passphrase, private key passphrase, SR/Connect token) lưu trong **OS Keychain** qua `keyring`; `clusters.yaml` chỉ lưu `secret_ref`. File cert/key PEM giữ trên đĩa, config lưu đường dẫn (hoặc copy vào thư mục app với quyền `0600`).
   * **Fallback** khi không có keychain (Linux không có Secret Service, WSL, máy headless): hỏi người dùng nhập mỗi phiên, hoặc file mã hóa bằng master password — không bao giờ lưu plaintext âm thầm.

---

## 4. Đặc tả tính năng chi tiết & Lộ trình triển khai

> **Giả định nguồn lực**: Ước lượng dưới đây cho **1–2 kỹ sư full-time**. Mỗi tính năng gắn nhãn ưu tiên **[P0]** (bắt buộc cho release), **[P1]** (nên có), **[P2]** (có thể dời).

### Phase 0: Khởi tạo nền tảng & Spike rủi ro (1–2 tuần)
* [ ] Khởi tạo metadata dự án theo quyết định ở mục 9 (`LICENSE` Apache-2.0, `NOTICE`, bundle identifier `dev.kafkaui.desktop`, ghi ADR ban đầu trong `docs/adr/`).
* [ ] Tạo Cargo workspace + Tauri v2 + React/Vite/Tailwind/shadcn/ui + `tauri-specta`.
* [ ] **Spike build `rdkafka` trên CI cả 3 OS** (macOS arm64/x64, Windows MSVC, Linux x64/arm64) với SSL + SASL + Zstd; đo kích thước binary.
* [ ] **Spike FFI `rdkafka-sys`**: gọi thử `DescribeConsumerGroups` + `ListOffsets`; **Spike `kafka-protocol`**: gọi `DescribeLogDirs` qua SASL_SSL/SCRAM → quyết định phạm vi crate `kafka-wire`.
* [ ] **Spike `cel-interpreter`**: benchmark filter 100k message JSON, kiểm tra hàm chuẩn cần dùng.
* [ ] `docker-compose.dev.yml`: Kafka KRaft (listeners PLAINTEXT + SASL_SSL/SCRAM), Schema Registry, Kafka Connect + script sinh cert và seed dữ liệu test. Tận dụng các file mẫu trong `kafbat/documentation/compose/` (SSL, SASL, Connect, Protobuf, subject strategy) làm điểm xuất phát.
* [ ] `app-storage` (config có version, keyring + fallback, logging `tracing` có che secret).
* [ ] Khung UI Desktop: Sidebar cluster, Multi-tab bar, Dark/Light theme, Command Palette.
* [ ] CI cơ bản: `cargo fmt`, `clippy -D warnings`, `cargo test`, `cargo deny`, `eslint`, `tsc`, `vitest`, kiểm tra `bindings.ts` không lệch.
* **Tiêu chí hoàn thành**: App build & chạy được trên 3 OS từ CI, kết nối thành công Kafka local qua cả PLAINTEXT và SASL_SSL.

---

### Phase 1: MVP v1.0 — Core Kafka & Desktop UX (6–10 tuần, chia 2 mốc)

**Mốc 1a (read-only MVP)**: 1.1, 1.2, 1.3 (phần xem), 1.4 (phần đọc), 1.5 (phần xem). Có thể phát hành bản preview cho người dùng chỉ cần "xem".
**Mốc 1b (write operations)**: Produce, CRUD topic, config edit, purge, reset offsets, diff/replay/export.

#### 1.1. Multi-Cluster Connection Manager & Dashboard
* [P0] Thêm / Sửa / Xóa / Duplicate profile kết nối; [P1] Import-Export (export mặc định **không kèm secret**).
* [P1] **Import từ cấu hình có sẵn** → giảm rào cản chuyển đổi:
  * `application.yml` / `config.yml` của Kafbat/Provectus Kafka UI (`kafka.clusters[]`: `name`, `bootstrapServers`, `properties` (librdkafka-compatible phần lớn), `consumerProperties`, `producerProperties`, `ssl.truststoreLocation/Password`, `schemaRegistry`, `schemaRegistryAuth`, `schemaRegistrySsl`, `kafkaConnect[]`, `ksqldbServer`, `defaultKeySerde`, `defaultValueSerde`, `pollingThrottleRate`, `readOnly`) và dạng biến môi trường `KAFKA_CLUSTERS_0_*` trong docker-compose. Map các property Java (`sasl.jaas.config`) sang librdkafka (`sasl.username`/`sasl.password`), secret đẩy thẳng vào Keychain.
  * File `client.properties` của Kafka CLI.
  * Truststore/keystore JKS không được librdkafka hỗ trợ → hướng dẫn/convert sang PEM hoặc PKCS12.
* [P0] Bảo mật: `PLAINTEXT`, `SSL` (CA/Cert/Key PEM hoặc PKCS12, tùy chọn tắt hostname verification có cảnh báo), `SASL_PLAINTEXT`, `SASL_SSL` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `OAUTHBEARER` — OIDC client-credentials). Ô **"Advanced librdkafka properties"** (key/value) cho các trường hợp đặc biệt.
* [P0] **Test Connection**: thời gian phản hồi, Cluster ID, số broker, Controller; phiên bản Kafka xác định như Kafbat: đọc broker config `inter.broker.protocol.version`, nếu không có (KRaft / Kafka 4.x) thì dùng finalized feature `metadata.version`; nếu bị chặn quyền `DescribeConfigs` thì suy luận từ ApiVersions (hiển thị dạng "≥ 3.7"). Lỗi trả về phải rõ ràng: DNS, TCP, TLS handshake, SASL auth, `advertised.listeners` không truy cập được (lỗi rất phổ biến — có gợi ý khắc phục).
* [P0] **Production Guard**: nhãn màu môi trường (`Local` / `Dev` / `Staging` / `Prod`) hiển thị trên tab, title bar và status bar; bật **Read-Only Mode** cho từng cluster (mặc định BẬT khi chọn `Prod`). Thao tác phá hủy trên cluster không phải Read-Only yêu cầu **gõ lại tên topic/group/cluster** để xác nhận.
* [P0] **Cluster Overview**: Online/Offline, số broker, Controller ID, tổng topics/partitions, cảnh báo `Under-Replicated` / `Offline` / `Under-MinISR` Partitions.
* [P1] Tự động reconnect + hiển thị trạng thái kết nối trên status bar; đóng kết nối cluster không dùng sau X phút.

#### 1.2. Brokers
* [P0] Danh sách Brokers (ID, Host:Port, Rack, Controller badge, số partition Leader & Replica).
* [P1] Xem & chỉnh sửa **Dynamic Broker Configs** (lọc theo tên, chỉ hiện config đã override, hiển thị nguồn: `DYNAMIC_BROKER_CONFIG` / `STATIC` / `DEFAULT`; config nhạy cảm hiển thị `******`). Dùng `IncrementalAlterConfigs` (không dùng `AlterConfigs` legacy vì ghi đè toàn bộ).
* [P1] **Log Dirs** (dung lượng theo broker / topic / partition qua `kafka-wire`).

#### 1.3. Topics
* [P0] Danh sách Topics: fuzzy search, toggle internal topics (`__consumer_offsets`, `__transaction_state`, `_schemas`, `connect-*`...), sắp xếp theo tên / partitions / RF / ước lượng số message / dung lượng. Số message ghi rõ là **ước lượng** (`latest - earliest`, sai lệch với topic compacted / transactional).
* [P0] **CRUD**: Tạo topic (partitions, RF, cleanup policy, retention, min.insync.replicas...), Xóa topic (ẩn khi broker `delete.topic.enable=false`), Tăng số partitions (cảnh báo ảnh hưởng tới thứ tự theo key); [P1] Clone topic (chỉ cấu hình, không copy data).
  * Sau khi tạo, topic có thể chưa hiện ngay qua metadata → **retry load** vài lần với delay ngắn (như `loadTopicAfterCreation`).
* [P1] **Recreate topic** (xóa + tạo lại với cùng partitions/RF/config, retry tới khi tạo được — mặc định 15 lần × 1 s như `TopicsService.recreateTopic`): cách duy nhất để "làm sạch" topic compacted.
* [P2] **Đổi Replication Factor** qua partition reassignment (validate `1 ≤ RF ≤ số broker`, phân bổ replica mới cân bằng theo mức sử dụng broker — tham khảo `changeReplicationFactor`).
* [P0] **Topic Configs**: xem & sửa, phân biệt rõ default vs override; validate kiểu dữ liệu và đơn vị (ms, bytes) với hiển thị dạng dễ đọc (7d, 1 GiB).
* [P0] **Partitions Tab**: Leader, Replicas, ISR (tô màu replica ngoài ISR), Earliest/Latest Offset, ước lượng số message.
* [P1] **Linked Consumer Groups**: các consumer group đang đọc topic này và lag tương ứng.
* [P1] **Pinned / Favorite Topics** (lưu local theo cluster).

#### 1.4. Message Browser & Producer *(Ưu tiên chất lượng cao nhất)*
* **Chế độ đọc** [P0]:
  * Các chế độ giống contract Kafbat (`PollingMode`): `EARLIEST`, `LATEST`, `FROM_OFFSET`, `TO_OFFSET`, `FROM_TIMESTAMP`, `TO_TIMESTAMP`, `TAILING`. Page size mặc định 100, tối đa cấu hình được (Kafbat: 500).
  * **Thuật toán backward** (`LATEST`, `TO_*` — theo `BackwardEmitter` + `RangePollingEmitter`): mỗi vòng, `per_partition = ceil(page_size / số partition còn dữ liệu)`; với mỗi partition lấy range `[max(begin, to - per_partition), to)`; `assign` + `seek(from)`, poll đến khi `position ≥ to` thì `pause` partition đó; vòng sau lấy `to = from` cũ; dừng khi đủ page hoặc mọi partition chạm `begin`.
  * **Thuật toán forward** (`EARLIEST`, `FROM_*`): seek tới offset bắt đầu, poll tới khi đủ page hoặc chạm end offset ban đầu (`assignedPartitionsFullyPolled`).
  * **Sắp xếp kết quả** (`sortForSending`): trong cùng partition giữ thứ tự offset, giữa các partition merge-sort theo timestamp.
  * **Offset bắt đầu thực sự**: dùng `offsetsForTimes(0)` thay vì `beginningOffsets` (topic compacted có thể trả về 0 dù offset đầu tiên thực tế rất cao), fallback về `beginningOffsets` nếu không hỗ trợ. Bỏ qua partition rỗng (`begin == end`).
  * **Chuẩn hóa offset**: offset người dùng nhập bị kẹp về `[begin, end]`. `TO_TIMESTAMP` mà `offsetsForTimes` trả null (mọi message đều cũ hơn mốc) → đọc từ end của partition.
  * **Cursor phân trang**: lưu offset đã đọc theo từng partition; trang tiếp theo của chế độ backward chuyển thành `TO_OFFSET`, forward chuyển thành `FROM_OFFSET` với `offset + 1` (theo `Cursor.Tracking`). Lưu cursor trong `AppState` với giới hạn số lượng (LRU).
  * Chọn 1 hoặc nhiều **Partition**.
  * **Live Tail** (Pause/Resume/Stop, đếm message/giây).
  * **Giới hạn quét**: số message tối đa được quét / thời gian tối đa cho mỗi lần tìm kiếm có filter; hiển thị tiến độ và nút **"Quét tiếp"** (cursor theo offset từng partition) thay vì quét vô hạn.
* **Hiển thị** [P0]:
  * Phân biệt rõ `null` key/value (tombstone) vs chuỗi rỗng; headers có thể là binary (hiển thị UTF-8 nếu hợp lệ, ngược lại Hex/Base64).
  * Timestamp kèm loại (`CreateTime` / `LogAppendTime`), chọn hiển thị theo giờ local hoặc UTC.
  * Metadata: partition, offset, kích thước key/value, compression, leader epoch.
* **Bộ lọc & Tìm kiếm**:
  * [P0] Substring / Regex trên Key, Value, Headers.
  * [P0] Substring search như Kafbat (`containsStringFilter`): khớp cả chuỗi gốc **và** dạng JSON-escaped của ký tự non-ASCII (`\u00E9` / `\u00e9`) — quan trọng với tiếng Việt khi producer escape unicode trong JSON.
  * [P1] **Smart Filter CEL** với biến **đúng như Kafbat** (`MessageFilters`) để người dùng copy filter qua lại: `record.key` / `record.value` (dyn — parse JSON nếu được, ngược lại là string), `record.keyAsText`, `record.valueAsText`, `record.headers` (`map<string,string>`), `record.partition`, `record.offset`, `record.timestampMs`. Ví dụ: `record.value.status == "FAILED" && record.headers["region"] == "ap-southeast-1"`. Kết quả không phải boolean → lỗi. Số JSON parse thành int64 (như `USE_LONG_FOR_INTS`).
  * [P1] **Test filter** trên 1 message mẫu trước khi chạy (như `SmartFilterTestExecution`), báo lỗi cú pháp tại chỗ; khi chạy, lỗi đánh giá trên từng message được **đếm** (`filterApplyErrors`) chứ không dừng cả phiên.
  * [P1] **Saved Filters** theo topic/cluster.
* **Built-in SerDe**:
  * [P0] `UTF-8 String`, `JSON` (pretty-print, giữ nguyên 64-bit integer, Tree View, Copy JSON path), `Int32/64`, `UInt32/64`, `UUIDBinary` (16 byte, tùy chọn `mostSignificantBitsFirst`), `Hex`, `Base64`; [P1] `MessagePack`.
  * [P1] **ProtobufRaw**: giải mã Protobuf **không cần schema** (chỉ field number + wire type) — cực hữu ích khi không có `.proto` hay Schema Registry.
  * [P0] **Auto-detect**: thử JSON → String hợp lệ UTF-8 → Hex; nhận diện Magic Byte Confluent để gợi ý (giải mã thật ở Phase 2). Luôn có SerDe **Fallback = String** khi SerDe được chọn lỗi (hiển thị cảnh báo thay vì mất message).
  * [P1] **SerDe gắn theo topic cố định** (như `registerTopicRelatedSerde`): `__consumer_offsets` → ConsumerOffsets (offset commit & group metadata); [P2] MirrorMaker 2 internal topics: `heartbeats`, `.*\.checkpoints\.internal`, `mm2-offset-syncs\..*\.internal`.
  * [P0] Default Key/Value SerDe theo cluster + chọn riêng theo topic (ghi nhớ local). Message hiển thị kèm `key_serde`/`value_serde` đã dùng, kích thước `key/value/headers`, và `schema_id` nếu có.
* **Produce & Thao tác nâng cao**:
  * [P0] Form Produce: Key, Value (CodeMirror JSON editor), Headers, chọn Partition hoặc auto-partition theo Key, gửi tombstone (value null); [P1] tùy chọn `acks`, compression, idempotence.
  * [P1] **Saved Payload Templates**.
  * [P1] **Batch Produce** từ file JSONL/JSON array (có preview, progress, dừng giữa chừng, báo lỗi theo dòng).
  * [P0] **Purge / Delete Records** toàn bộ hoặc theo các partition được chọn, hoặc tới offset chỉ định: như Kafbat (`deleteTopicMessages`) — lấy latest offset của các partition **không rỗng** rồi gọi `DeleteRecords`. Topic chỉ `cleanup.policy=compact` không hỗ trợ → báo rõ và gợi ý **Recreate topic**. Xác nhận bằng cách gõ tên topic, bị chặn khi Read-Only.
  * Produce: validate partition tồn tại (`partition < số partition`), key/value null là hợp lệ.
  * [P1] **Diff 2 Messages** (JSON side-by-side).
  * [P1] **Copy / Replay Message** sang topic/cluster khác (giữ nguyên key/headers/raw bytes; tùy chọn giữ timestamp). Guard áp dụng theo cluster đích.
  * [P1] **Export** `JSON` / `JSONL` / `CSV` — chọn "đang hiển thị" hoặc "toàn bộ kết quả quét" (stream thẳng ra file từ Rust, không đi qua FE).

#### 1.5. Consumer Groups
* [P0] Danh sách Consumer Groups: trạng thái, **loại group/protocol** (`classic` / `consumer` theo KIP-848), số member, số topic, **Tổng Lag**.
  * Trạng thái classic: `STABLE`, `EMPTY`, `DEAD`, `PREPARING_REBALANCE`, `COMPLETING_REBALANCE`; protocol mới (Kafka 4.x): `ASSIGNING`, `RECONCILING`; xử lý an toàn `UNKNOWN` cho trạng thái chưa biết.
* [P0] Chi tiết Consumer Group:
  * **Topic / Partition Offsets**: Current Offset, End Offset, Lag (tô màu theo ngưỡng cấu hình), Consumer Owner (Client ID / Host). Partition chưa có committed offset hiển thị `—` thay vì lag sai.
  * **Members**: instance đang kết nối, partition được phân bổ.
* **Thao tác quản trị**:
  * [P0] **Reset Offsets** (Earliest, Latest, Timestamp, Offset cụ thể, Shift `+/- N`) cho toàn topic hoặc từng partition. **Chỉ cho phép khi group `EMPTY` hoặc `DEAD`** (như `OffsetsResetService.checkGroupCondition`; broker cũng từ chối nếu còn member active). Offset ngoài khoảng bị kẹp về earliest/latest (có cảnh báo); reset theo timestamp mà partition không có offset phù hợp → dùng end offset. Luôn có bước **Dry-run preview** hiển thị offset cũ → mới trước khi áp dụng.
  * Lag chỉ tính cho partition **có committed offset**: `lag = end_offset - committed` (end offset lấy từ metadata cache), như `ConsumerGroupService`.
  * [P1] Xóa Consumer Group / xóa offset của 1 topic khỏi group (`DeleteConsumerGroupOffsets`).

#### 1.6. Ứng dụng & Cài đặt chung
* [P0] Settings: theme, giới hạn message mặc định, timezone hiển thị, ngưỡng truncate value, timeout mặc định.
* [P1] Bảng phím tắt (`?`), menu native theo OS, mở thư mục log / config từ menu Help.
* [P1] **Local activity log**: ghi lại các thao tác ghi đã thực hiện (thời gian, cluster, hành động, đối tượng) — hữu ích khi cần truy vết "ai đã xóa topic này" trên chính máy mình.
* [P2] Auto-update (kênh stable/beta) với chữ ký `tauri-plugin-updater`.
* [P2] Đa ngôn ngữ (EN mặc định, VI) — tách chuỗi UI ngay từ đầu để không phải refactor sau.

---

### Phase 2: Hệ sinh thái Kafka (4–6 tuần)

#### 2.1. Schema Registry (Confluent / Redpanda / Apicurio ccompat)
* Kết nối SR (Basic Auth, Bearer token, TLS/mTLS riêng); hỗ trợ nhiều SR URL (failover).
* Danh sách Subjects, Versions, **Schema Diff** giữa 2 version; xem schema theo ID.
* Tạo / Xóa (soft & hard delete) Subject & Version; xem & sửa **Compatibility Level** (Global & per-subject); kiểm tra compatibility trước khi đăng ký; [P2] Mode (`READONLY`/`IMPORT`).
* **Tích hợp vào Message Browser & Producer**:
  * Nhận diện Magic Byte (`0x00` + 4-byte Schema ID) cho **cả key và value** để giải mã **Avro**, **JSON Schema**, **Protobuf động**; cache schema theo ID.
  * Schema references (`$ref`, Avro named types, Protobuf `import`).
  * Khi produce: chọn **Subject Name Strategy** (`TopicNameStrategy`, `RecordNameStrategy`, `TopicRecordNameStrategy`), sinh JSON payload mẫu từ schema, validate trước khi gửi.
  * Tùy chọn giống `SchemaRegistrySerde`: template subject `%s-key` / `%s-value` cấu hình được, `checkSchemaExistenceForDeserialize`, `useFullyQualifiedNames`, `showNullValues`; cache danh sách subjects có TTL.
* **Protobuf từ file `.proto` local (không cần Schema Registry)** — như `ProtobufFileSerde`: chọn thư mục `.proto` (`protobufFilesDir`), map topic → message type cho key và value (`protobufMessageName`, `protobufMessageNameForKey`, theo pattern topic). Rất hợp với Desktop: dev trỏ thẳng vào repo chứa `.proto`.
* [P2] **Avro Embedded** (`AvroEmbeddedSerde`): message là Avro Object Container có schema nhúng sẵn.

#### 2.2. Kafka Connect
* Khai báo 1 hoặc nhiều Connect cluster cho mỗi Kafka cluster (Basic Auth, TLS).
* Danh sách Connectors, lọc theo trạng thái (`RUNNING`, `PAUSED`, `STOPPED`, `FAILED`, `UNASSIGNED`), số task chạy / lỗi.
* Chi tiết Connector: Config JSON (che các trường nhạy cảm), Tasks kèm stacktrace khi `FAILED`, Topics mà connector đọc/ghi (`/connectors/{name}/topics`).
* Thao tác: Tạo Connector (chọn plugin, gọi `PUT /connector-plugins/{plugin}/config/validate`), Sửa config, Xóa, Pause, Resume, Stop, Restart Connector (`includeTasks`, `onlyFailed`), Restart Task, Reset Connector Offsets (KIP-875, Connect ≥ 3.6 — kiểm tra version và ẩn khi không hỗ trợ).

#### 2.3. Kafka ACLs, Client Quotas & SCRAM Users
* **ACLs**: Xem, lọc theo Principal / Resource / Pattern type / Operation; tạo ACL; xóa ACL. Phát hiện cluster không bật authorizer (`SECURITY_DISABLED`) để hiển thị thông báo thay vì lỗi; nút sửa chỉ bật khi user có quyền `ALTER` trên cluster (authorized operations).
  * **Preset** theo `AclsService`: **Consumer** (`READ`/`DESCRIBE` topic + `READ` group), **Producer** (`WRITE`/`DESCRIBE` topic, tùy chọn `TRANSACTIONAL_ID` + `IDEMPOTENT_WRITE` trên cluster), **Kafka Streams App** (thêm `CREATE`/`ALL` cho internal topics theo prefix `application.id`). Hỗ trợ topic/group dạng literal hoặc prefixed.
  * **CSV**: xuất và **đồng bộ (sync)** từ CSV — tính diff (thêm/xóa) và hiển thị preview trước khi áp dụng (`syncAclWithAclCsv`, `AclCsv`).
* **Client Quotas**: Xem & thiết lập quota (`producer_byte_rate`, `consumer_byte_rate`, `request_percentage`, `controller_mutation_rate`) cho user / client-id / IP.
* **SCRAM Users**: Liệt kê, tạo, đổi mật khẩu, xóa SCRAM credentials (`Describe/AlterUserScramCredentials`).

---

### Phase 3: Mở rộng tùy chọn (v2.x — Làm khi cần)
* **Cloud Managed Kafka IAM**:
  * AWS MSK IAM (`aws-sigv4` + `aws-config` qua SASL `OAUTHBEARER` token refresh callback).
  * Azure Event Hubs (`azure_identity` OAuthBearer).
  * Google Cloud Managed Service for Apache Kafka (`gcp_auth` OAuthBearer).
* **Kerberos (`GSSAPI`)**: feature flag riêng (Windows dùng SSPI; macOS/Linux cần cyrus-sasl).
* **SSH Tunnel / Bastion**: tạo tunnel (`russh`) và ánh xạ địa chỉ broker qua `ClientContext::rewrite_broker_addr` của `rdkafka` (giải quyết vấn đề `advertised.listeners` trỏ IP nội bộ). Rất hữu ích cho người dùng desktop.
* **ksqlDB Client**: Pull/Push queries, danh sách Streams & Tables.
* **Topic Analysis**: thống kê kích thước message (`min/max/avg/p50/p95/p99`), tỷ lệ null key, phân bố key, partition skew.
* **Prometheus HTTP Metrics**: biểu đồ throughput / consumer lag lịch sử (thay cho JMX).
* **Active Producers & Transactions**: `DescribeProducers` theo partition (như `TopicsService.getActiveProducersState`), `ListTransactions` (phát hiện transaction treo làm kẹt LSO).
* **Share Groups (KIP-932, Kafka 4.x)**: hiển thị khi API ổn định.
* **WASM Custom SerDe Plugins** (`extism` / `wasmtime`) thay cho Java `.jar`.

---

## 5. Bản đồ đối chiếu với mã nguồn Kafbat UI (Java)

Tra cứu trong `/Users/mac/Downloads/Code/OpenSource/kafbat` để tránh sót edge case:

| Chức năng cần triển khai | File tham khảo trong Kafbat UI |
| :--- | :--- |
| API Contracts & Models | `contract-typespec/api/*.tsp` (`topics.tsp`, `messages.tsp`, `consumer-groups.tsp`, `brokers.tsp`, `schemas.tsp`, `kafka-connect.tsp`, `acls.tsp`, `quotas.tsp`) |
| Polling / Streaming Message (Forward, Backward, Tailing, Range, Cursor) | `api/src/main/java/io/kafbat/ui/emitter/` (`ForwardEmitter.java`, `BackwardEmitter.java`, `TailingEmitter.java`, `RangePollingEmitter.java`, `SeekOperations.java`) |
| Lọc Message (CEL & Substring) | `api/src/main/java/io/kafbat/ui/emitter/MessageFilters.java` |
| Tính Lag & Reset Offsets | `api/src/main/java/io/kafbat/ui/service/ConsumerGroupService.java`, `OffsetsResetService.java` |
| Quản trị Topic, Broker, LogDirs, Config Sanitizer | `api/src/main/java/io/kafbat/ui/service/TopicsService.java`, `BrokerService.java`, `ReactiveAdminClient.java`, `KafkaConfigSanitizer.java` |
| Built-in SerDe & `__consumer_offsets` | `api/src/main/java/io/kafbat/ui/serdes/builtin/` (`ConsumerOffsetsSerde.java`, `ProtobufFileSerde.java`, `AvroEmbeddedSerde.java`, `MessagePackSerde.java`, `sr/`) |
| Schema Registry & Kafka Connect | `api/src/main/java/io/kafbat/ui/service/SchemaRegistryService.java`, `KafkaConnectService.java` |
| Consumer cho Message Browser (props, cấm subscribe) | `api/src/main/java/io/kafbat/ui/service/ConsumerGroupService.java#createConsumer`, `emitter/EnhancedConsumer.java` |
| Offset bắt đầu / partition rỗng, Cursor phân trang, Throttle | `emitter/OffsetsInfo.java`, `emitter/Cursor.java`, `service/PollingCursorsStorage.java`, `emitter/PollingThrottler.java`, `emitter/MessagesProcessing.java` (sort/merge), `service/MessagesService.java` (page size, delete records, produce) |
| Phát hiện năng lực cluster & phiên bản | `service/ReactiveAdminClient.java` (`SupportedFeature`, `ConfigRelatedInfo`), `service/FeatureService.java` |
| Metadata cache nền | `service/StatisticsCache.java`, `service/StatisticsService.java`, `service/ClustersStatisticsScheduler.java` |
| ACL presets & CSV sync, Client Quotas | `service/acl/AclsService.java`, `service/acl/AclCsv.java`, `service/quota/ClientQuotaService.java` |
| Topic Analysis (Phase 3) | `service/analyze/TopicAnalysisService.java`, `TopicAnalysisStats.java` |
| Đăng ký SerDe, fallback, SerDe theo topic, MM2 | `serdes/SerdesInitializer.java`, `serdes/builtin/mm2/`, `ProtobufRawSerde.java`, `UuidBinarySerde.java` |
| Cấu hình cluster (để viết importer) | `api/src/main/java/io/kafbat/ui/config/ClustersProperties.java` |
| Môi trường dev mẫu (SSL, SASL, Connect, Protobuf, subject strategy) | `documentation/compose/` (`kafka-ssl.yml`, `ui-sasl.yaml`, `kafka-connect/`, `proto/`, `ssl/`, `subject-strategy-demo/`, `ui-serdes.yaml`, `cluster-sr-auth.yaml`) |

> Các đường dẫn `emitter/`, `service/`, `serdes/` ở trên tương đối với `api/src/main/java/io/kafbat/ui/` — đã xác minh tồn tại (12/2026).

---

## 6. Rủi ro kỹ thuật & Hướng xử lý

1. **Build `rdkafka` (`librdkafka`) đa nền tảng**:
   * Dùng feature `cmake-build` + `ssl-vendored` (+ `zstd`, `libz`), kiểm thử CI từ **Phase 0** trên cả 3 OS.
   * Bật `SASL` cho SCRAM/OAUTHBEARER không cần cyrus-sasl; `GSSAPI/Kerberos` tách thành feature flag (xem Phase 3).
2. **Độ trễ & RAM khi đọc topic hàng triệu message**:
   * Giới hạn buffer ở FE (ring buffer 5.000–10.000 message) + **TanStack Virtual**; cắt value lớn (xem mục 3).
   * Lọc (Regex/CEL) **trong Rust** trước khi gửi qua Channel; giới hạn quét theo số message/thời gian.
3. **Số nguyên 64-bit (`i64`/`u64`) giữa Rust ↔ TypeScript**:
   * Offset/timestamp trong struct IPC: cấu hình `specta` xuất `i64` thành `string` (hoặc `bigint`) — **không để `number`**. Payload JSON của người dùng truyền dạng chuỗi raw, FE parse bằng `lossless-json`. `serde_json` bật `arbitrary_precision` để không làm tròn số khi re-format ở backend.
4. **Confluent Protobuf Wire Format (Phase 2)**:
   * Sau 5 byte header, có mảng varint (zigzag) chỉ định index message trong `.proto` (message đầu tiên viết tắt là một byte `0x00`). Viết unit test đối chiếu byte-by-byte với dữ liệu do Confluent Java serializer tạo.
5. **Chi phí ẩn của `kafka-protocol`** *(rủi ro lớn nhất về khối lượng)*:
   * Crate chỉ encode/decode; phải tự làm transport + TLS + SASL (PLAIN/SCRAM/OAUTHBEARER) + ApiVersions + định tuyến broker, và **lặp lại toàn bộ ma trận bảo mật** mà librdkafka đã có sẵn.
   * Hướng xử lý: ưu tiên FFI `rdkafka-sys` cho mọi API librdkafka hỗ trợ; giới hạn `kafka-wire` ở vài API không có (LogDirs, Quotas, Producers); các tính năng phụ thuộc `kafka-wire` gắn nhãn [P1]/[P2] để không chặn release. Cluster dùng cơ chế auth `kafka-wire` chưa hỗ trợ (vd. MSK IAM, GSSAPI) → ẩn tính năng tương ứng thay vì lỗi.
6. **Hạn chế của OS Keychain (`keyring`)**:
   * Windows Credential Manager giới hạn ~2.5 KB/secret → chỉ lưu mật khẩu/token, **không** lưu nội dung cert/key.
   * Linux cần Secret Service (gnome-keyring/KWallet) đang chạy → có fallback (mục 3).
   * macOS: bản build chưa ký số sẽ hỏi lại quyền Keychain sau mỗi lần rebuild → dùng biến môi trường/flag cho chế độ dev.
7. **Khác biệt WebView giữa các OS**: WebKitGTK (Linux) chậm hơn và đôi khi lỗi render; WKWebView (macOS) khác Chromium (WebView2 Windows). Test hiệu năng virtualization/CodeMirror trên WebKitGTK sớm; tránh API web quá mới.
8. **Vô tình ghi lên Prod**: Ngoài Read-Only Guard, kiểm tra trong integration test rằng Message Browser **không tạo consumer group** và **không commit offset** (assert bằng `ListConsumerGroups` trước/sau).
9. **Tương thích phiên bản Kafka / vendor**: Kafka 4.0 loại bỏ các protocol version cũ và ZooKeeper; Redpanda / MSK / Confluent Cloud không hỗ trợ đủ mọi Admin API (vd. Confluent Cloud hạn chế `DescribeLogDirs`, `DescribeConfigs` broker). Mọi tính năng phải **phát hiện & degrade nhẹ nhàng** (`UNSUPPORTED_VERSION`, `CLUSTER_AUTHORIZATION_FAILED` → ẩn/disable kèm tooltip giải thích).
10. **Độ chín của thư viện**: `tauri-specta` (RC), `cel-interpreter`, `kafka-protocol` đều chưa 1.0 → pin version, bọc sau abstraction nội bộ để có thể thay thế.

---

## 7. Kế hoạch Kiểm thử & Đóng gói phát hành (CI/CD)

### 7.1. Kiểm thử
* **Unit Tests (`cargo test`)**: `serde-engine` (snapshot `insta`), `filter` (CEL/Regex), `app-storage` (migration, fallback secret), parser `kafka-wire`, Read-Only Guard, thuật toán backward/seek (property test với `proptest`).
* **Integration Tests (`testcontainers`)**: Kafka KRaft + Schema Registry + Kafka Connect thật — CRUD Topic, Produce/Consume/Live Tail, Offset Reset, Avro/Protobuf SerDe, Connectors, assert "browser không ghi" (Rủi ro #8).
* **Ma trận phiên bản**: Apache Kafka 3.6, 3.9, 4.x (+ Redpanda) chạy nightly; PR chỉ chạy phiên bản mới nhất.
* **Ma trận bảo mật**: PLAINTEXT, SSL (mTLS), SASL_SSL/SCRAM-512, SASL/PLAIN, OAUTHBEARER (dùng Keycloak container).
* **Frontend**: Vitest + Testing Library cho component/store; Playwright với IPC mock cho các luồng chính; smoke test E2E thật bằng `tauri-driver` trên Linux.
* **Hiệu năng**: benchmark (`criterion`) cho decode + filter; kịch bản thủ công theo bảng ngân sách ở mục 1.3 trước mỗi release.

### 7.2. Build & Release (GitHub Actions + `tauri-apps/tauri-action`)
| Runner | Target | Artifact |
| :--- | :--- | :--- |
| `macos-latest` (arm64) | `aarch64-apple-darwin` + `x86_64-apple-darwin` (cross) hoặc `universal-apple-darwin` | `.dmg` / `.app` |
| `windows-latest` | `x86_64-pc-windows-msvc` | `.msi` / `.exe` (NSIS) |
| `ubuntu-22.04` | `x86_64-unknown-linux-gnu` | `.deb` / `.rpm` / `.AppImage` |
| `ubuntu-22.04-arm` / `ubuntu-24.04-arm` | `aarch64-unknown-linux-gnu` | `.deb` / `.AppImage` |

> Runner `macos-13` (Intel) đã bị GitHub khai tử — build bản Intel bằng cross-compile từ runner arm64 (cần build `librdkafka` cho target x86_64, kiểm tra kỹ ở Phase 0).

* **Ký số & Notarization**: Giai đoạn dev / preview phát hành bản **chưa ký số (unsigned / ad-hoc)** để không phát sinh chi phí ngay (kèm hướng dẫn bỏ qua cảnh báo Gatekeeper macOS / SmartScreen Windows trong `README.md`). Khi phân phối rộng rãi sẽ bổ sung Apple Developer ID + notarization (macOS), Authenticode / Azure Trusted Signing (Windows), và khóa ký cho `tauri-plugin-updater` qua GitHub Secrets.
* **Linux**: phụ thuộc `libwebkit2gtk-4.1`; cân nhắc Flatpak/AUR sau v1.0.
* **Phân phối**: GitHub Releases + update manifest; [P2] Homebrew Cask, winget, Scoop.
* **Versioning**: SemVer + `CHANGELOG.md` (Conventional Commits, có thể tự động bằng `release-please`).

---

## 8. Điểm bắt đầu cho Session triển khai tiếp theo

Khi mở session mới tại thư mục `kafka-ui-rust`, bắt đầu theo thứ tự:
1. Đọc `plan.md` này để nắm bối cảnh, kiến trúc và các quyết định đã chốt ở mục 9.
2. Khởi tạo **Tauri v2 + React/TS/Vite + Cargo Workspace**, `git init`, file `LICENSE` (Apache-2.0), `docs/adr/`, và CI lint/test cơ bản (Phase 0).
3. Viết `docker-compose.dev.yml` và xác nhận `rdkafka` compile & kết nối Kafka local (PLAINTEXT + SASL_SSL); chạy các spike rủi ro (rdkafka-sys FFI, kafka-protocol, CEL).
4. Triển khai theo **vertical slice**: **Cluster Connection → Brokers/Topics → Message Browser (đọc) → Consumer Groups (xem)** = Mốc 1a; sau đó các thao tác ghi = Mốc 1b.

---

## 9. Các quyết định đã chốt

| Hạng mục | Quyết định | Ghi chú |
| :--- | :--- | :--- |
| **Tên ứng dụng** | **Kafka UI** (`kafka-ui`) | Tên hiển thị cửa sổ/app: `Kafka UI`; tên gói/binary: `kafka-ui`. |
| **Bundle Identifier** | `dev.kafkaui.desktop` | Dùng thống nhất cho Tauri, đường dẫn OS AppData và OS Keychain service. |
| **License** | **Apache-2.0** | Đồng bộ với mã nguồn tham khảo Kafbat UI; cấu hình `cargo-deny` kiểm tra license tương thích. |
| **Phiên bản Kafka** | **2.3 → 4.x** (tương đương Kafbat) | Phát hiện tính năng qua `SupportedFeature` để degrade nhẹ trên broker cũ; kiểm thử CI chính trên 3.6 → 4.x KRaft + Redpanda. |
| **Ký số & Notarization** | Chưa bật ở giai đoạn đầu (unsigned / ad-hoc) | Hoạt động bình thường trên máy dev & máy khác (kèm hướng dẫn Gatekeeper/SmartScreen); thêm ký số khi phát hành rộng rãi. |
| **Kerberos (`GSSAPI`)** | **Chưa bật ở MVP** — giữ ở Phase 3 (feature flag) | Chỉ cần ở cụm doanh nghiệp cũ dùng KDC/Active Directory; Kafka hiện đại dùng `SSL`/`SASL PLAIN`/`SCRAM`/`OAUTHBEARER` đã có sẵn ở Phase 1. |
| **Chế độ Portable** | **Tùy chọn nhẹ [P2]** | Hỗ trợ `KAFKA_UI_CONFIG_DIR` / `portable.marker` trong `app-storage` (đơn giản, không tăng độ phức tạp); mặc định dùng thư mục chuẩn OS. |
