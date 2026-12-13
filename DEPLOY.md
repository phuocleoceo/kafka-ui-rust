# Hướng dẫn chạy, build và phát hành Kafka UI Desktop (macOS, Windows, Linux)

Tài liệu này hướng dẫn cách chạy chế độ phát triển (`dev`), đóng gói bộ cài đặt độc lập (`build`) trên **macOS, Windows, Linux**, cũng như cách tự động tạo bộ cài đa nền tảng bằng **GitHub Actions**.

---

## 1. Chạy & Build trên macOS (Apple Silicon & Intel)

### 1.1. Yêu cầu môi trường
* **Xcode Command Line Tools**:
  ```bash
  xcode-select --install
  ```
* **CMake** (để compile `librdkafka` & OpenSSL):
  ```bash
  brew install cmake
  ```
* **Rust (stable)**:
  ```bash
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
  ```
* **Node.js (≥ 20)** (đã kèm sẵn `npm`): tải từ [nodejs.org](https://nodejs.org/) hoặc `brew install node`.

### 1.2. Chạy & Đóng gói
```bash
# Cài dependencies frontend
npm install

# Chạy ứng dụng chế độ dev (có hot-reload)
npm run tauri dev

# Build bộ cài đặt .app và .dmg
npm run tauri build
```

* File đầu ra nằm tại:
  * `src-tauri/target/release/bundle/macos/Kafka UI.app`
  * `src-tauri/target/release/bundle/dmg/Kafka UI_*.dmg`

### 1.3. Cross-compile bản Intel (`x86_64`) trên máy Apple Silicon (`arm64`)
```bash
rustup target add x86_64-apple-darwin
npm run tauri build -- --target x86_64-apple-darwin
```

### 1.4. Lưu ý Gatekeeper (với bản build chưa ký số)
Khi chạy `Kafka UI.app` trên máy Mac khác ở giai đoạn preview (chưa ký Apple Developer ID), nếu macOS báo cảnh báo Gatekeeper:
```bash
xattr -cr "/Applications/Kafka UI.app"
```
Hoặc nhấp chuột phải vào ứng dụng → chọn **Open**.

---

## 2. Chạy & Build trên Windows (x64)

### 2.1. Yêu cầu môi trường
1. **Visual Studio C++ Build Tools**: Tải từ [visualstudio.microsoft.com/visual-cpp-build-tools](https://visualstudio.microsoft.com/visual-cpp-build-tools/) và chọn workload **Desktop development with C++** (bắt buộc để compile `librdkafka` và OpenSSL).
2. **CMake**: Tải từ [cmake.org/download](https://cmake.org/download/) và chọn **Add CMake to the system PATH**.
3. **Rust (MSVC toolchain)**: Cài qua [rustup.rs](https://rustup.rs/) (mặc định `x86_64-pc-windows-msvc`).
4. **Node.js (≥ 20)** (đã kèm sẵn `npm`): tải từ [nodejs.org](https://nodejs.org/).
5. **WebView2 Runtime**: Đã cài sẵn trên Windows 10/11 (nếu thiếu, tải Evergreen Bootstrapper từ Microsoft).

### 2.2. Chạy & Đóng gói
Mở **PowerShell** hoặc **Developer Command Prompt for VS**:
```powershell
npm install

# Chạy trực tiếp ở chế độ dev
npm run tauri dev

# Build bộ cài .msi và .exe (NSIS)
npm run tauri build
```

* File đầu ra nằm tại:
  * `src-tauri/target/release/bundle/msi/`
  * `src-tauri/target/release/bundle/nsis/`

### 2.3. Lưu ý Windows SmartScreen
Với bản build preview chưa ký Authenticode, khi Windows SmartScreen hiển thị cảnh báo, chọn **More info → Run anyway**.

---

## 3. Chạy & Build trên Linux (x64 / arm64)

### 3.1. Yêu cầu thư viện hệ thống

**Ubuntu / Debian (22.04+ / 24.04+)**:
```bash
sudo apt-get update
sudo apt-get install -y \
  build-essential cmake pkg-config libssl-dev \
  libwebkit2gtk-4.1-dev libappindicator3-dev librsvg2-dev patchelf \
  libsecret-1-dev
```

**Fedora / RHEL**:
```bash
sudo dnf install -y \
  gcc-c++ cmake pkgconf-pkg-config openssl-devel \
  webkit2gtk4.1-devel libappindicator-gtk3-devel librsvg2-devel patchelf \
  libsecret-devel
```

Cài thêm Rust (`rustup`), Node.js (≥ 20, đã kèm sẵn `npm`):
```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

### 3.2. Chạy & Đóng gói
```bash
npm install

# Chạy trực tiếp ở chế độ dev
npm run tauri dev

# Build .deb, .rpm và .AppImage
npm run tauri build
```

* File đầu ra nằm tại:
  * `src-tauri/target/release/bundle/deb/`
  * `src-tauri/target/release/bundle/rpm/`
  * `src-tauri/target/release/bundle/appimage/`

### 3.3. Lưu ý Keychain trên Linux headless / WSL
Nếu môi trường Linux không có GNOME Keyring hoặc KWallet đang chạy, ứng dụng tự động dùng chế độ **Session Memory** (không bao giờ lưu mật khẩu dạng plaintext). Để lưu mật khẩu mã hóa trên đĩa, vào tab **Settings → Encrypted Secret Vault Fallback** và tạo master password (mã hóa PBKDF2-HMAC-SHA256 + AES-256-GCM).

---

## 4. Build tự động cho cả 3 HĐH bằng GitHub Actions

Bạn không cần có đủ cả 3 máy vật lý để tạo bộ cài. Workflow [.github/workflows/release.yml](.github/workflows/release.yml) đã được cấu hình sẵn để build song song cho:
* `macos-latest`: `aarch64-apple-darwin` (Apple Silicon) & `x86_64-apple-darwin` (Intel) → `.dmg` / `.app`
* `windows-latest`: `x86_64-pc-windows-msvc` → `.msi` / `.exe`
* `ubuntu-22.04`: `x86_64-unknown-linux-gnu` → `.deb` / `.rpm` / `.AppImage`

### Cách kích hoạt release
```bash
git add .
git commit -m "chore: release v0.1.0"
git tag v0.1.0
git push origin main --tags
```
Sau khi pipeline hoàn tất, vào mục **GitHub → Releases** của repository để tải bộ cài đặt cho cả 3 hệ điều hành (được tạo ở trạng thái Draft để bạn kiểm tra trước khi Publish).

---

## 5. Đường dẫn lưu trữ & Chế độ Portable

Mặc định ứng dụng lưu cấu hình và log theo chuẩn từng HĐH (Bundle ID `dev.kafkaui.desktop`):
* **macOS**: `~/Library/Application Support/dev.kafkaui.desktop/`
* **Windows**: `%APPDATA%\kafka-ui\config\`
* **Linux**: `~/.config/kafka-ui/`

### Kích hoạt Portable Mode
Ứng dụng sẽ đọc/ghi toàn bộ config, data, log tại thư mục tùy chọn nếu thỏa mãn 1 trong 2 điều kiện:
1. Đặt biến môi trường:
   ```bash
   KAFKA_UI_CONFIG_DIR=/path/to/my-portable-dir ./kafka-ui
   ```
2. Tạo file rỗng tên `portable.marker` đặt cùng thư mục với file binary thực thi.

---

## 6. Môi trường Kafka Local để test nhanh

Dự án kèm sẵn [docker-compose.dev.yml](docker-compose.dev.yml) gồm Apache Kafka 3.9 KRaft (PLAINTEXT + SASL_PLAINTEXT), Confluent Schema Registry và Kafka Connect:

```bash
# 1. Khởi động cụm Kafka local
docker compose -f docker-compose.dev.yml up -d

# 2. Tạo topic mẫu, đẩy message JSON (kèm số 64-bit, tiếng Việt Unicode) và đăng ký Avro schema
bash scripts/seed-dev-data.sh

# (Tùy chọn) Sinh bộ chứng chỉ CA / mTLS PEM & PKCS12 để test TLS
bash scripts/generate-dev-certs.sh
```

Thông tin kết nối mẫu khi bấm **Add Cluster** trong ứng dụng:
| Mục | Giá trị |
| :--- | :--- |
| **Bootstrap Servers (PLAINTEXT)** | `localhost:9092` |
| **Bootstrap Servers (SASL_PLAINTEXT / PLAIN)** | `localhost:9094` (`admin` / `admin-secret` hoặc `dev` / `dev-secret`) |
| **Schema Registry URL** | `http://localhost:8081` |
| **Kafka Connect URL** | `http://localhost:8083` |

---

## 7. Kiểm thử trước khi phát hành

```bash
# Kiểm tra Frontend (TypeScript, ESLint, Vitest, Production Build)
npm run typecheck && npm run lint && npm test && npm run build

# Kiểm tra Rust (Format, Clippy chặt, Unit Tests)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --exclude kafka-ui-desktop
```
