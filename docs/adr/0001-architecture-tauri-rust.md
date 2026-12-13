# ADR-0001: Desktop Architecture with Rust + Tauri v2 + Cargo Workspace

## Status
Accepted

## Context
We need a lightweight, standalone cross-platform Kafka UI desktop application (macOS, Windows, Linux) without Docker or JVM dependencies, fast startup (< 1s), low idle RAM (~50-150 MB), and zero GC pauses during high-throughput message streaming.

## Decision
1. Use **Tauri v2** as the native desktop shell with OS WebView and type-safe IPC (`invoke` + `tauri::ipc::Channel`), opening **no local HTTP server port**.
2. Structure the Rust codebase as a **Cargo Workspace** decoupling pure domain crates (`kafka-core`, `kafka-wire`, `serde-engine`, `schema-registry`, `kafka-connect`, `ksqldb`, `prometheus-client`, `app-storage`) from the thin `src-tauri` adapter layer.
3. Use React 19 + TypeScript 5 + Vite + Tailwind CSS v4 + TanStack Query v5 + Zustand v5 + TanStack Table/Virtual + CodeMirror 6 for the UI.
4. Bundle identifier is fixed to `dev.kafkaui.desktop`, app slug `kafka-ui`, license Apache-2.0.

## Consequences
- All Kafka, SerDe, filter, storage, and ecosystem logic can be unit- and integration-tested via `cargo test` without WebView.
- Native OS Keychain, filesystem dialogs, and window state are cleanly isolated in `src-tauri` and `app-storage`.
