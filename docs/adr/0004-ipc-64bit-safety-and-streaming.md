# ADR-0004: 64-Bit Integer Safety and Batched Channel Streaming over Tauri IPC

## Status
Accepted

## Context
JavaScript `number` loses precision above `2^53 - 1`, corrupting Kafka 64-bit offsets, timestamps, and large integer fields inside JSON payloads. Streaming thousands of messages per second individually over IPC causes serialization overhead and UI jank.

## Decision
1. All `i64`/`u64` fields crossing Tauri IPC serialize as decimal strings (`#[serde(with = "i64_string")]` / TypeScript `string`).
2. User JSON payloads are transmitted as raw UTF-8 strings; backend uses `serde_json` with `arbitrary_precision` and frontend parses using `lossless-json`.
3. Message Browser streams via `tauri::ipc::Channel<MessageStreamEvent>` in batches (every 100ms or 500 messages), filtering (Substring/Regex/CEL) in Rust prior to IPC, truncating values above threshold (default 64 KB) with on-demand full fetch, and supporting `CancellationToken` + per-cluster byte-rate polling throttle.

## Consequences
- Zero 64-bit precision loss for offsets, timestamps, and JSON payloads.
- Smooth Live Tail (>= 5,000 msg/s filtered in backend) with bounded frontend ring buffer.
