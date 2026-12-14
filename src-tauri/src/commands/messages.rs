use std::collections::BTreeMap;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use kafka_core::blocking::run_blocking;
use kafka_core::browser::{
    export_messages_to_file, get_message_full, stream_messages, BrowseRequest, KafkaMessageDto,
    MessageStreamEvent,
};
use kafka_core::error::KafkaUiError;
use kafka_core::filter::{test_filter_on_sample, MessageFilterSpec, TestFilterResult};
use kafka_core::producer::{
    produce_batch, produce_message, purge_topic_records, replay_message, BatchProduceResult,
    ProduceMessageRequest, ProduceResult,
};
use tauri::ipc::Channel;
use tauri::{AppHandle, Manager, State};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::state::{map_err, ActiveStreamHandle, AppState, CmdResult};

#[tauri::command]
pub async fn start_message_stream(
    app: AppHandle,
    state: State<'_, AppState>,
    cluster_id: String,
    request: BrowseRequest,
    on_event: Channel<MessageStreamEvent>,
) -> CmdResult<String> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let stream_id = Uuid::new_v4().to_string();
    let cancel = CancellationToken::new();
    let paused = Arc::new(AtomicBool::new(false));

    state.active_streams.insert(
        stream_id.clone(),
        ActiveStreamHandle {
            cancel: cancel.clone(),
            paused: paused.clone(),
        },
    );

    let schema_resolver = state
        .schema_registry_client(&cluster_id)
        .ok()
        .map(|sr| sr.cached_resolver());
    let wasm_plugins = Some(state.wasm_plugins.clone());
    let cursors = state.cursors.clone();
    let sid_clone = stream_id.clone();
    let sid_done = stream_id.clone();

    // Remember whether the stream emitted its terminal event (Done / Error), so one is always
    // sent even if the stream task dies.
    let finished = Arc::new(AtomicBool::new(false));
    let finished_in_emit = finished.clone();
    let fallback_events = on_event.clone();
    let cancel_on_drop = cancel.clone();
    let emit = move |evt: MessageStreamEvent| {
        if matches!(
            evt,
            MessageStreamEvent::Done { .. } | MessageStreamEvent::Error { .. }
        ) {
            finished_in_emit.store(true, Ordering::Release);
        }
        // Auto-cancel stream if Channel is dropped (tab closed / webview reloaded)
        if on_event.send(evt).is_err() {
            cancel_on_drop.cancel();
        }
    };

    // librdkafka metadata / ListOffsets / poll calls block, and a live tail never yields: run
    // each stream on its own blocking-pool thread so it cannot pin an async worker (and stall
    // other commands such as cancel/pause). Cancel and pause are flags checked by the loop.
    tauri::async_runtime::spawn_blocking(move || {
        let run = std::panic::catch_unwind(AssertUnwindSafe(|| {
            tauri::async_runtime::block_on(stream_messages(
                handle,
                sid_clone,
                request,
                cursors,
                schema_resolver,
                wasm_plugins,
                cancel,
                paused,
                emit,
            ))
        }));
        if !finished.load(Ordering::Acquire) {
            let message = if run.is_err() {
                "Message stream stopped unexpectedly (internal error)"
            } else {
                "Message stream ended without a result"
            };
            let _ = fallback_events.send(MessageStreamEvent::Error {
                stream_id: sid_done.clone(),
                error: KafkaUiError::Kafka(message.to_string()).to_ui_payload(),
            });
        }
        let _ = app.state::<AppState>().active_streams.remove(&sid_done);
    });

    Ok(stream_id)
}

#[tauri::command]
pub async fn pause_message_stream(
    state: State<'_, AppState>,
    stream_id: String,
    paused: bool,
) -> CmdResult<()> {
    if let Some(entry) = state.active_streams.get(&stream_id) {
        entry.paused.store(paused, Ordering::Relaxed);
    }
    Ok(())
}

#[tauri::command]
pub async fn cancel_message_stream(state: State<'_, AppState>, stream_id: String) -> CmdResult<()> {
    if let Some((_, entry)) = state.active_streams.remove(&stream_id) {
        entry.cancel.cancel();
    }
    Ok(())
}

#[tauri::command]
pub async fn get_message_full_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic: String,
    partition: i32,
    offset: String,
    key_serde: Option<String>,
    value_serde: Option<String>,
) -> CmdResult<KafkaMessageDto> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let offset_i64 = offset
        .parse::<i64>()
        .map_err(|_| crate::state::str_err("INVALID_OFFSET", "Invalid 64-bit offset"))?;
    let resolver = state
        .schema_registry_client(&cluster_id)
        .ok()
        .map(|sr| sr.cached_resolver());
    // Blocking librdkafka work inside runs via `run_blocking`; the value is never truncated.
    get_message_full(
        &handle,
        &topic,
        partition,
        offset_i64,
        key_serde.as_deref().unwrap_or("auto"),
        value_serde.as_deref().unwrap_or("auto"),
        resolver.as_deref(),
        Some(state.wasm_plugins.as_ref()),
    )
    .await
    .map_err(map_err)
}

#[tauri::command]
pub async fn test_message_filter_cmd(
    filter: MessageFilterSpec,
    sample_key: Option<String>,
    sample_value: Option<String>,
    sample_headers: Option<Vec<(String, String)>>,
) -> CmdResult<TestFilterResult> {
    let hdrs = sample_headers.unwrap_or_default();
    Ok(test_filter_on_sample(
        &filter,
        sample_key.as_deref(),
        sample_value.as_deref(),
        &hdrs,
    ))
}

#[tauri::command]
pub async fn produce_message_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    request: ProduceMessageRequest,
) -> CmdResult<ProduceResult> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = produce_message(&writable, &request).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "PRODUCE_MESSAGE",
        &request.topic,
        res.as_ref()
            .ok()
            .map(|r| format!("partition={}, offset={}", r.partition, r.offset)),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn produce_batch_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic: String,
    content: String,
    key_serde: Option<String>,
    value_serde: Option<String>,
) -> CmdResult<BatchProduceResult> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = produce_batch(
        &writable,
        &topic,
        &content,
        key_serde.as_deref().unwrap_or("string"),
        value_serde.as_deref().unwrap_or("string"),
    )
    .await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "PRODUCE_BATCH",
        &topic,
        res.as_ref()
            .ok()
            .map(|r| format!("succeeded={}/{}", r.succeeded, r.total)),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn purge_topic_records_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic: String,
    partitions_to_offset: Option<BTreeMap<i32, String>>,
) -> CmdResult<usize> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let parsed_map = partitions_to_offset.map(|m| {
        m.into_iter()
            .filter_map(|(p, s)| s.parse::<i64>().ok().map(|v| (p, v)))
            .collect()
    });
    let res = purge_topic_records(&writable, &topic, parsed_map).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "PURGE_TOPIC_RECORDS",
        &topic,
        res.as_ref().ok().map(|n| format!("{n} partitions purged")),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
pub async fn replay_message_cmd(
    state: State<'_, AppState>,
    target_cluster_id: String,
    target_topic: String,
    target_partition: Option<i32>,
    key: Option<String>,
    value: Option<String>,
    headers: Vec<(String, Option<String>)>,
    preserve_timestamp_ms: Option<String>,
) -> CmdResult<ProduceResult> {
    // Production Guard applies to TARGET cluster!
    let target_handle = state.cluster_handle(&target_cluster_id).map_err(map_err)?;
    let writable = target_handle.writable().map_err(map_err)?;
    let hdr_bytes: Vec<(String, Option<Vec<u8>>)> = headers
        .into_iter()
        .map(|(k, v)| (k, v.map(|s| s.into_bytes())))
        .collect();
    let ts = preserve_timestamp_ms.and_then(|s| s.parse::<i64>().ok());

    let res = replay_message(
        &writable,
        &target_topic,
        target_partition,
        key.as_deref().map(str::as_bytes),
        value.as_deref().map(str::as_bytes),
        &hdr_bytes,
        ts,
    )
    .await;

    state.log_write_activity(
        &target_cluster_id,
        &target_handle.profile.name,
        "REPLAY_MESSAGE",
        &target_topic,
        res.as_ref()
            .ok()
            .map(|r| format!("partition={}, offset={}", r.partition, r.offset)),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn export_messages_cmd(
    messages: Vec<KafkaMessageDto>,
    format: String,
    output_path: String,
) -> CmdResult<usize> {
    let path = PathBuf::from(output_path);
    run_blocking(|| export_messages_to_file(&messages, &format, &path)).map_err(map_err)
}

#[tauri::command]
pub async fn list_available_serdes_cmd(state: State<'_, AppState>) -> CmdResult<Vec<String>> {
    let mut serdes: Vec<String> = serde_engine::available_serdes()
        .into_iter()
        .map(String::from)
        .collect();
    for p in state.wasm_plugins.list() {
        serdes.push(format!("wasm:{}", p.name));
    }
    Ok(serdes)
}
