use std::collections::BTreeMap;

use ksqldb::{KsqlQueryResult, KsqlStreamOrTable};
use prometheus_client::MetricSeries;
use serde_engine::wasm::WasmPluginManifest;
use tauri::State;

use crate::state::{map_err, str_err, AppState, CmdResult};

#[tauri::command]
pub async fn ksql_list_entities(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<Vec<KsqlStreamOrTable>> {
    let profile = state.find_profile(&cluster_id).map_err(map_err)?;
    let client = state.ksql_client(&profile)?;
    client
        .list_streams_and_tables()
        .await
        .map_err(|e| str_err("KSQL_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn ksql_execute_query(
    state: State<'_, AppState>,
    cluster_id: String,
    sql: String,
    properties: Option<BTreeMap<String, String>>,
) -> CmdResult<KsqlQueryResult> {
    let profile = state.find_profile(&cluster_id).map_err(map_err)?;
    let client = state.ksql_client(&profile)?;
    client
        .execute_query(&sql, properties.unwrap_or_default())
        .await
        .map_err(|e| str_err("KSQL_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn ksql_execute_statement(
    state: State<'_, AppState>,
    cluster_id: String,
    ksql: String,
    properties: Option<BTreeMap<String, String>>,
) -> CmdResult<serde_json::Value> {
    // Production Guard from the cached profile: no Kafka connection needed for a REST call.
    let profile = state.writable_profile(&cluster_id).map_err(map_err)?;
    let client = state.ksql_client(&profile)?;
    let res = client
        .execute_statement(&ksql, properties.unwrap_or_default())
        .await;
    state.log_write_activity(
        &cluster_id,
        &profile.name,
        "KSQL_STATEMENT",
        &ksql.chars().take(80).collect::<String>(),
        None,
        res.is_ok(),
    );
    res.map_err(|e| str_err("KSQL_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn prometheus_query_range(
    state: State<'_, AppState>,
    cluster_id: String,
    promql: String,
    start_sec: i64,
    end_sec: i64,
    step_sec: u64,
) -> CmdResult<Vec<MetricSeries>> {
    let profile = state.find_profile(&cluster_id).map_err(map_err)?;
    let client = state.prometheus_client(&profile)?;
    client
        .query_range(&promql, start_sec, end_sec, step_sec.max(15))
        .await
        .map_err(|e| str_err("PROMETHEUS_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn list_wasm_plugins_cmd(
    state: State<'_, AppState>,
) -> CmdResult<Vec<WasmPluginManifest>> {
    Ok(state.wasm_plugins.list())
}
