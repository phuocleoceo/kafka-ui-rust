use std::collections::BTreeMap;

use ksqldb::{KsqlDbClient, KsqlQueryResult, KsqlStreamOrTable};
use prometheus_client::{MetricSeries, PrometheusClient};
use serde_engine::wasm::WasmPluginManifest;
use tauri::State;

use crate::state::{map_err, str_err, AppState, CmdResult};

#[tauri::command]
pub async fn ksql_list_entities(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<Vec<KsqlStreamOrTable>> {
    let profile = state.find_profile(&cluster_id).map_err(map_err)?;
    let url = profile.ksqldb_url.ok_or_else(|| {
        str_err(
            "NOT_CONFIGURED",
            "ksqlDB URL is not configured for this cluster",
        )
    })?;
    let client = KsqlDbClient::new(url, profile.admin_timeout_ms)
        .map_err(|e| str_err("KSQL_ERROR", e.to_string()))?;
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
    let url = profile.ksqldb_url.ok_or_else(|| {
        str_err(
            "NOT_CONFIGURED",
            "ksqlDB URL is not configured for this cluster",
        )
    })?;
    let client = KsqlDbClient::new(url, profile.admin_timeout_ms)
        .map_err(|e| str_err("KSQL_ERROR", e.to_string()))?;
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
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let url = handle.profile.ksqldb_url.clone().ok_or_else(|| {
        str_err(
            "NOT_CONFIGURED",
            "ksqlDB URL is not configured for this cluster",
        )
    })?;
    let client = KsqlDbClient::new(url, handle.profile.admin_timeout_ms)
        .map_err(|e| str_err("KSQL_ERROR", e.to_string()))?;
    let res = client
        .execute_statement(&ksql, properties.unwrap_or_default())
        .await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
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
    let url = profile.prometheus_url.ok_or_else(|| {
        str_err(
            "NOT_CONFIGURED",
            "Prometheus URL is not configured for this cluster",
        )
    })?;
    let client = PrometheusClient::new(url, profile.admin_timeout_ms)
        .map_err(|e| str_err("PROMETHEUS_ERROR", e.to_string()))?;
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
