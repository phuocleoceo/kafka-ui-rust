use std::collections::BTreeMap;

use kafka_core::admin::{
    alter_broker_configs, describe_broker_configs, list_brokers, BrokerInfo, ConfigItem,
};
use kafka_wire::{BrokerLogDirInfo, TransactionDetail, TransactionSummary};
use tauri::State;

use crate::state::{map_err, AppState, CmdResult};

#[tauri::command]
pub async fn list_brokers_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<Vec<BrokerInfo>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    list_brokers(&handle).await.map_err(map_err)
}

#[tauri::command]
pub async fn describe_broker_configs_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    broker_id: i32,
) -> CmdResult<Vec<ConfigItem>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    describe_broker_configs(&handle, broker_id)
        .await
        .map_err(map_err)
}

#[tauri::command]
pub async fn alter_broker_configs_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    broker_id: i32,
    updates: BTreeMap<String, String>,
) -> CmdResult<()> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = alter_broker_configs(&writable, broker_id, updates.clone()).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "ALTER_BROKER_CONFIGS",
        &format!("broker:{broker_id}"),
        Some(format!("{} keys updated", updates.len())),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn describe_log_dirs_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<Vec<BrokerLogDirInfo>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let wire = handle.wire_client().map_err(map_err)?;
    wire.describe_log_dirs()
        .await
        .map_err(|e| map_err(e.into()))
}

#[tauri::command]
pub async fn list_transactions_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<Vec<TransactionSummary>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let wire = handle.wire_client().map_err(map_err)?;
    wire.list_transactions()
        .await
        .map_err(|e| map_err(e.into()))
}

#[tauri::command]
pub async fn describe_transactions_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    transactional_ids: Vec<String>,
) -> CmdResult<Vec<TransactionDetail>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let wire = handle.wire_client().map_err(map_err)?;
    wire.describe_transactions(transactional_ids)
        .await
        .map_err(|e| map_err(e.into()))
}
