use std::collections::BTreeMap;

use kafka_connect::{ConnectClusterInfo, ConnectorDetails, ConnectorPluginInfo, ConnectorSummary};
use tauri::State;

use crate::state::{map_err, str_err, AppState, CmdResult};

#[tauri::command]
pub async fn connect_list_clusters(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<Vec<String>> {
    let profile = state.find_profile(&cluster_id).map_err(map_err)?;
    Ok(profile.kafka_connect.into_iter().map(|c| c.name).collect())
}

#[tauri::command]
pub async fn connect_get_info(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
) -> CmdResult<ConnectClusterInfo> {
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;
    client
        .get_cluster_info()
        .await
        .map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn connect_list_connectors(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
) -> CmdResult<Vec<ConnectorSummary>> {
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;
    client
        .list_connectors()
        .await
        .map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn connect_get_connector(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
    connector_name: String,
) -> CmdResult<ConnectorDetails> {
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;
    client
        .get_connector_details(&connector_name)
        .await
        .map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn connect_list_plugins(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
) -> CmdResult<Vec<ConnectorPluginInfo>> {
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;
    client
        .list_plugins()
        .await
        .map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn connect_validate_config(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
    plugin_class: String,
    config: BTreeMap<String, String>,
) -> CmdResult<serde_json::Value> {
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;
    client
        .validate_plugin_config(&plugin_class, config)
        .await
        .map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn connect_create_connector(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
    name: String,
    config: BTreeMap<String, String>,
) -> CmdResult<serde_json::Value> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;
    let res = client.create_connector(&name, config).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "CREATE_CONNECTOR",
        &format!("{connect_name}/{name}"),
        None,
        res.is_ok(),
    );
    res.map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn connect_update_config(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
    name: String,
    config: BTreeMap<String, String>,
) -> CmdResult<serde_json::Value> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;
    let res = client.update_connector_config(&name, config).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "UPDATE_CONNECTOR_CONFIG",
        &format!("{connect_name}/{name}"),
        None,
        res.is_ok(),
    );
    res.map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}

#[tauri::command]
#[allow(clippy::too_many_arguments)]
pub async fn connect_action(
    state: State<'_, AppState>,
    cluster_id: String,
    connect_name: String,
    name: String,
    action: String,
    task_id: Option<i32>,
    include_tasks: Option<bool>,
    only_failed: Option<bool>,
) -> CmdResult<()> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let client = state
        .connect_client(&cluster_id, &connect_name)
        .map_err(map_err)?;

    let res = match action.to_ascii_lowercase().as_str() {
        "pause" => client.pause_connector(&name).await,
        "resume" => client.resume_connector(&name).await,
        "stop" => client.stop_connector(&name).await,
        "delete" => client.delete_connector(&name).await,
        "restart" => {
            client
                .restart_connector(
                    &name,
                    include_tasks.unwrap_or(true),
                    only_failed.unwrap_or(false),
                )
                .await
        }
        "restart_task" => client.restart_task(&name, task_id.unwrap_or(0)).await,
        "reset_offsets" => client.reset_connector_offsets(&name).await,
        other => {
            return Err(str_err(
                "INVALID_ACTION",
                format!("Unsupported connector action '{other}'"),
            ));
        }
    };

    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        &format!("CONNECTOR_{}", action.to_uppercase()),
        &format!("{connect_name}/{name}"),
        None,
        res.is_ok(),
    );
    res.map_err(|e| str_err("CONNECT_ERROR", e.to_string()))
}
