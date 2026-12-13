use kafka_core::admin::{
    diff_acls_for_sync, expand_acl_preset, export_acls_csv, parse_acls_csv, AclBinding,
    AclCsvSyncDiff, AclPresetRequest,
};
use kafka_wire::{ClientQuotaEntry, QuotaEntity};
use tauri::State;

use crate::state::{map_err, AppState, CmdResult};

#[tauri::command]
pub async fn expand_acl_preset_cmd(request: AclPresetRequest) -> CmdResult<Vec<AclBinding>> {
    expand_acl_preset(&request).map_err(map_err)
}

#[tauri::command]
pub async fn export_acls_csv_cmd(acls: Vec<AclBinding>) -> CmdResult<String> {
    export_acls_csv(&acls).map_err(map_err)
}

#[tauri::command]
pub async fn preview_acls_csv_sync_cmd(
    current: Vec<AclBinding>,
    csv_content: String,
) -> CmdResult<AclCsvSyncDiff> {
    let desired = parse_acls_csv(&csv_content).map_err(map_err)?;
    Ok(diff_acls_for_sync(&current, &desired))
}

#[tauri::command]
pub async fn describe_client_quotas_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<Vec<ClientQuotaEntry>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let wire = handle.wire_client().map_err(map_err)?;
    wire.describe_client_quotas()
        .await
        .map_err(|e| map_err(e.into()))
}

#[tauri::command]
pub async fn alter_client_quotas_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    entities: Vec<QuotaEntity>,
    ops: Vec<(String, Option<f64>)>,
    validate_only: Option<bool>,
) -> CmdResult<()> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let wire = handle.wire_client().map_err(map_err)?;
    let res = wire
        .alter_client_quotas(entities.clone(), ops, validate_only.unwrap_or(false))
        .await;
    if !validate_only.unwrap_or(false) {
        state.log_write_activity(
            &cluster_id,
            &handle.profile.name,
            "ALTER_CLIENT_QUOTAS",
            &format!("{entities:?}"),
            None,
            res.is_ok(),
        );
    }
    res.map_err(|e| map_err(e.into()))
}
