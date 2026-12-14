use kafka_core::consumer_groups::{
    consumer_groups_lag, delete_consumer_group, describe_consumer_group, list_consumer_groups,
    reset_consumer_group_offsets, ConsumerGroupDetails, ConsumerGroupLag, ConsumerGroupSummary,
    ResetOffsetsRequest, ResetOffsetsResult,
};
use tauri::State;

use crate::state::{map_err, AppState, CmdResult};

#[tauri::command]
pub async fn list_consumer_groups_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    force_refresh: Option<bool>,
) -> CmdResult<Vec<ConsumerGroupSummary>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    list_consumer_groups(&handle, force_refresh.unwrap_or(false))
        .await
        .map_err(map_err)
}

/// Members / topics / lag for the visible page of the group list (max 200 groups).
#[tauri::command]
pub async fn consumer_groups_lag_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    group_ids: Vec<String>,
) -> CmdResult<Vec<ConsumerGroupLag>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    consumer_groups_lag(&handle, &group_ids)
        .await
        .map_err(map_err)
}

#[tauri::command]
pub async fn describe_consumer_group_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    group_id: String,
) -> CmdResult<ConsumerGroupDetails> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    describe_consumer_group(&handle, &group_id)
        .await
        .map_err(map_err)
}

#[tauri::command]
pub async fn reset_consumer_group_offsets_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    request: ResetOffsetsRequest,
) -> CmdResult<ResetOffsetsResult> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    if request.dry_run {
        reset_consumer_group_offsets(&handle, None, &request)
            .await
            .map_err(map_err)
    } else {
        let writable = handle.writable().map_err(map_err)?;
        let res = reset_consumer_group_offsets(&handle, Some(&writable), &request).await;
        state.log_write_activity(
            &cluster_id,
            &handle.profile.name,
            "RESET_OFFSETS",
            &format!("{}/{}", request.group_id, request.topic),
            Some(format!("strategy={:?}", request.strategy)),
            res.is_ok(),
        );
        res.map_err(map_err)
    }
}

#[tauri::command]
pub async fn delete_consumer_group_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    group_id: String,
) -> CmdResult<()> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = delete_consumer_group(&writable, &group_id).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "DELETE_CONSUMER_GROUP",
        &group_id,
        None,
        res.is_ok(),
    );
    res.map_err(map_err)
}
