use std::collections::BTreeMap;

use kafka_core::admin::{
    alter_topic_configs, clone_topic, create_topic, delete_topic, get_topic_details,
    increase_partitions, list_brokers, list_topics, plan_balanced_rf_assignment, recreate_topic,
    CreateTopicRequest, TopicDetails, TopicSummary,
};
use kafka_core::analysis::{analyze_topic, TopicAnalysisReport};
use kafka_wire::PartitionProducerState;
use tauri::State;

use crate::state::{map_err, AppState, CmdResult};

#[tauri::command]
pub async fn list_topics_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    search: Option<String>,
    include_internal: Option<bool>,
    force_refresh: Option<bool>,
) -> CmdResult<Vec<TopicSummary>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    list_topics(
        &handle,
        search.as_deref(),
        include_internal.unwrap_or(false),
        force_refresh.unwrap_or(false),
    )
    .await
    .map_err(map_err)
}

#[tauri::command]
pub async fn get_topic_details_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
) -> CmdResult<TopicDetails> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    get_topic_details(&handle, &topic_name)
        .await
        .map_err(map_err)
}

#[tauri::command]
pub async fn create_topic_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    request: CreateTopicRequest,
) -> CmdResult<TopicDetails> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = create_topic(&writable, &request).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "CREATE_TOPIC",
        &request.name,
        Some(format!(
            "partitions={}, rf={}",
            request.partitions, request.replication_factor
        )),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn delete_topic_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
) -> CmdResult<()> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = delete_topic(&writable, &topic_name).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "DELETE_TOPIC",
        &topic_name,
        None,
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn increase_partitions_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
    new_total_partitions: usize,
) -> CmdResult<()> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = increase_partitions(&writable, &topic_name, new_total_partitions).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "INCREASE_PARTITIONS",
        &topic_name,
        Some(format!("new_total={new_total_partitions}")),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn alter_topic_configs_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
    updates: BTreeMap<String, String>,
) -> CmdResult<()> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = alter_topic_configs(&writable, &topic_name, updates.clone()).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "ALTER_TOPIC_CONFIGS",
        &topic_name,
        Some(format!("{} keys updated", updates.len())),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn clone_topic_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    source_topic: String,
    new_topic_name: String,
) -> CmdResult<TopicDetails> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = clone_topic(&writable, &source_topic, &new_topic_name).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "CLONE_TOPIC",
        &new_topic_name,
        Some(format!("from {source_topic}")),
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn recreate_topic_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
) -> CmdResult<TopicDetails> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let writable = handle.writable().map_err(map_err)?;
    let res = recreate_topic(&writable, &topic_name).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "RECREATE_TOPIC",
        &topic_name,
        None,
        res.is_ok(),
    );
    res.map_err(map_err)
}

#[tauri::command]
pub async fn plan_rf_change_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
    target_rf: usize,
) -> CmdResult<BTreeMap<i32, Vec<i32>>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let details = get_topic_details(&handle, &topic_name)
        .await
        .map_err(map_err)?;
    let brokers = list_brokers(&handle).await.map_err(map_err)?;
    let broker_ids: Vec<i32> = brokers.into_iter().map(|b| b.id).collect();
    plan_balanced_rf_assignment(&details.partitions, &broker_ids, target_rf).map_err(map_err)
}

#[tauri::command]
pub async fn analyze_topic_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
    max_messages: Option<usize>,
    max_duration_ms: Option<u64>,
) -> CmdResult<TopicAnalysisReport> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    analyze_topic(
        &handle,
        &topic_name,
        max_messages.unwrap_or(5_000),
        max_duration_ms.unwrap_or(15_000),
    )
    .await
    .map_err(map_err)
}

#[tauri::command]
pub async fn describe_producers_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    topic_name: String,
    partitions: Vec<i32>,
) -> CmdResult<Vec<PartitionProducerState>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let wire = handle.wire_client().map_err(map_err)?;
    wire.describe_producers(&topic_name, &partitions)
        .await
        .map_err(|e| map_err(e.into()))
}
