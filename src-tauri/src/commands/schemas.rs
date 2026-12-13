use schema_registry::{RegisterSchemaRequest, SchemaByIdDto, SchemaVersionDto};
use serde_engine::{avro, json_schema};
use tauri::State;

use crate::state::{map_err, str_err, AppState, CmdResult};

#[tauri::command]
pub async fn sr_list_subjects(
    state: State<'_, AppState>,
    cluster_id: String,
    force_refresh: Option<bool>,
) -> CmdResult<Vec<String>> {
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    sr.list_subjects(force_refresh.unwrap_or(false))
        .await
        .map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_list_versions(
    state: State<'_, AppState>,
    cluster_id: String,
    subject: String,
) -> CmdResult<Vec<i32>> {
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    sr.list_versions(&subject)
        .await
        .map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_get_version(
    state: State<'_, AppState>,
    cluster_id: String,
    subject: String,
    version: String,
) -> CmdResult<SchemaVersionDto> {
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    sr.get_version(&subject, &version)
        .await
        .map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_get_schema_by_id(
    state: State<'_, AppState>,
    cluster_id: String,
    schema_id: u32,
) -> CmdResult<SchemaByIdDto> {
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    sr.get_schema_by_id(schema_id)
        .await
        .map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_register_schema(
    state: State<'_, AppState>,
    cluster_id: String,
    request: RegisterSchemaRequest,
) -> CmdResult<u32> {
    // Enforce Production Guard
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    let res = sr.register_schema(&request).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "REGISTER_SCHEMA",
        &request.subject,
        res.as_ref().ok().map(|id| format!("schema_id={id}")),
        res.is_ok(),
    );
    res.map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_check_compatibility(
    state: State<'_, AppState>,
    cluster_id: String,
    subject: String,
    version: String,
    schema_type: String,
    schema: String,
) -> CmdResult<bool> {
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    sr.check_compatibility(&subject, &version, &schema_type, &schema)
        .await
        .map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_get_compatibility(
    state: State<'_, AppState>,
    cluster_id: String,
    subject: Option<String>,
) -> CmdResult<String> {
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    sr.get_compatibility(subject.as_deref())
        .await
        .map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_set_compatibility(
    state: State<'_, AppState>,
    cluster_id: String,
    subject: Option<String>,
    level: String,
) -> CmdResult<String> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    let res = sr.set_compatibility(subject.as_deref(), &level).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "SET_SCHEMA_COMPATIBILITY",
        subject.as_deref().unwrap_or("GLOBAL"),
        Some(level),
        res.is_ok(),
    );
    res.map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_delete_subject(
    state: State<'_, AppState>,
    cluster_id: String,
    subject: String,
    permanent: bool,
) -> CmdResult<Vec<i32>> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    let _writable = handle.writable().map_err(map_err)?;
    let sr = state.schema_registry_client(&cluster_id).map_err(map_err)?;
    let res = sr.delete_subject(&subject, permanent).await;
    state.log_write_activity(
        &cluster_id,
        &handle.profile.name,
        "DELETE_SCHEMA_SUBJECT",
        &subject,
        Some(format!("permanent={permanent}")),
        res.is_ok(),
    );
    res.map_err(|e| str_err("SCHEMA_REGISTRY_ERROR", e.to_string()))
}

#[tauri::command]
pub async fn sr_generate_sample(schema_type: String, raw_schema: String) -> CmdResult<String> {
    match schema_type.to_ascii_uppercase().as_str() {
        "AVRO" => avro::generate_avro_sample(&raw_schema)
            .map_err(|e| str_err("SAMPLE_GEN_ERROR", e.to_string())),
        "JSON" => json_schema::generate_json_schema_sample(&raw_schema)
            .map_err(|e| str_err("SAMPLE_GEN_ERROR", e.to_string())),
        other => Err(str_err(
            "UNSUPPORTED_SAMPLE",
            format!("Sample generation for {other} is not supported yet"),
        )),
    }
}

#[tauri::command]
pub async fn sr_validate_json(raw_schema: String, payload: String) -> CmdResult<Vec<String>> {
    json_schema::validate_json_schema(&raw_schema, &payload)
        .map_err(|e| str_err("JSON_SCHEMA_ERROR", e.to_string()))
}
