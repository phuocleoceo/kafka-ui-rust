use std::collections::BTreeMap;

use app_storage::activity::ActivityLogEntry;
use app_storage::config::{AppSettings, ClusterProfile, WorkspaceData};
use app_storage::importers::{
    import_from_client_properties, import_from_kafbat_env, import_from_kafbat_yaml,
};
use app_storage::secrets::{SecretBackendKind, SecretManager};
use kafka_core::admin::get_cluster_overview;
use kafka_core::cluster::{test_connection, ClusterOverview, TestConnectionResult};
use serde::{Deserialize, Serialize};
use tauri::State;
use uuid::Uuid;

use crate::state::{map_err, str_err, AppState, CmdResult};

/// Cluster profile DTO sent to UI — NEVER contains actual secret strings, only boolean `has_*` flags.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterProfileView {
    pub profile: ClusterProfile,
    pub has_sasl_password: bool,
    pub has_tls_passphrase: bool,
    pub has_sr_password: bool,
    pub has_sr_bearer_token: bool,
    pub connected: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveClusterInput {
    pub profile: ClusterProfile,
    /// Optional raw secrets: empty or None keeps existing keychain secret intact.
    pub sasl_password: Option<String>,
    pub tls_passphrase: Option<String>,
    pub sr_password: Option<String>,
    pub sr_bearer_token: Option<String>,
    #[serde(default)]
    pub connect_passwords: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportSummary {
    pub imported_count: usize,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AppPathsInfo {
    pub config_dir: String,
    pub data_dir: String,
    pub log_dir: String,
    pub is_portable: bool,
    pub secret_backend: SecretBackendKind,
}

#[tauri::command]
pub async fn list_clusters(state: State<'_, AppState>) -> CmdResult<Vec<ClusterProfileView>> {
    let file = state
        .config_repo
        .load_clusters()
        .map_err(|e| map_err(e.into()))?;
    let connected_ids = state.pool.connected_ids();

    let views = file
        .clusters
        .into_iter()
        .map(|profile| {
            let has_sasl_password = profile
                .sasl
                .as_ref()
                .and_then(|s| s.password_secret_ref.as_deref())
                .and_then(|r| state.secrets.has(r).ok())
                .unwrap_or(false);
            let has_tls_passphrase = profile
                .tls
                .as_ref()
                .and_then(|t| t.passphrase_secret_ref.as_deref())
                .and_then(|r| state.secrets.has(r).ok())
                .unwrap_or(false);
            let has_sr_password = profile
                .schema_registry
                .as_ref()
                .and_then(|s| s.password_secret_ref.as_deref())
                .and_then(|r| state.secrets.has(r).ok())
                .unwrap_or(false);
            let has_sr_bearer_token = profile
                .schema_registry
                .as_ref()
                .and_then(|s| s.bearer_token_secret_ref.as_deref())
                .and_then(|r| state.secrets.has(r).ok())
                .unwrap_or(false);
            let connected = connected_ids.contains(&profile.id);

            ClusterProfileView {
                profile,
                has_sasl_password,
                has_tls_passphrase,
                has_sr_password,
                has_sr_bearer_token,
                connected,
            }
        })
        .collect();

    Ok(views)
}

#[tauri::command]
pub async fn save_cluster(
    state: State<'_, AppState>,
    input: SaveClusterInput,
) -> CmdResult<ClusterProfile> {
    let mut profile = input.profile;
    if profile.id.trim().is_empty() {
        profile.id = Uuid::new_v4().to_string();
    }

    // Store secrets in OS Keychain / Vault when non-empty
    if let Some(pw) = input.sasl_password.filter(|s| !s.is_empty()) {
        let sref = SecretManager::make_secret_ref(&profile.id, "sasl_password");
        state
            .secrets
            .set(&sref, &pw)
            .map_err(|e| map_err(e.into()))?;
        if let Some(sasl) = &mut profile.sasl {
            sasl.password_secret_ref = Some(sref);
        }
    }
    if let Some(pass) = input.tls_passphrase.filter(|s| !s.is_empty()) {
        let sref = SecretManager::make_secret_ref(&profile.id, "tls_passphrase");
        state
            .secrets
            .set(&sref, &pass)
            .map_err(|e| map_err(e.into()))?;
        if let Some(tls) = &mut profile.tls {
            tls.passphrase_secret_ref = Some(sref);
        }
    }
    if let Some(sr_pw) = input.sr_password.filter(|s| !s.is_empty()) {
        let sref = SecretManager::make_secret_ref(&profile.id, "sr_password");
        state
            .secrets
            .set(&sref, &sr_pw)
            .map_err(|e| map_err(e.into()))?;
        if let Some(sr) = &mut profile.schema_registry {
            sr.password_secret_ref = Some(sref);
        }
    }
    if let Some(sr_tok) = input.sr_bearer_token.filter(|s| !s.is_empty()) {
        let sref = SecretManager::make_secret_ref(&profile.id, "sr_bearer");
        state
            .secrets
            .set(&sref, &sr_tok)
            .map_err(|e| map_err(e.into()))?;
        if let Some(sr) = &mut profile.schema_registry {
            sr.bearer_token_secret_ref = Some(sref);
        }
    }
    for kc in &mut profile.kafka_connect {
        if let Some(pw) = input
            .connect_passwords
            .get(&kc.name)
            .filter(|s| !s.is_empty())
        {
            let sref = SecretManager::make_secret_ref(&profile.id, &format!("connect_{}", kc.name));
            state
                .secrets
                .set(&sref, pw)
                .map_err(|e| map_err(e.into()))?;
            kc.password_secret_ref = Some(sref);
        }
    }

    let mut file = state
        .config_repo
        .load_clusters()
        .map_err(|e| map_err(e.into()))?;
    if let Some(existing) = file.clusters.iter_mut().find(|c| c.id == profile.id) {
        *existing = profile.clone();
    } else {
        file.clusters.push(profile.clone());
    }
    state
        .config_repo
        .save_clusters(&file)
        .map_err(|e| map_err(e.into()))?;

    // Evict stale client handle so next call uses updated config
    state.pool.evict(&profile.id);
    Ok(profile)
}

#[tauri::command]
pub async fn delete_cluster(state: State<'_, AppState>, cluster_id: String) -> CmdResult<()> {
    let mut file = state
        .config_repo
        .load_clusters()
        .map_err(|e| map_err(e.into()))?;
    if let Some(pos) = file.clusters.iter().position(|c| c.id == cluster_id) {
        let removed = file.clusters.remove(pos);
        // Clean up associated keychain secrets
        if let Some(r) = removed.sasl.and_then(|s| s.password_secret_ref) {
            let _ = state.secrets.delete(&r);
        }
        if let Some(r) = removed.tls.and_then(|t| t.passphrase_secret_ref) {
            let _ = state.secrets.delete(&r);
        }
        state
            .config_repo
            .save_clusters(&file)
            .map_err(|e| map_err(e.into()))?;
        state.pool.evict(&cluster_id);
    }
    Ok(())
}

#[tauri::command]
pub async fn duplicate_cluster(
    state: State<'_, AppState>,
    cluster_id: String,
) -> CmdResult<ClusterProfile> {
    let mut file = state
        .config_repo
        .load_clusters()
        .map_err(|e| map_err(e.into()))?;
    let mut copy = file
        .clusters
        .iter()
        .find(|c| c.id == cluster_id)
        .cloned()
        .ok_or_else(|| str_err("NOT_FOUND", "Cluster not found"))?;
    copy.id = Uuid::new_v4().to_string();
    copy.name = format!("{} (Copy)", copy.name);
    file.clusters.push(copy.clone());
    state
        .config_repo
        .save_clusters(&file)
        .map_err(|e| map_err(e.into()))?;
    Ok(copy)
}

#[tauri::command]
pub async fn test_cluster_connection(
    state: State<'_, AppState>,
    input: SaveClusterInput,
    timeout_ms: Option<u64>,
) -> CmdResult<TestConnectionResult> {
    let mut profile = input.profile;
    // Temporarily store inline password into session ref if testing unsaved profile
    let tmp_secrets = state.secrets.clone();
    if let Some(pw) = input.sasl_password.filter(|s| !s.is_empty()) {
        let tmp_ref = format!("__test_tmp_{}", Uuid::new_v4());
        let _ = tmp_secrets.set(&tmp_ref, &pw);
        if let Some(sasl) = &mut profile.sasl {
            sasl.password_secret_ref = Some(tmp_ref);
        }
    }
    let res = test_connection(profile, tmp_secrets, timeout_ms.unwrap_or(10_000)).await;
    Ok(res)
}

#[tauri::command]
pub async fn get_cluster_overview_cmd(
    state: State<'_, AppState>,
    cluster_id: String,
    force_refresh: Option<bool>,
) -> CmdResult<ClusterOverview> {
    let handle = state.cluster_handle(&cluster_id).map_err(map_err)?;
    get_cluster_overview(&handle, force_refresh.unwrap_or(false))
        .await
        .map_err(map_err)
}

#[tauri::command]
pub async fn import_clusters_from_text(
    state: State<'_, AppState>,
    format: String,
    content: String,
    default_name: Option<String>,
) -> CmdResult<ImportSummary> {
    let imported = match format.to_ascii_lowercase().as_str() {
        "kafbat_yaml" | "yaml" => {
            import_from_kafbat_yaml(&content).map_err(|e| map_err(e.into()))?
        }
        "client_properties" | "properties" => vec![import_from_client_properties(
            default_name.as_deref().unwrap_or("Imported CLI Cluster"),
            &content,
        )
        .map_err(|e| map_err(e.into()))?],
        "kafbat_env" | "env" => {
            let mut map = BTreeMap::new();
            for line in content.lines() {
                if let Some((k, v)) = line.trim().split_once('=') {
                    map.insert(k.trim().to_string(), v.trim().trim_matches('"').to_string());
                }
            }
            import_from_kafbat_env(&map).map_err(|e| map_err(e.into()))?
        }
        other => {
            return Err(str_err(
                "INVALID_FORMAT",
                format!("Unsupported import format '{other}'"),
            ));
        }
    };

    let mut file = state
        .config_repo
        .load_clusters()
        .map_err(|e| map_err(e.into()))?;
    let mut warnings = Vec::new();
    let count = imported.len();

    for item in imported {
        for (sref, secret_val) in item.extracted_secrets {
            let _ = state.secrets.set(&sref, &secret_val);
        }
        warnings.extend(item.warnings);
        file.clusters.push(item.profile);
    }

    state
        .config_repo
        .save_clusters(&file)
        .map_err(|e| map_err(e.into()))?;

    Ok(ImportSummary {
        imported_count: count,
        warnings,
    })
}

#[tauri::command]
pub async fn export_clusters_yaml(
    state: State<'_, AppState>,
    cluster_ids: Option<Vec<String>>,
) -> CmdResult<String> {
    state
        .config_repo
        .export_clusters_yaml(cluster_ids.as_deref())
        .map_err(|e| map_err(e.into()))
}

#[tauri::command]
pub async fn unlock_encrypted_vault(
    state: State<'_, AppState>,
    master_password: String,
) -> CmdResult<SecretBackendKind> {
    let vault_path = state.paths.encrypted_vault_file();
    state
        .secrets
        .switch_to_encrypted_vault(vault_path, master_password)
        .map_err(|e| map_err(e.into()))?;
    Ok(state.secrets.backend_kind())
}

#[tauri::command]
pub async fn get_app_settings(state: State<'_, AppState>) -> CmdResult<AppSettings> {
    state
        .config_repo
        .load_settings()
        .map_err(|e| map_err(e.into()))
}

#[tauri::command]
pub async fn save_app_settings(
    state: State<'_, AppState>,
    settings: AppSettings,
) -> CmdResult<AppSettings> {
    state
        .config_repo
        .save_settings(&settings)
        .map_err(|e| map_err(e.into()))?;
    Ok(settings)
}

#[tauri::command]
pub async fn get_workspace_data(state: State<'_, AppState>) -> CmdResult<WorkspaceData> {
    state
        .config_repo
        .load_workspace()
        .map_err(|e| map_err(e.into()))
}

#[tauri::command]
pub async fn save_workspace_data(
    state: State<'_, AppState>,
    workspace: WorkspaceData,
) -> CmdResult<WorkspaceData> {
    state
        .config_repo
        .save_workspace(&workspace)
        .map_err(|e| map_err(e.into()))?;
    Ok(workspace)
}

#[tauri::command]
pub async fn list_activity_log(
    state: State<'_, AppState>,
    limit: Option<usize>,
    cluster_id: Option<String>,
) -> CmdResult<Vec<ActivityLogEntry>> {
    state
        .activity_log
        .list_recent(limit.unwrap_or(200), cluster_id.as_deref())
        .map_err(|e| map_err(e.into()))
}

#[tauri::command]
pub async fn get_app_paths_info(state: State<'_, AppState>) -> CmdResult<AppPathsInfo> {
    Ok(AppPathsInfo {
        config_dir: state.paths.config_dir.display().to_string(),
        data_dir: state.paths.data_dir.display().to_string(),
        log_dir: state.paths.log_dir.display().to_string(),
        is_portable: state.paths.is_portable,
        secret_backend: state.secrets.backend_kind(),
    })
}
