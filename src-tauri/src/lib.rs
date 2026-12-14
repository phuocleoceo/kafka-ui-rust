pub mod commands;
pub mod state;

use state::AppState;
use tauri::Manager;

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let app_state =
        AppState::initialize().expect("Failed to initialize Kafka UI application state");
    let _log_guard = app_storage::logging::init_logging(&app_state.paths.log_dir);

    tracing::info!(
        config_dir = %app_state.paths.config_dir.display(),
        portable = app_state.paths.is_portable,
        secret_backend = ?app_state.secrets.backend_kind(),
        "Starting Kafka UI Desktop"
    );

    tauri::Builder::default()
        .plugin(tauri_plugin_single_instance::init(|app, _args, _cwd| {
            if let Some(win) = app.get_webview_window("main") {
                let _ = win.set_focus();
            }
        }))
        .plugin(tauri_plugin_window_state::Builder::default().build())
        .plugin(tauri_plugin_dialog::init())
        .plugin(tauri_plugin_fs::init())
        .plugin(tauri_plugin_clipboard_manager::init())
        .plugin(tauri_plugin_opener::init())
        .manage(app_state)
        .setup(|app| {
            let st: tauri::State<'_, AppState> = app.state();
            st.spawn_idle_eviction_task();
            if let Ok(settings) = st.config_repo.load_settings() {
                let zoom = settings.ui_zoom.clamp(0.7, 2.0);
                if (zoom - 1.0).abs() > f64::EPSILON {
                    if let Some(win) = app.get_webview_window("main") {
                        let _ = win.set_zoom(zoom);
                    }
                }
            }
            Ok(())
        })
        .invoke_handler(tauri::generate_handler![
            // Clusters & App Settings
            commands::clusters::list_clusters,
            commands::clusters::save_cluster,
            commands::clusters::delete_cluster,
            commands::clusters::duplicate_cluster,
            commands::clusters::test_cluster_connection,
            commands::clusters::get_cluster_overview_cmd,
            commands::clusters::import_clusters_from_text,
            commands::clusters::export_clusters_yaml,
            commands::clusters::unlock_encrypted_vault,
            commands::clusters::get_app_settings,
            commands::clusters::save_app_settings,
            commands::clusters::get_workspace_data,
            commands::clusters::save_workspace_data,
            commands::clusters::list_activity_log,
            commands::clusters::get_app_paths_info,
            // Brokers, LogDirs & Transactions
            commands::brokers::list_brokers_cmd,
            commands::brokers::describe_broker_configs_cmd,
            commands::brokers::alter_broker_configs_cmd,
            commands::brokers::describe_log_dirs_cmd,
            commands::brokers::list_transactions_cmd,
            commands::brokers::describe_transactions_cmd,
            // Topics & Analysis
            commands::topics::list_topics_cmd,
            commands::topics::get_topic_details_cmd,
            commands::topics::create_topic_cmd,
            commands::topics::delete_topic_cmd,
            commands::topics::increase_partitions_cmd,
            commands::topics::alter_topic_configs_cmd,
            commands::topics::clone_topic_cmd,
            commands::topics::recreate_topic_cmd,
            commands::topics::plan_rf_change_cmd,
            commands::topics::analyze_topic_cmd,
            commands::topics::describe_producers_cmd,
            // Message Browser & Producer
            commands::messages::start_message_stream,
            commands::messages::pause_message_stream,
            commands::messages::cancel_message_stream,
            commands::messages::get_message_full_cmd,
            commands::messages::test_message_filter_cmd,
            commands::messages::produce_message_cmd,
            commands::messages::produce_batch_cmd,
            commands::messages::purge_topic_records_cmd,
            commands::messages::replay_message_cmd,
            commands::messages::export_messages_cmd,
            commands::messages::list_available_serdes_cmd,
            // Consumer Groups
            commands::consumer_groups::list_consumer_groups_cmd,
            commands::consumer_groups::consumer_groups_lag_cmd,
            commands::consumer_groups::describe_consumer_group_cmd,
            commands::consumer_groups::reset_consumer_group_offsets_cmd,
            commands::consumer_groups::delete_consumer_group_cmd,
            // Schema Registry (Phase 2)
            commands::schemas::sr_list_subjects,
            commands::schemas::sr_list_versions,
            commands::schemas::sr_get_version,
            commands::schemas::sr_get_schema_by_id,
            commands::schemas::sr_register_schema,
            commands::schemas::sr_check_compatibility,
            commands::schemas::sr_get_compatibility,
            commands::schemas::sr_set_compatibility,
            commands::schemas::sr_delete_subject,
            commands::schemas::sr_generate_sample,
            commands::schemas::sr_validate_json,
            // Kafka Connect (Phase 2)
            commands::connect::connect_list_clusters,
            commands::connect::connect_get_info,
            commands::connect::connect_list_connectors,
            commands::connect::connect_get_connector,
            commands::connect::connect_list_plugins,
            commands::connect::connect_validate_config,
            commands::connect::connect_create_connector,
            commands::connect::connect_update_config,
            commands::connect::connect_action,
            // ACLs & Quotas (Phase 2)
            commands::security::expand_acl_preset_cmd,
            commands::security::export_acls_csv_cmd,
            commands::security::preview_acls_csv_sync_cmd,
            commands::security::describe_client_quotas_cmd,
            commands::security::alter_client_quotas_cmd,
            // Ecosystem Phase 3 (ksqlDB, Prometheus, WASM)
            commands::ecosystem::ksql_list_entities,
            commands::ecosystem::ksql_execute_query,
            commands::ecosystem::ksql_execute_statement,
            commands::ecosystem::prometheus_query_range,
            commands::ecosystem::list_wasm_plugins_cmd,
        ])
        .run(tauri::generate_context!())
        .expect("error while running Kafka UI Desktop");
}
