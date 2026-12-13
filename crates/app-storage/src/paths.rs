use std::fs;
use std::path::{Path, PathBuf};

use directories::ProjectDirs;

use crate::{Result, APP_SLUG, BUNDLE_ID};

#[derive(Debug, Clone)]
pub struct AppPaths {
    pub config_dir: PathBuf,
    pub data_dir: PathBuf,
    pub log_dir: PathBuf,
    pub certs_dir: PathBuf,
    pub is_portable: bool,
}

impl AppPaths {
    /// Resolve OS-standard directories with optional portable mode:
    /// 1. `KAFKA_UI_CONFIG_DIR` environment variable
    /// 2. `portable.marker` file next to the current executable
    /// 3. OS standard `ProjectDirs` (`dev.kafkaui.desktop` / `kafka-ui`)
    pub fn resolve() -> Result<Self> {
        if let Ok(env_dir) = std::env::var("KAFKA_UI_CONFIG_DIR") {
            if !env_dir.trim().is_empty() {
                return Self::from_base_dir(PathBuf::from(env_dir), true);
            }
        }

        if let Ok(exe) = std::env::current_exe() {
            if let Some(parent) = exe.parent() {
                if parent.join("portable.marker").exists() {
                    return Self::from_base_dir(parent.join("kafka-ui-data"), true);
                }
            }
        }

        if let Some(proj) = ProjectDirs::from("dev", "kafkaui", APP_SLUG) {
            #[cfg(target_os = "macos")]
            let config_dir = proj
                .config_dir()
                .parent()
                .map(|p| p.join(BUNDLE_ID))
                .unwrap_or_else(|| proj.config_dir().to_path_buf());

            #[cfg(not(target_os = "macos"))]
            let config_dir = proj.config_dir().to_path_buf();

            let data_dir = proj.data_local_dir().to_path_buf();
            let log_dir = data_dir.join("logs");
            let certs_dir = config_dir.join("certs");
            let paths = Self {
                config_dir,
                data_dir,
                log_dir,
                certs_dir,
                is_portable: false,
            };
            paths.ensure_dirs()?;
            return Ok(paths);
        }

        let fallback = std::env::temp_dir().join(BUNDLE_ID);
        Self::from_base_dir(fallback, true)
    }

    pub fn from_base_dir(base: PathBuf, is_portable: bool) -> Result<Self> {
        let paths = Self {
            config_dir: base.join("config"),
            data_dir: base.join("data"),
            log_dir: base.join("logs"),
            certs_dir: base.join("certs"),
            is_portable,
        };
        paths.ensure_dirs()?;
        Ok(paths)
    }

    pub fn ensure_dirs(&self) -> Result<()> {
        fs::create_dir_all(&self.config_dir)?;
        fs::create_dir_all(&self.data_dir)?;
        fs::create_dir_all(&self.log_dir)?;
        fs::create_dir_all(&self.certs_dir)?;
        Ok(())
    }

    pub fn clusters_file(&self) -> PathBuf {
        self.config_dir.join("clusters.yaml")
    }

    pub fn settings_file(&self) -> PathBuf {
        self.config_dir.join("settings.yaml")
    }

    pub fn workspace_file(&self) -> PathBuf {
        self.data_dir.join("workspace.json")
    }

    pub fn activity_log_file(&self) -> PathBuf {
        self.data_dir.join("activity.jsonl")
    }

    pub fn encrypted_vault_file(&self) -> PathBuf {
        self.config_dir.join("secrets.vault.json")
    }
}

/// Write a file atomically via temporary file + rename, keeping a single `.bak` backup of the previous file.
pub fn atomic_write_with_backup(path: &Path, content: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    if path.exists() {
        let backup = path.with_extension(format!(
            "{}.bak",
            path.extension().and_then(|e| e.to_str()).unwrap_or("file")
        ));
        let _ = fs::copy(path, backup);
    }

    let tmp_name = format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("config"),
        uuid::Uuid::new_v4()
    );
    let tmp_path = path.with_file_name(tmp_name);
    fs::write(&tmp_path, content)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600));
    }

    fs::rename(&tmp_path, path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn atomic_write_creates_backup() {
        let dir = TempDir::new().unwrap();
        let file = dir.path().join("clusters.yaml");
        atomic_write_with_backup(&file, b"version: 1\n").unwrap();
        atomic_write_with_backup(&file, b"version: 2\n").unwrap();

        assert_eq!(fs::read_to_string(&file).unwrap(), "version: 2\n");
        let bak = dir.path().join("clusters.yaml.bak");
        assert_eq!(fs::read_to_string(&bak).unwrap(), "version: 1\n");
    }
}
