use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use aes_gcm::aead::{Aead, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use base64::Engine;
use parking_lot::RwLock;
use pbkdf2::pbkdf2_hmac;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use zeroize::Zeroizing;

use crate::paths::atomic_write_with_backup;
use crate::{Result, StorageError, BUNDLE_ID};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecretBackendKind {
    OsKeychain,
    EncryptedVault,
    SessionMemory,
}

pub trait SecretStore: Send + Sync {
    fn kind(&self) -> SecretBackendKind;
    fn get_secret(&self, key: &str) -> Result<Option<Zeroizing<String>>>;
    fn set_secret(&self, key: &str, value: &str) -> Result<()>;
    fn delete_secret(&self, key: &str) -> Result<()>;
    fn has_secret(&self, key: &str) -> Result<bool> {
        Ok(self.get_secret(key)?.is_some())
    }
}

/// OS Keychain backed by `keyring` (`dev.kafkaui.desktop`).
pub struct KeyringSecretStore {
    service: String,
}

impl KeyringSecretStore {
    pub fn new() -> Self {
        Self {
            service: BUNDLE_ID.to_string(),
        }
    }

    pub fn probe_available(&self) -> bool {
        if std::env::var("KAFKA_UI_DISABLE_KEYCHAIN").is_ok() {
            return false;
        }
        keyring::Entry::new(&self.service, "__kafka_ui_probe__").is_ok()
    }
}

impl Default for KeyringSecretStore {
    fn default() -> Self {
        Self::new()
    }
}

impl SecretStore for KeyringSecretStore {
    fn kind(&self) -> SecretBackendKind {
        SecretBackendKind::OsKeychain
    }

    fn get_secret(&self, key: &str) -> Result<Option<Zeroizing<String>>> {
        let entry = keyring::Entry::new(&self.service, key)
            .map_err(|e| StorageError::Secret(e.to_string()))?;
        match entry.get_password() {
            Ok(secret) => Ok(Some(Zeroizing::new(secret))),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(e) => Err(StorageError::Secret(e.to_string())),
        }
    }

    fn set_secret(&self, key: &str, value: &str) -> Result<()> {
        let entry = keyring::Entry::new(&self.service, key)
            .map_err(|e| StorageError::Secret(e.to_string()))?;
        entry
            .set_password(value)
            .map_err(|e| StorageError::Secret(e.to_string()))
    }

    fn delete_secret(&self, key: &str) -> Result<()> {
        let entry = keyring::Entry::new(&self.service, key)
            .map_err(|e| StorageError::Secret(e.to_string()))?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(StorageError::Secret(e.to_string())),
        }
    }
}

/// Session-only in-memory secret store (never writes plaintext to disk).
#[derive(Default)]
pub struct SessionSecretStore {
    secrets: RwLock<HashMap<String, Zeroizing<String>>>,
}

impl SecretStore for SessionSecretStore {
    fn kind(&self) -> SecretBackendKind {
        SecretBackendKind::SessionMemory
    }

    fn get_secret(&self, key: &str) -> Result<Option<Zeroizing<String>>> {
        Ok(self.secrets.read().get(key).cloned())
    }

    fn set_secret(&self, key: &str, value: &str) -> Result<()> {
        self.secrets
            .write()
            .insert(key.to_string(), Zeroizing::new(value.to_string()));
        Ok(())
    }

    fn delete_secret(&self, key: &str) -> Result<()> {
        self.secrets.write().remove(key);
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct EncryptedVaultFile {
    version: u32,
    iterations: u32,
    salt_b64: String,
    nonce_b64: String,
    ciphertext_b64: String,
}

/// Master-password encrypted vault (PBKDF2-HMAC-SHA256 + AES-256-GCM)
/// for headless/Linux/WSL environments without an active OS Secret Service.
pub struct EncryptedFileSecretStore {
    path: PathBuf,
    master_password: Zeroizing<String>,
    cache: RwLock<HashMap<String, Zeroizing<String>>>,
}

impl EncryptedFileSecretStore {
    const PBKDF2_ITERATIONS: u32 = 200_000;

    pub fn open_or_create(path: PathBuf, master_password: String) -> Result<Self> {
        let master = Zeroizing::new(master_password);
        let mut map = HashMap::new();

        if path.exists() {
            let raw = fs::read_to_string(&path)?;
            let vault: EncryptedVaultFile = serde_json::from_str(&raw)?;
            let b64 = base64::engine::general_purpose::STANDARD;
            let salt = b64
                .decode(&vault.salt_b64)
                .map_err(|e| StorageError::Crypto(e.to_string()))?;
            let nonce_bytes = b64
                .decode(&vault.nonce_b64)
                .map_err(|e| StorageError::Crypto(e.to_string()))?;
            let ciphertext = b64
                .decode(&vault.ciphertext_b64)
                .map_err(|e| StorageError::Crypto(e.to_string()))?;

            let mut key = Zeroizing::new([0u8; 32]);
            pbkdf2_hmac::<Sha256>(master.as_bytes(), &salt, vault.iterations, &mut *key);

            let cipher = Aes256Gcm::new_from_slice(&*key)
                .map_err(|e| StorageError::Crypto(e.to_string()))?;
            let nonce = Nonce::from_slice(&nonce_bytes);
            let plaintext = cipher.decrypt(nonce, ciphertext.as_ref()).map_err(|_| {
                StorageError::Crypto("Invalid master password or corrupted vault".to_string())
            })?;

            let decoded: HashMap<String, String> = serde_json::from_slice(&plaintext)?;
            for (k, v) in decoded {
                map.insert(k, Zeroizing::new(v));
            }
        }

        Ok(Self {
            path,
            master_password: master,
            cache: RwLock::new(map),
        })
    }

    fn persist(&self) -> Result<()> {
        let guard = self.cache.read();
        let plain_map: HashMap<&String, &str> =
            guard.iter().map(|(k, v)| (k, v.as_str())).collect();
        let plaintext = Zeroizing::new(serde_json::to_vec(&plain_map)?);

        let mut salt = [0u8; 16];
        let mut nonce_bytes = [0u8; 12];
        rand::thread_rng().fill_bytes(&mut salt);
        rand::thread_rng().fill_bytes(&mut nonce_bytes);

        let mut key = Zeroizing::new([0u8; 32]);
        pbkdf2_hmac::<Sha256>(
            self.master_password.as_bytes(),
            &salt,
            Self::PBKDF2_ITERATIONS,
            &mut *key,
        );

        let cipher =
            Aes256Gcm::new_from_slice(&*key).map_err(|e| StorageError::Crypto(e.to_string()))?;
        let nonce = Nonce::from_slice(&nonce_bytes);
        let ciphertext = cipher
            .encrypt(nonce, plaintext.as_ref())
            .map_err(|e| StorageError::Crypto(e.to_string()))?;

        let b64 = base64::engine::general_purpose::STANDARD;
        let vault = EncryptedVaultFile {
            version: 1,
            iterations: Self::PBKDF2_ITERATIONS,
            salt_b64: b64.encode(salt),
            nonce_b64: b64.encode(nonce_bytes),
            ciphertext_b64: b64.encode(ciphertext),
        };
        let encoded = serde_json::to_vec_pretty(&vault)?;
        atomic_write_with_backup(&self.path, &encoded)
    }
}

impl SecretStore for EncryptedFileSecretStore {
    fn kind(&self) -> SecretBackendKind {
        SecretBackendKind::EncryptedVault
    }

    fn get_secret(&self, key: &str) -> Result<Option<Zeroizing<String>>> {
        Ok(self.cache.read().get(key).cloned())
    }

    fn set_secret(&self, key: &str, value: &str) -> Result<()> {
        self.cache
            .write()
            .insert(key.to_string(), Zeroizing::new(value.to_string()));
        self.persist()
    }

    fn delete_secret(&self, key: &str) -> Result<()> {
        self.cache.write().remove(key);
        self.persist()
    }
}

/// High-level secret manager that prefers OS Keychain, falls back to explicit session or encrypted vault.
///
/// Lookups are memoized per secret ref (including "absent"), so repeated `has`/`get` calls do not
/// hit the OS keychain. All writes go through this manager and update the memo; switching the
/// backend clears it.
pub struct SecretManager {
    inner: RwLock<Box<dyn SecretStore>>,
    cache: RwLock<HashMap<String, Option<Zeroizing<String>>>>,
}

impl SecretManager {
    pub fn auto_detect() -> Self {
        let keyring_store = KeyringSecretStore::new();
        let store: Box<dyn SecretStore> = if keyring_store.probe_available() {
            Box::new(keyring_store)
        } else {
            Box::new(SessionSecretStore::default())
        };
        Self::with_store(store)
    }

    pub fn with_store(store: Box<dyn SecretStore>) -> Self {
        Self {
            inner: RwLock::new(store),
            cache: RwLock::new(HashMap::new()),
        }
    }

    pub fn switch_to_encrypted_vault(&self, path: PathBuf, master_password: String) -> Result<()> {
        let vault = EncryptedFileSecretStore::open_or_create(path, master_password)?;
        *self.inner.write() = Box::new(vault);
        self.cache.write().clear();
        Ok(())
    }

    pub fn switch_to_session_memory(&self) {
        *self.inner.write() = Box::new(SessionSecretStore::default());
        self.cache.write().clear();
    }

    pub fn backend_kind(&self) -> SecretBackendKind {
        self.inner.read().kind()
    }

    pub fn get(&self, key: &str) -> Result<Option<Zeroizing<String>>> {
        if let Some(hit) = self.cache.read().get(key) {
            return Ok(hit.clone());
        }
        // Fill under the write lock so a concurrent `set`/`delete` cannot be overwritten by a
        // stale read. Lock order is always cache -> inner.
        let mut cache = self.cache.write();
        if let Some(hit) = cache.get(key) {
            return Ok(hit.clone());
        }
        let value = self.inner.read().get_secret(key)?;
        cache.insert(key.to_string(), value.clone());
        Ok(value)
    }

    pub fn set(&self, key: &str, value: &str) -> Result<()> {
        let mut cache = self.cache.write();
        let res = self.inner.read().set_secret(key, value);
        if res.is_ok() {
            cache.insert(key.to_string(), Some(Zeroizing::new(value.to_string())));
        } else {
            cache.remove(key);
        }
        res
    }

    pub fn delete(&self, key: &str) -> Result<()> {
        let mut cache = self.cache.write();
        let res = self.inner.read().delete_secret(key);
        cache.remove(key);
        res
    }

    pub fn has(&self, key: &str) -> Result<bool> {
        Ok(self.get(key)?.is_some())
    }

    pub fn make_secret_ref(cluster_id: &str, field: &str) -> String {
        format!("{cluster_id}:{field}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn encrypted_vault_roundtrip_and_wrong_password() {
        let tmp = TempDir::new().unwrap();
        let vault_path = tmp.path().join("secrets.vault.json");

        {
            let vault =
                EncryptedFileSecretStore::open_or_create(vault_path.clone(), "master123".into())
                    .unwrap();
            vault.set_secret("c1:sasl", "super-secret-pw").unwrap();
            assert_eq!(
                vault.get_secret("c1:sasl").unwrap().unwrap().as_str(),
                "super-secret-pw"
            );
        }

        // Verify raw file does not contain plaintext secret
        let raw = fs::read_to_string(&vault_path).unwrap();
        assert!(!raw.contains("super-secret-pw"));

        // Reopen with right password
        let reopened =
            EncryptedFileSecretStore::open_or_create(vault_path.clone(), "master123".into())
                .unwrap();
        assert_eq!(
            reopened.get_secret("c1:sasl").unwrap().unwrap().as_str(),
            "super-secret-pw"
        );

        // Wrong password fails
        let wrong = EncryptedFileSecretStore::open_or_create(vault_path, "wrong-pw".into());
        assert!(wrong.is_err());
    }

    #[test]
    fn manager_memoizes_lookups_and_tracks_writes() {
        let mgr = SecretManager::with_store(Box::<SessionSecretStore>::default());
        assert!(!mgr.has("c1:sasl").unwrap());
        mgr.set("c1:sasl", "pw").unwrap();
        assert!(mgr.has("c1:sasl").unwrap());
        assert_eq!(mgr.get("c1:sasl").unwrap().unwrap().as_str(), "pw");
        mgr.delete("c1:sasl").unwrap();
        assert!(mgr.get("c1:sasl").unwrap().is_none());
        mgr.set("c1:sasl", "pw2").unwrap();
        mgr.switch_to_session_memory();
        assert!(!mgr.has("c1:sasl").unwrap());
    }
}
