use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::{DecodedPayload, Result, SerdeError};

/// Phase 3: WASM Custom SerDe Plugin manifest & runtime registry abstraction.
/// Replaces Java `.jar` plugins with sandboxed cross-platform WASM modules.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WasmPluginManifest {
    pub name: String,
    pub version: String,
    pub description: String,
    pub wasm_path: PathBuf,
    pub supports_serialize: bool,
    pub supports_deserialize: bool,
}

pub trait WasmSerdePlugin: Send + Sync {
    fn manifest(&self) -> &WasmPluginManifest;
    fn deserialize(&self, topic: &str, bytes: &[u8]) -> Result<DecodedPayload>;
    fn serialize(&self, topic: &str, text: &str) -> Result<Vec<u8>>;
}

#[derive(Default)]
pub struct WasmSerdeRegistry {
    plugins: RwLock<HashMap<String, Arc<dyn WasmSerdePlugin>>>,
}

impl WasmSerdeRegistry {
    pub fn register(&self, plugin: Arc<dyn WasmSerdePlugin>) {
        let name = plugin.manifest().name.clone();
        self.plugins.write().insert(name, plugin);
    }

    pub fn unregister(&self, name: &str) -> bool {
        self.plugins.write().remove(name).is_some()
    }

    pub fn list(&self) -> Vec<WasmPluginManifest> {
        self.plugins
            .read()
            .values()
            .map(|p| p.manifest().clone())
            .collect()
    }

    pub fn deserialize(&self, name: &str, topic: &str, bytes: &[u8]) -> Result<DecodedPayload> {
        let plugin = self
            .plugins
            .read()
            .get(name)
            .cloned()
            .ok_or_else(|| SerdeError::Wasm(format!("WASM SerDe plugin '{name}' not found")))?;
        plugin.deserialize(topic, bytes)
    }

    pub fn serialize(&self, name: &str, topic: &str, text: &str) -> Result<Vec<u8>> {
        let plugin = self
            .plugins
            .read()
            .get(name)
            .cloned()
            .ok_or_else(|| SerdeError::Wasm(format!("WASM SerDe plugin '{name}' not found")))?;
        plugin.serialize(topic, text)
    }
}
