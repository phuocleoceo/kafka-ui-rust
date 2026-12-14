//! Process-wide bounded caches for compiled schemas, so per-message decoding never re-parses
//! (Avro) or re-compiles (Protobuf) the same Schema Registry schema.

use std::collections::hash_map::DefaultHasher;
use std::collections::HashMap;
use std::hash::{Hash, Hasher};

use parking_lot::Mutex;

/// Cache key: schema id + fingerprint of the raw schema text and its references, so a schema
/// whose text changed (e.g. different registry behind the same id) is never served stale.
pub(crate) type SchemaKey = (u32, u64);

pub(crate) struct SchemaCache<V> {
    entries: Mutex<HashMap<SchemaKey, V>>,
    capacity: usize,
}

impl<V: Clone> SchemaCache<V> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(HashMap::new()),
            capacity: capacity.max(1),
        }
    }

    /// Returns the cached value or builds it (outside the lock) and stores it.
    pub(crate) fn get_or_try_insert<E>(
        &self,
        key: SchemaKey,
        build: impl FnOnce() -> Result<V, E>,
    ) -> Result<V, E> {
        if let Some(hit) = self.entries.lock().get(&key) {
            return Ok(hit.clone());
        }
        let built = build()?;
        let mut entries = self.entries.lock();
        if entries.len() >= self.capacity && !entries.contains_key(&key) {
            let evict = entries.keys().next().copied();
            if let Some(evict) = evict {
                entries.remove(&evict);
            }
        }
        entries.insert(key, built.clone());
        Ok(built)
    }
}

pub(crate) fn schema_key(schema_id: u32, raw: &str, references: &[(String, String)]) -> SchemaKey {
    let mut hasher = DefaultHasher::new();
    raw.hash(&mut hasher);
    references.hash(&mut hasher);
    (schema_id, hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_once_and_evicts_when_full() {
        let cache: SchemaCache<u32> = SchemaCache::new(2);
        let mut builds = 0;
        for _ in 0..3 {
            let v = cache
                .get_or_try_insert(schema_key(1, "a", &[]), || {
                    builds += 1;
                    Ok::<_, ()>(7)
                })
                .unwrap();
            assert_eq!(v, 7);
        }
        assert_eq!(builds, 1);
        assert_ne!(schema_key(1, "a", &[]), schema_key(1, "b", &[]));

        cache
            .get_or_try_insert(schema_key(2, "x", &[]), || Ok::<_, ()>(1))
            .unwrap();
        cache
            .get_or_try_insert(schema_key(3, "y", &[]), || Ok::<_, ()>(2))
            .unwrap();
        assert_eq!(cache.entries.lock().len(), 2);
    }
}
