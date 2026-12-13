use std::collections::BTreeMap;
use std::sync::Arc;

use parking_lot::RwLock;
use rdkafka::consumer::ConsumerContext;
use rdkafka::ClientContext;

/// Phase 3: Broker address rewrite map for SSH Tunnel / Bastion & Docker internal listeners.
/// Maps broker advertised `host:port` to forwarded `127.0.0.1:<local_port>`.
#[derive(Debug, Clone, Default)]
pub struct BrokerRewriteContext {
    rewrites: Arc<RwLock<BTreeMap<String, String>>>,
}

impl BrokerRewriteContext {
    pub fn new(map: BTreeMap<String, String>) -> Self {
        Self {
            rewrites: Arc::new(RwLock::new(map)),
        }
    }

    pub fn rewrite(&self, addr: &str) -> String {
        let guard = self.rewrites.read();
        if let Some(mapped) = guard.get(addr) {
            return mapped.clone();
        }
        // Also support host-only rewrite preserving original port
        if let Some((host, port)) = addr.rsplit_once(':') {
            if let Some(mapped_host) = guard.get(host) {
                if mapped_host.contains(':') {
                    return mapped_host.clone();
                }
                return format!("{mapped_host}:{port}");
            }
        }
        addr.to_string()
    }
}

impl ClientContext for BrokerRewriteContext {}
impl ConsumerContext for BrokerRewriteContext {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rewrites_exact_and_host_only_broker_addrs() {
        let mut map = BTreeMap::new();
        map.insert(
            "broker-1.internal:9092".to_string(),
            "127.0.0.1:19092".to_string(),
        );
        map.insert("broker-2.internal".to_string(), "127.0.0.1".to_string());
        let ctx = BrokerRewriteContext::new(map);

        assert_eq!(ctx.rewrite("broker-1.internal:9092"), "127.0.0.1:19092");
        assert_eq!(ctx.rewrite("broker-2.internal:9093"), "127.0.0.1:9093");
        assert_eq!(ctx.rewrite("localhost:9092"), "localhost:9092");
    }
}
