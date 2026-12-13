use std::collections::BTreeMap;
use std::sync::OnceLock;

use regex::Regex;

pub const MASKED_VALUE: &str = "******";

/// Exact patterns derived from Kafbat `KafkaConfigSanitizer`:
/// Regex patterns match anywhere (case-insensitive), literal patterns match as suffix (case-insensitive).
/// Values referencing external config providers `${provider:path:key}` are exempted.
const REGEX_PATTERNS: &[&str] = &[
    r"(?i)ssl\..*password",
    r"(?i).*credentials.*",
    r"(?i)aws\.access\..*",
    r"(?i)aws\.secret\..*",
    r"(?i)aws\.session\..*",
];

const SUFFIX_PATTERNS: &[&str] = &[
    "sasl.jaas.config",
    "basic.auth.user.info",
    "password",
    "secret",
    "token",
    "key",
    "passphrase",
    "connection.uri",
];

fn compiled_regexes() -> &'static Vec<Regex> {
    static RE: OnceLock<Vec<Regex>> = OnceLock::new();
    RE.get_or_init(|| {
        REGEX_PATTERNS
            .iter()
            .map(|p| Regex::new(p).expect("valid sanitizer regex"))
            .collect()
    })
}

fn config_provider_regex() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^\$\{[a-zA-Z0-9_.-]+:[^:}]+:[^}]+\}$").unwrap())
}

/// Returns true if the value is a Kafka ConfigProvider reference like `${vault:secret/kafka:pass}`.
pub fn is_config_provider_ref(value: &str) -> bool {
    config_provider_regex().is_match(value.trim())
}

/// Returns true if a Kafka/Connect config key should be masked.
pub fn is_sensitive_key(key: &str) -> bool {
    let lower = key.trim().to_ascii_lowercase();
    if SUFFIX_PATTERNS.iter().any(|s| lower.ends_with(s)) {
        return true;
    }
    compiled_regexes().iter().any(|re| re.is_match(&lower))
}

/// Sanitize a single config value if key is sensitive and value is not a config provider reference.
pub fn sanitize_value(key: &str, value: &str) -> String {
    if is_sensitive_key(key) && !value.is_empty() && !is_config_provider_ref(value) {
        MASKED_VALUE.to_string()
    } else {
        value.to_string()
    }
}

/// Sanitize a map of config key-value pairs.
pub fn sanitize_map(configs: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    configs
        .iter()
        .map(|(k, v)| (k.clone(), sanitize_value(k, v)))
        .collect()
}

/// Redact inline secrets inside free-form log lines (e.g. `password="foo"` or `sasl.password=bar`).
pub fn redact_log_line(line: &str) -> String {
    static INLINE_SECRET_RE: OnceLock<Regex> = OnceLock::new();
    let re = INLINE_SECRET_RE.get_or_init(|| {
        Regex::new(r#"(?i)(password|secret|token|passphrase|jaas\.config)\s*[:=]\s*("[^"]*"|'[^']*'|[^\s,;]+)"#)
            .unwrap()
    });
    re.replace_all(line, format!("$1={MASKED_VALUE}"))
        .into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masks_sensitive_keys_and_exempts_config_providers() {
        assert_eq!(sanitize_value("sasl.password", "s3cr3t"), MASKED_VALUE);
        assert_eq!(sanitize_value("ssl.keystore.password", "pw"), MASKED_VALUE);
        assert_eq!(sanitize_value("SSL.KEY.PASSWORD", "pw"), MASKED_VALUE);
        assert_eq!(sanitize_value("aws.secret.access.key", "abc"), MASKED_VALUE);
        assert_eq!(sanitize_value("basic.auth.user.info", "u:p"), MASKED_VALUE);
        assert_eq!(
            sanitize_value("connection.uri", "mongodb://u:p@h"),
            MASKED_VALUE
        );

        // Exempt config provider references
        assert_eq!(
            sanitize_value("sasl.password", "${vault:kafka/prod:pass}"),
            "${vault:kafka/prod:pass}"
        );

        // Non-sensitive keys remain untouched
        assert_eq!(sanitize_value("retention.ms", "604800000"), "604800000");
        assert_eq!(sanitize_value("cleanup.policy", "compact"), "compact");
    }

    #[test]
    fn redacts_inline_secrets_in_logs() {
        let line = r#"connecting with sasl.password="my-secret-123" user=admin"#;
        let redacted = redact_log_line(line);
        assert!(!redacted.contains("my-secret-123"));
        assert!(redacted.contains("******"));
    }
}
