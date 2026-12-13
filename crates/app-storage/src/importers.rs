use std::collections::BTreeMap;

use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::config::{
    ClusterProfile, EnvironmentTag, KafkaConnectClusterConfig, SaslMechanism, SchemaRegistryConfig,
    SecurityProtocol,
};
use crate::secrets::SecretManager;
use crate::{Result, StorageError};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportedClusterResult {
    pub profile: ClusterProfile,
    /// Secrets extracted during import (secret_ref -> secret value) to be stored into Keychain
    #[serde(skip_serializing)]
    pub extracted_secrets: BTreeMap<String, String>,
    pub warnings: Vec<String>,
}

/// Import clusters from Kafbat/Provectus `application.yml` or `config.yml`.
pub fn import_from_kafbat_yaml(yaml_content: &str) -> Result<Vec<ImportedClusterResult>> {
    let root: serde_yml::Value = serde_yml::from_str(yaml_content)?;
    let clusters_val = root
        .get("kafka")
        .and_then(|k| k.get("clusters"))
        .or_else(|| root.get("clusters"))
        .and_then(|c| c.as_sequence())
        .ok_or_else(|| {
            StorageError::Import("Expected 'kafka.clusters' sequence in YAML".to_string())
        })?;

    let mut results = Vec::new();
    for item in clusters_val {
        let name = item
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("Imported Cluster")
            .to_string();
        let bootstrap = item
            .get("bootstrapServers")
            .and_then(|v| v.as_str())
            .unwrap_or("localhost:9092")
            .to_string();

        let mut profile = ClusterProfile::new(&name, &bootstrap, guess_env(&name));
        let mut secrets = BTreeMap::new();
        let mut warnings = Vec::new();

        if let Some(ro) = item.get("readOnly").and_then(|v| v.as_bool()) {
            profile.read_only = ro;
        }
        if let Some(ks) = item.get("defaultKeySerde").and_then(|v| v.as_str()) {
            profile.default_key_serde = normalize_serde_name(ks);
        }
        if let Some(vs) = item.get("defaultValueSerde").and_then(|v| v.as_str()) {
            profile.default_value_serde = normalize_serde_name(vs);
        }
        if let Some(rate) = item.get("pollingThrottleRate").and_then(|v| v.as_u64()) {
            profile.polling_throttle_bytes_per_sec = rate;
        }
        if let Some(ksql) = item.get("ksqldbServer").and_then(|v| v.as_str()) {
            profile.ksqldb_url = Some(ksql.to_string());
        }

        // Schema Registry
        if let Some(sr_url) = item.get("schemaRegistry").and_then(|v| v.as_str()) {
            let mut sr = SchemaRegistryConfig {
                urls: sr_url.split(',').map(|s| s.trim().to_string()).collect(),
                ..Default::default()
            };
            if let Some(auth) = item.get("schemaRegistryAuth") {
                sr.username = auth
                    .get("username")
                    .and_then(|v| v.as_str())
                    .map(String::from);
                if let Some(pw) = auth.get("password").and_then(|v| v.as_str()) {
                    let sref = SecretManager::make_secret_ref(&profile.id, "sr_password");
                    secrets.insert(sref.clone(), pw.to_string());
                    sr.password_secret_ref = Some(sref);
                }
            }
            profile.schema_registry = Some(sr);
        }

        // Kafka Connect
        if let Some(connects) = item.get("kafkaConnect").and_then(|v| v.as_sequence()) {
            for (idx, kc) in connects.iter().enumerate() {
                if let (Some(kc_name), Some(kc_addr)) = (
                    kc.get("name").and_then(|v| v.as_str()),
                    kc.get("address").and_then(|v| v.as_str()),
                ) {
                    let mut cfg = KafkaConnectClusterConfig {
                        name: kc_name.to_string(),
                        url: kc_addr.to_string(),
                        username: kc
                            .get("username")
                            .and_then(|v| v.as_str())
                            .map(String::from),
                        password_secret_ref: None,
                        tls: None,
                    };
                    if let Some(pw) = kc.get("password").and_then(|v| v.as_str()) {
                        let sref = SecretManager::make_secret_ref(
                            &profile.id,
                            &format!("connect_{idx}_pw"),
                        );
                        secrets.insert(sref.clone(), pw.to_string());
                        cfg.password_secret_ref = Some(sref);
                    }
                    profile.kafka_connect.push(cfg);
                }
            }
        }

        // Java properties -> librdkafka mapping
        let mut flat_props = BTreeMap::new();
        if let Some(props) = item.get("properties").and_then(|v| v.as_mapping()) {
            for (k, v) in props {
                if let Some(ks) = k.as_str() {
                    let vs = yaml_scalar_to_string(v);
                    flat_props.insert(ks.to_string(), vs);
                }
            }
        }
        apply_kafka_properties(&mut profile, &flat_props, &mut secrets, &mut warnings);

        // SSL block in Kafbat
        if let Some(ssl) = item.get("ssl") {
            if let Some(ts) = ssl.get("truststoreLocation").and_then(|v| v.as_str()) {
                check_jks_warning(ts, &mut warnings);
            }
        }

        results.push(ImportedClusterResult {
            profile,
            extracted_secrets: secrets,
            warnings,
        });
    }

    Ok(results)
}

/// Import from Kafka CLI `client.properties` file.
pub fn import_from_client_properties(
    cluster_name: &str,
    content: &str,
) -> Result<ImportedClusterResult> {
    let mut props = BTreeMap::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        if let Some((k, v)) = line.split_once('=').or_else(|| line.split_once(':')) {
            props.insert(k.trim().to_string(), v.trim().to_string());
        }
    }

    let bootstrap = props
        .remove("bootstrap.servers")
        .unwrap_or_else(|| "localhost:9092".to_string());
    let mut profile = ClusterProfile::new(cluster_name, bootstrap, guess_env(cluster_name));
    let mut secrets = BTreeMap::new();
    let mut warnings = Vec::new();

    apply_kafka_properties(&mut profile, &props, &mut secrets, &mut warnings);

    Ok(ImportedClusterResult {
        profile,
        extracted_secrets: secrets,
        warnings,
    })
}

/// Import clusters from Kafbat Docker Compose env vars (`KAFKA_CLUSTERS_0_NAME=...`, etc.).
pub fn import_from_kafbat_env(
    env_vars: &BTreeMap<String, String>,
) -> Result<Vec<ImportedClusterResult>> {
    let re = Regex::new(r"^KAFKA_CLUSTERS_(\d+)_(.+)$").unwrap();
    let mut indexed: BTreeMap<usize, BTreeMap<String, String>> = BTreeMap::new();

    for (k, v) in env_vars {
        if let Some(cap) = re.captures(k) {
            if let Ok(idx) = cap[1].parse::<usize>() {
                indexed
                    .entry(idx)
                    .or_default()
                    .insert(cap[2].to_string(), v.clone());
            }
        }
    }

    let mut results = Vec::new();
    for (_idx, map) in indexed {
        let name = map
            .get("NAME")
            .cloned()
            .unwrap_or_else(|| "Imported Env Cluster".to_string());
        let bootstrap = map
            .get("BOOTSTRAPSERVERS")
            .cloned()
            .unwrap_or_else(|| "localhost:9092".to_string());
        let mut profile = ClusterProfile::new(&name, &bootstrap, guess_env(&name));
        let mut secrets = BTreeMap::new();
        let mut warnings = Vec::new();

        if let Some(ro) = map.get("READONLY") {
            profile.read_only = ro.eq_ignore_ascii_case("true");
        }
        if let Some(sr) = map.get("SCHEMAREGISTRY") {
            profile.schema_registry = Some(SchemaRegistryConfig {
                urls: sr.split(',').map(|s| s.trim().to_string()).collect(),
                ..Default::default()
            });
        }

        let mut props = BTreeMap::new();
        for (k, v) in &map {
            if let Some(rest) = k.strip_prefix("PROPERTIES_") {
                let prop_key = rest.to_ascii_lowercase().replace('_', ".");
                props.insert(prop_key, v.clone());
            }
        }
        apply_kafka_properties(&mut profile, &props, &mut secrets, &mut warnings);

        results.push(ImportedClusterResult {
            profile,
            extracted_secrets: secrets,
            warnings,
        });
    }

    Ok(results)
}

fn apply_kafka_properties(
    profile: &mut ClusterProfile,
    props: &BTreeMap<String, String>,
    secrets: &mut BTreeMap<String, String>,
    warnings: &mut Vec<String>,
) {
    if let Some(proto) = props.get("security.protocol") {
        profile.security_protocol = match proto.to_ascii_uppercase().as_str() {
            "SSL" => SecurityProtocol::Ssl,
            "SASL_PLAINTEXT" => SecurityProtocol::SaslPlaintext,
            "SASL_SSL" => SecurityProtocol::SaslSsl,
            _ => SecurityProtocol::Plaintext,
        };
    }

    let mut sasl = profile.sasl.clone().unwrap_or_default();
    let mut has_sasl = matches!(
        profile.security_protocol,
        SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
    );

    if let Some(mech) = props.get("sasl.mechanism") {
        has_sasl = true;
        sasl.mechanism = match mech.to_ascii_uppercase().as_str() {
            "SCRAM-SHA-256" => SaslMechanism::ScramSha256,
            "SCRAM-SHA-512" => SaslMechanism::ScramSha512,
            "OAUTHBEARER" => SaslMechanism::Oauthbearer,
            "AWS_MSK_IAM" => SaslMechanism::AwsMskIam,
            "GSSAPI" => SaslMechanism::Gssapi,
            _ => SaslMechanism::Plain,
        };
    }

    if let Some(jaas) = props.get("sasl.jaas.config") {
        has_sasl = true;
        if let Some(u) = extract_jaas_field(jaas, "username") {
            sasl.username = Some(u);
        }
        if let Some(p) = extract_jaas_field(jaas, "password") {
            let sref = SecretManager::make_secret_ref(&profile.id, "sasl_password");
            secrets.insert(sref.clone(), p);
            sasl.password_secret_ref = Some(sref);
        }
    }

    if let Some(u) = props.get("sasl.username") {
        has_sasl = true;
        sasl.username = Some(u.clone());
    }
    if let Some(p) = props.get("sasl.password") {
        has_sasl = true;
        let sref = SecretManager::make_secret_ref(&profile.id, "sasl_password");
        secrets.insert(sref.clone(), p.clone());
        sasl.password_secret_ref = Some(sref);
    }

    if has_sasl {
        profile.sasl = Some(sasl);
    }

    let mut tls = profile.tls.clone().unwrap_or_default();
    let mut has_tls = matches!(
        profile.security_protocol,
        SecurityProtocol::Ssl | SecurityProtocol::SaslSsl
    );

    if let Some(ca) = props.get("ssl.ca.location") {
        has_tls = true;
        tls.ca_location = Some(ca.clone());
    }
    if let Some(cert) = props.get("ssl.certificate.location") {
        has_tls = true;
        tls.cert_location = Some(cert.clone());
    }
    if let Some(key) = props.get("ssl.key.location") {
        has_tls = true;
        tls.key_location = Some(key.clone());
    }
    if let Some(ts) = props.get("ssl.truststore.location") {
        check_jks_warning(ts, warnings);
    }
    if let Some(ks) = props.get("ssl.keystore.location") {
        check_jks_warning(ks, warnings);
        if ks.ends_with(".p12") || ks.ends_with(".pfx") {
            has_tls = true;
            tls.pkcs12_location = Some(ks.clone());
        }
    }
    if let Some(pw) = props
        .get("ssl.key.password")
        .or_else(|| props.get("ssl.keystore.password"))
    {
        let sref = SecretManager::make_secret_ref(&profile.id, "tls_passphrase");
        secrets.insert(sref.clone(), pw.clone());
        tls.passphrase_secret_ref = Some(sref);
    }

    if has_tls {
        profile.tls = Some(tls);
    }

    for (k, v) in props {
        let skip = matches!(
            k.as_str(),
            "security.protocol"
                | "sasl.mechanism"
                | "sasl.jaas.config"
                | "sasl.username"
                | "sasl.password"
                | "ssl.ca.location"
                | "ssl.certificate.location"
                | "ssl.key.location"
                | "ssl.key.password"
                | "ssl.truststore.location"
                | "ssl.truststore.password"
                | "ssl.keystore.location"
                | "ssl.keystore.password"
        );
        if !skip {
            profile.advanced_properties.insert(k.clone(), v.clone());
        }
    }
}

fn check_jks_warning(path: &str, warnings: &mut Vec<String>) {
    if path.to_ascii_lowercase().ends_with(".jks") {
        warnings.push(format!(
            "JKS file '{path}' is not supported natively by librdkafka. Convert it to PEM or PKCS12 using: keytool -importkeystore -srckeystore {path} -destkeystore store.p12 -deststoretype PKCS12"
        ));
    }
}

fn extract_jaas_field(jaas: &str, field: &str) -> Option<String> {
    let pattern = format!(r#"{field}\s*=\s*"([^"]*)""#);
    let re = Regex::new(&pattern).ok()?;
    re.captures(jaas).map(|c| c[1].to_string())
}

fn guess_env(name: &str) -> EnvironmentTag {
    let lower = name.to_ascii_lowercase();
    if lower.contains("prod") {
        EnvironmentTag::Prod
    } else if lower.contains("stag") || lower.contains("uat") {
        EnvironmentTag::Staging
    } else if lower.contains("dev") {
        EnvironmentTag::Dev
    } else {
        EnvironmentTag::Local
    }
}

fn normalize_serde_name(name: &str) -> String {
    match name.to_ascii_lowercase().as_str() {
        "string" => "string".to_string(),
        "json" => "json".to_string(),
        "int32" => "int32".to_string(),
        "int64" => "int64".to_string(),
        "uuidbinary" | "uuid" => "uuid".to_string(),
        "schemaregistry" => "schema_registry".to_string(),
        _ => "auto".to_string(),
    }
}

fn yaml_scalar_to_string(v: &serde_yml::Value) -> String {
    match v {
        serde_yml::Value::String(s) => s.clone(),
        serde_yml::Value::Number(n) => n.to_string(),
        serde_yml::Value::Bool(b) => b.to_string(),
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn imports_kafbat_yaml_with_jaas_and_jks_warning() {
        let yaml = r#"
kafka:
  clusters:
    - name: prod-payments
      bootstrapServers: broker1:9093,broker2:9093
      schemaRegistry: https://sr.internal:8081
      schemaRegistryAuth:
        username: sr-user
        password: sr-secret
      properties:
        security.protocol: SASL_SSL
        sasl.mechanism: SCRAM-SHA-512
        sasl.jaas.config: 'org.apache.kafka.common.security.scram.ScramLoginModule required username="alice" password="alice-pw";'
        ssl.truststore.location: /etc/kafka/truststore.jks
"#;
        let imported = import_from_kafbat_yaml(yaml).unwrap();
        assert_eq!(imported.len(), 1);
        let res = &imported[0];
        assert_eq!(res.profile.name, "prod-payments");
        assert!(res.profile.read_only);
        assert_eq!(res.profile.environment, EnvironmentTag::Prod);
        let sasl = res.profile.sasl.as_ref().unwrap();
        assert_eq!(sasl.mechanism, SaslMechanism::ScramSha512);
        assert_eq!(sasl.username.as_deref(), Some("alice"));
        assert!(sasl.password_secret_ref.is_some());
        assert_eq!(
            res.extracted_secrets
                .get(sasl.password_secret_ref.as_ref().unwrap())
                .map(String::as_str),
            Some("alice-pw")
        );
        assert!(res.warnings.iter().any(|w| w.contains("JKS")));
    }

    #[test]
    fn imports_client_properties() {
        let props = r#"
# Kafka CLI properties
bootstrap.servers=localhost:9094
security.protocol=SASL_PLAINTEXT
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username="dev" password="secret";
"#;
        let res = import_from_client_properties("dev-cli", props).unwrap();
        assert_eq!(res.profile.bootstrap_servers, "localhost:9094");
        assert_eq!(
            res.profile.security_protocol,
            SecurityProtocol::SaslPlaintext
        );
        assert_eq!(res.profile.sasl.unwrap().username.as_deref(), Some("dev"));
    }
}
