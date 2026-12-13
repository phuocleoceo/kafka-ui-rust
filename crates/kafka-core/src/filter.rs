use std::collections::HashMap;
use std::sync::Arc;

use cel_interpreter::{Context, Program, Value as CelValue};
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::error::{KafkaUiError, Result};

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum FilterMode {
    #[default]
    None,
    Substring,
    Regex,
    Cel,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MessageFilterSpec {
    pub mode: FilterMode,
    pub expression: String,
    #[serde(default)]
    pub case_sensitive: bool,
    #[serde(default = "default_true")]
    pub search_key: bool,
    #[serde(default = "default_true")]
    pub search_value: bool,
    #[serde(default = "default_true")]
    pub search_headers: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone)]
pub struct FilterRecord<'a> {
    pub partition: i32,
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key_text: Option<&'a str>,
    pub value_text: Option<&'a str>,
    pub headers: &'a [(String, String)],
}

pub enum CompiledFilter {
    None,
    Substring {
        raw: String,
        escaped_lower: String,
        escaped_upper: String,
        case_sensitive: bool,
        search_key: bool,
        search_value: bool,
        search_headers: bool,
    },
    Regex {
        regex: Regex,
        search_key: bool,
        search_value: bool,
        search_headers: bool,
    },
    Cel {
        program: Program,
    },
}

impl CompiledFilter {
    pub fn compile(spec: &MessageFilterSpec) -> Result<Self> {
        let expr = spec.expression.trim();
        if expr.is_empty() || matches!(spec.mode, FilterMode::None) {
            return Ok(Self::None);
        }

        match spec.mode {
            FilterMode::None => Ok(Self::None),
            FilterMode::Substring => {
                // Match both original Unicode string AND JSON-escaped `\uXXXX` (lowercase & uppercase)
                // Critical for Vietnamese / non-ASCII payloads escaped by Java/Python JSON producers.
                let escaped_lower = json_escape_non_ascii(expr, false);
                let escaped_upper = json_escape_non_ascii(expr, true);
                let raw = if spec.case_sensitive {
                    expr.to_string()
                } else {
                    expr.to_lowercase()
                };
                Ok(Self::Substring {
                    raw,
                    escaped_lower: if spec.case_sensitive {
                        escaped_lower
                    } else {
                        escaped_lower.to_lowercase()
                    },
                    escaped_upper: if spec.case_sensitive {
                        escaped_upper
                    } else {
                        escaped_upper.to_lowercase()
                    },
                    case_sensitive: spec.case_sensitive,
                    search_key: spec.search_key,
                    search_value: spec.search_value,
                    search_headers: spec.search_headers,
                })
            }
            FilterMode::Regex => {
                let pat = if spec.case_sensitive {
                    expr.to_string()
                } else {
                    format!("(?i){expr}")
                };
                let regex = Regex::new(&pat).map_err(|e| KafkaUiError::Filter(e.to_string()))?;
                Ok(Self::Regex {
                    regex,
                    search_key: spec.search_key,
                    search_value: spec.search_value,
                    search_headers: spec.search_headers,
                })
            }
            FilterMode::Cel => {
                let program = Program::compile(expr)
                    .map_err(|e| KafkaUiError::Filter(format!("CEL syntax error: {e}")))?;
                Ok(Self::Cel { program })
            }
        }
    }

    pub fn matches(&self, record: &FilterRecord<'_>) -> Result<bool> {
        match self {
            Self::None => Ok(true),
            Self::Substring {
                raw,
                escaped_lower,
                escaped_upper,
                case_sensitive,
                search_key,
                search_value,
                search_headers,
            } => {
                let check = |haystack: &str| -> bool {
                    if *case_sensitive {
                        haystack.contains(raw.as_str())
                            || haystack.contains(escaped_lower.as_str())
                            || haystack.contains(escaped_upper.as_str())
                    } else {
                        let lower = haystack.to_lowercase();
                        lower.contains(raw.as_str())
                            || lower.contains(escaped_lower.as_str())
                            || lower.contains(escaped_upper.as_str())
                    }
                };

                if *search_key && record.key_text.is_some_and(check) {
                    return Ok(true);
                }
                if *search_value && record.value_text.is_some_and(check) {
                    return Ok(true);
                }
                if *search_headers && record.headers.iter().any(|(k, v)| check(k) || check(v)) {
                    return Ok(true);
                }
                Ok(false)
            }
            Self::Regex {
                regex,
                search_key,
                search_value,
                search_headers,
            } => {
                if *search_key && record.key_text.is_some_and(|s| regex.is_match(s)) {
                    return Ok(true);
                }
                if *search_value && record.value_text.is_some_and(|s| regex.is_match(s)) {
                    return Ok(true);
                }
                if *search_headers
                    && record
                        .headers
                        .iter()
                        .any(|(k, v)| regex.is_match(k) || regex.is_match(v))
                {
                    return Ok(true);
                }
                Ok(false)
            }
            Self::Cel { program } => evaluate_cel(program, record),
        }
    }
}

/// Evaluate CEL expression with exact Kafbat `MessageFilters` variables:
/// `record.key`, `record.value` (parsed JSON if valid else string),
/// `record.keyAsText`, `record.valueAsText`, `record.headers`,
/// `record.partition`, `record.offset`, `record.timestampMs`.
fn evaluate_cel(program: &Program, record: &FilterRecord<'_>) -> Result<bool> {
    let mut rec_map: HashMap<cel_interpreter::objects::Key, CelValue> = HashMap::new();

    let key_text = record.key_text.unwrap_or("");
    let val_text = record.value_text.unwrap_or("");

    let key_dyn = record
        .key_text
        .map(parse_json_or_string_to_cel)
        .unwrap_or(CelValue::Null);
    let val_dyn = record
        .value_text
        .map(parse_json_or_string_to_cel)
        .unwrap_or(CelValue::Null);

    let mut headers_map: HashMap<cel_interpreter::objects::Key, CelValue> = HashMap::new();
    for (k, v) in record.headers {
        headers_map.insert(
            cel_interpreter::objects::Key::String(Arc::new(k.clone())),
            CelValue::String(Arc::new(v.clone())),
        );
    }

    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("key".to_string())),
        key_dyn,
    );
    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("value".to_string())),
        val_dyn,
    );
    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("keyAsText".to_string())),
        CelValue::String(Arc::new(key_text.to_string())),
    );
    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("valueAsText".to_string())),
        CelValue::String(Arc::new(val_text.to_string())),
    );
    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("headers".to_string())),
        CelValue::Map(cel_interpreter::objects::Map {
            map: Arc::new(headers_map),
        }),
    );
    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("partition".to_string())),
        CelValue::Int(record.partition as i64),
    );
    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("offset".to_string())),
        CelValue::Int(record.offset),
    );
    rec_map.insert(
        cel_interpreter::objects::Key::String(Arc::new("timestampMs".to_string())),
        CelValue::Int(record.timestamp_ms),
    );

    let mut ctx = Context::default();
    ctx.add_variable_from_value(
        "record",
        CelValue::Map(cel_interpreter::objects::Map {
            map: Arc::new(rec_map),
        }),
    );

    let result = program
        .execute(&ctx)
        .map_err(|e| KafkaUiError::Filter(format!("CEL runtime error: {e}")))?;

    match result {
        CelValue::Bool(b) => Ok(b),
        other => Err(KafkaUiError::Filter(format!(
            "CEL filter must return boolean, got {other:?}"
        ))),
    }
}

fn parse_json_or_string_to_cel(s: &str) -> CelValue {
    if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(s) {
        json_to_cel(&json_val)
    } else {
        CelValue::String(Arc::new(s.to_string()))
    }
}

fn json_to_cel(v: &serde_json::Value) -> CelValue {
    match v {
        serde_json::Value::Null => CelValue::Null,
        serde_json::Value::Bool(b) => CelValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                CelValue::Int(i)
            } else if let Some(u) = n.as_u64() {
                CelValue::UInt(u)
            } else if let Some(f) = n.as_f64() {
                CelValue::Float(f)
            } else {
                CelValue::String(Arc::new(n.to_string()))
            }
        }
        serde_json::Value::String(s) => CelValue::String(Arc::new(s.clone())),
        serde_json::Value::Array(arr) => {
            CelValue::List(Arc::new(arr.iter().map(json_to_cel).collect()))
        }
        serde_json::Value::Object(map) => {
            let mut m = HashMap::new();
            for (k, val) in map {
                m.insert(
                    cel_interpreter::objects::Key::String(Arc::new(k.clone())),
                    json_to_cel(val),
                );
            }
            CelValue::Map(cel_interpreter::objects::Map { map: Arc::new(m) })
        }
    }
}

/// Convert non-ASCII characters to `\uXXXX` JSON escapes (matching Kafbat `containsStringFilter`).
fn json_escape_non_ascii(input: &str, uppercase: bool) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if ch.is_ascii() {
            out.push(ch);
        } else {
            let mut buf = [0u16; 2];
            for code_unit in ch.encode_utf16(&mut buf) {
                if uppercase {
                    out.push_str(&format!("\\u{code_unit:04X}"));
                } else {
                    out.push_str(&format!("\\u{code_unit:04x}"));
                }
            }
        }
    }
    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TestFilterResult {
    pub valid: bool,
    pub matched: Option<bool>,
    pub error: Option<String>,
}

pub fn test_filter_on_sample(
    spec: &MessageFilterSpec,
    sample_key: Option<&str>,
    sample_value: Option<&str>,
    sample_headers: &[(String, String)],
) -> TestFilterResult {
    match CompiledFilter::compile(spec) {
        Err(e) => TestFilterResult {
            valid: false,
            matched: None,
            error: Some(e.to_string()),
        },
        Ok(compiled) => {
            let rec = FilterRecord {
                partition: 0,
                offset: 0,
                timestamp_ms: chrono::Utc::now().timestamp_millis(),
                key_text: sample_key,
                value_text: sample_value,
                headers: sample_headers,
            };
            match compiled.matches(&rec) {
                Ok(m) => TestFilterResult {
                    valid: true,
                    matched: Some(m),
                    error: None,
                },
                Err(e) => TestFilterResult {
                    valid: true,
                    matched: None,
                    error: Some(e.to_string()),
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn substring_matches_vietnamese_json_escaped_unicode() {
        let spec = MessageFilterSpec {
            mode: FilterMode::Substring,
            expression: "café".to_string(),
            case_sensitive: false,
            search_key: true,
            search_value: true,
            search_headers: true,
        };
        let compiled = CompiledFilter::compile(&spec).unwrap();
        let rec = FilterRecord {
            partition: 0,
            offset: 1,
            timestamp_ms: 1700000000000,
            key_text: None,
            value_text: Some(r#"{"drink": "caf\u00e9"}"#),
            headers: &[],
        };
        assert!(compiled.matches(&rec).unwrap());
    }

    #[test]
    fn cel_smart_filter_matches_json_and_headers() {
        let spec = MessageFilterSpec {
            mode: FilterMode::Cel,
            expression: r#"record.value.status == "FAILED" && record.headers["region"] == "ap-southeast-1" && record.offset >= 10"#.to_string(),
            ..Default::default()
        };
        let compiled = CompiledFilter::compile(&spec).unwrap();
        let headers = vec![("region".to_string(), "ap-southeast-1".to_string())];
        let rec = FilterRecord {
            partition: 2,
            offset: 42,
            timestamp_ms: 1700000000000,
            key_text: Some("order-1"),
            value_text: Some(r#"{"status":"FAILED","amount":500}"#),
            headers: &headers,
        };
        assert!(compiled.matches(&rec).unwrap());
    }

    #[test]
    fn cel_non_boolean_expression_returns_error() {
        let spec = MessageFilterSpec {
            mode: FilterMode::Cel,
            expression: "record.offset + 1".to_string(),
            ..Default::default()
        };
        let compiled = CompiledFilter::compile(&spec).unwrap();
        let rec = FilterRecord {
            partition: 0,
            offset: 1,
            timestamp_ms: 0,
            key_text: None,
            value_text: None,
            headers: &[],
        };
        assert!(compiled.matches(&rec).is_err());
    }
}
