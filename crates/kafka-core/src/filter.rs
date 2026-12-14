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
    /// Borrowed `(header key, header value as text)` pairs.
    pub headers: &'a [(&'a str, &'a str)],
}

/// The `record.*` fields a CEL expression may read. Only these are built per message, so a
/// filter such as `record.offset > 10` never parses the key/value JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CelFields {
    key: bool,
    value: bool,
    key_text: bool,
    value_text: bool,
    headers: bool,
}

impl CelFields {
    const ALL: Self = Self {
        key: true,
        value: true,
        key_text: true,
        value_text: true,
        headers: true,
    };

    const NONE: Self = Self {
        key: false,
        value: false,
        key_text: false,
        value_text: false,
        headers: false,
    };

    /// Conservative token scan of the expression source. Every identifier-like word counts,
    /// including words inside string literals (so `record["value"]` is seen). If `record` is
    /// used other than as `record.<field>` or `record["<field>"]` (e.g. passed whole to a
    /// function or macro), every field is built.
    fn scan(expr: &str) -> Self {
        let bytes = expr.as_bytes();
        let mut fields = Self::NONE;
        let mut i = 0;
        while i < bytes.len() {
            let c = bytes[i];
            if !(c.is_ascii_alphabetic() || c == b'_') {
                i += 1;
                continue;
            }
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            match &expr[start..i] {
                "key" => fields.key = true,
                "value" => fields.value = true,
                "keyAsText" => fields.key_text = true,
                "valueAsText" => fields.value_text = true,
                "headers" => fields.headers = true,
                "record" if !is_field_access(&bytes[i..]) => return Self::ALL,
                _ => {}
            }
        }
        fields
    }
}

/// `true` when `rest` (the text right after `record`) starts with `.` or `[` + a string literal.
fn is_field_access(rest: &[u8]) -> bool {
    let mut it = rest.iter().copied().skip_while(u8::is_ascii_whitespace);
    match it.next() {
        Some(b'.') => true,
        Some(b'[') => matches!(
            it.find(|c| !c.is_ascii_whitespace()),
            Some(b'"') | Some(b'\'')
        ),
        _ => false,
    }
}

pub enum SubstringMatcher {
    /// Plain `str::contains` on each needle (original + JSON `\uXXXX`-escaped variants).
    CaseSensitive(Vec<String>),
    /// One case-insensitive regex over the escaped needles, compiled once, so haystacks are
    /// never lowercased (copied) per message.
    CaseInsensitive(Regex),
}

impl SubstringMatcher {
    fn is_match(&self, haystack: &str) -> bool {
        match self {
            Self::CaseSensitive(needles) => needles.iter().any(|n| haystack.contains(n.as_str())),
            Self::CaseInsensitive(re) => re.is_match(haystack),
        }
    }
}

pub enum CompiledFilter {
    None,
    Substring {
        matcher: SubstringMatcher,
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
        fields: CelFields,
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
                let mut needles = vec![expr.to_string()];
                for escaped in [
                    json_escape_non_ascii(expr, false),
                    json_escape_non_ascii(expr, true),
                ] {
                    if !needles.contains(&escaped) {
                        needles.push(escaped);
                    }
                }
                let matcher = if spec.case_sensitive {
                    SubstringMatcher::CaseSensitive(needles)
                } else {
                    let alternation = needles
                        .iter()
                        .map(|n| regex::escape(n))
                        .collect::<Vec<_>>()
                        .join("|");
                    let re = Regex::new(&format!("(?i:{alternation})"))
                        .map_err(|e| KafkaUiError::Filter(e.to_string()))?;
                    SubstringMatcher::CaseInsensitive(re)
                };
                Ok(Self::Substring {
                    matcher,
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
                let fields = CelFields::scan(expr);
                Ok(Self::Cel { program, fields })
            }
        }
    }

    /// `true` when every record matches (no filter configured).
    pub fn is_noop(&self) -> bool {
        matches!(self, Self::None)
    }

    /// Whether `matches` reads `FilterRecord::headers` (callers can skip building them).
    pub fn uses_headers(&self) -> bool {
        match self {
            Self::None => false,
            Self::Substring { search_headers, .. } | Self::Regex { search_headers, .. } => {
                *search_headers
            }
            Self::Cel { fields, .. } => fields.headers,
        }
    }

    pub fn matches(&self, record: &FilterRecord<'_>) -> Result<bool> {
        match self {
            Self::None => Ok(true),
            Self::Substring {
                matcher,
                search_key,
                search_value,
                search_headers,
            } => {
                let check = |haystack: &str| matcher.is_match(haystack);
                if *search_key && record.key_text.is_some_and(check) {
                    return Ok(true);
                }
                if *search_value && record.value_text.is_some_and(check) {
                    return Ok(true);
                }
                if *search_headers && record.headers.iter().any(|&(k, v)| check(k) || check(v)) {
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
                        .any(|&(k, v)| regex.is_match(k) || regex.is_match(v))
                {
                    return Ok(true);
                }
                Ok(false)
            }
            Self::Cel { program, fields } => evaluate_cel(program, *fields, record),
        }
    }
}

type CelKey = cel_interpreter::objects::Key;

fn cel_key(name: &str) -> CelKey {
    CelKey::String(Arc::new(name.to_string()))
}

/// Evaluate CEL expression with message record variables:
/// `record.key`, `record.value` (parsed JSON if valid else string),
/// `record.keyAsText`, `record.valueAsText`, `record.headers`,
/// `record.partition`, `record.offset`, `record.timestampMs`.
/// Only the fields the expression references (see [`CelFields`]) are built.
fn evaluate_cel(program: &Program, fields: CelFields, record: &FilterRecord<'_>) -> Result<bool> {
    let mut rec_map: HashMap<CelKey, CelValue> = HashMap::with_capacity(8);

    if fields.key {
        let key_dyn = record
            .key_text
            .map(parse_json_or_string_to_cel)
            .unwrap_or(CelValue::Null);
        rec_map.insert(cel_key("key"), key_dyn);
    }
    if fields.value {
        let val_dyn = record
            .value_text
            .map(parse_json_or_string_to_cel)
            .unwrap_or(CelValue::Null);
        rec_map.insert(cel_key("value"), val_dyn);
    }
    if fields.key_text {
        let key_text = record.key_text.unwrap_or("");
        rec_map.insert(
            cel_key("keyAsText"),
            CelValue::String(Arc::new(key_text.to_string())),
        );
    }
    if fields.value_text {
        let val_text = record.value_text.unwrap_or("");
        rec_map.insert(
            cel_key("valueAsText"),
            CelValue::String(Arc::new(val_text.to_string())),
        );
    }
    if fields.headers {
        let headers_map: HashMap<CelKey, CelValue> = record
            .headers
            .iter()
            .map(|&(k, v)| (cel_key(k), CelValue::String(Arc::new(v.to_string()))))
            .collect();
        rec_map.insert(
            cel_key("headers"),
            CelValue::Map(cel_interpreter::objects::Map {
                map: Arc::new(headers_map),
            }),
        );
    }
    let partition = i64::from(record.partition);
    rec_map.insert(cel_key("partition"), CelValue::Int(partition));
    rec_map.insert(cel_key("offset"), CelValue::Int(record.offset));
    rec_map.insert(cel_key("timestampMs"), CelValue::Int(record.timestamp_ms));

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

/// Convert non-ASCII characters to `\uXXXX` JSON escapes for substring matching.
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
            let headers: Vec<(&str, &str)> = sample_headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let rec = FilterRecord {
                partition: 0,
                offset: 0,
                timestamp_ms: chrono::Utc::now().timestamp_millis(),
                key_text: sample_key,
                value_text: sample_value,
                headers: &headers,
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
        let headers = vec![("region", "ap-southeast-1")];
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

    #[test]
    fn cel_fields_scan_is_conservative() {
        assert_eq!(CelFields::scan("record.offset > 10"), CelFields::NONE);
        let f = CelFields::scan(r#"record["value"].a == 1 && record.headers["x"] == "y""#);
        assert!(f.value && f.headers && !f.key && !f.key_text && !f.value_text);
        assert_eq!(CelFields::scan("size(record) > 0"), CelFields::ALL);
    }

    #[test]
    fn substring_case_insensitive_matches_without_lowercasing_haystack() {
        let mut spec = MessageFilterSpec {
            mode: FilterMode::Substring,
            expression: "Failed".to_string(),
            case_sensitive: false,
            search_key: true,
            search_value: true,
            search_headers: true,
        };
        let rec = FilterRecord {
            partition: 0,
            offset: 1,
            timestamp_ms: 0,
            key_text: None,
            value_text: Some(r#"{"status":"FAILED (a+b)"}"#),
            headers: &[],
        };
        assert!(CompiledFilter::compile(&spec)
            .unwrap()
            .matches(&rec)
            .unwrap());
        spec.case_sensitive = true;
        assert!(!CompiledFilter::compile(&spec)
            .unwrap()
            .matches(&rec)
            .unwrap());
        spec.expression = "(a+b)".to_string();
        spec.case_sensitive = false;
        assert!(CompiledFilter::compile(&spec)
            .unwrap()
            .matches(&rec)
            .unwrap());
    }
}
