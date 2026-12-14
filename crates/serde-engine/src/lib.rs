pub mod avro;
pub mod builtin;
mod cache;
pub mod json_schema;
pub mod protobuf;
pub mod wasm;

use std::collections::HashMap;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SerdeError {
    #[error("Invalid binary length: expected {expected}, got {actual}")]
    InvalidLength { expected: usize, actual: usize },
    #[error("Invalid UTF-8 payload: {0}")]
    InvalidUtf8(#[from] std::string::FromUtf8Error),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("Base64 error: {0}")]
    Base64(#[from] base64::DecodeError),
    #[error("Hex error: {0}")]
    Hex(#[from] hex::FromHexError),
    #[error("MessagePack error: {0}")]
    MsgPack(String),
    #[error("Avro error: {0}")]
    Avro(String),
    #[error("Protobuf error: {0}")]
    Protobuf(String),
    #[error("JSON Schema error: {0}")]
    JsonSchema(String),
    #[error("Schema not found for ID {0}")]
    SchemaNotFound(u32),
    #[error("WASM plugin error: {0}")]
    Wasm(String),
    #[error("Decode error: {0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, SerdeError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PayloadFormat {
    Json,
    Text,
    Binary,
    Null,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetPart {
    Key,
    Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecodedPayload {
    pub value: Option<String>,
    pub format: PayloadFormat,
    pub serde_used: String,
    pub schema_id: Option<u32>,
    pub warning: Option<String>,
}

/// Optional callback/resolver to fetch Schema Registry schemas by ID during decoding.
#[derive(Debug, Clone)]
pub struct ResolvedSchema {
    pub id: u32,
    pub schema_type: SchemaKind,
    pub raw_schema: String,
    /// `(reference name, schema source)` pairs, transitive, ordered dependencies-first.
    pub references: Vec<(String, String)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SchemaKind {
    Avro,
    Protobuf,
    Json,
}

pub trait SchemaResolver: Send + Sync {
    fn resolve_by_id(&self, id: u32) -> Option<ResolvedSchema>;
}

#[derive(Default)]
pub struct InMemorySchemaResolver {
    schemas: parking_lot::RwLock<HashMap<u32, ResolvedSchema>>,
}

impl InMemorySchemaResolver {
    pub fn insert(&self, schema: ResolvedSchema) {
        self.schemas.write().insert(schema.id, schema);
    }
}

impl SchemaResolver for InMemorySchemaResolver {
    fn resolve_by_id(&self, id: u32) -> Option<ResolvedSchema> {
        self.schemas.read().get(&id).cloned()
    }
}

/// Confluent wire format header: Magic byte 0x00 + 4-byte big-endian Schema ID.
pub fn parse_confluent_wire_header(bytes: &[u8]) -> Option<(u32, &[u8])> {
    if bytes.len() >= 5 && bytes[0] == 0x00 {
        let id = u32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
        if id > 0 {
            return Some((id, &bytes[5..]));
        }
    }
    None
}

pub fn encode_confluent_wire_header(schema_id: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(0x00);
    out.extend_from_slice(&schema_id.to_be_bytes());
    out.extend_from_slice(payload);
    out
}

pub struct SerdeContext<'a> {
    pub topic: &'a str,
    pub part: TargetPart,
    pub schema_resolver: Option<&'a dyn SchemaResolver>,
    pub protobuf_local: Option<&'a protobuf::ProtobufFileRegistry>,
    pub wasm_plugins: Option<&'a wasm::WasmSerdeRegistry>,
    pub uuid_msb_first: bool,
}

impl<'a> SerdeContext<'a> {
    pub fn simple(topic: &'a str, part: TargetPart) -> Self {
        Self {
            topic,
            part,
            schema_resolver: None,
            protobuf_local: None,
            wasm_plugins: None,
            uuid_msb_first: true,
        }
    }
}

/// Lists all built-in SerDe names available in the UI dropdown.
pub fn available_serdes() -> Vec<&'static str> {
    vec![
        "auto",
        "string",
        "json",
        "int32",
        "int64",
        "uint32",
        "uint64",
        "uuid",
        "hex",
        "base64",
        "msgpack",
        "protobuf_raw",
        "schema_registry",
        "avro_embedded",
        "protobuf_file",
        "consumer_offsets",
        "mm2",
    ]
}

/// Detect topic-bound internal SerDe (like `__consumer_offsets` or MirrorMaker 2 topics).
pub fn topic_bound_serde(topic: &str) -> Option<&'static str> {
    if topic == "__consumer_offsets" {
        return Some("consumer_offsets");
    }
    if builtin::mm2::is_mm2_topic(topic) {
        return Some("mm2");
    }
    None
}

/// Primary decode entry point with automatic fallback to String on error so messages are never lost.
pub fn decode_bytes(
    serde_name: &str,
    raw: Option<&[u8]>,
    ctx: &SerdeContext<'_>,
) -> DecodedPayload {
    let Some(bytes) = raw else {
        return DecodedPayload {
            value: None,
            format: PayloadFormat::Null,
            serde_used: serde_name.to_string(),
            schema_id: None,
            warning: None,
        };
    };

    let effective_serde = if serde_name == "auto" {
        topic_bound_serde(ctx.topic).unwrap_or("auto")
    } else {
        serde_name
    };

    match decode_strict(effective_serde, bytes, ctx) {
        Ok(decoded) => decoded,
        Err(err) => {
            // Fallback = String (lossy UTF-8) with explicit warning
            let fallback = String::from_utf8_lossy(bytes).into_owned();
            DecodedPayload {
                value: Some(fallback),
                format: PayloadFormat::Text,
                serde_used: "string (fallback)".to_string(),
                schema_id: parse_confluent_wire_header(bytes).map(|(id, _)| id),
                warning: Some(format!(
                    "SerDe '{effective_serde}' failed: {err}. Showing UTF-8 fallback."
                )),
            }
        }
    }
}

pub fn decode_strict(
    serde_name: &str,
    bytes: &[u8],
    ctx: &SerdeContext<'_>,
) -> Result<DecodedPayload> {
    match serde_name {
        "auto" => decode_auto(bytes, ctx),
        "string" | "utf8" => Ok(DecodedPayload {
            value: Some(String::from_utf8_lossy(bytes).into_owned()),
            format: PayloadFormat::Text,
            serde_used: "string".to_string(),
            schema_id: None,
            warning: None,
        }),
        "json" => builtin::decode_json(bytes),
        "int32" => builtin::decode_int32(bytes),
        "int64" => builtin::decode_int64(bytes),
        "uint32" => builtin::decode_uint32(bytes),
        "uint64" => builtin::decode_uint64(bytes),
        "uuid" | "uuid_binary" => builtin::decode_uuid(bytes, ctx.uuid_msb_first),
        "hex" => Ok(builtin::decode_hex(bytes)),
        "base64" => Ok(builtin::decode_base64(bytes)),
        "msgpack" => builtin::decode_msgpack(bytes),
        "protobuf_raw" => builtin::protobuf_raw::decode_protobuf_raw(bytes),
        "consumer_offsets" => builtin::consumer_offsets::decode_consumer_offsets(bytes, ctx.part),
        "mm2" => builtin::mm2::decode_mm2(ctx.topic, bytes, ctx.part),
        "avro_embedded" => avro::decode_avro_embedded(bytes),
        "protobuf_file" => {
            let reg = ctx.protobuf_local.ok_or_else(|| {
                SerdeError::Protobuf("No local .proto directory configured".to_string())
            })?;
            reg.decode_for_topic(ctx.topic, ctx.part, bytes)
        }
        "schema_registry" => decode_schema_registry(bytes, ctx),
        custom if custom.starts_with("wasm:") => {
            let plugin_name = custom.trim_start_matches("wasm:");
            let reg = ctx
                .wasm_plugins
                .ok_or_else(|| SerdeError::Wasm("No WASM plugin registry available".to_string()))?;
            reg.deserialize(plugin_name, ctx.topic, bytes)
        }
        other => Err(SerdeError::Other(format!("Unknown SerDe '{other}'"))),
    }
}

fn decode_auto(bytes: &[u8], ctx: &SerdeContext<'_>) -> Result<DecodedPayload> {
    // 1. Confluent Magic Byte detection
    if let Some((schema_id, _)) = parse_confluent_wire_header(bytes) {
        if ctx.schema_resolver.is_some() {
            if let Ok(decoded) = decode_schema_registry(bytes, ctx) {
                return Ok(decoded);
            }
        } else {
            // Hint user about Confluent wire format
            let preview = builtin::decode_hex(bytes);
            return Ok(DecodedPayload {
                schema_id: Some(schema_id),
                serde_used: "hex".to_string(),
                warning: Some(format!(
                    "Detected Confluent Wire Format (Schema ID {schema_id}). Configure Schema Registry to decode."
                )),
                ..preview
            });
        }
    }

    // 2. Avro OCF magic header ("Obj\x01")
    if bytes.starts_with(b"Obj\x01") {
        if let Ok(decoded) = avro::decode_avro_embedded(bytes) {
            return Ok(decoded);
        }
    }

    // 3. Valid JSON
    if let Ok(decoded) = builtin::decode_json(bytes) {
        return Ok(decoded);
    }

    // 4. Valid UTF-8 String (without excessive control bytes)
    if let Ok(s) = std::str::from_utf8(bytes) {
        let non_printable = s
            .chars()
            .filter(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
            .count();
        if non_printable == 0 {
            return Ok(DecodedPayload {
                value: Some(s.to_string()),
                format: PayloadFormat::Text,
                serde_used: "string".to_string(),
                schema_id: None,
                warning: None,
            });
        }
    }

    // 5. Fallback to Hex
    Ok(builtin::decode_hex(bytes))
}

fn decode_schema_registry(bytes: &[u8], ctx: &SerdeContext<'_>) -> Result<DecodedPayload> {
    let (schema_id, payload) = parse_confluent_wire_header(bytes).ok_or_else(|| {
        SerdeError::Other("Payload does not start with Confluent wire magic byte 0x00".to_string())
    })?;
    let resolver = ctx
        .schema_resolver
        .ok_or(SerdeError::SchemaNotFound(schema_id))?;
    let schema = resolver
        .resolve_by_id(schema_id)
        .ok_or(SerdeError::SchemaNotFound(schema_id))?;

    match schema.schema_type {
        SchemaKind::Avro => avro::decode_confluent_avro_with_refs(
            schema_id,
            &schema.raw_schema,
            &schema.references,
            payload,
        ),
        SchemaKind::Json => {
            let mut decoded = builtin::decode_json(payload)?;
            decoded.serde_used = "schema_registry (json)".to_string();
            decoded.schema_id = Some(schema_id);
            Ok(decoded)
        }
        SchemaKind::Protobuf => protobuf::decode_confluent_protobuf(
            schema_id,
            &schema.raw_schema,
            &schema.references,
            payload,
        ),
    }
}

/// Encode string input into raw Kafka bytes using the selected SerDe.
pub fn encode_string(
    serde_name: &str,
    input: Option<&str>,
    ctx: &SerdeContext<'_>,
) -> Result<Option<Vec<u8>>> {
    let Some(text) = input else {
        return Ok(None);
    };
    let bytes = match serde_name {
        "auto" | "string" | "utf8" => text.as_bytes().to_vec(),
        "json" => {
            // Validate JSON while preserving exact 64-bit integer precision
            let _: serde_json::Value = serde_json::from_str(text)?;
            text.as_bytes().to_vec()
        }
        "int32" => builtin::encode_int32(text)?,
        "int64" => builtin::encode_int64(text)?,
        "uint32" => builtin::encode_uint32(text)?,
        "uint64" => builtin::encode_uint64(text)?,
        "uuid" | "uuid_binary" => builtin::encode_uuid(text, ctx.uuid_msb_first)?,
        "hex" => builtin::encode_hex(text)?,
        "base64" => builtin::encode_base64(text)?,
        "msgpack" => builtin::encode_msgpack(text)?,
        custom if custom.starts_with("wasm:") => {
            let plugin_name = custom.trim_start_matches("wasm:");
            let reg = ctx
                .wasm_plugins
                .ok_or_else(|| SerdeError::Wasm("No WASM plugin registry available".to_string()))?;
            reg.serialize(plugin_name, ctx.topic, text)?
        }
        other => {
            return Err(SerdeError::Other(format!(
                "Encoding not supported for SerDe '{other}'"
            )))
        }
    };
    Ok(Some(bytes))
}

pub type SharedSchemaResolver = Arc<dyn SchemaResolver>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn auto_detects_json_preserves_64bit_int() {
        let raw = br#"{"id":9007199254740993,"name":"kafka"}"#;
        let ctx = SerdeContext::simple("orders", TargetPart::Value);
        let decoded = decode_bytes("auto", Some(raw), &ctx);
        assert_eq!(decoded.serde_used, "json");
        assert_eq!(decoded.format, PayloadFormat::Json);
        assert!(decoded.value.unwrap().contains("9007199254740993"));
    }

    #[test]
    fn detects_confluent_magic_byte_without_sr() {
        let mut raw = vec![0x00, 0x00, 0x00, 0x00, 0x2A];
        raw.extend_from_slice(b"binary-avro");
        let ctx = SerdeContext::simple("events", TargetPart::Value);
        let decoded = decode_bytes("auto", Some(&raw), &ctx);
        assert_eq!(decoded.schema_id, Some(42));
        assert!(decoded.warning.unwrap().contains("Schema ID 42"));
    }

    #[test]
    fn falls_back_to_string_when_serde_fails() {
        let ctx = SerdeContext::simple("orders", TargetPart::Value);
        let decoded = decode_bytes("int64", Some(b"not-8-bytes"), &ctx);
        assert_eq!(decoded.serde_used, "string (fallback)");
        assert_eq!(decoded.value.as_deref(), Some("not-8-bytes"));
        assert!(decoded.warning.is_some());
    }
}
