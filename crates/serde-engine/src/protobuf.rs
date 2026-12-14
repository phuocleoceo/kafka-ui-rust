use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, MessageDescriptor};
use regex::Regex;
use tempfile::TempDir;

use crate::cache::{schema_key, SchemaCache};
use crate::{
    encode_confluent_wire_header, DecodedPayload, PayloadFormat, Result, SerdeError, TargetPart,
};

/// Decode Confluent Protobuf Wire Format:
/// After 5-byte magic header, payload starts with zigzag-encoded varint message index array.
/// Shortcut: a single `0x00` byte means `[0]` (first top-level message).
pub fn parse_confluent_protobuf_indexes(payload: &[u8]) -> Result<(Vec<usize>, &[u8])> {
    if payload.is_empty() {
        return Err(SerdeError::Protobuf(
            "Empty Confluent Protobuf payload".to_string(),
        ));
    }
    if payload[0] == 0x00 {
        return Ok((vec![0], &payload[1..]));
    }
    let mut pos = 0;
    let count = read_zigzag_varint(payload, &mut pos)?;
    if !(0..=128).contains(&count) {
        return Err(SerdeError::Protobuf(format!(
            "Invalid protobuf message index array length: {count}"
        )));
    }
    let mut indexes = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let idx = read_zigzag_varint(payload, &mut pos)?;
        if idx < 0 {
            return Err(SerdeError::Protobuf(format!(
                "Negative message index: {idx}"
            )));
        }
        indexes.push(idx as usize);
    }
    Ok((indexes, &payload[pos..]))
}

pub fn encode_confluent_protobuf_indexes(indexes: &[usize]) -> Vec<u8> {
    if indexes == [0] || indexes.is_empty() {
        return vec![0x00];
    }
    let mut out = Vec::new();
    write_zigzag_varint(indexes.len() as i64, &mut out);
    for &idx in indexes {
        write_zigzag_varint(idx as i64, &mut out);
    }
    out
}

fn read_zigzag_varint(bytes: &[u8], pos: &mut usize) -> Result<i64> {
    let mut raw: u64 = 0;
    let mut shift = 0;
    while *pos < bytes.len() {
        let b = bytes[*pos];
        *pos += 1;
        raw |= ((b & 0x7f) as u64) << shift;
        if (b & 0x80) == 0 {
            let signed = ((raw >> 1) as i64) ^ -((raw & 1) as i64);
            return Ok(signed);
        }
        shift += 7;
        if shift >= 64 {
            return Err(SerdeError::Protobuf("Zigzag varint overflow".to_string()));
        }
    }
    Err(SerdeError::Protobuf(
        "EOF reading zigzag varint".to_string(),
    ))
}

fn write_zigzag_varint(val: i64, out: &mut Vec<u8>) {
    let mut encoded = ((val << 1) ^ (val >> 63)) as u64;
    loop {
        let mut byte = (encoded & 0x7f) as u8;
        encoded >>= 7;
        if encoded != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if encoded == 0 {
            break;
        }
    }
}

/// Compile `.proto` source (with optional referenced `.proto` files) at runtime using `protox` (no `protoc` required).
pub fn compile_proto_pool(
    main_proto: &str,
    references: &[(String, String)],
) -> Result<DescriptorPool> {
    let tmp = TempDir::new().map_err(|e| SerdeError::Protobuf(e.to_string()))?;
    for (ref_name, ref_src) in references {
        let ref_path = tmp.path().join(ref_name);
        if let Some(parent) = ref_path.parent() {
            fs::create_dir_all(parent).map_err(|e| SerdeError::Protobuf(e.to_string()))?;
        }
        fs::write(&ref_path, ref_src).map_err(|e| SerdeError::Protobuf(e.to_string()))?;
    }
    let main_path = tmp.path().join("__main__.proto");
    fs::write(&main_path, main_proto).map_err(|e| SerdeError::Protobuf(e.to_string()))?;

    let fds = protox::compile([&main_path], [tmp.path()])
        .map_err(|e| SerdeError::Protobuf(e.to_string()))?;
    let encoded = fds.encode_to_vec();
    DescriptorPool::decode(encoded.as_slice()).map_err(|e| SerdeError::Protobuf(e.to_string()))
}

fn proto_pool_cache() -> &'static SchemaCache<Arc<DescriptorPool>> {
    static CACHE: OnceLock<SchemaCache<Arc<DescriptorPool>>> = OnceLock::new();
    CACHE.get_or_init(|| SchemaCache::new(256))
}

/// Like [`compile_proto_pool`], but memoized process-wide by schema id + fingerprint of the
/// schema text and references, so the TempDir + `protox` compile runs once per schema.
pub fn cached_proto_pool(
    schema_id: u32,
    main_proto: &str,
    references: &[(String, String)],
) -> Result<Arc<DescriptorPool>> {
    let key = schema_key(schema_id, main_proto, references);
    let build = || compile_proto_pool(main_proto, references).map(Arc::new);
    proto_pool_cache().get_or_try_insert(key, build)
}

pub fn decode_confluent_protobuf(
    schema_id: u32,
    raw_proto: &str,
    references: &[(String, String)],
    payload: &[u8],
) -> Result<DecodedPayload> {
    let (indexes, msg_bytes) = parse_confluent_protobuf_indexes(payload)?;
    let pool = cached_proto_pool(schema_id, raw_proto, references)?;
    let main_file = pool
        .files()
        .find(|f| f.name() == "__main__.proto")
        .or_else(|| pool.files().next())
        .ok_or_else(|| SerdeError::Protobuf("No proto file descriptor found".to_string()))?;

    let desc = resolve_message_by_indexes(&main_file, &indexes)?;
    let dynamic =
        DynamicMessage::decode(desc, msg_bytes).map_err(|e| SerdeError::Protobuf(e.to_string()))?;
    let json = serde_json::to_string_pretty(&dynamic)?;
    Ok(DecodedPayload {
        value: Some(json),
        format: PayloadFormat::Json,
        serde_used: "schema_registry (protobuf)".to_string(),
        schema_id: Some(schema_id),
        warning: None,
    })
}

pub fn encode_confluent_protobuf(
    schema_id: u32,
    raw_proto: &str,
    references: &[(String, String)],
    message_indexes: &[usize],
    json_payload: &str,
) -> Result<Vec<u8>> {
    let pool = cached_proto_pool(schema_id, raw_proto, references)?;
    let main_file = pool
        .files()
        .find(|f| f.name() == "__main__.proto")
        .or_else(|| pool.files().next())
        .ok_or_else(|| SerdeError::Protobuf("No proto file descriptor found".to_string()))?;
    let desc = resolve_message_by_indexes(&main_file, message_indexes)?;

    let mut de = serde_json::Deserializer::from_str(json_payload);
    let dynamic = DynamicMessage::deserialize(desc, &mut de)
        .map_err(|e| SerdeError::Protobuf(e.to_string()))?;

    let mut body = encode_confluent_protobuf_indexes(message_indexes);
    body.extend_from_slice(&dynamic.encode_to_vec());
    Ok(encode_confluent_wire_header(schema_id, &body))
}

fn resolve_message_by_indexes(
    file: &prost_reflect::FileDescriptor,
    indexes: &[usize],
) -> Result<MessageDescriptor> {
    let first_idx = *indexes.first().unwrap_or(&0);
    let mut current = file
        .messages()
        .nth(first_idx)
        .ok_or_else(|| SerdeError::Protobuf(format!("Message index {first_idx} out of bounds")))?;
    for &sub_idx in indexes.iter().skip(1) {
        let next = current.child_messages().nth(sub_idx).ok_or_else(|| {
            SerdeError::Protobuf(format!("Nested message index {sub_idx} out of bounds"))
        })?;
        current = next;
    }
    Ok(current)
}

/// Local `.proto` directory SerDe (`ProtobufFileSerde`) — compiles `.proto` files without Schema Registry.
pub struct ProtobufFileRegistry {
    pool: DescriptorPool,
    default_value_message: Option<String>,
    default_key_message: Option<String>,
    value_patterns: Vec<(Regex, String)>,
    key_patterns: Vec<(Regex, String)>,
}

impl ProtobufFileRegistry {
    pub fn from_directory(
        dir: &Path,
        default_value_message: Option<String>,
        default_key_message: Option<String>,
        topic_value_map: &BTreeMap<String, String>,
        topic_key_map: &BTreeMap<String, String>,
    ) -> Result<Self> {
        let mut proto_files = Vec::new();
        collect_proto_files(dir, &mut proto_files)?;
        if proto_files.is_empty() {
            return Err(SerdeError::Protobuf(format!(
                "No .proto files found in {}",
                dir.display()
            )));
        }
        let fds = protox::compile(&proto_files, [dir])
            .map_err(|e| SerdeError::Protobuf(e.to_string()))?;
        let pool = DescriptorPool::decode(fds.encode_to_vec().as_slice())
            .map_err(|e| SerdeError::Protobuf(e.to_string()))?;

        let value_patterns = topic_value_map
            .iter()
            .filter_map(|(p, m)| Regex::new(p).ok().map(|r| (r, m.clone())))
            .collect();
        let key_patterns = topic_key_map
            .iter()
            .filter_map(|(p, m)| Regex::new(p).ok().map(|r| (r, m.clone())))
            .collect();

        Ok(Self {
            pool,
            default_value_message,
            default_key_message,
            value_patterns,
            key_patterns,
        })
    }

    pub fn list_message_names(&self) -> Vec<String> {
        self.pool
            .all_messages()
            .map(|m| m.full_name().to_string())
            .collect()
    }

    pub fn decode_for_topic(
        &self,
        topic: &str,
        part: TargetPart,
        bytes: &[u8],
    ) -> Result<DecodedPayload> {
        let msg_name = self.resolve_message_name(topic, part).ok_or_else(|| {
            SerdeError::Protobuf(format!("No protobuf message mapped for topic '{topic}'"))
        })?;
        let desc = self
            .pool
            .get_message_by_name(&msg_name)
            .ok_or_else(|| SerdeError::Protobuf(format!("Message '{msg_name}' not found")))?;

        let dynamic =
            DynamicMessage::decode(desc, bytes).map_err(|e| SerdeError::Protobuf(e.to_string()))?;
        Ok(DecodedPayload {
            value: Some(serde_json::to_string_pretty(&dynamic)?),
            format: PayloadFormat::Json,
            serde_used: format!("protobuf_file ({msg_name})"),
            schema_id: None,
            warning: None,
        })
    }

    fn resolve_message_name(&self, topic: &str, part: TargetPart) -> Option<String> {
        let (patterns, default_name) = match part {
            TargetPart::Key => (&self.key_patterns, &self.default_key_message),
            TargetPart::Value => (&self.value_patterns, &self.default_value_message),
        };
        for (re, name) in patterns {
            if re.is_match(topic) {
                return Some(name.clone());
            }
        }
        default_name.clone()
    }
}

fn collect_proto_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<()> {
    for entry in fs::read_dir(dir).map_err(|e| SerdeError::Protobuf(e.to_string()))? {
        let entry = entry.map_err(|e| SerdeError::Protobuf(e.to_string()))?;
        let path = entry.path();
        if path.is_dir() {
            collect_proto_files(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("proto") {
            out.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confluent_protobuf_indexes_and_roundtrip() {
        let proto = r#"
syntax = "proto3";
package demo;
message User {
  string name = 1;
  int64 age = 2;
}
"#;
        // Shortcut [0] encodes to single 0x00 byte
        assert_eq!(encode_confluent_protobuf_indexes(&[0]), vec![0x00]);
        // Multi-index [1, 2] -> zigzag(2)=4, zigzag(1)=2, zigzag(2)=4
        let multi = encode_confluent_protobuf_indexes(&[1, 2]);
        let (parsed_idx, rest) = parse_confluent_protobuf_indexes(&multi).unwrap();
        assert_eq!(parsed_idx, vec![1, 2]);
        assert!(rest.is_empty());

        let wire = encode_confluent_protobuf(12, proto, &[], &[0], r#"{"name":"Alice","age":30}"#)
            .unwrap();
        assert_eq!(&wire[0..5], &[0x00, 0x00, 0x00, 0x00, 0x0C]);
        assert_eq!(wire[5], 0x00);

        let decoded = decode_confluent_protobuf(12, proto, &[], &wire[5..]).unwrap();
        let val: serde_json::Value = serde_json::from_str(&decoded.value.unwrap()).unwrap();
        assert_eq!(val["name"], "Alice");
    }
}
