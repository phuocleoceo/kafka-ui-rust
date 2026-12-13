pub mod consumer_offsets;
pub mod mm2;
pub mod protobuf_raw;

use base64::Engine;
use byteorder::{BigEndian, ByteOrder};
use uuid::Uuid;

use crate::{DecodedPayload, PayloadFormat, Result, SerdeError};

/// Decode JSON while preserving arbitrary-precision 64-bit numbers (enabled via `serde_json` feature).
pub fn decode_json(bytes: &[u8]) -> Result<DecodedPayload> {
    let s = std::str::from_utf8(bytes)
        .map_err(|e| SerdeError::Other(format!("Invalid UTF-8 for JSON: {e}")))?;
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(SerdeError::Other("Empty JSON payload".to_string()));
    }
    let val: serde_json::Value = serde_json::from_str(trimmed)?;
    // Only treat objects, arrays, booleans, numbers as JSON in auto-mode, or any valid JSON when explicit
    let pretty = serde_json::to_string_pretty(&val)?;
    Ok(DecodedPayload {
        value: Some(pretty),
        format: PayloadFormat::Json,
        serde_used: "json".to_string(),
        schema_id: None,
        warning: None,
    })
}

pub fn decode_int32(bytes: &[u8]) -> Result<DecodedPayload> {
    if bytes.len() != 4 {
        return Err(SerdeError::InvalidLength {
            expected: 4,
            actual: bytes.len(),
        });
    }
    let v = BigEndian::read_i32(bytes);
    Ok(DecodedPayload {
        value: Some(v.to_string()),
        format: PayloadFormat::Text,
        serde_used: "int32".to_string(),
        schema_id: None,
        warning: None,
    })
}

pub fn encode_int32(s: &str) -> Result<Vec<u8>> {
    let v: i32 = s
        .trim()
        .parse()
        .map_err(|e| SerdeError::Other(format!("Invalid int32: {e}")))?;
    Ok(v.to_be_bytes().to_vec())
}

pub fn decode_int64(bytes: &[u8]) -> Result<DecodedPayload> {
    if bytes.len() != 8 {
        return Err(SerdeError::InvalidLength {
            expected: 8,
            actual: bytes.len(),
        });
    }
    let v = BigEndian::read_i64(bytes);
    Ok(DecodedPayload {
        value: Some(v.to_string()),
        format: PayloadFormat::Text,
        serde_used: "int64".to_string(),
        schema_id: None,
        warning: None,
    })
}

pub fn encode_int64(s: &str) -> Result<Vec<u8>> {
    let v: i64 = s
        .trim()
        .parse()
        .map_err(|e| SerdeError::Other(format!("Invalid int64: {e}")))?;
    Ok(v.to_be_bytes().to_vec())
}

pub fn decode_uint32(bytes: &[u8]) -> Result<DecodedPayload> {
    if bytes.len() != 4 {
        return Err(SerdeError::InvalidLength {
            expected: 4,
            actual: bytes.len(),
        });
    }
    let v = BigEndian::read_u32(bytes);
    Ok(DecodedPayload {
        value: Some(v.to_string()),
        format: PayloadFormat::Text,
        serde_used: "uint32".to_string(),
        schema_id: None,
        warning: None,
    })
}

pub fn encode_uint32(s: &str) -> Result<Vec<u8>> {
    let v: u32 = s
        .trim()
        .parse()
        .map_err(|e| SerdeError::Other(format!("Invalid uint32: {e}")))?;
    Ok(v.to_be_bytes().to_vec())
}

pub fn decode_uint64(bytes: &[u8]) -> Result<DecodedPayload> {
    if bytes.len() != 8 {
        return Err(SerdeError::InvalidLength {
            expected: 8,
            actual: bytes.len(),
        });
    }
    let v = BigEndian::read_u64(bytes);
    Ok(DecodedPayload {
        value: Some(v.to_string()),
        format: PayloadFormat::Text,
        serde_used: "uint64".to_string(),
        schema_id: None,
        warning: None,
    })
}

pub fn encode_uint64(s: &str) -> Result<Vec<u8>> {
    let v: u64 = s
        .trim()
        .parse()
        .map_err(|e| SerdeError::Other(format!("Invalid uint64: {e}")))?;
    Ok(v.to_be_bytes().to_vec())
}

pub fn decode_uuid(bytes: &[u8], msb_first: bool) -> Result<DecodedPayload> {
    if bytes.len() != 16 {
        return Err(SerdeError::InvalidLength {
            expected: 16,
            actual: bytes.len(),
        });
    }
    let mut arr = [0u8; 16];
    if msb_first {
        arr.copy_from_slice(bytes);
    } else {
        arr[0..8].copy_from_slice(&bytes[8..16]);
        arr[8..16].copy_from_slice(&bytes[0..8]);
    }
    let uuid = Uuid::from_bytes(arr);
    Ok(DecodedPayload {
        value: Some(uuid.to_string()),
        format: PayloadFormat::Text,
        serde_used: "uuid".to_string(),
        schema_id: None,
        warning: None,
    })
}

pub fn encode_uuid(s: &str, msb_first: bool) -> Result<Vec<u8>> {
    let uuid =
        Uuid::parse_str(s.trim()).map_err(|e| SerdeError::Other(format!("Invalid UUID: {e}")))?;
    let bytes = uuid.as_bytes();
    if msb_first {
        Ok(bytes.to_vec())
    } else {
        let mut out = Vec::with_capacity(16);
        out.extend_from_slice(&bytes[8..16]);
        out.extend_from_slice(&bytes[0..8]);
        Ok(out)
    }
}

pub fn decode_hex(bytes: &[u8]) -> DecodedPayload {
    let hex_str = bytes
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .join(" ");
    DecodedPayload {
        value: Some(hex_str),
        format: PayloadFormat::Binary,
        serde_used: "hex".to_string(),
        schema_id: None,
        warning: None,
    }
}

pub fn encode_hex(s: &str) -> Result<Vec<u8>> {
    let clean: String = s.chars().filter(|c| !c.is_whitespace()).collect();
    Ok(hex::decode(clean)?)
}

pub fn decode_base64(bytes: &[u8]) -> DecodedPayload {
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    DecodedPayload {
        value: Some(encoded),
        format: PayloadFormat::Binary,
        serde_used: "base64".to_string(),
        schema_id: None,
        warning: None,
    }
}

pub fn encode_base64(s: &str) -> Result<Vec<u8>> {
    Ok(base64::engine::general_purpose::STANDARD.decode(s.trim())?)
}

pub fn decode_msgpack(bytes: &[u8]) -> Result<DecodedPayload> {
    let val: serde_json::Value =
        rmp_serde::from_slice(bytes).map_err(|e| SerdeError::MsgPack(e.to_string()))?;
    let pretty = serde_json::to_string_pretty(&val)?;
    Ok(DecodedPayload {
        value: Some(pretty),
        format: PayloadFormat::Json,
        serde_used: "msgpack".to_string(),
        schema_id: None,
        warning: None,
    })
}

pub fn encode_msgpack(s: &str) -> Result<Vec<u8>> {
    let val: serde_json::Value = serde_json::from_str(s)?;
    rmp_serde::to_vec_named(&val).map_err(|e| SerdeError::MsgPack(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn uuid_msb_and_lsb_roundtrip() {
        let u = "550e8400-e29b-41d4-a716-446655440000";
        let bytes_msb = encode_uuid(u, true).unwrap();
        assert_eq!(
            decode_uuid(&bytes_msb, true).unwrap().value.as_deref(),
            Some(u)
        );

        let bytes_lsb = encode_uuid(u, false).unwrap();
        assert_ne!(bytes_msb, bytes_lsb);
        assert_eq!(
            decode_uuid(&bytes_lsb, false).unwrap().value.as_deref(),
            Some(u)
        );
    }

    #[test]
    fn msgpack_roundtrip() {
        let json = r#"{"event":"purchase","amount":42}"#;
        let mp = encode_msgpack(json).unwrap();
        let decoded = decode_msgpack(&mp).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&decoded.value.unwrap()).unwrap();
        assert_eq!(parsed["event"], "purchase");
        assert_eq!(parsed["amount"], 42);
    }
}
