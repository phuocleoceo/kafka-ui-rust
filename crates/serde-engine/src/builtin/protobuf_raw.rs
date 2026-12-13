use serde_json::{Map, Value};

use crate::{DecodedPayload, PayloadFormat, Result, SerdeError};

/// Schemaless Protobuf wire-format decoder (`ProtobufRaw`).
/// Decodes field numbers + wire types without requiring `.proto` or Schema Registry.
pub fn decode_protobuf_raw(bytes: &[u8]) -> Result<DecodedPayload> {
    let value = parse_message(bytes, 0)?;
    let pretty = serde_json::to_string_pretty(&value)?;
    Ok(DecodedPayload {
        value: Some(pretty),
        format: PayloadFormat::Json,
        serde_used: "protobuf_raw".to_string(),
        schema_id: None,
        warning: None,
    })
}

fn read_varint(bytes: &[u8], pos: &mut usize) -> Result<u64> {
    let mut result: u64 = 0;
    let mut shift = 0;
    while *pos < bytes.len() {
        let byte = bytes[*pos];
        *pos += 1;
        result |= ((byte & 0x7f) as u64) << shift;
        if (byte & 0x80) == 0 {
            return Ok(result);
        }
        shift += 7;
        if shift >= 64 {
            return Err(SerdeError::Protobuf("Varint overflow".to_string()));
        }
    }
    Err(SerdeError::Protobuf(
        "Unexpected EOF reading varint".to_string(),
    ))
}

fn parse_message(bytes: &[u8], depth: usize) -> Result<Value> {
    if depth > 16 {
        return Err(SerdeError::Protobuf(
            "Max nesting depth exceeded".to_string(),
        ));
    }
    let mut pos = 0;
    let mut fields: Map<String, Value> = Map::new();

    while pos < bytes.len() {
        let tag = read_varint(bytes, &mut pos)?;
        let field_number = tag >> 3;
        let wire_type = tag & 0x07;
        if field_number == 0 {
            return Err(SerdeError::Protobuf(
                "Invalid protobuf field number 0".to_string(),
            ));
        }

        let field_val = match wire_type {
            // Varint
            0 => {
                let v = read_varint(bytes, &mut pos)?;
                Value::Number(serde_json::Number::from(v))
            }
            // 64-bit
            1 => {
                if pos + 8 > bytes.len() {
                    return Err(SerdeError::Protobuf(
                        "Unexpected EOF reading fixed64".to_string(),
                    ));
                }
                let raw = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
                pos += 8;
                Value::Number(serde_json::Number::from(raw))
            }
            // Length-delimited
            2 => {
                let len = read_varint(bytes, &mut pos)? as usize;
                if pos + len > bytes.len() {
                    return Err(SerdeError::Protobuf(
                        "Length-delimited field out of bounds".to_string(),
                    ));
                }
                let slice = &bytes[pos..pos + len];
                pos += len;

                // Heuristic: printable UTF-8 -> String; else try nested protobuf message; else hex
                if let Ok(s) = std::str::from_utf8(slice) {
                    if !s.is_empty()
                        && s.chars()
                            .all(|c| !c.is_control() || matches!(c, '\n' | '\r' | '\t'))
                    {
                        Value::String(s.to_string())
                    } else if let Ok(nested) = parse_message(slice, depth + 1) {
                        nested
                    } else {
                        Value::String(format!("0x{}", hex::encode(slice)))
                    }
                } else if let Ok(nested) = parse_message(slice, depth + 1) {
                    nested
                } else {
                    Value::String(format!("0x{}", hex::encode(slice)))
                }
            }
            // 32-bit
            5 => {
                if pos + 4 > bytes.len() {
                    return Err(SerdeError::Protobuf(
                        "Unexpected EOF reading fixed32".to_string(),
                    ));
                }
                let raw = u32::from_le_bytes(bytes[pos..pos + 4].try_into().unwrap());
                pos += 4;
                Value::Number(serde_json::Number::from(raw))
            }
            other => {
                return Err(SerdeError::Protobuf(format!(
                    "Unsupported wire type {other} for field #{field_number}"
                )));
            }
        };

        let key = format!("field_{field_number}");
        match fields.get_mut(&key) {
            Some(Value::Array(arr)) => arr.push(field_val),
            Some(existing) => {
                let prev = existing.take();
                *existing = Value::Array(vec![prev, field_val]);
            }
            None => {
                fields.insert(key, field_val);
            }
        }
    }

    Ok(Value::Object(fields))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_raw_protobuf_fields() {
        // field 1 (varint) = 150 -> 08 96 01
        // field 2 (string) = "hi" -> 12 02 68 69
        let bytes = [0x08, 0x96, 0x01, 0x12, 0x02, b'h', b'i'];
        let res = decode_protobuf_raw(&bytes).unwrap();
        let val: Value = serde_json::from_str(&res.value.unwrap()).unwrap();
        assert_eq!(val["field_1"], 150);
        assert_eq!(val["field_2"], "hi");
    }
}
