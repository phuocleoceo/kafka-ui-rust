use apache_avro::{from_avro_datum, to_avro_datum, types::Value as AvroValue, Reader, Schema};
use serde_json::{Map, Value as JsonValue};

use crate::{encode_confluent_wire_header, DecodedPayload, PayloadFormat, Result, SerdeError};

pub fn decode_confluent_avro(
    schema_id: u32,
    raw_schema: &str,
    payload: &[u8],
) -> Result<DecodedPayload> {
    let schema = Schema::parse_str(raw_schema).map_err(|e| SerdeError::Avro(e.to_string()))?;
    let mut slice = payload;
    let datum =
        from_avro_datum(&schema, &mut slice, None).map_err(|e| SerdeError::Avro(e.to_string()))?;
    let json_val = avro_to_json(&datum);
    let pretty = serde_json::to_string_pretty(&json_val)?;
    Ok(DecodedPayload {
        value: Some(pretty),
        format: PayloadFormat::Json,
        serde_used: "schema_registry (avro)".to_string(),
        schema_id: Some(schema_id),
        warning: None,
    })
}

pub fn encode_confluent_avro(
    schema_id: u32,
    raw_schema: &str,
    json_payload: &str,
) -> Result<Vec<u8>> {
    let schema = Schema::parse_str(raw_schema).map_err(|e| SerdeError::Avro(e.to_string()))?;
    let json_val: JsonValue = serde_json::from_str(json_payload)?;
    let avro_val = json_to_avro(&json_val)
        .resolve(&schema)
        .map_err(|e| SerdeError::Avro(e.to_string()))?;
    let encoded = to_avro_datum(&schema, avro_val).map_err(|e| SerdeError::Avro(e.to_string()))?;
    Ok(encode_confluent_wire_header(schema_id, &encoded))
}

/// Convert `serde_json::Value` directly to `AvroValue` (safe with `serde_json/arbitrary_precision`).
fn json_to_avro(val: &JsonValue) -> AvroValue {
    match val {
        JsonValue::Null => AvroValue::Null,
        JsonValue::Bool(b) => AvroValue::Boolean(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                AvroValue::Long(i)
            } else if let Some(f) = n.as_f64() {
                AvroValue::Double(f)
            } else {
                AvroValue::String(n.to_string())
            }
        }
        JsonValue::String(s) => AvroValue::String(s.clone()),
        JsonValue::Array(arr) => AvroValue::Array(arr.iter().map(json_to_avro).collect()),
        JsonValue::Object(map) => AvroValue::Record(
            map.iter()
                .map(|(k, v)| (k.clone(), json_to_avro(v)))
                .collect(),
        ),
    }
}

/// Decode Avro Object Container File (OCF) with embedded schema (`AvroEmbeddedSerde`).
pub fn decode_avro_embedded(bytes: &[u8]) -> Result<DecodedPayload> {
    let reader = Reader::new(bytes).map_err(|e| SerdeError::Avro(e.to_string()))?;
    let mut records = Vec::new();
    for item in reader {
        let val = item.map_err(|e| SerdeError::Avro(e.to_string()))?;
        records.push(avro_to_json(&val));
    }
    let output = if records.len() == 1 {
        records.into_iter().next().unwrap()
    } else {
        JsonValue::Array(records)
    };
    Ok(DecodedPayload {
        value: Some(serde_json::to_string_pretty(&output)?),
        format: PayloadFormat::Json,
        serde_used: "avro_embedded".to_string(),
        schema_id: None,
        warning: None,
    })
}

/// Generate a sample JSON payload matching an Avro schema.
pub fn generate_avro_sample(raw_schema: &str) -> Result<String> {
    let schema = Schema::parse_str(raw_schema).map_err(|e| SerdeError::Avro(e.to_string()))?;
    let sample = sample_for_schema(&schema);
    Ok(serde_json::to_string_pretty(&sample)?)
}

fn sample_for_schema(schema: &Schema) -> JsonValue {
    match schema {
        Schema::Null => JsonValue::Null,
        Schema::Boolean => JsonValue::Bool(false),
        Schema::Int | Schema::Date | Schema::TimeMillis => JsonValue::from(0),
        Schema::Long | Schema::TimeMicros | Schema::TimestampMillis | Schema::TimestampMicros => {
            JsonValue::from(0i64)
        }
        Schema::Float | Schema::Double => JsonValue::from(0.0),
        Schema::Bytes | Schema::Fixed(_) => JsonValue::String(String::new()),
        Schema::String => JsonValue::String("sample".to_string()),
        Schema::Uuid => JsonValue::String("00000000-0000-0000-0000-000000000000".to_string()),
        Schema::Array(inner) => JsonValue::Array(vec![sample_for_schema(&inner.items)]),
        Schema::Map(inner) => {
            let mut m = Map::new();
            m.insert("key".to_string(), sample_for_schema(&inner.types));
            JsonValue::Object(m)
        }
        Schema::Enum(e) => JsonValue::String(
            e.symbols
                .first()
                .cloned()
                .unwrap_or_else(|| "UNKNOWN".to_string()),
        ),
        Schema::Union(u) => u
            .variants()
            .iter()
            .find(|v| !matches!(v, Schema::Null))
            .map(sample_for_schema)
            .unwrap_or(JsonValue::Null),
        Schema::Record(rec) => {
            let mut m = Map::new();
            for field in &rec.fields {
                m.insert(field.name.clone(), sample_for_schema(&field.schema));
            }
            JsonValue::Object(m)
        }
        _ => JsonValue::Null,
    }
}

fn avro_to_json(val: &AvroValue) -> JsonValue {
    match val {
        AvroValue::Null => JsonValue::Null,
        AvroValue::Boolean(b) => JsonValue::Bool(*b),
        AvroValue::Int(i) | AvroValue::Date(i) | AvroValue::TimeMillis(i) => JsonValue::from(*i),
        AvroValue::Long(l)
        | AvroValue::TimeMicros(l)
        | AvroValue::TimestampMillis(l)
        | AvroValue::TimestampMicros(l)
        | AvroValue::LocalTimestampMillis(l)
        | AvroValue::LocalTimestampMicros(l) => JsonValue::from(*l),
        AvroValue::Float(f) => serde_json::Number::from_f64(*f as f64)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        AvroValue::Double(d) => serde_json::Number::from_f64(*d)
            .map(JsonValue::Number)
            .unwrap_or(JsonValue::Null),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => {
            use base64::Engine;
            JsonValue::String(base64::engine::general_purpose::STANDARD.encode(b))
        }
        AvroValue::String(s) | AvroValue::Enum(_, s) => JsonValue::String(s.clone()),
        AvroValue::Uuid(u) => JsonValue::String(u.to_string()),
        AvroValue::Union(_, inner) => avro_to_json(inner),
        AvroValue::Array(items) => JsonValue::Array(items.iter().map(avro_to_json).collect()),
        AvroValue::Map(map) => {
            let mut out = Map::new();
            for (k, v) in map {
                out.insert(k.clone(), avro_to_json(v));
            }
            JsonValue::Object(out)
        }
        AvroValue::Record(fields) => {
            let mut out = Map::new();
            for (k, v) in fields {
                out.insert(k.clone(), avro_to_json(v));
            }
            JsonValue::Object(out)
        }
        other => JsonValue::String(format!("{other:?}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confluent_avro_roundtrip_and_sample() {
        let schema = r#"{
            "type": "record",
            "name": "Order",
            "fields": [
                {"name": "id", "type": "long"},
                {"name": "item", "type": "string"}
            ]
        }"#;
        let encoded = encode_confluent_avro(7, schema, r#"{"id": 42, "item": "book"}"#).unwrap();
        assert_eq!(&encoded[0..5], &[0x00, 0x00, 0x00, 0x00, 0x07]);

        let decoded = decode_confluent_avro(7, schema, &encoded[5..]).unwrap();
        let val: JsonValue = serde_json::from_str(&decoded.value.unwrap()).unwrap();
        assert_eq!(val["id"], 42);
        assert_eq!(val["item"], "book");

        let sample = generate_avro_sample(schema).unwrap();
        assert!(sample.contains("\"item\""));
    }
}
