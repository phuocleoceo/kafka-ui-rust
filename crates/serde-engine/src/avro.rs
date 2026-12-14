use std::sync::{Arc, OnceLock};

use apache_avro::{
    from_avro_datum, from_avro_datum_schemata, to_avro_datum, types::Value as AvroValue, Reader,
    Schema,
};
use serde_json::{Map, Value as JsonValue};

use crate::cache::{schema_key, SchemaCache};
use crate::{encode_confluent_wire_header, DecodedPayload, PayloadFormat, Result, SerdeError};

/// A parsed Schema Registry Avro schema plus the parsed schemas it references.
struct CompiledAvro {
    writer: Schema,
    /// Referenced schemas (dependencies first) followed by `writer`; empty when there are no
    /// references, in which case the writer schema is self-contained.
    schemata: Vec<Schema>,
}

fn avro_cache() -> &'static SchemaCache<Arc<CompiledAvro>> {
    static CACHE: OnceLock<SchemaCache<Arc<CompiledAvro>>> = OnceLock::new();
    CACHE.get_or_init(|| SchemaCache::new(512))
}

fn compiled_avro(
    schema_id: u32,
    raw_schema: &str,
    references: &[(String, String)],
) -> Result<Arc<CompiledAvro>> {
    let key = schema_key(schema_id, raw_schema, references);
    avro_cache().get_or_try_insert(key, || {
        if references.is_empty() {
            let writer =
                Schema::parse_str(raw_schema).map_err(|e| SerdeError::Avro(e.to_string()))?;
            return Ok(Arc::new(CompiledAvro {
                writer,
                schemata: Vec::new(),
            }));
        }
        let inputs: Vec<&str> = references
            .iter()
            .map(|(_, src)| src.as_str())
            .chain(std::iter::once(raw_schema))
            .collect();
        let schemata = Schema::parse_list(&inputs).map_err(|e| SerdeError::Avro(e.to_string()))?;
        let writer = schemata
            .last()
            .cloned()
            .ok_or_else(|| SerdeError::Avro("Empty Avro schema list".to_string()))?;
        Ok(Arc::new(CompiledAvro { writer, schemata }))
    })
}

pub fn decode_confluent_avro(
    schema_id: u32,
    raw_schema: &str,
    payload: &[u8],
) -> Result<DecodedPayload> {
    decode_confluent_avro_with_refs(schema_id, raw_schema, &[], payload)
}

/// Decode a Confluent Avro payload; `references` are `(name, schema)` pairs, dependencies first.
/// Parsed schemas are cached process-wide by schema id + schema fingerprint.
pub fn decode_confluent_avro_with_refs(
    schema_id: u32,
    raw_schema: &str,
    references: &[(String, String)],
    payload: &[u8],
) -> Result<DecodedPayload> {
    let compiled = compiled_avro(schema_id, raw_schema, references)?;
    let mut slice = payload;
    let datum = if compiled.schemata.is_empty() {
        from_avro_datum(&compiled.writer, &mut slice, None)
    } else {
        let schemata: Vec<&Schema> = compiled.schemata.iter().collect();
        from_avro_datum_schemata(&compiled.writer, schemata, &mut slice, None)
    }
    .map_err(|e| SerdeError::Avro(e.to_string()))?;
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
    let compiled = compiled_avro(schema_id, raw_schema, &[])?;
    let schema = &compiled.writer;
    let json_val: JsonValue = serde_json::from_str(json_payload)?;
    let avro_val = json_to_avro(&json_val)
        .resolve(schema)
        .map_err(|e| SerdeError::Avro(e.to_string()))?;
    let encoded = to_avro_datum(schema, avro_val).map_err(|e| SerdeError::Avro(e.to_string()))?;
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
