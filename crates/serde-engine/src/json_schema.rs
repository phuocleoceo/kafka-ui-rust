use serde_json::{Map, Value};

use crate::{encode_confluent_wire_header, Result, SerdeError};

/// Validate a JSON document against a JSON Schema (draft-07 / 2020-12).
pub fn validate_json_schema(raw_schema: &str, json_payload: &str) -> Result<Vec<String>> {
    let schema_val: Value = serde_json::from_str(raw_schema)?;
    let instance: Value = serde_json::from_str(json_payload)?;
    let validator = jsonschema::validator_for(&schema_val)
        .map_err(|e| SerdeError::JsonSchema(e.to_string()))?;

    let errors: Vec<String> = validator
        .iter_errors(&instance)
        .map(|err| format!("{}: {}", err.instance_path, err))
        .collect();
    Ok(errors)
}

pub fn encode_confluent_json_schema(
    schema_id: u32,
    raw_schema: &str,
    json_payload: &str,
) -> Result<Vec<u8>> {
    let errors = validate_json_schema(raw_schema, json_payload)?;
    if !errors.is_empty() {
        return Err(SerdeError::JsonSchema(errors.join("; ")));
    }
    Ok(encode_confluent_wire_header(
        schema_id,
        json_payload.as_bytes(),
    ))
}

/// Generate a sample JSON payload from a JSON Schema definition.
pub fn generate_json_schema_sample(raw_schema: &str) -> Result<String> {
    let schema: Value = serde_json::from_str(raw_schema)?;
    let sample = sample_from_node(&schema, 0);
    Ok(serde_json::to_string_pretty(&sample)?)
}

fn sample_from_node(node: &Value, depth: usize) -> Value {
    if depth > 8 {
        return Value::Null;
    }
    if let Some(default_val) = node.get("default") {
        return default_val.clone();
    }
    if let Some(examples) = node.get("examples").and_then(|v| v.as_array()) {
        if let Some(first) = examples.first() {
            return first.clone();
        }
    }
    if let Some(enum_vals) = node.get("enum").and_then(|v| v.as_array()) {
        if let Some(first) = enum_vals.first() {
            return first.clone();
        }
    }

    let ty = node
        .get("type")
        .and_then(|t| {
            t.as_str().or_else(|| {
                t.as_array()
                    .and_then(|arr| arr.iter().find_map(|v| v.as_str().filter(|s| *s != "null")))
            })
        })
        .unwrap_or("object");

    match ty {
        "object" => {
            let mut obj = Map::new();
            if let Some(props) = node.get("properties").and_then(|p| p.as_object()) {
                for (k, v) in props {
                    obj.insert(k.clone(), sample_from_node(v, depth + 1));
                }
            }
            Value::Object(obj)
        }
        "array" => {
            let item = node
                .get("items")
                .map(|i| sample_from_node(i, depth + 1))
                .unwrap_or(Value::Null);
            Value::Array(vec![item])
        }
        "string" => match node.get("format").and_then(|f| f.as_str()) {
            Some("uuid") => Value::String("00000000-0000-0000-0000-000000000000".to_string()),
            Some("date-time") => Value::String("2026-01-01T00:00:00Z".to_string()),
            Some("email") => Value::String("user@example.com".to_string()),
            _ => Value::String("sample".to_string()),
        },
        "integer" => Value::from(0),
        "number" => Value::from(0.0),
        "boolean" => Value::Bool(false),
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_and_generates_json_schema_sample() {
        let schema = r#"{
            "type": "object",
            "required": ["orderId", "amount"],
            "properties": {
                "orderId": { "type": "string", "format": "uuid" },
                "amount": { "type": "number" },
                "status": { "type": "string", "enum": ["NEW", "PAID"] }
            }
        }"#;
        let sample = generate_json_schema_sample(schema).unwrap();
        let errors = validate_json_schema(schema, &sample).unwrap();
        assert!(errors.is_empty(), "Sample should validate: {errors:?}");

        let bad_errors = validate_json_schema(schema, r#"{"orderId": 123}"#).unwrap();
        assert!(!bad_errors.is_empty());
    }
}
