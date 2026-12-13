use std::io::{Cursor, Read};

use byteorder::{BigEndian, ReadBytesExt};
use serde_json::json;

use crate::{DecodedPayload, PayloadFormat, Result, SerdeError, TargetPart};

/// Binary decoder for Kafka internal `__consumer_offsets` topic
/// (OffsetCommit keys v0/v1, GroupMetadata key v2, OffsetCommit values v0..v4, GroupMetadata values).
pub fn decode_consumer_offsets(bytes: &[u8], part: TargetPart) -> Result<DecodedPayload> {
    let val = match part {
        TargetPart::Key => decode_key(bytes)?,
        TargetPart::Value => decode_value(bytes)?,
    };
    Ok(DecodedPayload {
        value: Some(serde_json::to_string_pretty(&val)?),
        format: PayloadFormat::Json,
        serde_used: "consumer_offsets".to_string(),
        schema_id: None,
        warning: None,
    })
}

fn read_short_string(cur: &mut Cursor<&[u8]>) -> Result<String> {
    let len = cur
        .read_i16::<BigEndian>()
        .map_err(|e| SerdeError::Other(e.to_string()))?;
    if len < 0 {
        return Ok(String::new());
    }
    let mut buf = vec![0u8; len as usize];
    cur.read_exact(&mut buf)
        .map_err(|e| SerdeError::Other(e.to_string()))?;
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

fn decode_key(bytes: &[u8]) -> Result<serde_json::Value> {
    let mut cur = Cursor::new(bytes);
    let version = cur
        .read_i16::<BigEndian>()
        .map_err(|e| SerdeError::Other(e.to_string()))?;
    match version {
        0 | 1 => {
            let group = read_short_string(&mut cur)?;
            let topic = read_short_string(&mut cur)?;
            let partition = cur
                .read_i32::<BigEndian>()
                .map_err(|e| SerdeError::Other(e.to_string()))?;
            Ok(json!({
                "type": "OffsetCommitKey",
                "version": version,
                "group": group,
                "topic": topic,
                "partition": partition,
            }))
        }
        2 => {
            let group = read_short_string(&mut cur)?;
            Ok(json!({
                "type": "GroupMetadataKey",
                "version": version,
                "group": group,
            }))
        }
        other => Ok(json!({
            "type": "UnknownConsumerOffsetKey",
            "version": other,
            "rawHex": hex::encode(bytes),
        })),
    }
}

fn decode_value(bytes: &[u8]) -> Result<serde_json::Value> {
    if bytes.is_empty() {
        return Ok(serde_json::Value::Null);
    }
    let mut cur = Cursor::new(bytes);
    let version = cur
        .read_i16::<BigEndian>()
        .map_err(|e| SerdeError::Other(e.to_string()))?;
    match version {
        0 | 1 => {
            let offset = cur
                .read_i64::<BigEndian>()
                .map_err(|e| SerdeError::Other(e.to_string()))?;
            let metadata = read_short_string(&mut cur)?;
            let commit_timestamp = cur
                .read_i64::<BigEndian>()
                .map_err(|e| SerdeError::Other(e.to_string()))?;
            let expire_timestamp = if version == 1 {
                cur.read_i64::<BigEndian>().ok()
            } else {
                None
            };
            Ok(json!({
                "type": "OffsetCommitValue",
                "version": version,
                "offset": offset,
                "metadata": metadata,
                "commitTimestamp": commit_timestamp,
                "expireTimestamp": expire_timestamp,
            }))
        }
        3 => {
            let offset = cur
                .read_i64::<BigEndian>()
                .map_err(|e| SerdeError::Other(e.to_string()))?;
            let leader_epoch = cur
                .read_i32::<BigEndian>()
                .map_err(|e| SerdeError::Other(e.to_string()))?;
            let metadata = read_short_string(&mut cur)?;
            let commit_timestamp = cur
                .read_i64::<BigEndian>()
                .map_err(|e| SerdeError::Other(e.to_string()))?;
            Ok(json!({
                "type": "OffsetCommitValue",
                "version": version,
                "offset": offset,
                "leaderEpoch": leader_epoch,
                "metadata": metadata,
                "commitTimestamp": commit_timestamp,
            }))
        }
        other => Ok(json!({
            "type": "ConsumerOffsetsValue",
            "version": other,
            "rawHex": hex::encode(bytes),
        })),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use byteorder::WriteBytesExt;

    #[test]
    fn decodes_offset_commit_key_and_value() {
        let mut key = Vec::new();
        key.write_i16::<BigEndian>(1).unwrap();
        key.write_i16::<BigEndian>(4).unwrap();
        key.extend_from_slice(b"grp1");
        key.write_i16::<BigEndian>(6).unwrap();
        key.extend_from_slice(b"orders");
        key.write_i32::<BigEndian>(2).unwrap();

        let decoded_key = decode_consumer_offsets(&key, TargetPart::Key).unwrap();
        let val: serde_json::Value = serde_json::from_str(&decoded_key.value.unwrap()).unwrap();
        assert_eq!(val["group"], "grp1");
        assert_eq!(val["topic"], "orders");
        assert_eq!(val["partition"], 2);

        let mut body = Vec::new();
        body.write_i16::<BigEndian>(3).unwrap();
        body.write_i64::<BigEndian>(999).unwrap();
        body.write_i32::<BigEndian>(5).unwrap();
        body.write_i16::<BigEndian>(0).unwrap();
        body.write_i64::<BigEndian>(1700000000000).unwrap();

        let decoded_val = decode_consumer_offsets(&body, TargetPart::Value).unwrap();
        let v: serde_json::Value = serde_json::from_str(&decoded_val.value.unwrap()).unwrap();
        assert_eq!(v["offset"], 999);
        assert_eq!(v["leaderEpoch"], 5);
    }
}
