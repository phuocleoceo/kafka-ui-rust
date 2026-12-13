use std::io::{Cursor, Read};
use std::sync::OnceLock;

use byteorder::{BigEndian, ReadBytesExt};
use regex::Regex;
use serde_json::json;

use crate::{DecodedPayload, PayloadFormat, Result, SerdeError, TargetPart};

pub fn is_mm2_topic(topic: &str) -> bool {
    static CHECKPOINT_RE: OnceLock<Regex> = OnceLock::new();
    static SYNC_RE: OnceLock<Regex> = OnceLock::new();
    let cp = CHECKPOINT_RE.get_or_init(|| Regex::new(r".*\.checkpoints\.internal$").unwrap());
    let sync = SYNC_RE.get_or_init(|| Regex::new(r"^mm2-offset-syncs\..*\.internal$").unwrap());
    topic == "heartbeats" || cp.is_match(topic) || sync.is_match(topic)
}

fn read_str(cur: &mut Cursor<&[u8]>) -> Result<String> {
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

pub fn decode_mm2(topic: &str, bytes: &[u8], part: TargetPart) -> Result<DecodedPayload> {
    let mut cur = Cursor::new(bytes);
    let val = if topic == "heartbeats" {
        match part {
            TargetPart::Key => json!({
                "type": "MM2HeartbeatKey",
                "sourceClusterAlias": read_str(&mut cur)?,
                "targetClusterAlias": read_str(&mut cur)?,
            }),
            TargetPart::Value => {
                let version = cur.read_i16::<BigEndian>().unwrap_or(0);
                let timestamp = cur.read_i64::<BigEndian>().unwrap_or(0);
                json!({
                    "type": "MM2HeartbeatValue",
                    "version": version,
                    "timestamp": timestamp,
                })
            }
        }
    } else if topic.ends_with(".checkpoints.internal") {
        match part {
            TargetPart::Key => json!({
                "type": "MM2CheckpointKey",
                "consumerGroupId": read_str(&mut cur)?,
                "topic": read_str(&mut cur)?,
                "partition": cur.read_i32::<BigEndian>().unwrap_or(-1),
            }),
            TargetPart::Value => {
                let version = cur.read_i16::<BigEndian>().unwrap_or(0);
                let upstream_offset = cur.read_i64::<BigEndian>().unwrap_or(0);
                let downstream_offset = cur.read_i64::<BigEndian>().unwrap_or(0);
                let metadata = read_str(&mut cur).unwrap_or_default();
                json!({
                    "type": "MM2CheckpointValue",
                    "version": version,
                    "upstreamOffset": upstream_offset,
                    "downstreamOffset": downstream_offset,
                    "metadata": metadata,
                })
            }
        }
    } else {
        // mm2-offset-syncs.*.internal
        match part {
            TargetPart::Key => json!({
                "type": "MM2OffsetSyncKey",
                "topic": read_str(&mut cur)?,
                "partition": cur.read_i32::<BigEndian>().unwrap_or(-1),
            }),
            TargetPart::Value => json!({
                "type": "MM2OffsetSyncValue",
                "upstreamOffset": cur.read_i64::<BigEndian>().unwrap_or(0),
                "downstreamOffset": cur.read_i64::<BigEndian>().unwrap_or(0),
            }),
        }
    };

    Ok(DecodedPayload {
        value: Some(serde_json::to_string_pretty(&val)?),
        format: PayloadFormat::Json,
        serde_used: "mm2".to_string(),
        schema_id: None,
        warning: None,
    })
}
