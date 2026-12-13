use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::Result;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityLogEntry {
    pub id: String,
    pub timestamp: DateTime<Utc>,
    pub cluster_id: String,
    pub cluster_name: String,
    pub action: String,
    pub target: String,
    pub details: Option<String>,
    pub success: bool,
}

pub struct ActivityLog {
    path: PathBuf,
    max_entries: usize,
}

impl ActivityLog {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            max_entries: 2_000,
        }
    }

    pub fn record(
        &self,
        cluster_id: impl Into<String>,
        cluster_name: impl Into<String>,
        action: impl Into<String>,
        target: impl Into<String>,
        details: Option<String>,
        success: bool,
    ) -> Result<ActivityLogEntry> {
        let entry = ActivityLogEntry {
            id: Uuid::new_v4().to_string(),
            timestamp: Utc::now(),
            cluster_id: cluster_id.into(),
            cluster_name: cluster_name.into(),
            action: action.into(),
            target: target.into(),
            details,
            success,
        };

        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        writeln!(file, "{}", serde_json::to_string(&entry)?)?;

        Ok(entry)
    }

    pub fn list_recent(
        &self,
        limit: usize,
        cluster_id: Option<&str>,
    ) -> Result<Vec<ActivityLogEntry>> {
        if !self.path.exists() {
            return Ok(Vec::new());
        }
        let file = fs::File::open(&self.path)?;
        let reader = BufReader::new(file);
        let mut entries: Vec<ActivityLogEntry> = reader
            .lines()
            .map_while(|l| l.ok())
            .filter_map(|line| serde_json::from_str::<ActivityLogEntry>(&line).ok())
            .filter(|e| cluster_id.is_none_or(|cid| e.cluster_id == cid))
            .collect();

        // Compact if file grew too large
        if entries.len() > self.max_entries && cluster_id.is_none() {
            let trim = entries.len() - self.max_entries;
            entries.drain(0..trim);
            let mut out = String::new();
            for e in &entries {
                if let Ok(line) = serde_json::to_string(e) {
                    out.push_str(&line);
                    out.push('\n');
                }
            }
            let _ = fs::write(&self.path, out);
        }

        entries.reverse();
        entries.truncate(limit);
        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn records_and_lists_recent_activity() {
        let tmp = TempDir::new().unwrap();
        let log = ActivityLog::new(tmp.path().join("activity.jsonl"));
        log.record("c1", "Dev", "CREATE_TOPIC", "orders", None, true)
            .unwrap();
        log.record(
            "c1",
            "Dev",
            "DELETE_TOPIC",
            "legacy",
            Some("confirmed".into()),
            true,
        )
        .unwrap();

        let recent = log.list_recent(10, None).unwrap();
        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].action, "DELETE_TOPIC");
        assert_eq!(recent[1].action, "CREATE_TOPIC");
    }
}
