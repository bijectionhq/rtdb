use std::{collections::BTreeMap, path::PathBuf};

use serde::{Deserialize, Serialize};

use rtdb_value::error::{Anomaly, Result};

/// A reference to a credential kept in the storage domain's key home. It names the secret and never holds it, so a
/// fold, a checkpoint or a fork child carries no secret.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CredentialRef(String);

impl CredentialRef {
    pub fn new(key_home_name: impl Into<String>) -> Result<Self> {
        let name = key_home_name.into();
        if name.is_empty() {
            return Err(Anomaly::incorrect("rtdb/source-credential", "A source credential reference names a key-home entry"));
        }
        Ok(Self(name))
    }

    pub fn key_home_name(&self) -> &str { &self.0 }
}

/// A Postgres source's place: a snapshot batch, numbered in reading order under the snapshot's consistent LSN, or the
/// change stream from an LSN. Every snapshot position sorts before the stream at the same LSN.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PgPosition {
    Snapshot { lsn: u64, batch_seq: u64 },
    Stream { lsn: u64 },
}

impl PgPosition {
    fn key(self) -> (u64, bool, u64) {
        match self {
            Self::Snapshot { lsn, batch_seq } => (lsn, false, batch_seq),
            Self::Stream { lsn } => (lsn, true, 0),
        }
    }
}

impl PartialOrd for PgPosition {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for PgPosition {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { self.key().cmp(&other.key()) }
}

/// How far an external source has been ingested: the next upstream position past every row a committed record holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceCursor {
    /// A Postgres source's next position, in its snapshot or its stream.
    Pg(PgPosition),
    /// A partitioned log: each partition's next offset to consume. A partition absent from the map is unread.
    Partitions(BTreeMap<i32, i64>),
}

/// Where one upstream row sits, in the cursor's terms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourcePosition {
    Pg(PgPosition),
    Offset { partition: i32, offset: i64 },
}

impl SourceCursor {
    /// Whether the row at `position` is not yet ingested, so a redelivered batch keeps it.
    pub fn admits(&self, position: SourcePosition) -> Result<bool> {
        match (self, position) {
            (Self::Pg(next), SourcePosition::Pg(at)) => Ok(at >= *next),
            (Self::Partitions(next), SourcePosition::Offset { partition, offset }) =>
                Ok(next.get(&partition).is_none_or(|next| offset >= *next)),
            _ => Err(cursor_kind()),
        }
    }

    /// This cursor advanced by a batch that ends at `end`: per partition, or by position, never backwards, so a batch
    /// wholly below the cursor leaves it where it is.
    pub fn advanced_by(&self, end: &SourceCursor) -> Result<SourceCursor> {
        match (self, end) {
            (Self::Pg(next), Self::Pg(end)) => Ok(Self::Pg((*next).max(*end))),
            (Self::Partitions(next), Self::Partitions(end)) => {
                let mut merged = next.clone();
                for (partition, offset) in end {
                    let slot = merged.entry(*partition).or_insert(*offset);
                    *slot = (*slot).max(*offset);
                }
                Ok(Self::Partitions(merged))
            }
            _ => Err(cursor_kind()),
        }
    }
}

/// The declaration of a database's external source. Only the database `owner` runs it, so a fork child, which inherits
/// the binding with its parent as owner, runs none.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceBinding {
    pub owner: [u8; 16],
    /// The source configuration's type, as the source factories register it.
    pub kind: String,
    /// The source's connection settings, encoded by its kind, with no secret in them.
    pub settings: Vec<u8>,
    pub credential: CredentialRef,
    /// Set by a restore whose cap is below the root it restores: the fold's cursor is the root's, not the cap's, so
    /// ingest stays stopped until the source is bound again at an explicit cursor.
    pub rewound: bool,
    /// The position of the record that bound it, set by the fold: a batch names the binding it was read under, so one
    /// prepared before a rebind is refused rather than ingested against the new cursor.
    pub bound_at: u64,
    /// Upstream's high-water mark when the binding was made, for a binding that re-reads a partitioned log from its
    /// start: a row below it is a snapshot-phase read of old state.
    pub snapshot_until: Option<SourceCursor>,
}

#[derive(Clone, Serialize, Deserialize)]
pub struct KafkaClusterConfig {
    pub bootstrap_servers: String,
    #[serde(default)]
    pub properties_map: BTreeMap<String, String>,
    pub properties_file: Option<PathBuf>,
    pub schema_registry_url: Option<String>,
}

impl std::fmt::Debug for KafkaClusterConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("KafkaClusterConfig").field("bootstrap_servers", &self.bootstrap_servers)
            .field("property_names", &self.properties_map.keys().collect::<Vec<_>>()).field("properties_file", &self.properties_file).finish_non_exhaustive()
    }
}

impl KafkaClusterConfig {
    pub fn new(bootstrap_servers: impl Into<String>) -> Self { Self { bootstrap_servers: bootstrap_servers.into(), properties_map: BTreeMap::new(), properties_file: None, schema_registry_url: None } }
}

fn cursor_kind() -> Anomaly {
    Anomaly::incorrect("rtdb/source-cursor-kind", "The source position is of a different kind from the database's cursor")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn partitions(entries: &[(i32, i64)]) -> SourceCursor {
        SourceCursor::Partitions(entries.iter().copied().collect())
    }

    #[test]
    fn a_redelivered_batch_keeps_only_the_rows_above_the_cursor_per_partition() {
        let cursor = partitions(&[(0, 10), (1, 3)]);
        assert!(!cursor.admits(SourcePosition::Offset { partition: 0, offset: 9 }).unwrap());
        assert!(cursor.admits(SourcePosition::Offset { partition: 0, offset: 10 }).unwrap());
        assert!(!cursor.admits(SourcePosition::Offset { partition: 1, offset: 2 }).unwrap());
        assert!(cursor.admits(SourcePosition::Offset { partition: 2, offset: 0 }).unwrap(), "an unread partition admits everything");
        let lsn = SourceCursor::Pg(PgPosition::Stream { lsn: 100 });
        assert!(!lsn.admits(SourcePosition::Pg(PgPosition::Stream { lsn: 99 })).unwrap());
        assert!(lsn.admits(SourcePosition::Pg(PgPosition::Stream { lsn: 100 })).unwrap());
        assert!(!lsn.admits(SourcePosition::Pg(PgPosition::Snapshot { lsn: 100, batch_seq: 9 })).unwrap(),
            "a snapshot batch sorts before the stream at its LSN");
        let snapshot = SourceCursor::Pg(PgPosition::Snapshot { lsn: 100, batch_seq: 3 });
        assert!(!snapshot.admits(SourcePosition::Pg(PgPosition::Snapshot { lsn: 100, batch_seq: 2 })).unwrap());
        assert!(snapshot.admits(SourcePosition::Pg(PgPosition::Snapshot { lsn: 100, batch_seq: 3 })).unwrap(),
            "a resumed snapshot starts at the next batch");
        assert!(snapshot.admits(SourcePosition::Pg(PgPosition::Stream { lsn: 100 })).unwrap());
    }

    #[test]
    fn a_batch_wholly_below_the_cursor_leaves_it_where_it_is() {
        let cursor = partitions(&[(0, 10), (1, 3)]);
        assert_eq!(cursor.advanced_by(&partitions(&[(0, 4)])).unwrap(), cursor);
        assert_eq!(cursor.advanced_by(&partitions(&[(0, 12), (2, 1)])).unwrap(), partitions(&[(0, 12), (1, 3), (2, 1)]));
        let lsn = SourceCursor::Pg(PgPosition::Stream { lsn: 100 });
        assert_eq!(lsn.advanced_by(&SourceCursor::Pg(PgPosition::Snapshot { lsn: 100, batch_seq: 7 })).unwrap(), lsn);
    }

    #[test]
    fn a_cursor_of_another_kind_is_refused() {
        let lsn = SourceCursor::Pg(PgPosition::Stream { lsn: 1 });
        assert_eq!(lsn.admits(SourcePosition::Offset { partition: 0, offset: 0 }).unwrap_err().code, "rtdb/source-cursor-kind");
        assert_eq!(lsn.advanced_by(&partitions(&[(0, 1)])).unwrap_err().code, "rtdb/source-cursor-kind");
    }
}
