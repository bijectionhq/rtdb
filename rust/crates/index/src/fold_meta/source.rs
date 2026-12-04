//! An external source's binding and cursor, folded with the database (`dev/doc/multi-external-sources.md`).

use std::collections::BTreeMap;

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use super::FoldMeta;

/// How far an external source has been ingested: the next upstream position past every row a committed record holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SourceCursor {
    /// A CDC stream: everything below `lsn` is ingested, and `snapshot_completed` once the initial snapshot is.
    Lsn { lsn: u64, snapshot_completed: bool },
    /// A partitioned log: each partition's next offset to consume. A partition absent from the map is unread.
    Partitions(BTreeMap<i32, i64>),
}

/// Where one upstream row sits, in the cursor's terms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourcePosition {
    Lsn(u64),
    Offset { partition: i32, offset: i64 },
}

impl SourceCursor {
    /// Whether the row at `position` is not yet ingested, so a redelivered batch keeps it.
    pub fn admits(&self, position: SourcePosition) -> Result<bool> {
        match (self, position) {
            (Self::Lsn { lsn, .. }, SourcePosition::Lsn(at)) => Ok(at >= *lsn),
            (Self::Partitions(next), SourcePosition::Offset { partition, offset }) =>
                Ok(next.get(&partition).is_none_or(|next| offset >= *next)),
            _ => Err(cursor_kind()),
        }
    }

    /// This cursor advanced by a batch that ends at `end`: per partition, or by LSN, never backwards, so a batch wholly
    /// below the cursor leaves it where it is.
    pub fn advanced_by(&self, end: &SourceCursor) -> Result<SourceCursor> {
        match (self, end) {
            (Self::Lsn { lsn, snapshot_completed }, Self::Lsn { lsn: end, snapshot_completed: completed }) =>
                Ok(Self::Lsn { lsn: (*lsn).max(*end), snapshot_completed: *snapshot_completed || *completed }),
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

/// A reference to a credential wrapped in the key home under the database's lineage. It names the secret and never
/// holds it, so a fold, a checkpoint or a fork child carries no secret.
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
}

impl FoldMeta {
    /// The source this database runs, if it is bound, is its owner and has not been rewound.
    pub fn running_source(&self) -> Option<&SourceBinding> {
        self.source.as_ref().filter(|binding| binding.owner == self.head.basis.database_id() && !binding.rewound)
    }

    pub fn source_binding(&self) -> Option<&SourceBinding> { self.source.as_ref() }

    pub fn source_cursor(&self) -> Option<&SourceCursor> { self.source_cursor.as_ref() }

    /// The furthest any binding of the source read. A row below it was read before, so it replays through the erase
    /// filter however the binding that reads it again started, whether from an explicit cursor or from upstream's start.
    pub fn source_replay_below(&self) -> Option<&SourceCursor> { self.source_replay_below.as_ref() }

    pub(super) fn bind_source(&mut self, binding: SourceBinding, cursor: Option<SourceCursor>) -> Result<()> {
        if binding.owner != self.head.basis.database_id() {
            return Err(not_owner());
        }
        if self.running_source().is_some() {
            return Err(Anomaly::incorrect("rtdb/source-already-bound", "The database already runs an external source"));
        }
        let read = [self.source_replay_below.take(), self.source_cursor.take()];
        self.source_replay_below = read.into_iter().flatten().try_fold(None, |furthest: Option<SourceCursor>, cursor| {
            Ok::<_, Anomaly>(Some(match furthest { Some(furthest) => furthest.advanced_by(&cursor)?, None => cursor }))
        })?;
        self.source = Some(SourceBinding { rewound: false, bound_at: self.head.basis.position(), ..binding });
        self.source_cursor = cursor;
        Ok(())
    }

    pub(super) fn advance_source(&mut self, bound_at: u64, end: SourceCursor) -> Result<()> {
        let Some(binding) = self.running_source() else { return Err(not_owner()); };
        if binding.bound_at != bound_at {
            return Err(rebound());
        }
        self.source_cursor = Some(match &self.source_cursor {
            Some(cursor) => cursor.advanced_by(&end)?,
            None => end,
        });
        Ok(())
    }
}

fn cursor_kind() -> Anomaly {
    Anomaly::incorrect("rtdb/source-cursor-kind", "The source position is of a different kind from the database's cursor")
}

/// A batch read under a binding that a later bind replaced.
pub fn rebound() -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, "rtdb/source-rebound", "The source was bound again after the batch was read")
}

fn not_owner() -> Anomaly {
    Anomaly::incorrect("rtdb/source-not-owner", "Only the database that bound the source runs it")
}

#[cfg(test)]
mod tests {
    use rtdb_types::{Timestamp, rtdb_v1::Basis};

    use super::*;
    use crate::fold_meta::{Cut, FoldMetaEffect};

    const ID: [u8; 16] = [7; 16];

    fn binding(owner: [u8; 16]) -> SourceBinding {
        SourceBinding { owner, kind: "xtdb.postgres.proto.PostgresSourceConfig".into(), settings: vec![1, 2],
            credential: CredentialRef::new("lineage/07/source/1").unwrap(), rewound: false, bound_at: 0 }
    }

    fn partitions(entries: &[(i32, i64)]) -> SourceCursor { SourceCursor::Partitions(entries.iter().copied().collect()) }

    fn meta() -> FoldMeta {
        FoldMeta::new(ID).advance(Cut { basis: Basis::new(ID, 1), system_time: Timestamp(1) }).unwrap()
    }

    #[test]
    fn a_redelivered_batch_keeps_only_the_rows_above_the_cursor_per_partition() {
        let cursor = partitions(&[(0, 10), (1, 3)]);
        assert!(!cursor.admits(SourcePosition::Offset { partition: 0, offset: 9 }).unwrap());
        assert!(cursor.admits(SourcePosition::Offset { partition: 0, offset: 10 }).unwrap());
        assert!(!cursor.admits(SourcePosition::Offset { partition: 1, offset: 2 }).unwrap());
        assert!(cursor.admits(SourcePosition::Offset { partition: 2, offset: 0 }).unwrap(), "an unread partition admits everything");
        let lsn = SourceCursor::Lsn { lsn: 100, snapshot_completed: true };
        assert!(!lsn.admits(SourcePosition::Lsn(99)).unwrap());
        assert!(lsn.admits(SourcePosition::Lsn(100)).unwrap());
    }

    #[test]
    fn a_batch_wholly_below_the_cursor_leaves_it_where_it_is() {
        let cursor = partitions(&[(0, 10), (1, 3)]);
        assert_eq!(cursor.advanced_by(&partitions(&[(0, 4)])).unwrap(), cursor);
        assert_eq!(cursor.advanced_by(&partitions(&[(0, 12), (2, 1)])).unwrap(), partitions(&[(0, 12), (1, 3), (2, 1)]));
        let lsn = SourceCursor::Lsn { lsn: 100, snapshot_completed: true };
        assert_eq!(lsn.advanced_by(&SourceCursor::Lsn { lsn: 50, snapshot_completed: false }).unwrap(), lsn);
    }

    #[test]
    fn a_cursor_of_another_kind_is_refused() {
        let lsn = SourceCursor::Lsn { lsn: 1, snapshot_completed: false };
        assert_eq!(lsn.admits(SourcePosition::Offset { partition: 0, offset: 0 }).unwrap_err().code, "rtdb/source-cursor-kind");
        assert_eq!(lsn.advanced_by(&partitions(&[(0, 1)])).unwrap_err().code, "rtdb/source-cursor-kind");
    }

    #[test]
    fn the_owner_binds_once_and_advances_its_cursor() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        assert!(bound.running_source().is_some());
        assert_eq!(bound.apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None }).unwrap_err().code, "rtdb/source-already-bound");
        let bound_at = bound.source_binding().unwrap().bound_at;
        assert_eq!(bound_at, 1, "the fold stamps the binding with the record that bound it");
        let advanced = bound.apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 5)]) })?
            .apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 2)]) })?;
        assert_eq!(advanced.source_cursor(), Some(&partitions(&[(0, 5)])));
        Ok(())
    }

    #[test]
    fn a_rebind_below_what_was_read_replays_below_the_furthest_cursor_any_binding_reached() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        assert_eq!(bound.source_replay_below(), None, "a first binding replays nothing");
        let bound_at = bound.source_binding().unwrap().bound_at;
        let read = bound.apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 9), (1, 4)]) })?;
        let mut stopped = read.clone();
        stopped.source.as_mut().unwrap().rewound = true;
        let rebound = stopped.apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: Some(partitions(&[(0, 2)])) })?;
        assert_eq!(rebound.source_cursor(), Some(&partitions(&[(0, 2)])));
        assert_eq!(rebound.source_replay_below(), Some(&partitions(&[(0, 9), (1, 4)])), "the explicit cursor does not lower it");
        Ok(())
    }

    #[test]
    fn a_batch_read_under_a_replaced_binding_is_refused() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        let stale = bound.source_binding().unwrap().bound_at + 1;
        assert_eq!(bound.apply(FoldMetaEffect::AdvanceSource { bound_at: stale, end: partitions(&[(0, 1)]) }).unwrap_err().code,
            "rtdb/source-rebound");
        Ok(())
    }

    #[test]
    fn a_database_that_did_not_bind_the_source_runs_none_of_it() {
        let foreign = meta().apply(FoldMetaEffect::BindSource { binding: binding([9; 16]), cursor: None });
        assert_eq!(foreign.unwrap_err().code, "rtdb/source-not-owner");
        assert_eq!(meta().apply(FoldMetaEffect::AdvanceSource { bound_at: 1, end: partitions(&[(0, 1)]) }).unwrap_err().code,
            "rtdb/source-not-owner");
    }

    #[test]
    fn a_binding_holds_a_key_home_reference_and_no_secret() {
        let mut encoded = Vec::new();
        ciborium::into_writer(&binding(ID), &mut encoded).unwrap();
        assert!(encoded.windows(19).any(|window| window == b"lineage/07/source/1"));
        assert!(CredentialRef::new("").is_err());
    }
}
