//! An external source's binding and cursor, folded with the database (`dev/doc/multi-external-sources.md`).

use std::collections::{BTreeMap, BTreeSet};

use rtdb_types::{Anomaly, AnomalyCategory, Iid, Result, TableRef};
use serde::{Deserialize, Serialize};

use super::{Cut, FoldMeta, Map};

/// Which read of upstream a row comes from. A snapshot re-reads upstream's whole state as it stands, rows an RTDB erase
/// removed included; a stream reads what upstream wrote after.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourcePhase {
    Snapshot,
    Stream,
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

/// One erase of the lineage chain: its issuer and the position of its record in the issuer's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct EraseRef {
    pub issuer: [u8; 16],
    pub position: u64,
}

/// An entity a stream-phase put ingested after the erases that had removed it: a snapshot that reads it again keeps it
/// against those erases.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reinstated {
    pub table: TableRef,
    pub iid: Iid,
    pub erases: Vec<EraseRef>,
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
    /// Upstream's high-water mark when the binding was made, for a binding that re-reads a partitioned log from its
    /// start: a row below it is a snapshot-phase read of old state.
    pub snapshot_until: Option<SourceCursor>,
}

/// The external source this database declared, or inherited from a fork parent, which then owns it, and what its
/// bindings have read.
#[derive(Clone, Debug, Default)]
pub(super) struct Source {
    pub(super) binding: Option<SourceBinding>,
    pub(super) cursor: Option<SourceCursor>,
    /// The furthest any binding of the source read: a rebind starts below it, and its rows below it replay through the
    /// erase filter.
    pub(super) replay_below: Option<SourceCursor>,
    /// Each entity a stream-phase put was ingested for after the erases that had removed it, with those erases.
    pub(super) reinstated: Map<(TableRef, Iid), BTreeSet<EraseRef>>,
}

impl FoldMeta {
    /// The source this database runs, if it is bound, is its owner and has not been rewound.
    pub fn running_source(&self) -> Option<&SourceBinding> { self.source.running(self.head.cut.basis.database_id()) }

    pub fn source_binding(&self) -> Option<&SourceBinding> { self.source.binding.as_ref() }

    pub fn source_cursor(&self) -> Option<&SourceCursor> { self.source.cursor.as_ref() }

    /// Which read of upstream the row at `position` belongs to: a Postgres snapshot batch, or a partitioned log's row
    /// below the binding's `snapshot_until`, is a snapshot; every other row is the stream.
    pub fn source_phase(&self, position: SourcePosition) -> SourcePhase {
        let snapshot = match position {
            SourcePosition::Pg(PgPosition::Snapshot { .. }) => true,
            SourcePosition::Pg(PgPosition::Stream { .. }) => false,
            SourcePosition::Offset { .. } => self.source.binding.as_ref().and_then(|binding| binding.snapshot_until.as_ref())
                .is_some_and(|until| !until.admits(position).unwrap_or(true)),
        };
        if snapshot { SourcePhase::Snapshot } else { SourcePhase::Stream }
    }

    /// The erases a stream-phase put of `iid` in `table` was ingested after, which no longer filter a snapshot's read of it.
    pub fn source_reinstated(&self, table: &TableRef, iid: Iid) -> Option<&BTreeSet<EraseRef>> {
        self.source.reinstated.get(&(table.clone(), iid))
    }

    /// The furthest any binding of the source read. A row below it was read before, so it replays through the erase
    /// filter however the binding that reads it again started, whether from an explicit cursor or from upstream's start.
    pub fn source_replay_below(&self) -> Option<&SourceCursor> { self.source.replay_below.as_ref() }
}

/// Only the database `own` that bound the source changes it, at its head `head`.
impl Source {
    fn running(&self, own: [u8; 16]) -> Option<&SourceBinding> {
        self.binding.as_ref().filter(|binding| binding.owner == own && !binding.rewound)
    }

    pub(super) fn bind(&mut self, binding: SourceBinding, cursor: Option<SourceCursor>, head: Cut) -> Result<()> {
        if binding.owner != head.basis.database_id() {
            return Err(not_owner());
        }
        self.retire_cursor()?;
        self.binding = Some(SourceBinding { rewound: false, bound_at: head.basis.position(), ..binding });
        self.cursor = cursor;
        Ok(())
    }

    /// Stops the source: its cursor joins what earlier bindings read, so a later binding replays below it through the
    /// erase filter.
    pub(super) fn unbind(&mut self, own: [u8; 16]) -> Result<()> {
        if self.binding.as_ref().is_none_or(|binding| binding.owner != own) {
            return Err(not_owner());
        }
        self.retire_cursor()?;
        self.binding = None;
        Ok(())
    }

    /// Folds the current cursor into the furthest any binding read, and clears it.
    fn retire_cursor(&mut self) -> Result<()> {
        let read = [self.replay_below.take(), self.cursor.take()];
        self.replay_below = read.into_iter().flatten().try_fold(None, |furthest: Option<SourceCursor>, cursor| {
            Ok::<_, Anomaly>(Some(match furthest { Some(furthest) => furthest.advanced_by(&cursor)?, None => cursor }))
        })?;
        Ok(())
    }

    pub(super) fn advance(&mut self, own: [u8; 16], bound_at: u64, end: SourceCursor, reinstated: Vec<Reinstated>) -> Result<()> {
        let Some(binding) = self.running(own) else { return Err(not_owner()); };
        if binding.bound_at != bound_at {
            return Err(rebound());
        }
        for Reinstated { table, iid, erases } in reinstated {
            let key = (table, iid);
            let mut held = self.reinstated.get(&key).cloned().unwrap_or_default();
            held.extend(erases);
            self.reinstated.insert(key, held);
        }
        self.cursor = Some(match &self.cursor {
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
    use rtdb_types::{Iid, TableRef};

    const ID: [u8; 16] = [7; 16];

    fn binding(owner: [u8; 16]) -> SourceBinding {
        SourceBinding { owner, kind: "xtdb.postgres.proto.PostgresSourceConfig".into(), settings: vec![1, 2],
            credential: CredentialRef::new("lineage/07/source/1").unwrap(), rewound: false, bound_at: 0, snapshot_until: None }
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

    #[test]
    fn the_owner_binds_once_and_advances_its_cursor() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        assert!(bound.running_source().is_some());
        let bound_at = bound.source_binding().unwrap().bound_at;
        assert_eq!(bound_at, 1, "the fold stamps the binding with the record that bound it");
        let advanced = bound.apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 5)]), reinstated: Vec::new() })?
            .apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 2)]), reinstated: Vec::new() })?;
        assert_eq!(advanced.source_cursor(), Some(&partitions(&[(0, 5)])));
        Ok(())
    }

    #[test]
    fn a_rebind_below_what_was_read_replays_below_the_furthest_cursor_any_binding_reached() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        assert_eq!(bound.source_replay_below(), None, "a first binding replays nothing");
        let bound_at = bound.source_binding().unwrap().bound_at;
        let read = bound.apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 9), (1, 4)]), reinstated: Vec::new() })?;
        let mut stopped = read.clone();
        stopped.source.binding.as_mut().unwrap().rewound = true;
        let rebound = stopped.apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: Some(partitions(&[(0, 2)])) })?;
        assert_eq!(rebound.source_cursor(), Some(&partitions(&[(0, 2)])));
        assert_eq!(rebound.source_replay_below(), Some(&partitions(&[(0, 9), (1, 4)])), "the explicit cursor does not lower it");
        Ok(())
    }

    #[test]
    fn a_rebind_of_a_running_source_replaces_it_and_an_unbind_stops_it() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        let bound_at = bound.source_binding().unwrap().bound_at;
        let read = bound.apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 4)]), reinstated: Vec::new() })?
            .advance(Cut { basis: Basis::new(ID, 2), system_time: Timestamp(2) })?;
        let rebound = read.apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        assert_eq!(rebound.source_binding().unwrap().bound_at, 2, "the rebind takes a new bound_at");
        assert_eq!((rebound.source_cursor(), rebound.source_replay_below()), (None, Some(&partitions(&[(0, 4)]))));
        assert_eq!(rebound.apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 5)]), reinstated: Vec::new() })
            .unwrap_err().code, "rtdb/source-rebound", "a batch read under the replaced binding is refused");

        let unbound = rebound.apply(FoldMetaEffect::UnbindSource)?;
        assert!(unbound.running_source().is_none());
        assert_eq!(unbound.source_replay_below(), Some(&partitions(&[(0, 4)])));
        assert_eq!(unbound.apply(FoldMetaEffect::UnbindSource).unwrap_err().code, "rtdb/source-not-owner");
        Ok(())
    }

    #[test]
    fn a_batch_read_under_a_replaced_binding_is_refused() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        let stale = bound.source_binding().unwrap().bound_at + 1;
        assert_eq!(bound.apply(FoldMetaEffect::AdvanceSource { bound_at: stale, end: partitions(&[(0, 1)]), reinstated: Vec::new() }).unwrap_err().code,
            "rtdb/source-rebound");
        Ok(())
    }

    #[test]
    fn a_database_that_did_not_bind_the_source_runs_none_of_it() {
        let foreign = meta().apply(FoldMetaEffect::BindSource { binding: binding([9; 16]), cursor: None });
        assert_eq!(foreign.unwrap_err().code, "rtdb/source-not-owner");
        assert_eq!(meta().apply(FoldMetaEffect::AdvanceSource { bound_at: 1, end: partitions(&[(0, 1)]), reinstated: Vec::new() }).unwrap_err().code,
            "rtdb/source-not-owner");
    }

    #[test]
    fn a_partitioned_log_read_from_its_start_is_a_snapshot_until_the_binds_high_water_mark() -> Result<()> {
        let from_start = SourceBinding { snapshot_until: Some(partitions(&[(0, 10)])), ..binding(ID) };
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: from_start, cursor: None })?;
        assert_eq!(bound.source_phase(SourcePosition::Offset { partition: 0, offset: 9 }), SourcePhase::Snapshot);
        assert_eq!(bound.source_phase(SourcePosition::Offset { partition: 0, offset: 10 }), SourcePhase::Stream);
        assert_eq!(bound.source_phase(SourcePosition::Offset { partition: 1, offset: 0 }), SourcePhase::Stream,
            "a partition empty at bind time holds only new rows");
        Ok(())
    }

    #[test]
    fn a_stream_put_after_an_erase_reinstates_its_entity_against_that_erase_only() -> Result<()> {
        let bound = meta().apply(FoldMetaEffect::BindSource { binding: binding(ID), cursor: None })?;
        let bound_at = bound.source_binding().unwrap().bound_at;
        let (table, erase) = (TableRef::new("public", "docs"), EraseRef { issuer: ID, position: 1 });
        let reinstated = vec![Reinstated { table: table.clone(), iid: Iid([3; 16]), erases: vec![erase] }];
        let advanced = bound.apply(FoldMetaEffect::AdvanceSource { bound_at, end: partitions(&[(0, 1)]), reinstated })?;
        assert!(advanced.source_reinstated(&table, Iid([3; 16])).is_some_and(|erases| erases.contains(&erase)));
        assert!(advanced.source_reinstated(&table, Iid([4; 16])).is_none());
        Ok(())
    }

    #[test]
    fn a_binding_holds_a_key_home_reference_and_no_secret() {
        let mut encoded = Vec::new();
        ciborium::into_writer(&binding(ID), &mut encoded).unwrap();
        assert!(encoded.windows(19).any(|window| window == b"lineage/07/source/1"));
        assert!(CredentialRef::new("").is_err());
    }
}
