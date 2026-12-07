//! Restoring a database in place, to a time in its own history.
//!
//! A restore keeps the database id, its log, its keys and every piece of monotone or erasure state: erase
//! deadlines, notices, ancestors, holds and pins, custody revocations and transfers, and the Store floors.
//! It rolls the definitions back to those set by the restore's time, drops the custody groups created after it that
//! nothing has revoked or released, and caps every file the catalog admitted up to the restore as a fork caps its
//! parent's, so the history after that time reads as never written; erases are never capped, so an erase between that
//! time and the restore stays applied.

use std::sync::Arc;

use crate::read::FeedBound;
use rtdb_history::lineage::RestoreMark;
use rtdb_format::log_record::restore::RestoreScopeChange;

use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::TableRef, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use rtdb_history::lineage::fork_pins::PinnedRoot;

use crate::custody_release::CustodyGroupId;

use super::{
    Defined, Definitions, FoldMeta, ForkCap, Head, Map, custody::{Custody, CustodyGroup}, lineage::Lineage,
};

/// The newest restores a fold keeps for the change feeds to report; an older one has left every feed's window.
pub const MAX_RESTORES: usize = 64;

/// A restore folded at `at`, the position of its `Restored` record, back to the batch at `position` at system time
/// `cap`: every batch in `(position, at)` reads as never written, and every file the catalog admitted before `at`
/// is read under the cap. It restored the root published through `through`, whose top-page digest is `root`, and
/// folding it pins that root for `kept`, the fork that keeps the undone head. Fold metadata holds the fork by its id and
/// its name among the named state; its record names it as a [`KeptFork`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Restore<K = [u8; 16]> {
    /// The version of the batch restored to (engine audit A9).
    pub position: u64,
    pub cap: Timestamp,
    /// The version of the `Restored` record.
    pub at: u64,
    /// The log position the restored root covers, its object name. It is compared with versions as the root's coverage,
    /// which is its frontier once a stream's versions leave its log positions (engine audit A9); at one aligned stream
    /// they are equal.
    pub through: u64,
    pub root: [u8; 32],
    pub kept: Option<K>,
    pub scope_change: Option<RestoreScopeChange>,
    pub previous_marker: Option<u64>,
}

pub type RestoreRecord = Restore<KeptFork>;

/// The fork a restore keeps its undone head in, and the name the control plane binds it to.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeptFork {
    pub child: [u8; 16],
    pub name: String,
}

/// The restores a change-feed cursor below the floor missed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreCoverage {
    /// No restore's record lies at or below the floor.
    None,
    /// The newest restore whose record lies at or below the floor.
    Last(RestoreMark),
}

/// What a change feed resuming after a cursor reads next: a restore's marker, or a page through a position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedRestore {
    /// The cursor sits at or inside a restore's undone interval `[position, at)`. A cursor at `position` resumes past
    /// `at` with no rebuild; one above it rebuilds from `position`. Either way no page is read until it is reported.
    Marker(RestoreMark),
    /// No restore lies under the cursor: a page reads through this position, which stops at the next restore's
    /// `position` so that its marker comes before any batch past its record.
    Through(u64),
}

impl<K> Restore<K> {
    pub fn mark(&self) -> RestoreMark {
        let cap = self.scope_change.as_ref().map_or(self.cap, |scope| scope.cut_time_micros.map_or(Timestamp::MIN, Timestamp));
        RestoreMark { position: self.position, cap, at: self.at }
    }
}

impl FoldMeta {
    /// This fold restored by `restore`, whose record lies above its head.
    /// Only the definitions and the custody groups' creations take their value at the restore's time, so a revocation,
    /// a transfer or a condemned key after it stays in force.
    pub fn restored(&self, restore: RestoreRecord) -> Result<Self> {
        let Restore { position, cap, at, through, root, kept, scope_change, previous_marker } = restore;
        if at <= self.head.cut.basis.position() || position > self.head.cut.basis.position() || cap >= self.head.cut.system_time {
            return Err(Anomaly::incorrect("rtdb/restore-past-head", "A restore goes back to a batch below the head it restores"));
        }
        if previous_marker.is_some_and(|prev| prev == 0 || prev >= at)
            || self.lineage.last_restore_marker().is_some_and(|last| previous_marker != Some(last))
        {
            return Err(Anomaly::incorrect("rtdb/restore-chain", "A restore must name its predecessor restore marker"));
        }
        let mut pinned = self.clone();
        if let Some(kept) = &kept {
            pinned.lineage.fork_pins.pin_fork(kept.child, PinnedRoot { at: through, root })?;
        }
        let FoldMeta {
            head: Head { cut: head, witnessed_lo },
            lineage: Lineage { id: lineage, edge, depth: fork_depth, succeeds_loss, ancestors, caps: mut fork_caps, restores: mut restores, evicted_restore: mut evicted_restore, kept_names: mut kept_names, fork_pins },
            definitions: Definitions { tables: definitions, changed: _ },
            custody: Custody { groups: custody, latest_revocation: latest_custody_revocation, placement_floor },
            retention,
            format_floor,
            erasure,
            source,
            shard_placement,
            census,
            census_registers,
            filtered_birth_census,
            limits,
            read_masks: _,
        } = pinned;
        // The cursor is the head's, above the cap, so ingest waits to be bound again at an explicit cursor.
        let source = source.rewind(head.basis.database_id(), at)?;
        let definitions = definitions.iter().filter_map(|(table, history)| {
            let history = history.iter().filter(|defined| defined.set_by(cap)).cloned().collect::<Vec<_>>();
            (!history.is_empty()).then(|| (table.clone(), Arc::new(history)))
        }).collect::<Map<_, _>>();
        let custody = custody.iter()
            .filter_map(|(group, record)| Some((*group, Arc::new(record.restored_at(position, cap)?))))
            .collect::<Map<_, _>>();
        restores.push(Restore { position, cap, at, through, root, kept: kept.as_ref().map(|kept| kept.child), scope_change, previous_marker });
        if restores.len() > MAX_RESTORES {
            let evicted = restores.remove(0);
            evicted_restore = Some(evicted.mark());
            if let Some(kept) = evicted.kept {
                kept_names.remove(&kept);
            }
        }
        if let Some(KeptFork { child, name }) = kept {
            kept_names.insert(child, name);
        }
        fork_caps.push(ForkCap { at, position, system_time: cap });
        Ok(Self {
            head: Head { cut: head, witnessed_lo },
            lineage: Lineage { id: lineage, edge, depth: fork_depth, succeeds_loss, ancestors, caps: fork_caps, restores, evicted_restore, kept_names, fork_pins },
            definitions: Definitions { tables: definitions, changed: Some(head.basis) },
            custody: Custody { groups: custody, latest_revocation: latest_custody_revocation, placement_floor },
            retention,
            format_floor,
            erasure,
            source,
            limits,
            read_masks: super::ReadMaskMemo::default(),
            shard_placement,
            census,
            census_registers,
            filtered_birth_census,
        })
    }

    /// This fold's global replica restored by home's `restore` (SHARD-v1 §8 "Restore", V6): the definitions and the
    /// custody groups go back to what they were at the restore's cut, exactly as [`FoldMeta::restored`] takes them back,
    /// and everything else stays. It is the restore of a shard whose own head is at or below the cap: the shard has no
    /// row or file to undo, yet it applied home's global records after the cap, each stamped at home's version and time
    /// ([`FoldMeta::apply_global`]), so the cut is home's, `(restore.position, restore.cap)`, and a catalog it changes
    /// is changed at the restore's own version. The restore is recorded among the lineage's restores, as every shard and
    /// home record it: a version in its undone interval `(position, at)` reads as undone here as on home
    /// ([`FoldMeta::check_not_undone`]), and the shard's next restore names it as its predecessor.
    pub fn restored_global_replica(&self, restore: RestoreRecord) -> Self {
        let Restore { position, cap, at, through, root, kept, scope_change, previous_marker } = restore;
        let mut restored = self.clone();
        let definitions = definitions_set_by(&self.definitions.tables, cap);
        if definitions != self.definitions.tables {
            let changed = super::Basis::new(self.head.cut.basis.database_id(), at);
            restored.definitions = Definitions { tables: definitions, changed: Some(changed) };
        }
        restored.custody.groups = custody_restored_at(&self.custody.groups, position, cap);
        let lineage = &mut restored.lineage;
        let child = kept.as_ref().map(|kept| kept.child);
        lineage.restores.push(Restore { position, cap, at, through, root, kept: child, scope_change, previous_marker });
        if lineage.restores.len() > MAX_RESTORES {
            let evicted = lineage.restores.remove(0);
            lineage.evicted_restore = Some(evicted.mark());
            if let Some(kept) = evicted.kept {
                lineage.kept_names.remove(&kept);
            }
        }
        if let Some(KeptFork { child, name }) = kept {
            lineage.kept_names.insert(child, name);
        }
        restored.read_masks = super::ReadMaskMemo::default();
        restored
    }
}

/// Each table's definitions set by `cap`, without the tables that had none then: what [`FoldMeta::restored`] keeps.
fn definitions_set_by(definitions: &Map<TableRef, Arc<Vec<Defined>>>, cap: Timestamp) -> Map<TableRef, Arc<Vec<Defined>>> {
    definitions.iter().filter_map(|(table, history)| {
        let history = history.iter().filter(|defined| defined.set_by(cap)).cloned().collect::<Vec<_>>();
        (!history.is_empty()).then(|| (table.clone(), Arc::new(history)))
    }).collect()
}

/// Each custody group as a restore to the cut `(position, cap)` leaves it ([`CustodyGroup::restored_at`]).
fn custody_restored_at(
    groups: &Map<CustodyGroupId, Arc<CustodyGroup>>, position: u64, cap: Timestamp,
) -> Map<CustodyGroupId, Arc<CustodyGroup>> {
    groups.iter().filter_map(|(group, record)| Some((*group, Arc::new(record.restored_at(position, cap)?)))).collect()
}

impl Lineage {
    /// The restores this fold keeps, oldest first.
    pub fn restores(&self) -> &[Restore] { &self.restores }

    /// What a change-feed cursor below `floor` missed of the restores: the newest whose record lies at or below
    /// `floor`, of those this fold keeps and the newest it dropped, or [`RestoreCoverage::None`] where it never folded one.
    pub fn restore_coverage(&self, floor: u64) -> RestoreCoverage {
        self.restores.iter().rev().map(Restore::mark).chain(self.evicted_restore)
            .find(|mark| mark.at <= floor)
            .map_or(RestoreCoverage::None, RestoreCoverage::Last)
    }

    /// The newest in-place restore whose undone interval `(cap, marker)` strictly contains `position`, if any.
    pub fn undone_restore(&self, position: u64) -> Option<RestoreMark> {
        self.restores.iter().rev().map(Restore::mark).chain(self.evicted_restore)
            .find(|mark| mark.position < position && position < mark.at)
    }

    /// The marker position of the newest in-place restore folded into this lineage, if any.
    pub fn last_restore_marker(&self) -> Option<u64> {
        self.restores.last().map(|restore| restore.at)
            .or_else(|| self.evicted_restore.map(|mark| mark.at))
    }

    /// If `position` landed inside an undone interval `(cap, marker)` while searching for a batch at or below `time`,
    /// and `time` is at or below that restore's cap, returns the surviving cap position so at-or-below-cap as-of reads
    /// stay readable even before any write commits past the restore marker.
    pub fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64 {
        self.restores.iter().rev().map(Restore::mark).chain(self.evicted_restore)
            .fold(position, |pos, mark| {
                if mark.position < pos && pos <= mark.at && time <= mark.cap { mark.position } else { pos }
            })
    }

    /// The name the fork that keeps a kept restore's undone head is bound to.
    pub fn kept_name(&self, child: &[u8; 16]) -> Option<&str> { self.kept_names.get(child).map(String::as_str) }

    /// Refuses `rtdb/feed-restored` for a change feed resuming after `after` when a restore undid that batch: the
    /// consumer rebuilds from the restore's time, which the refusal carries.
    pub fn check_feed_resume(&self, after: u64) -> Result<()> {
        match self.restores.iter().rev().find(|restore| restore.position < after && after < restore.at) {
            Some(restore) => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/feed-restored",
                "The database was restored to a time before this position; rebuild from the restore's time")
                .with_context("cap", restore.cap.0.into())
                .with_context("position", restore.position.into())
                .with_context("at", restore.at.into())),
            None => Ok(()),
        }
    }

    /// What a change feed resuming after `after` reads next, below `upper`: a cursor inside a restore's undone
    /// interval gets the newest such restore's marker, which outranks a cursor sitting at an older restore's position.
    pub fn feed_restore(&self, after: u64, upper: u64) -> FeedRestore {
        let undone = |restore: &&Restore| restore.position < after && after < restore.at;
        let at_cap = |restore: &&Restore| restore.position == after && after < restore.at;
        let newest = self.restores.iter().rev().find(undone).or_else(|| self.restores.iter().rev().find(at_cap));
        match newest {
            Some(restore) => FeedRestore::Marker(restore.mark()),
            None => FeedRestore::Through(self.restores.iter().map(|restore| restore.position)
                .filter(|position| after < *position).fold(upper, u64::min)),
        }
    }

    /// The page a change feed resuming after `after` reads below `upper`.
    /// Refuses `rtdb/feed-restored` for a cursor inside a restore's undone interval. A cursor at a restore's position
    /// gets its marker whether or not any batch past the record is selected; when `upper` stops short of the record,
    /// the page reads nothing and stays at the cursor rather than land inside the undone interval.
    pub fn feed_bound(&self, after: u64, upper: u64) -> Result<FeedBound> {
        self.check_feed_resume(after)?;
        let restored = match self.feed_restore(after, upper) {
            FeedRestore::Marker(mark) => Some(mark),
            FeedRestore::Through(_) => None,
        };
        if let Some(mark) = restored && upper < mark.at {
            return Ok(FeedBound { restored, through: after, stop: None });
        }
        let next = self.restores.iter()
            .filter(|restore| match restored {
                Some(mark) => restore.position >= mark.at,
                None => restore.position > after,
            })
            .filter(|restore| restore.position < upper)
            .min_by_key(|restore| restore.position);
        Ok(FeedBound { restored, through: next.map_or(upper, |restore| restore.position), stop: next.map(Restore::mark) })
    }
}


impl FoldMeta {
    pub fn undone_restore(&self, position: u64) -> Option<RestoreMark> {
        self.lineage.undone_restore(position)
    }

    pub fn last_restore_marker(&self) -> Option<u64> {
        self.lineage.last_restore_marker()
    }

    pub fn surviving_position_at(&self, position: u64, time: Timestamp) -> u64 {
        self.lineage.surviving_position_at(position, time)
    }

    pub fn check_not_undone(&self, position: u64) -> Result<()> {
        if let Some(mark) = self.lineage.undone_restore(position) {
            let cap_time = (mark.position > 0 && mark.cap != Timestamp::MIN).then_some(mark.cap.0);
            return Err(Anomaly::cut_undone(self.head.cut.basis.database_id(), mark.at, mark.position, cap_time));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::TimedCut as Cut;
    use rtdb_value::coord::Cut as Basis;

    fn at(position: u64, time: i64) -> FoldMeta {
        FoldMeta::new([1; 16]).advance(Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(time) }).unwrap()
    }

    fn restore<K>(cap: i64) -> Restore<K> {
        Restore { position: 3, cap: Timestamp(cap), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None }
    }

    #[test]
    fn a_restore_keeps_the_census_register() -> Result<()> {
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let register = CensusRegister::new(3, vec![CensusGroup { name: "rows".into(), prefix: vec![1] }])?;
        let restored = at(9, 900).with_census_register(register.clone()).restored(restore(300))?;
        assert_eq!(restored.census_register(), &register);
        Ok(())
    }

    #[test]
    fn a_restore_keeps_the_active_census_register_and_its_history() -> Result<()> {
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), prefix: b"a/".to_vec() }])?;
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), prefix: b"b/".to_vec() }])?;
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), prefix: b"c/".to_vec() }])?;
        let meta = FoldMeta::new([1; 16])
            .with_census_register(r1.clone())
            .advance(Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(200) })?
            .with_edited_census(3, Timestamp::MIN, crate::census::CensusFold::empty(r2.clone()))
            .advance(Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(500) })?
            .with_edited_census(6, Timestamp::MIN, crate::census::CensusFold::empty(r3.clone()))
            .advance(Cut { basis: Basis::new([1; 16], 9), system_time: Timestamp(900) })?;

        let to_five = meta.restored(Restore {
            position: 5, cap: Timestamp(500), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(to_five.census_register(), &r3);
        assert_eq!(to_five.census_register_at(2), &r1);
        assert_eq!(to_five.census_register_at(5), &r2);

        let to_two = meta.restored(Restore {
            position: 2, cap: Timestamp(200), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(to_two.census_register(), &r3);
        assert_eq!(to_two.census_register_at(2), &r1);

        assert_eq!(meta.restored_global_replica(Restore {
            position: 0, cap: Timestamp(200), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        }).census_register(), &r3);
        assert_eq!(meta.restored_global_replica(Restore {
            position: 0, cap: Timestamp(500), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        }).census_register(), &r3);
        Ok(())
    }

    #[test]
    fn a_feed_cursor_inside_a_restore_gets_its_marker_and_never_a_page() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        let mark = restored.lineage().restores()[0].mark();
        for after in 4..10 {
            assert_eq!(restored.lineage().feed_restore(after, 12), FeedRestore::Marker(mark), "a cursor at {after} rebuilds from the cap");
        }
        assert_eq!(restored.lineage().feed_restore(10, 12), FeedRestore::Through(12), "a cursor at the record has crossed it");
        Ok(())
    }

    #[test]
    fn a_feed_page_reports_the_marker_even_with_no_batch_past_the_record_and_never_ends_inside_it() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        let mark = restored.lineage().restores()[0].mark();
        assert_eq!(restored.lineage().feed_bound(1, 12)?, FeedBound { restored: None, through: 3, stop: Some(mark) },
            "a page from below the cap ends at the cap");
        assert_eq!(restored.lineage().feed_bound(3, 12)?, FeedBound { restored: Some(mark), through: 12, stop: None },
            "a page from the cap carries the marker whatever it selects past the record");
        assert_eq!(restored.lineage().feed_bound(3, 10)?, FeedBound { restored: Some(mark), through: 10, stop: None },
            "a page from the cap ending exactly at the record still carries the marker");
        assert_eq!(restored.lineage().feed_bound(3, 7)?, FeedBound { restored: Some(mark), through: 3, stop: None },
            "a page that would end inside the undone interval stays at the cap");
        assert_eq!(restored.lineage().feed_bound(5, 12).unwrap_err().code, "rtdb/feed-restored");
        assert_eq!(restored.lineage().feed_bound(10, 12)?, FeedBound { restored: None, through: 12, stop: None });
        Ok(())
    }

    #[test]
    fn a_feed_cursor_at_or_below_the_cap_reaches_the_marker_before_any_page_past_the_record() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        assert_eq!(restored.lineage().feed_restore(1, 12), FeedRestore::Through(3), "a cursor below the cap pages through the cap");
        assert_eq!(restored.lineage().feed_restore(3, 12), FeedRestore::Marker(restored.lineage().restores()[0].mark()),
            "a cursor at the cap gets the marker, and resumes after the record without rebuilding");
        Ok(())
    }

    #[test]
    fn a_restore_stops_the_source_until_it_is_bound_again() -> Result<()> {
        use rtdb_source_state::{
            CredentialRef, Cursor, DecodeEnvironment, Frontier, LaneCursor, MapperSpec, Mark,
            RefusalPolicy, SourceKindId, UpstreamId,
        };
        let upstream = UpstreamId::postgres("sys-1", "app")?;
        let frontier = Frontier::postgres(upstream.clone(), 10)?;
        let cursor = Cursor::single(upstream.clone(), LaneCursor::Through(Mark::stream(40)));
        let bind = |cursor| super::super::FoldMetaEffect::BindSource {
            owner: [1; 16],
            kind: SourceKindId::Postgres,
            settings: Vec::new(),
            credential: CredentialRef::new("lineage/source/1").unwrap(),
            decode_env: DecodeEnvironment::default(),
            mapper: MapperSpec::mirror(vec![]),
            refusal_policy: RefusalPolicy::Halt,
            cursor: Some(cursor),
            frontier: Some(frontier.clone()),
            upstream: Some(upstream.clone()),
            from_start: false,
        };
        let bound = at(9, 900).apply(bind(cursor.clone()))?;
        let restored = bound.restored(restore(300))?;
        assert!(restored.running_source().is_none(), "the cursor is the head's, above the cap");
        assert_eq!(restored.source().cursor(), Some(&cursor));
        let rebound = restored.apply(bind(Cursor::single(upstream, LaneCursor::Through(Mark::stream(12)))))?;
        assert!(rebound.running_source().is_some());
        Ok(())
    }

    #[test]
    fn a_restore_caps_every_file_before_its_record_and_keeps_the_fold_monotone() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        assert_eq!(restored.lineage().inherited_cap(rtdb_value::coord::Version(10)), Some(Timestamp(300)));
        let kept = Restore { kept: Some(KeptFork { child: [7; 16], name: "orders-before".into() }), ..restore(300) };
        let kept = at(9, 900).restored(kept)?;
        assert_eq!(kept.lineage.fork_pins.fork_pin(&[7; 16]).map(|pin| (pin.at, pin.root)), Some((9, [9; 32])),
            "folding the restore pins the undone head for the kept fork in the same record");
        assert_eq!((kept.lineage().restores()[0].kept, kept.lineage().kept_name(&[7; 16])), (Some([7; 16]), Some("orders-before")));
        assert!(kept.named().kept_names.contains_key(&[7; 16]), "the kept fork's name is named state");
        let mut encoded = Vec::new();
        ciborium::into_writer(&kept, &mut encoded).unwrap();
        assert!(!encoded.windows(13).any(|window| window == b"orders-before"), "the fold metadata holds no kept fork's name");
        assert_eq!(restored.lineage().inherited_cap(rtdb_value::coord::Version(11)), None, "a file admitted after the restore is its own");
        assert_eq!(restored.lineage().restores(), &[restore::<[u8; 16]>(300)]);
        assert_eq!(restored.lineage().id(), rtdb_budget::kernel::LineageId([1; 16]), "a restore in place keeps its fork family");
        assert_eq!(at(9, 900).restored(restore(900)).unwrap_err().code, "rtdb/restore-past-head");
        Ok(())
    }

    #[test]
    fn a_cursor_below_the_floor_learns_the_newest_restore_at_or_below_it_even_once_the_fold_dropped_it() -> Result<()> {
        let mut meta = FoldMeta::new([1; 16]);
        assert_eq!(meta.lineage().restore_coverage(u64::MAX), RestoreCoverage::None, "a fold that never restored confirms none");
        let mark = |i: u64| RestoreMark { position: 10 * i + 3, cap: Timestamp(1_000 * i as i64 + 300), at: 10 * i + 10 };
        for i in 0..=MAX_RESTORES as u64 {
            let RestoreMark { position, cap, at } = mark(i);
            let previous_marker = meta.last_restore_marker();
            meta = meta.advance(Cut { basis: Basis::new([1; 16], at - 1), system_time: Timestamp(cap.0 + 600) })?
                .restored(Restore { position, cap, at, through: at - 1, root: [9; 32], kept: None, scope_change: None, previous_marker })?;
        }
        assert_eq!(meta.lineage().restores().len(), MAX_RESTORES);
        assert_eq!(meta.lineage().restore_coverage(9), RestoreCoverage::None, "no restore's record lies at or below the floor");
        assert_eq!(meta.lineage().restore_coverage(10), RestoreCoverage::Last(mark(0)), "the dropped restore still answers");
        assert_eq!(meta.lineage().restore_coverage(25), RestoreCoverage::Last(mark(1)));
        assert_eq!(meta.lineage().restore_coverage(u64::MAX), RestoreCoverage::Last(mark(MAX_RESTORES as u64)));
        let mut encoded = Vec::new();
        ciborium::into_writer(&meta, &mut encoded).unwrap();
        let decoded: FoldMeta = ciborium::from_reader(encoded.as_slice()).unwrap();
        assert_eq!(decoded.lineage().restore_coverage(10), RestoreCoverage::Last(mark(0)), "a root carries the dropped restore");
        Ok(())
    }

    #[test]
    fn a_feed_past_a_restore_sees_it_and_one_resuming_inside_what_it_undid_is_refused() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        assert!(restored.lineage().check_feed_resume(3).is_ok());
        let refused = restored.lineage().check_feed_resume(5).unwrap_err();
        assert_eq!(refused.code, "rtdb/feed-restored", "a consumer resuming inside what the restore undid rebuilds from its time");
        assert!(restored.lineage().check_feed_resume(10).is_ok() && restored.lineage().check_feed_resume(11).is_ok());
        Ok(())
    }


    #[test]
    fn a_revocation_after_the_restores_time_stays_in_force_and_a_group_created_after_it_is_gone() -> Result<()> {
        use crate::meta::fold_meta::{CustodyGroupAt, FoldMetaEffect};
        let cut = |position, time| Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(time) };
        let (revoked, created_late) = ([5; 16], [6; 16]);
        let meta = at(1, 100).apply(FoldMetaEffect::CreateCustodyGroup { group: revoked })?
            .advance(cut(5, 500))?
            .apply(FoldMetaEffect::RevokeCustodyGroup { group: revoked })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: created_late })?
            .advance(cut(9, 900))?;
        let restored = meta.restored(restore(300))?;
        for time in [500, 900, 901, 10_000] {
            assert!(matches!(restored.custody().group_at(revoked, Timestamp(time)), Some(CustodyGroupAt::Revoked(_))),
                "the group revoked after the restore's time reads revoked at {time}");
        }
        assert_eq!(restored.custody().latest_revocation(), meta.custody().latest_revocation());
        for time in [300, 500, 10_000] {
            assert_eq!(restored.custody().group_at(created_late, Timestamp(time)), None);
        }
        Ok(())
    }

    #[test]
    fn nested_restores_chain_predecessor_markers_and_refuse_undone_intervals() -> Result<()> {
        let first = at(9, 900).restored(Restore {
            position: 4, cap: Timestamp(400), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(first.last_restore_marker(), Some(10));
        for p in 0..=4 {
            assert!(first.check_not_undone(p).is_ok(), "position {p} at or below cap stays readable");
        }
        for p in 5..10 {
            let err = first.check_not_undone(p).unwrap_err();
            assert_eq!(err.code, rtdb_value::error::CUT_UNDONE);
            assert_eq!(err.context.get("restored-marker").and_then(|v| v.as_u64()), Some(10));
            assert_eq!(err.context.get("cap-position").and_then(|v| v.as_u64()), Some(4));
        }
        assert!(first.check_not_undone(10).is_ok(), "marker itself is readable");

        // Second restore missing predecessor link is refused.
        let after_first = first.advance(Cut { basis: Basis::new([1; 16], 12), system_time: Timestamp(1_200) })?;
        assert_eq!(after_first.restored(Restore {
            position: 2, cap: Timestamp(200), at: 13, through: 12, root: [8; 32], kept: None, scope_change: None, previous_marker: None,
        }).unwrap_err().code, "rtdb/restore-chain");

        // Nested restore back to cap 2 at marker 13 links to predecessor marker 10.
        let nested = after_first.restored(Restore {
            position: 2, cap: Timestamp(200), at: 13, through: 12, root: [8; 32], kept: None, scope_change: None, previous_marker: Some(10),
        })?;
        assert_eq!(nested.last_restore_marker(), Some(13));
        assert_eq!(nested.lineage().restores()[0].previous_marker, None);
        assert_eq!(nested.lineage().restores()[1].previous_marker, Some(10));
        for p in 0..=2 {
            assert!(nested.check_not_undone(p).is_ok(), "position {p} at or below nested cap stays readable");
        }
        for p in 3..13 {
            let err = nested.check_not_undone(p).unwrap_err();
            assert_eq!(err.code, rtdb_value::error::CUT_UNDONE);
            assert_eq!(err.context.get("restored-marker").and_then(|v| v.as_u64()), Some(13));
            assert_eq!(err.context.get("cap-position").and_then(|v| v.as_u64()), Some(2));
        }
        assert!(nested.check_not_undone(13).is_ok());
        Ok(())
    }
}
