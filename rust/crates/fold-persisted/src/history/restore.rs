//! Restoring a database in place, to a time in its own history.
//!
//! A restore keeps the database id, its log, its keys and every piece of monotone or erasure state: erase
//! deadlines, notices, ancestors, fork pins, custody revocations and transfers, and the Store floors. It ends the history
//! pins and scoped holds whose target it undid, and keeps every other.
//! It keeps every row and definition of a table declared exempt from restores, and is refused below the newest of those definitions.
//! It rolls the other definitions back to those set through the restore's version, drops the custody groups created after it that
//! nothing has revoked or released, and caps every file the catalog admitted up to the restore as a fork caps its
//! parent's, so the history after that time reads as never written; erases are never capped, so an erase between that
//! time and the restore stays applied.

use std::sync::Arc;

use rtdb_history::basis::{RestoreLink, UndoneSpan, restored_at};
use rtdb_history::lineage::RestoreMark;
use rtdb_history::lineage::restore::RestoreScopeChange;

use rtdb_value::{cut_selection::{FloorHeld, floor_held}, error::{Anomaly, Result}, id::TableRef, timestamp::Timestamp};
use serde::{Deserialize, Serialize};
use rtdb_history::lineage::fork_pins::PinnedRoot;

use rtdb_value::coord::{Cut as Basis, TimedCut};

use crate::{history::DbHead, meta::{Defined, Map}};
use rtdb_catalog::ForkCap;

use super::lineage::EvictedRestore;
use super::{Definitions, Head, HostRegisters, IndexHead, Lineage};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod chain;
pub use chain::MAX_RESTORES;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_page;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lookup;
pub(super) use lookup::Asked;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_cut;
use restore_cut::{Folded, RestoreCut};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod restore_step;
use restore_step::{FeedReport, StagingEdit, StagingRelease};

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
    /// The R127 instant assigned to the signed marker. Only a synthetic birth has no commit instant.
    pub marker_commit: Option<Timestamp>,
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

/// What one change-feed page over `(after, upper]` reports of the restores: the marker it delivers ahead of any
/// batch, and the position it reads through. A page stops at the next restore's `position`, recorded as `stop`, so
/// that the next page from there reports that restore before reading past its record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedBound {
    pub restored: Option<RestoreMark>,
    pub through: u64,
    pub stop: Option<RestoreMark>,
}

impl<K> Restore<K> {
    pub fn mark(&self) -> RestoreMark {
        restored_at::restored(self.position, self.cap, self.at, self.scope_change.as_ref().map(|scope| scope.cut_time_micros))
    }

    pub fn link(&self) -> RestoreLink {
        self.mark().link(self.marker_commit)
    }

    fn named(&self) -> chain::Named { (self.previous_marker, self.link()) }
}

impl EvictedRestore {
    fn of<K>(whole: &Restore<K>) -> Self { Self { link: whole.link(), previous_marker: whole.previous_marker } }

    fn named(&self) -> chain::Named { (self.previous_marker, self.link) }
}

impl DbHead {
    /// Authenticated restore links, newest first, including those evicted from the feed window.
    pub fn restore_links(&self) -> impl DoubleEndedIterator<Item = RestoreLink> + '_ {
        self.lineage().restore_links()
    }

    pub fn last_restore_commit(&self) -> Option<Timestamp> {
        self.restore_links().find_map(|link| link.marker_commit)
    }

    /// This fold restored by `restore`, whose record lies above its head: the in-place succession of the line, applied by
    /// [`IndexHead::restore_in_place`].
    /// The host registers are kept: the census declarations, whose recount at the cap the marker's census section installs,
    /// and the reservation journal, in which a ticket at or below the marker is refused `ReservationRestored`.
    pub fn restored(&self, restore: RestoreRecord) -> Result<Self> {
        let Head { index: _, rest: HostRegisters(_, _) } = self;
        let head = self.index.cut;
        restore.require_goes_back(head, self.lineage())?;
        let mut next = self.clone();
        next.index_mut().restore_in_place(restore, head.basis)?;
        Ok(next)
    }

    /// Installs the ledger transition bound into the restore marker after rewinding the other registers.
    pub fn with_restore_staging(
        mut self, predecessor: &super::StagingRoot, edit: Option<super::StagingRootEdit>,
    ) -> Result<Self> {
        let stated = edit.as_ref().map(|edit| StagingEdit {
            charged: edit.next.charged_bytes(),
            decided: edit.decision_time().is_some(),
            released: edit.next.release_ledger().is_some(),
            same_ledger: edit.next.release_ledger() == predecessor.release_ledger(),
        });
        match (restore_step::staging_release(predecessor.charged_bytes(), stated), edit) {
            (StagingRelease::Keep, _) => {}
            (StagingRelease::Apply, Some(edit)) => self.index_mut().staging = edit.apply(predecessor)?,
            (StagingRelease::Apply | StagingRelease::Refuse, _) =>
                return Err(super::invalid("The restore marker does not bind its staging release")),
        }
        Ok(self)
    }

}

impl<K> Restore<K> {
    /// Refuses a restore that does not go back from `head`, the head of the line whose restores `lineage` holds.
    pub(super) fn require_goes_back(&self, head: TimedCut, lineage: &Lineage) -> Result<()> {
        let restore = RestoreCut { position: self.position, cap: self.cap, at: self.at, commit: self.marker_commit };
        let folded = Folded {
            position: head.basis.position(), time: head.system_time,
            last_restore: lineage.restore_links().find_map(|link| link.marker_commit),
        };
        if restore.goes_back(folded) { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::RESTORE_PAST_HEAD, "A restore goes back to a batch below the head it restores"))
    }
}

impl IndexHead {
    /// The carry policy of an in-place restore, the succession of a line by itself, and its one application: every register of
    /// the head is named with its class and the operation that class takes on it, as
    /// [`DbHead::fork_child_at_root_with_valid_time`] declares a fork birth's, so a register added to the head does not compile
    /// until both successions classify it, and no class can name an operation another path applies. [`DbHead::restored`]
    /// and the index fold of a `Restored` section both restore through it. `changed` is the head the restore folds over.
    /// - `rewind`: the register as it stood at the cap;
    /// - `keep`: the register as it stood before the marker, because it is forgetting state, monotone evidence, a claim register or
    ///   configuration;
    /// - `end`: a claim register, kept except for the claims the restore record ends;
    /// - `clear`: emptied, because nothing at the cap can still own it.
    ///
    /// Every row rewinds under the lineage's cap except those of the tables that survive a restore
    /// ([`DbHead::outlives_restore`]), which stay in place. A receipt is the evidence that its key was used: a lookup
    /// answers one the restore undid as a redacted row (`Lineage::receipt_undone`). A copy under a retention hold is all that is
    /// left of a source whose erase stays applied. Fork claims are kept: a linked fork child keeps its fork pin and birth cut.
    /// The restore record is the durable end of every session and hold claim whose target lies in the undone interval
    /// (`spec/history.allium` `RecordInPlaceRestore`, M30): its consumer rebuilds from the cap and re-enrolls under the same name.
    pub(crate) fn restore_in_place(&mut self, restore: RestoreRecord, changed: Basis) -> Result<()> {
        let (position, cap, at) = (restore.position, restore.cap, restore.at);
        let database = changed.database_id();
        let IndexHead {
            cut: _, // keep: the head stays below the marker, which the catalog advances to (`HeadState::restored`)
            witness: _, // keep: keeper-witnessed bounds on now are monotone
            lineage, // keep, with the restore's link, and a cap on every file admitted before its record
            definitions, // rewind, except those of the tables exempt from restores
            retention, // end: session and hold claims targeting the undone interval; keep the window and the raised floor
            admitted: _, // keep: schema admission is monotone
            erasure: _, // keep: an erase between the cap and the marker stays applied
            grouped_expiry_carries: _, // keep: payload-free summaries of applied erases
            text_epochs, // rewind
            row_addresses, // rewind: positions in the undone interval answer no feed; the line stays signed from where it was
            staging, // clear the pending publication; keep the release ledger
            catalog: _, // keep: the catalog head folds its own records
            generation_floors: _, // keep: purge frontiers are monotone
            global_generations, // rewind
            owner_counters, // rewind
            custody_edep, // rewind
            revocations: _, // keep: terminal Control facts
            fence_floors, // keep entries and seals; clear confirmations
            live: _, // keep: the marker's census section replaces it
            limits: _, // keep: configuration
            structural_epochs, // keep and advance every epoch: they never rewind, and the restored state differs from every observed one
            decided_through, // advance: the marker changes what the database answers
            index_rows: _, // keep: a restore takes and leaves an inherited row together with its entries
            cold_index, // keep: cold manifests stay referenced, and the restore's cap clips each one whole
            instant_series, // rewind: drop RTDBTS04 blocks and cut-stamped retraction deltas committed after the restore cap
        } = self;
        if !cold_index.lies_under(rtdb_value::coord::Version(at)) {
            return Err(cold_index.past_marker(rtdb_value::coord::Version(at)));
        }
        definitions.require_exempt_defined_by(position)?;
        lineage.restore(restore)?;
        definitions.restore(position, changed);
        global_generations.rewind(rtdb_value::coord::Version(position));
        owner_counters.rewind(rtdb_value::coord::Version(position));
        custody_edep.rewind(rtdb_value::coord::Version(position));
        text_epochs.rewind(rtdb_value::coord::Version(position))?;
        row_addresses.rewind(rtdb_value::coord::Version(position));
        *staging = staging.without_pending();
        fence_floors.0.reset_confirmations();
        retention.end_undone_claims(database, position, cap);
        structural_epochs.advance_all(rtdb_value::coord::Version(at));
        decided_through.decide(rtdb_value::coord::Version(at));
        instant_series.rewind(rtdb_value::coord::Version(position))?;
        Ok(())
    }
}

impl Definitions {
    /// The definitions home's restore to `cap` keeps, those set by `cap`, the catalog changed at the head `changed`.
    pub(crate) fn restore(&mut self, cap: u64, changed: Basis) {
        self.tables = definitions_set_by(&self.tables, cap);
        self.changed = Some(changed);
        self.typed = Default::default();
    }

}

/// Each table's definitions set by `cap`, without the tables that had none then: what a restore keeps. The tables exempt from
/// restores have no later one ([`Definitions::require_exempt_defined_by`]).
fn definitions_set_by(definitions: &Map<TableRef, Arc<Vec<Defined>>>, cap: u64) -> Map<TableRef, Arc<Vec<Defined>>> {
    definitions.iter().filter_map(|(table, history)| {
        let history = history.iter().filter(|defined| defined.line().reached_by(cap)).cloned().collect::<Vec<_>>();
        (!history.is_empty()).then(|| (table.clone(), Arc::new(history)))
    }).collect()
}

/// Refuses a change feed that `mark` interrupts: the consumer rebuilds from the restore's time, which the refusal carries.
pub fn feed_restored(mark: RestoreMark) -> Anomaly {
    Anomaly::from_code(crate::errors::FEED_RESTORED,
        "The database was restored to a time before this position; rebuild from the restore's time")
        .with_context("cap", mark.cap.0.into())
        .with_context("position", mark.position.into())
        .with_context("at", mark.at.into())
}

impl Lineage {
    /// Home's restore folded into the lineage: it must name its predecessor restore marker, it pins the restored root
    /// for the fork that keeps the undone head, it is recorded among the restores, and it caps every file the catalog
    /// admitted before its record. The birth edge, depth, ancestors and earlier caps stay as they were.
    /// Its cap must survive: a cap strictly inside an earlier restore's undone interval, kept or evicted, would reinstate what
    /// that restore undid, and is refused `rtdb/restore-chain` as writer selection refuses it (`History::open_basis`).
    pub(crate) fn restore(&mut self, restore: RestoreRecord) -> Result<()> {
        let (position, cap, at) = (restore.position, restore.cap, restore.at);
        if let Some(undone) = self.undone_restore(position) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_CHAIN, "A restore's cap lies inside what an earlier restore undid")
                .with_context("cap-position", position.into())
                .with_context("restored-marker", undone.at.into()));
        }
        if !restore.link().follows(self.restore_links().next(), restore.previous_marker) {
            return Err(Anomaly::from_code(crate::errors::RESTORE_CHAIN, "A restore must name its predecessor restore marker"));
        }
        if let Some(kept) = &restore.kept {
            self.fork_pins.pin_fork(kept.child, PinnedRoot { at: rtdb_value::coord::Lsn(restore.through), root: restore.root })?;
        }
        self.record_restore(restore);
        self.caps.add_restore(ForkCap { at, position, system_time: cap, valid_time: None });
        Ok(())
    }

    /// Records `restore` among the restores the change feeds report, evicting the oldest past [`MAX_RESTORES`] with
    /// its kept name, and names the fork that keeps its undone head.
    pub(crate) fn record_restore(&mut self, restore: RestoreRecord) {
        let Restore { position, cap, marker_commit, at, through, root, kept, scope_change, previous_marker } = restore;
        let next = Restore { position, cap, marker_commit, at, through, root, kept: kept.as_ref().map(|kept| kept.child), scope_change, previous_marker };
        let evicted = chain::keep(&mut self.evicted_restore, &mut self.restores, next, EvictedRestore::of);
        if let Some(unpinned) = evicted.and_then(|whole| whole.kept) { self.kept_names.remove(&unpinned); }
        if let Some(KeptFork { child, name }) = kept {
            self.kept_names.insert(child, name);
        }
    }
}

impl Lineage {
    /// Reopen the original chain across the compact and full records.
    /// Later valid intervals either subsume an earlier interval or start at or beyond its marker.
    pub(super) fn validate_restore_chain(&self) -> Result<()> {
        if !chain::valid(&self.evicted_restore, &self.restores, EvictedRestore::named, Restore::named) {
            return Err(super::snapshots::invalid("The retained restores do not form a complete history"));
        }
        Ok(())
    }

    /// The restores this fold keeps, oldest first.
    pub fn restores(&self) -> &[Restore] { &self.restores }

    pub fn restore_links(&self) -> impl DoubleEndedIterator<Item = RestoreLink> + '_ {
        self.restores.iter().rev().map(Restore::link).chain(self.evicted_restore.iter().rev().map(|entry| entry.link))
    }

    /// The newest restore of this database that is asked for, kept or evicted alike.
    pub(super) fn newest(&self, asked: Asked) -> Option<RestoreLink> {
        lookup::newest(&self.evicted_restore, &self.restores, EvictedRestore::named, Restore::named, asked)
    }

    /// The marker of the newest restore of this database or of the history it was born from.
    pub(crate) fn last_undo(&self) -> Option<u64> {
        lookup::last_undo(
            &self.evicted_restore, &self.restores, EvictedRestore::named, Restore::named, self.inherited_restore,
        )
    }

    /// Whether a restore that is asked for was done, in this database or in the history it was born from.
    pub(super) fn was_restored(&self, asked: Asked) -> bool {
        lookup::done(
            &self.evicted_restore, &self.restores, EvictedRestore::named, Restore::named, &self.inherited_undone, asked,
        )
    }

    /// The restore before the birth of this database that undid `position`, where the birth cut reaches its cap
    /// ([`lookup::before_birth`]). A position whose restore went back to a cap above the birth cut never was one of this database.
    pub(crate) fn undone_before_birth(&self, position: u64) -> Option<UndoneSpan> {
        let birth = restore_step::birth_cut(self.ancestors.first().map(|parent| parent.forked_at));
        lookup::before_birth(&self.inherited_undone, position, birth)
    }

    /// What a change-feed cursor below `floor` missed of the restores: the newest whose record lies at or below
    /// `floor`, of those this fold keeps and the newest it dropped, or [`RestoreCoverage::None`] where it never folded one.
    pub fn restore_coverage(&self, floor: u64) -> RestoreCoverage {
        self.newest(Asked::MarkedBy(floor)).map(RestoreLink::mark).map_or(RestoreCoverage::None, RestoreCoverage::Last)
    }

    /// The newest in-place restore whose undone interval `(cap, marker)` strictly contains `position`, if any.
    pub fn undone_restore(&self, position: u64) -> Option<RestoreMark> {
        self.newest(Asked::Undone(position)).map(RestoreLink::mark)
    }

    /// The marker position of the newest in-place restore folded into this lineage, if any.
    pub fn last_restore_marker(&self) -> Option<u64> {
        self.newest(Asked::ANY).map(|link| link.marker.0)
    }

    /// The incarnation that every later version belongs to: the marker of the newest restore, or 0 at birth.
    pub fn newest_incarnation(&self) -> u64 { restore_step::incarnation(self.last_restore_marker()) }

    /// The name the fork that keeps a kept restore's undone head is bound to.
    #[cfg(test)]
    pub fn kept_name(&self, child: &[u8; 16]) -> Option<&str> { self.kept_names.get(child).map(String::as_str) }

    /// Refuses `rtdb/feed-restored` for a change feed resuming after `after` when a restore undid that batch, kept or evicted
    /// alike: the consumer rebuilds from the restore's time, which the refusal carries. Eviction bounds what the fold keeps of a
    /// restore for its kept fork, never what a feed learns of it.
    pub fn check_feed_resume(&self, after: u64) -> Result<()> {
        match self.undone_restore(after) {
            Some(mark) => Err(feed_restored(mark)),
            None => Ok(()),
        }
    }

    /// The restore that a change feed resuming after `after` reports before any page: the newest that undid the cursor, else
    /// the newest that the cursor is the cap of. A cursor at the cap resumes past the marker with no rebuild, unless an erase
    /// of the interval removed a row its reader may hold (`PastRestore`). One above it rebuilds from the cap.
    /// Kept and evicted restores are judged alike.
    pub fn feed_restore(&self, after: u64) -> Option<RestoreMark> {
        let undone = self.undone_restore(after);
        let at_cap = self.newest(Asked::RestoredTo(after)).map(RestoreLink::mark);
        match restore_step::feed_report(undone.is_some(), at_cap.is_some()) {
            FeedReport::Undone => undone,
            FeedReport::AtCap => at_cap,
            FeedReport::Nothing => None,
        }
    }

    /// The page a change feed resuming after `after` reads below `upper` ([`feed_page::page`]).
    /// Refuses `rtdb/feed-restored` for a cursor inside a restore's undone interval. A cursor at a restore's position
    /// gets its marker whether or not any batch past the record is selected; when `upper` stops short of the record,
    /// the page reads nothing and stays at the cursor rather than land inside the undone interval.
    pub fn feed_bound(&self, after: u64, upper: u64) -> Result<FeedBound> {
        self.check_feed_resume(after)?;
        let page = feed_page::page(
            &self.evicted_restore, &self.restores, EvictedRestore::named, Restore::named, after, upper,
        );
        Ok(FeedBound {
            restored: page.restored.map(RestoreLink::mark), through: page.through, stop: page.stop.map(RestoreLink::mark),
        })
    }

    /// Whether a restore of this database has its marker above `position`.
    pub fn restored_after(&self, position: u64) -> bool { self.newest(Asked::MarkedAfter(position)).is_some() }
}


impl DbHead {
    pub fn undone_restore(&self, position: u64) -> Option<RestoreMark> {
        self.index.lineage.undone_restore(position)
    }

    /// The version of the newest `Restored` record this head folded, kept or evicted: the predecessor the next `Restored` names
    /// (engine audit A9). It is a version of the line, never the log position the record lies at, which the retained restore index
    /// resolves it to.
    pub fn last_restore_marker(&self) -> Option<rtdb_value::coord::Version> {
        self.index.lineage.last_restore_marker().map(rtdb_value::coord::Version)
    }

    /// [`Lineage::newest_incarnation`].
    pub fn newest_incarnation(&self) -> u64 { self.index.lineage.newest_incarnation() }

    /// Whether a restore that this head folded, kept or evicted, has its marker above `position`.
    pub fn restored_after(&self, position: u64) -> bool { self.index.lineage.restored_after(position) }

    /// Refuses a position that a restore undid, of this database or of the history it was born from. The birth keeps no time of
    /// an inherited cap, so only [`crate::persisted::open_basis`] names it.
    pub fn check_not_undone(&self, position: u64) -> Result<()> {
        if let Some(mark) = self.index.lineage.undone_restore(position) {
            let cap_time = mark.cap_time_micros();
            return Err(Anomaly::cut_undone(self.index.cut.basis.database_id(), mark.at, mark.position, cap_time));
        }
        if let Some(span) = self.index.lineage.undone_before_birth(position) {
            return Err(Anomaly::cut_undone(self.index.cut.basis.database_id(), span.marker, span.cap, None));
        }
        Ok(())
    }

    /// The cap of the restore that undid `position`, if [`Self::check_not_undone`] refuses it.
    pub(crate) fn undone_cap(&self, position: u64) -> Option<u64> {
        let lineage = &self.index.lineage;
        restore_step::undone_cap(
            lineage.undone_restore(position).map(|mark| mark.position),
            lineage.undone_before_birth(position).map(|span| span.cap),
        )
    }

    /// The refusal of the newest restore that undid `position`, in this database or in the history it was born from. It also
    /// names a restore whose cap this database does not hold, so a floor that such a restore undid is never taken as seen.
    pub fn undone_in_history(&self, position: u64) -> Option<Anomaly> {
        if let Err(undone) = self.check_not_undone(position) { return Some(undone); }
        self.index.lineage.inherited_undone.iter().find(|span| span.contains(position))
            .map(|span| Anomaly::cut_undone(self.index.cut.basis.database_id(), span.marker, span.cap, None))
    }

    /// The refusal of a read that must see `floor`, where a restore undid it. It names the floor as well as the restore.
    pub fn undone_floor(&self, floor: u64) -> Option<Anomaly> {
        self.undone_in_history(floor).map(|undone| undone.with_context("floor", floor.into()))
    }

    /// What a read at `resolved` answers to a caller that must see `floor`, where this history has applied `head`.
    pub fn floor_held(&self, head: u64, resolved: u64, floor: u64) -> FloorHeld<Anomaly> {
        floor_held(self.undone_floor(floor), head, resolved, floor)
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::coord::{TimedCut as Cut, Version};
    use rtdb_value::coord::Cut as Basis;

    fn at(position: u64, time: i64) -> DbHead {
        DbHead::genesis([1; 16]).advance(Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(time) }).unwrap()
    }

    fn restore<K>(cap: i64) -> Restore<K> {
        Restore { position: 3, cap: Timestamp(cap), marker_commit: Some(Timestamp(cap + 1_000)), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None }
    }

    #[test]
    fn a_restore_keeps_the_census_register() -> Result<()> {
        use rtdb_value::census::{CensusGroup, CensusRegister};

        let register = CensusRegister::new(3, vec![CensusGroup { name: "rows".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(vec![1]) }])?;
        let restored = at(9, 900).with_census_register(register.clone()).restored(restore(300))?;
        assert_eq!(restored.census_register(), &register);
        Ok(())
    }

    #[test]
    fn a_restore_keeps_the_active_census_register_and_its_history() -> Result<()> {
        use rtdb_value::census::{CensusGroup, CensusRegister};

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) }])?;
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) }])?;
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"c".to_vec()) }])?;
        let meta = DbHead::genesis([1; 16])
            .with_census_register(r1.clone())
            .advance(Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(200) })?
            .with_edited_census(3, crate::census::CensusFold::empty(r2.clone()))?
            .advance(Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(500) })?
            .with_edited_census(6, crate::census::CensusFold::empty(r3.clone()))?
            .advance(Cut { basis: Basis::new([1; 16], 9), system_time: Timestamp(900) })?;

        let to_five = meta.restored(Restore {
            position: 5, cap: Timestamp(500), marker_commit: Some(Timestamp(500 + 1_000)), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(to_five.census_register(), &r3);
        assert_eq!(to_five.census_register_at(2), &r1);
        assert_eq!(to_five.census_register_at(5), &r2);

        let to_two = meta.restored(Restore {
            position: 2, cap: Timestamp(200), marker_commit: Some(Timestamp(200 + 1_000)), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(to_two.census_register(), &r3);
        assert_eq!(to_two.census_register_at(2), &r1);

        Ok(())
    }

    #[test]
    fn a_feed_cursor_inside_a_restore_gets_its_marker_and_never_a_page() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        let mark = restored.lineage().restores()[0].mark();
        for after in 4..10 {
            assert_eq!(restored.lineage().feed_restore(after), Some(mark), "a cursor at {after} rebuilds from the cap");
        }
        assert_eq!(restored.lineage().feed_restore(10), None, "a cursor at the record has crossed it");
        Ok(())
    }

    #[test]
    fn a_floor_inside_a_restore_is_refused_with_its_marker_and_cap() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        let judged = |floor| restored.floor_held(20, 20, floor);
        for floor in 4..10 {
            let undone = Anomaly::cut_undone([1; 16], 10, 3, Some(300)).with_context("floor", floor.into());
            assert_eq!(judged(floor), FloorHeld::Undone(undone), "a floor at {floor}");
        }
        for floor in [3, 10, 20] { assert_eq!(judged(floor), FloorHeld::Held, "a floor at {floor}"); }
        assert_eq!(judged(21), FloorHeld::HeadBehind);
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
        assert_eq!(restored.lineage().feed_bound(5, 12).unwrap_err().code.name, "rtdb/feed-restored");
        assert_eq!(restored.lineage().feed_bound(10, 12)?, FeedBound { restored: None, through: 12, stop: None });
        Ok(())
    }

    #[test]
    fn a_feed_cursor_at_or_below_the_cap_reaches_the_marker_before_any_page_past_the_record() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        assert_eq!(restored.lineage().feed_restore(1), None, "a cursor below the cap pages through the cap");
        assert_eq!(restored.lineage().feed_restore(3), Some(restored.lineage().restores()[0].mark()),
            "a cursor at the cap gets the marker, and resumes after the record without rebuilding");
        Ok(())
    }

    #[test]
    fn a_restore_caps_every_file_before_its_record_and_keeps_the_fold_monotone() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        assert_eq!(restored.lineage().inherited_cap(rtdb_value::coord::Version(10)), Some(ForkCap { at: 10, position: 3, system_time: Timestamp(300), valid_time: None }));
        let kept = Restore { kept: Some(KeptFork { child: [7; 16], name: "orders-before".into() }), ..restore(300) };
        let kept = at(9, 900).restored(kept)?;
        assert_eq!(kept.lineage().fork_pins.fork_pin(&[7; 16]).map(|pin| (pin.at.0, pin.root)), Some((9, [9; 32])),
            "folding the restore pins the undone head for the kept fork in the same record");
        assert_eq!((kept.lineage().restores()[0].kept, kept.lineage().kept_name(&[7; 16])), (Some([7; 16]), Some("orders-before")));
        let snapshots = kept.snapshots()?;
        let named = |section: &&rtdb_history::Section| crate::history::IndexHead::is_named_snapshot(section.family());
        assert!(snapshots.sections().iter().filter(named).any(|section| section.bytes().windows(13).any(|window| window == b"orders-before")),
            "the kept fork's name is named state");
        assert!(!snapshots.sections().iter().filter(|section| !named(section)).any(|section| section.bytes().windows(13).any(|window| window == b"orders-before")),
            "no top-page register snapshot holds a kept fork's name");
        assert_eq!(DbHead::restore(&snapshots, &crate::catalog::roots::base_inventory())?.lineage().kept_name(&[7; 16]), Some("orders-before"));
        assert_eq!(restored.lineage().inherited_cap(rtdb_value::coord::Version(11)), None, "a file admitted after the restore is its own");
        assert_eq!(restored.lineage().restores(), &[restore::<[u8; 16]>(300)]);
        assert_eq!(restored.lineage().id(), rtdb_keys::names::LineageId([1; 16]), "a restore in place keeps its fork family");
        let tied = at(9, 900).restored(restore(900))?;
        assert_eq!(tied.lineage().inherited_cap(Version(10)), Some(ForkCap { at: 10, position: 3, system_time: Timestamp(900), valid_time: None }));
        for invalid in [
            restore(901), Restore { position: 10, ..restore(300) }, Restore { at: 9, ..restore(300) },
            Restore { marker_commit: Some(Timestamp(900)), ..restore(300) },
        ] {
            assert_eq!(at(9, 900).restored(invalid).unwrap_err().code, crate::errors::RESTORE_PAST_HEAD);
        }
        Ok(())
    }

    #[test]
    fn a_cursor_below_the_floor_learns_the_newest_restore_at_or_below_it_even_once_the_fold_dropped_it() -> Result<()> {
        let mut meta = DbHead::genesis([1; 16]);
        assert_eq!(meta.lineage().restore_coverage(u64::MAX), RestoreCoverage::None, "a fold that never restored confirms none");
        let mark = |i: u64| RestoreMark { position: 10 * i + 3, cap: Timestamp(1_000 * i as i64 + 300), at: 10 * i + 10 };
        for i in 0..=MAX_RESTORES as u64 {
            let RestoreMark { position, cap, at } = mark(i);
            let previous_marker = meta.last_restore_marker().map(|marker| marker.0);
            meta = meta.advance(Cut { basis: Basis::new([1; 16], at - 1), system_time: Timestamp(cap.0 + 600) })?
                .restored(Restore { position, cap, marker_commit: Some(Timestamp(cap.0 + 700)), at, through: at - 1, root: [9; 32], kept: None, scope_change: None, previous_marker })?;
        }
        assert_eq!(meta.lineage().restores().len(), MAX_RESTORES);
        assert_eq!(meta.lineage().restore_coverage(9), RestoreCoverage::None, "no restore's record lies at or below the floor");
        assert_eq!(meta.lineage().restore_coverage(10), RestoreCoverage::Last(mark(0)), "the dropped restore still answers");
        assert_eq!(meta.lineage().restore_coverage(25), RestoreCoverage::Last(mark(1)));
        assert_eq!(meta.lineage().restore_coverage(u64::MAX), RestoreCoverage::Last(mark(MAX_RESTORES as u64)));
        let decoded = DbHead::restore(&meta.snapshots()?, &crate::catalog::roots::base_inventory())?;
        assert_eq!(decoded.lineage().restore_coverage(10), RestoreCoverage::Last(mark(0)), "a root carries the dropped restore");
        Ok(())
    }

    #[test]
    fn the_newest_marker_tells_restores_apart_once_the_fold_keeps_only_max_restores() -> Result<()> {
        let mut meta = DbHead::genesis([1; 16]);
        let mut folded = Vec::new();
        for i in 0..=MAX_RESTORES as u64 + 1 {
            let (position, at, cap) = (10 * i + 3, 10 * i + 10, Timestamp(1_000 * i as i64 + 300));
            let previous_marker = meta.last_restore_marker().map(|marker| marker.0);
            meta = meta.advance(Cut { basis: Basis::new([1; 16], at - 1), system_time: Timestamp(cap.0 + 600) })?
                .restored(Restore { position, cap, marker_commit: Some(Timestamp(cap.0 + 700)), at, through: at - 1, root: [9; 32], kept: None, scope_change: None, previous_marker })?;
            folded.push((meta.lineage().restores().len(), meta.last_restore_marker()));
        }
        let (before, after) = (&folded[folded.len() - 2], &folded[folded.len() - 1]);
        assert_eq!(before.0, after.0, "the kept restores saturate, so their count names no restore");
        assert_ne!(before.1, after.1, "the newest marker still tells the two heads apart");
        Ok(())
    }

    #[test]
    fn a_feed_cursor_inside_an_evicted_restore_still_gets_its_marker() -> Result<()> {
        let mut meta = DbHead::genesis([1; 16]);
        for i in 0..=MAX_RESTORES as u64 {
            let (position, at, cap) = (10 * i + 3, 10 * i + 10, Timestamp(1_000 * i as i64 + 300));
            let previous_marker = meta.last_restore_marker().map(|marker| marker.0);
            meta = meta.advance(Cut { basis: Basis::new([1; 16], at - 1), system_time: Timestamp(cap.0 + 600) })?
                .restored(Restore { position, cap, marker_commit: Some(Timestamp(cap.0 + 700)), at, through: at - 1, root: [9; 32], kept: None, scope_change: None, previous_marker })?;
        }
        assert_eq!(meta.lineage().restores()[0].position, 13, "the first restore left the kept restores");
        let first = RestoreMark { position: 3, cap: Timestamp(300), at: 10 };
        assert_eq!(meta.lineage().check_feed_resume(5).unwrap_err().code, crate::errors::FEED_RESTORED,
            "a consumer that applied undone batches rebuilds however many restores followed");
        assert_eq!(meta.lineage().feed_restore(3), Some(first), "a cursor at the evicted cap gets its marker");
        let bound = meta.lineage().feed_bound(3, u64::MAX)?;
        assert_eq!((bound.restored, bound.stop.map(|mark| mark.position)), (Some(first), Some(13)));
        assert_eq!(meta.lineage().feed_bound(1, 9)?.through, 3, "a page below the evicted cap stops at it");
        Ok(())
    }

    #[test]
    fn a_restore_cap_inside_an_earlier_undone_interval_is_refused() -> Result<()> {
        let first = at(9, 900).restored(Restore {
            position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        let head = first.advance(Cut { basis: Basis::new([1; 16], 12), system_time: Timestamp(1_200) })?;
        let again = |position: u64, cap: i64| head.restored(Restore {
            position, cap: Timestamp(cap), marker_commit: Some(Timestamp(1_300)), at: 13, through: 12, root: [8; 32], kept: None, scope_change: None, previous_marker: Some(10),
        });
        for undone in 4..10 {
            assert_eq!(again(undone, 400).unwrap_err().code, crate::errors::RESTORE_CHAIN, "cap {undone} lies inside (3, 10)");
        }
        assert!(again(3, 300).is_ok(), "the earlier cap survives");
        assert!(again(10, 1_100).is_ok(), "the earlier marker survives");
        Ok(())
    }

    #[test]
    fn a_feed_past_a_restore_sees_it_and_one_resuming_inside_what_it_undid_is_refused() -> Result<()> {
        let restored = at(9, 900).restored(restore(300))?;
        assert!(restored.lineage().check_feed_resume(3).is_ok());
        let refused = restored.lineage().check_feed_resume(5).unwrap_err();
        assert_eq!(refused.code.name, "rtdb/feed-restored", "a consumer resuming inside what the restore undid rebuilds from its time");
        assert!(restored.lineage().check_feed_resume(10).is_ok() && restored.lineage().check_feed_resume(11).is_ok());
        Ok(())
    }


    #[test]
    fn a_first_restore_cannot_claim_a_missing_predecessor() {
        let mut orphan = restore(300);
        orphan.previous_marker = Some(6);
        assert_eq!(at(9, 900).restored(orphan).unwrap_err().code, crate::errors::RESTORE_CHAIN);
    }

    #[test]
    fn nested_restores_chain_predecessor_markers_and_refuse_undone_intervals() -> Result<()> {
        let first = at(9, 900).restored(Restore {
            position: 4, cap: Timestamp(400), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        assert_eq!(first.last_restore_marker(), Some(rtdb_value::coord::Version(10)));
        for p in 0..=4 {
            assert!(first.check_not_undone(p).is_ok(), "position {p} at or below cap stays readable");
        }
        for p in 5..10 {
            let err = first.check_not_undone(p).unwrap_err();
            assert_eq!(err.code.name, rtdb_value::error::CUT_UNDONE);
            assert_eq!(err.context.get("restored-marker").and_then(|v| v.as_u64()), Some(10));
            assert_eq!(err.context.get("cap-position").and_then(|v| v.as_u64()), Some(4));
        }
        assert!(first.check_not_undone(10).is_ok(), "marker itself is readable");

        // Second restore missing predecessor link is refused.
        let after_first = first.advance(Cut { basis: Basis::new([1; 16], 12), system_time: Timestamp(1_200) })?;
        assert_eq!(after_first.restored(Restore {
            position: 2, cap: Timestamp(200), marker_commit: Some(Timestamp(1_300)), at: 13, through: 12, root: [8; 32], kept: None, scope_change: None, previous_marker: None,
        }).unwrap_err().code.name, "rtdb/restore-chain");

        // Nested restore back to cap 2 at marker 13 links to predecessor marker 10.
        let nested = after_first.restored(Restore {
            position: 2, cap: Timestamp(200), marker_commit: Some(Timestamp(1_300)), at: 13, through: 12, root: [8; 32], kept: None, scope_change: None, previous_marker: Some(10),
        })?;
        assert_eq!(nested.last_restore_marker(), Some(rtdb_value::coord::Version(13)));
        assert_eq!(nested.lineage().restores()[0].previous_marker, None);
        assert_eq!(nested.lineage().restores()[1].previous_marker, Some(10));
        for p in 0..=2 {
            assert!(nested.check_not_undone(p).is_ok(), "position {p} at or below nested cap stays readable");
        }
        for p in 3..13 {
            let err = nested.check_not_undone(p).unwrap_err();
            assert_eq!(err.code.name, rtdb_value::error::CUT_UNDONE);
            assert_eq!(err.context.get("restored-marker").and_then(|v| v.as_u64()), Some(13));
            assert_eq!(err.context.get("cap-position").and_then(|v| v.as_u64()), Some(2));
        }
        assert!(nested.check_not_undone(13).is_ok());
        Ok(())
    }

    /// M30 (lane 07, unrun): the restore record ends each history pin whose target it undid, by position for a feed hold and
    /// by time otherwise, keeps every pin at or below the cap, and frees an ended name, which enrolls again below its old cursor
    /// where, without the restore, the same enrollment conflicts.
    #[test]
    fn a_restore_ends_the_pins_whose_target_it_undid_and_frees_their_names() -> Result<()> {
        use crate::{history::control_section, sections::HistoryPin};

        let hold = |meta: &DbHead, name: &str, time: i64, after: Option<u64>, version: u64| meta.fold_control(&control_section(&HistoryPin {
            name: name.into(), time, expires: time + 10_000, after: after.map(rtdb_value::coord::Version), original_at: None, cursor_started: None, class: rtdb_history::history_pin::PinClass::Read,
            settling: None, account: None,
        }), version);
        let mut meta = at(9, 900);
        for (name, time, after) in [
            ("feed-above", 800, Some(8)), ("feed-at-cap", 300, Some(3)), ("feed-below", 200, Some(2)),
            ("time-above", 500, None), ("time-at-cap", 300, None),
        ] {
            meta = hold(&meta, name, time, after, 9)?;
        }
        let restored = meta.restored(restore(300))?;
        assert!(restored.pin("feed-above").is_none(), "a feed hold above the cap ends at the marker");
        assert!(restored.pin("time-above").is_none(), "a time pin after the cap's time ends at the marker");
        for kept in ["feed-at-cap", "feed-below", "time-at-cap"] {
            assert_eq!(restored.pin(kept), meta.pin(kept), "{kept} targets surviving history");
        }
        assert_eq!(restored.oldest_pin(), Some(Timestamp(200)));
        assert_eq!(hold(&meta, "feed-above", 200, Some(2), 9).unwrap_err().code.name, "rtdb/pin-conflict",
            "a live hold of the name refuses another cursor");
        let again = hold(&restored, "feed-above", 200, Some(2), 11)?;
        assert_eq!(again.pin("feed-above").and_then(|pin| pin.after), Some(2), "the consumer re-enrolls from below its ended cursor");
        Ok(())
    }

    /// M30 negative control (lane 07, unrun): a restore ends no fork claim. The kept fork's pin is added, and a fork pinned
    /// above the cap before the restore keeps its pin.
    #[test]
    fn a_restore_ends_no_fork_claim() -> Result<()> {
        let pinned = rtdb_history::lineage::ForkPinned::new(rtdb_value::coord::DatabaseId([5; 16]), rtdb_value::coord::Lsn(8), [5; 32]);
        let forked = at(9, 900).fold_control(&rtdb_value::schema::Framed::encode(&pinned)?, 9)?;
        let restored = forked.restored(restore(300))?;
        assert_eq!(restored.fork_pin(&[5; 16]), forked.fork_pin(&[5; 16]));
        Ok(())
    }

    /// C08-1, C08-3 and the replaced undone map (Phase 5 lane 08, unrun): every position a chain of restores undid is judged
    /// undone, one between the two caps included, and the survivors and the positions past the last marker are not.
    #[test]
    fn a_chain_of_restores_judges_every_receipt_it_undid() -> Result<()> {
        let first = at(9, 900).restored(Restore {
            position: 5, cap: Timestamp(500), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        for (position, undone) in [(4, false), (5, false), (7, true), (9, true), (10, false), (12, false)] {
            assert_eq!(first.receipt_undone(position), undone, "position {position} after one restore");
        }
        let nested = first.advance(Cut { basis: Basis::new([1; 16], 12), system_time: Timestamp(1_200) })?.restored(Restore {
            position: 3, cap: Timestamp(300), marker_commit: Some(Timestamp(1_300)), at: 13, through: 12, root: [8; 32], kept: None, scope_change: None, previous_marker: Some(10),
        })?;
        for (position, undone) in [(2, false), (3, false), (4, true), (7, true), (12, true), (13, false), (14, false)] {
            assert_eq!(nested.receipt_undone(position), undone, "position {position} after both");
        }
        Ok(())
    }

    /// Eviction (Phase 5 lane 08, unrun): the first of 65 restores leaves the kept restores and its undone receipts are still
    /// judged undone, through a checkpoint round trip as well.
    #[test]
    fn an_evicted_restore_still_judges_its_receipts_undone() -> Result<()> {
        use rtdb_value::schema::Schema;

        let mut meta = at(9, 900).restored(Restore {
            position: 4, cap: Timestamp(400), marker_commit: Some(Timestamp(1_000)), at: 10, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        })?;
        for step in 1..=MAX_RESTORES as u64 {
            let head = 10 + 3 * step;
            let previous = meta.last_restore_marker().map(|marker| marker.0);
            meta = meta.advance(Cut { basis: Basis::new([1; 16], head - 1), system_time: Timestamp(100 * (head as i64 - 1)) })?
                .restored(Restore {
                    position: head - 2, cap: Timestamp(100 * (head as i64 - 2)), marker_commit: Some(Timestamp(100 * head as i64)),
                    at: head, through: head - 1, root: [9; 32], kept: None, scope_change: None, previous_marker: previous,
                })?;
        }
        assert_eq!(meta.lineage().restores().len(), MAX_RESTORES);
        assert!(meta.lineage().restores().iter().all(|restore| restore.at != 10), "the first restore was evicted");
        assert!(meta.receipt_undone(6));
        assert!(!meta.receipt_undone(4));
        assert!(Lineage::try_decode(&meta.lineage().encode()?)?.receipt_undone(6));
        Ok(())
    }

    /// Unrun: a restore caps the files of every table but the receipts and the held copies with their index tables, and a
    /// fork's cap still covers those.
    #[test]
    fn a_restore_caps_no_file_of_a_table_that_survives_it_and_a_fork_still_does() -> Result<()> {
        use rtdb_fold_core::temporal::time_map::receipts_table;
        use rtdb_typed::{model::retention_hold_definition, seek::Index};

        let held = retention_hold_definition().table;
        let surviving: Vec<TableRef> = [receipts_table(), held.table_ref()].into_iter().chain(Index::ALL.map(|index| index.of(&held))).collect();
        let restored = at(9, 900).restored(restore(300))?;
        for docs in [TableRef::new("public", "docs"), TableRef::new("public", "held"), TableRef::new("sys", "held_back")] {
            assert!(restored.inherited_file_cap(&docs, Version(9)).is_some(), "{docs:?}");
        }
        let docs = TableRef::new("public", "docs");
        let fork = ForkCap { at: 9, position: 6, system_time: Timestamp(600), valid_time: None };
        let forked = at(9, 900).with_birth_cap(fork);
        let bitemporal = at(9, 900).with_birth_cap(ForkCap { valid_time: Some(Timestamp(100)), ..fork });
        assert_eq!(bitemporal.inherited_file_cap(&docs, Version(9)).and_then(|cap| cap.valid_time), Some(Timestamp(100)));
        for table in surviving {
            assert_eq!(restored.inherited_file_cap(&table, Version(9)), None, "{table:?}");
            assert_eq!(forked.inherited_file_cap(&table, Version(9)), Some(fork), "{table:?}");
            assert_eq!(bitemporal.inherited_file_cap(&table, Version(9)), Some(fork), "no valid time cuts a row of {table:?}");
        }
        Ok(())
    }
}
