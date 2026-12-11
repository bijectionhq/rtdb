//! Home's side of the scoped erase (SHARD-v2 §5.1 K5, K7, K8, R56).
//!
//! - **The grant, written ahead (K5).** A scoped erase's framed grant holds every owner of its family's registered places and of
//!   its anchors ([`scoped_owners`]), and home grants it only once no `Place` is pending. Home appends `ScopedGrant{v, P, scope}`
//!   as a control record of its own and waits until it is durable before it sends any hold or the grant reply
//!   ([`Home::write_scoped_grant`]), so a successor home rebuilds every entry it owes from its log and never raises the masking
//!   mark past a `v` it has not classified. A grant whose record cannot be made durable is voided: no participant takes it.
//! - **The owed entries (K7).** Home's owed map is the `ScopedGrant`s its placement map folded whose entries the mark has not
//!   passed, each decided by its `Xact` as it landed on the coordinator's stream (or read back through the coordinator's
//!   installed end, X7), never by a timeout ([`Home::scoped_owed`]). A committed one carries every participant's share, the
//!   participants' durable reports of what their copy erased, from which the entry is written.
//! - **Publication in version order (K8).** The ledger writer takes the owed entries through a version only once every grant
//!   at or below it is decided ([`Home::await_scoped_owed`]), writes each committed one's entry, raises the mark past it, and
//!   tells home ([`Home::scoped_marked`]); the acknowledgement of an erase waits for it.
//!
//! Nothing here runs at N = 1, where no home runs, or in a database never placed, which is not scoped yet.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_format::log_record::{Record, shard::{ScopedErase, Share, ShardId, ShardRecord}};
use rtdb_fold_persisted::history::{ShardPlacement, anchor_cell};
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use rtdb_writer::sequencer::{GlobalGate, GrantRequest, Seat};

use crate::{ScopedAsk, multi::xacts::XactEnd};
use super::{Home, PendingGlobal};

/// The owners a scoped erase's grant holds besides those of its transaction's own cells (SHARD-v2 §5.1 K5): every owner of each
/// of its family's registered places and of each of its anchors' cells, at `placement`.
pub(crate) fn scoped_owners(placement: &ShardPlacement, scoped: &ScopedAsk) -> BTreeSet<ShardId> {
    let places = scoped.places.iter().flat_map(|place| placement.owner_shards(*place));
    let anchors = scoped.anchors.iter().map(|cell| placement.owner(*cell).shard);
    let units = scoped.scope.units.iter().map(|unit| placement.owner(anchor_cell(unit)).shard);
    places.chain(anchors).chain(units).chain(placement.first_split_incomplete().then_some(ShardId::HOME)).collect()
}

/// One scoped erase home owes the ledger (SHARD-v2 §5.1 K7): its version, its definite end, its scope and, committed, every
/// participant's share.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScopedOwed {
    pub v: Version,
    pub end: XactEnd,
    pub scope: ScopedErase,
    pub writes: Vec<Share>,
}

#[cfg(test)]
mod tests {
    use rtdb_format::log_record::shard::{PlaceRange, ShardRecord};
    use rtdb_value::id::Place;

    use super::*;

    /// SHARD-v2 §5.1 K5: a scoped grant holds every owner of the family's places, a split place's every owner included, and
    /// the owner of each anchor; an unrelated shard is never held.
    #[test]
    fn k5_a_scoped_grant_holds_every_owner_of_the_family_and_its_anchors_and_no_other() {
        let placement = ShardPlacement::default()
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 1, seat: None }, 1).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::Cells { start: [0x50, 0, 0, 0, 0x80, 0, 0, 0], end: Some([0x50, 0, 0, 1, 0, 0, 0, 0]) }], shard: ShardId(2), epoch: 1, seat: None }, 2).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [0xC0, 0, 0, 0], end: None }], shard: ShardId(3), epoch: 1, seat: None }, 3).unwrap();
        let mut unit = [0; 32];
        unit[0] = 0x10;
        let scoped = ScopedAsk {
            scope: ScopedErase { units: vec![unit], plan: [8; 32], resolves: None },
            places: [Place::At([0x50, 0, 0, 0])].into(),
            anchors: [rtdb_fold_persisted::history::anchor_cell(&unit)].into(),
        };
        assert_eq!(scoped_owners(&placement, &scoped), BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)]),
            "the split place's two owners and the anchor's home; shard 3 holds nothing of the family");
    }

    #[test]
    fn k5_keeps_a_home_copy_until_the_last_legacy_cell_has_been_scanned() {
        let moved = PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) };
        let placement = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(1) }, 1).unwrap()
            .fold_record(&ShardRecord::ScanCovered { places: vec![moved.clone()] }, 2).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![moved], shard: ShardId(1), epoch: 1, seat: None }, 3).unwrap();
        let unit = [0x50; 32];
        let scoped = ScopedAsk {
            scope: ScopedErase { units: vec![unit], plan: [8; 32], resolves: None },
            places: BTreeSet::new(),
            anchors: BTreeSet::from([anchor_cell(&unit)]),
        };
        assert_eq!(scoped_owners(&placement, &scoped), BTreeSet::from([ShardId::HOME, ShardId(1)]));
        let remaining = placement.first_split_unscanned(&[PlaceRange::Home, PlaceRange::of_cells(0, 1 << 64)]).unwrap();
        let finished = placement.fold_record(&ShardRecord::ScanCovered { places: remaining }, 4).unwrap();
        assert_eq!(scoped_owners(&finished, &scoped), BTreeSet::from([ShardId(1)]));
    }
}

impl Home {
    /// Appends `ScopedGrant{v, participants, scope}` as a control record of home's own stream and waits until it is durable
    /// (SHARD-v2 §5.1 K5), carrying the mark home raised, so its log's fold forgets the grants the mark passed. A control
    /// record takes a version but no time, and gates no grant.
    pub(super) async fn write_scoped_grant(
        self: &Arc<Self>, v: Version, coordinator: ShardId, participants: &BTreeSet<ShardId>, scope: &ScopedErase,
    ) -> Result<()> {
        let pending = {
            let mut guard = self.lock();
            let state = &mut *guard;
            let epoch = state.sequencer.home_epoch();
            let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
            let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
            let version = self.take(state, seat, GlobalGate::Owner, &ask, false, &[])?[0].version;
            state.begun.insert(version);
            let record = Record::Shard(ShardRecord::ScopedGrant {
                v: v.0, coordinator, participants: participants.iter().copied().collect(), scope: scope.clone(),
                marked: state.scoped_marked.0.min(v.0.saturating_sub(1)),
            });
            PendingGlobal::of(Arc::clone(self), version, record)
        };
        pending.commit().await.map(drop)
    }

    /// The scoped erases home owes the ledger through `through`, in version order, once every `ScopedGrant` at or below it is
    /// decided (SHARD-v2 §5.1 K7, K8); `None` while one is not. Refused and voided ones are listed too: the mark passes them
    /// with no entry.
    pub fn scoped_owed(&self, through: Version) -> Option<Vec<ScopedOwed>> {
        let state = self.lock();
        let marked = state.scoped_marked;
        let mut owed = Vec::new();
        for (&v, grant) in state.meta.shard_placement().unit_scopes().grants().range(marked.0.saturating_add(1)..=through.0) {
            let landed = state.xacts.scoped_landed(Version(v))?;
            owed.push(ScopedOwed {
                v: Version(v), end: landed.end, scope: landed.scope.clone().unwrap_or_else(|| grant.scope()), writes: landed.writes.clone(),
            });
        }
        Some(owed)
    }

    /// Waits until every `ScopedGrant` at or below `through` is decided, and answers what home owes the ledger through it
    /// ([`Self::scoped_owed`]). A grant is decided by its `Xact` landing or by its coordinator's installed end (X7), which
    /// wakes this wait as a committed global does; never by a timeout.
    pub async fn await_scoped_owed(&self, through: Version) -> Result<Vec<ScopedOwed>> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            if let Some(owed) = self.scoped_owed(through) {
                return Ok(owed);
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while an erase's entry waited on an earlier scoped grant"));
            }
        }
    }

    /// The ledger writer wrote the entry of every committed scoped erase at or below `through` and raised the masking mark past
    /// them (SHARD-v2 §5.1 K8): home forgets them, and its next `ScopedGrant` records the mark, so its log's fold forgets them too.
    /// `newest` is the newest entry the ledger holds past the mark now, which every later grant carries as its mark (K9): a
    /// shard whose decision read the ledger below it reads it again before its append.
    pub fn scoped_marked(&self, through: Version, newest: Option<Version>) {
        let mut state = self.lock();
        state.scoped_marked = state.scoped_marked.max(through);
        state.xacts.forget_scoped(through);
        if let Some(newest) = newest {
            state.erased_through = Some(state.erased_through.map_or(newest, |known| known.max(newest)));
        }
    }

    /// The grant's mark home holds now (SHARD-v2 §5.1 K9).
    pub fn erased_through(&self) -> Option<Version> { self.lock().erased_through }
}
