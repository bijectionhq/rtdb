//! Versionless A20-P intake for Home's placement records (R87 §2.10-E).
//!
//! Home's state lock owns both admission and the transition to a versioned gate.
//! A cancelled waiter withdraws only an unversioned request. An armed request
//! stays through an uncertain append until recovery settles its version.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_fold_persisted::history::{PlacedRange, ShardPlacement};
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_value::{coord::Version, error::{Anomaly, Result}};

use super::{Home, PendingGlobal, Reach, home_slot_held, loss, own};

#[derive(Default)]
pub(super) struct Drains {
    seq: u64,
    arms: BTreeMap<u64, Arm>,
}

struct Arm {
    receiver: ShardId,
    ranges: Vec<PlacedRange>,
    parties: BTreeSet<ShardId>,
    stage: Stage,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Requested,
    Draining,
    Armed(Version),
}

impl Drains {
    fn request(&mut self, receiver: ShardId, ranges: Vec<PlacedRange>, placement: &ShardPlacement) -> u64 {
        self.seq = self.seq.checked_add(1).expect("Home arm sequence exhausted");
        let mut arm = Arm { receiver, ranges, parties: BTreeSet::new(), stage: Stage::Requested };
        arm.update_parties(placement);
        self.arms.insert(self.seq, arm);
        self.seq
    }

    pub(super) fn any_draining_or_armed(&self) -> bool {
        self.arms.values().any(|arm| arm.stage != Stage::Requested)
    }

    pub(super) fn blocks_xact(&self, participants: &BTreeSet<ShardId>) -> bool {
        self.arms.values().any(|arm| arm.stage != Stage::Requested && !arm.parties.is_disjoint(participants))
    }

    pub(super) fn settle(&mut self, version: Version) {
        self.arms.retain(|_, arm| arm.stage != Stage::Armed(version));
    }
}

impl Arm {
    fn update_parties(&mut self, placement: &ShardPlacement) {
        self.parties = BTreeSet::from([ShardId::HOME, self.receiver]);
        self.parties.extend(self.ranges.iter().flat_map(|range| placement.range_owners(range)));
    }
}

struct PendingArm {
    home: Arc<Home>,
    seq: u64,
}

impl Drop for PendingArm {
    fn drop(&mut self) {
        let mut state = self.home.lock();
        if state.drains.arms.get(&self.seq).is_some_and(|arm| !matches!(arm.stage, Stage::Armed(_))) {
            state.drains.arms.remove(&self.seq);
            self.home.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        }
    }
}

pub(super) fn is_topology_record(record: &Record) -> bool {
    matches!(record, Record::Shard(ShardRecord::Place { .. } | ShardRecord::Stream { .. }))
}

impl Home {
    /// Commits a stream attachment or detachment through the same drain as a Place.
    pub(crate) async fn change_stream(self: &Arc<Self>, shard: ShardId, database: uuid::Uuid) -> Result<crate::Bound> {
        self.begin_placement(Record::Shard(ShardRecord::Stream { shard, database })).await?.commit().await
    }

    /// Requests a versionless drain and takes the version only after its parties are quiescent.
    pub(in crate::multi) async fn begin_placement(self: &Arc<Self>, record: Record) -> Result<PendingGlobal> {
        let mut committed = self.globals_committed.subscribe();
        let pending = {
            let mut state = self.lock();
            let placement = state.meta.shard_placement().clone();
            let (receiver, ranges) = match &record {
                Record::Shard(ShardRecord::Place { places, shard, .. }) => {
                    (*shard, places.iter().map(PlacedRange::from).collect())
                }
                Record::Shard(ShardRecord::Stream { shard, .. }) => (*shard, Vec::new()),
                _ => return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A placement arm requires Place or Stream")),
            };
            let seq = state.drains.request(receiver, ranges, &placement);
            PendingArm { home: Arc::clone(self), seq }
        };
        loop {
            let begun = 'arm: {
                let mut state = self.lock();
                if state.drains.arms.first_key_value().is_none_or(|(seq, _)| *seq != pending.seq) {
                    break 'arm None;
                }
                let placement = state.meta.shard_placement().clone();
                let arm = state.drains.arms.get_mut(&pending.seq).expect("the pending arm is registered");
                if arm.stage == Stage::Requested {
                    arm.update_parties(&placement);
                    arm.stage = Stage::Draining;
                }
                let parties = arm.parties.clone();
                if let Some(shard) = state.xacts.unreachable_for_drain(&parties, &state.unreachable) {
                    return Err(loss::unreachable(shard));
                }
                if state.xacts.holds_drain(&parties) {
                    break 'arm None;
                }
                // V6′ gates the moving owners after allocation. Home stays a drain party
                // through settlement while its plain stream may continue taking grants.
                let reach = Reach::Shards(parties.into_iter().filter(|party| *party != ShardId::HOME).collect());
                let begun = self.take_global(&mut state, record.clone(), rtdb_history::Entry::default(), Some(reach));
                match begun {
                    Ok(pending_global) => {
                        state.drains.arms.get_mut(&pending.seq).expect("the pending arm is registered").stage =
                            Stage::Armed(pending_global.version());
                        Some(Ok(pending_global))
                    }
                    Err(error) if own::is_lease_due(&error) => None,
                    Err(error) => Some(Err(error)),
                }
            };
            if let Some(begun) = begun {
                return begun;
            }
            if committed.changed().await.is_err() {
                return Err(home_slot_held());
            }
        }
    }
}
