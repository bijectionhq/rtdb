//! Replay of the retained Home Control roster and its loss decisions (R87 X.34).

use std::collections::BTreeMap;

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{LossBatchOwner, LossDecision, ShardRecord};
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

pub(in crate::multi) struct LossRoster {
    pub(in crate::multi) batch: Uuid,
    pub(in crate::multi) owners: BTreeMap<ShardId, RosterOwner>,
}

pub(in crate::multi) struct RosterOwner {
    pub(in crate::multi) request: LossBatchOwner,
    pub(in crate::multi) phase: LossPhase,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::multi) enum LossPhase {
    Proposed,
    Barred,
    Decided(LossDecision),
    Finished(LossDecision),
}

impl LossRoster {
    pub(in crate::multi) fn replay(records: Vec<ShardRecord>) -> Result<Option<Self>> {
        let mut pending = None;
        for record in records {
            match record {
                ShardRecord::LossBatch { batch, owners } => {
                    if pending.is_some() {
                        return Err(corrupt("Home opened a new loss roster before closing its predecessor"));
                    }
                    pending = Some(Self::new(batch, owners)?);
                }
                record => if let Some(roster) = pending.as_mut() {
                    roster.fold(record)?;
                    if roster.finished() {
                        pending = None;
                    }
                },
            }
        }
        Ok(pending)
    }

    fn new(batch: Uuid, requests: Vec<LossBatchOwner>) -> Result<Self> {
        let mut owners = BTreeMap::new();
        for request in requests {
            if owners.insert(request.shard, RosterOwner { request, phase: LossPhase::Proposed }).is_some() {
                return Err(corrupt("A loss roster names an owner twice"));
            }
        }
        if owners.is_empty() {
            return Err(corrupt("A loss roster must name an owner"));
        }
        Ok(Self { batch, owners })
    }

    fn fold(&mut self, record: ShardRecord) -> Result<()> {
        match record {
            ShardRecord::FenceIntent { shard, epoch, batch: Some(batch) } => {
                let owner = self.owner(batch, shard)?;
                if owner.request.epoch != epoch || owner.phase != LossPhase::Proposed {
                    return Err(corrupt("A loss fence must bar the epoch named by its roster"));
                }
                owner.phase = LossPhase::Barred;
            }
            ShardRecord::LossOwnerDecided { batch, shard, outcome } => {
                let owner = self.owner(batch, shard)?;
                if owner.phase != LossPhase::Barred {
                    return Err(corrupt("A loss decision must follow the roster owner's bar"));
                }
                owner.phase = LossPhase::Decided(outcome);
            }
            ShardRecord::ShardLossDeclared { batch: Some(batch), shard, successor, .. } => {
                if !self.decided() {
                    return Err(corrupt("A loss declaration must follow all roster outcomes"));
                }
                let owner = self.owner(batch, shard)?;
                if owner.phase != LossPhase::Decided(LossDecision::Sealed) || owner.request.successor != successor {
                    return Err(corrupt("A loss declaration must name the roster owner's sealed successor"));
                }
                owner.phase = LossPhase::Finished(LossDecision::Sealed);
            }
            ShardRecord::Place { shard, epoch, .. } => {
                if let Some(owner) = self.owners.get_mut(&shard)
                    && epoch > owner.request.epoch
                {
                    match owner.phase {
                        LossPhase::Decided(outcome @ LossDecision::Refuted(_)) => owner.phase = LossPhase::Finished(outcome),
                        LossPhase::Finished(_) => {}
                        _ => return Err(corrupt("An owner epoch cannot advance before its loss outcome")),
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn owner(&mut self, batch: Uuid, shard: ShardId) -> Result<&mut RosterOwner> {
        if self.batch != batch {
            return Err(corrupt("A loss record names a different roster"));
        }
        self.owners.get_mut(&shard).ok_or_else(|| corrupt("A loss record names an owner outside its roster"))
    }

    fn decided(&self) -> bool {
        self.owners.values().all(|owner| matches!(owner.phase, LossPhase::Decided(_) | LossPhase::Finished(_)))
    }

    fn finished(&self) -> bool {
        self.owners.values().all(|owner| matches!(owner.phase, LossPhase::Finished(_)))
    }
}

fn corrupt(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_shard_proof::record::LossRefutation;

    #[test]
    fn loss_roster_replay_distinguishes_unbarred_refutations_and_pending_seals() -> Result<()> {
        let batch = Uuid::from_u128(10);
        let a = ShardId(1);
        let b = ShardId(2);
        let successor = Uuid::from_u128(11);
        let owner = |shard| LossBatchOwner { shard, epoch: 1, successor, keepers: vec![1, 2], statement: vec![3; 4096] };
        let held = ShardRecord::LossBatch { batch, owners: vec![owner(a), owner(b)] };
        let bar = |shard| ShardRecord::FenceIntent { shard, epoch: 1, batch: Some(batch) };
        let decide = |shard, outcome| ShardRecord::LossOwnerDecided { batch, shard, outcome };
        let unbar = ShardRecord::Place { shard: b, epoch: 2, seat: None, places: Vec::new() };
        let declare = ShardRecord::ShardLossDeclared { batch: Some(batch), shard: a, lost: Uuid::from_u128(12), successor, c0: 8 };
        let refuted = LossDecision::Refuted(LossRefutation::EvidenceStale);
        let records = [held, bar(a), bar(b), decide(a, LossDecision::Sealed), decide(b, refuted), unbar, declare];

        for (end, a_phase, b_phase) in [
            (1, LossPhase::Proposed, LossPhase::Proposed),
            (3, LossPhase::Barred, LossPhase::Barred),
            (4, LossPhase::Decided(LossDecision::Sealed), LossPhase::Barred),
            (5, LossPhase::Decided(LossDecision::Sealed), LossPhase::Decided(refuted)),
            (6, LossPhase::Decided(LossDecision::Sealed), LossPhase::Finished(refuted)),
        ] {
            let open = LossRoster::replay(records[..end].to_vec())?.unwrap();
            assert_eq!(open.owners[&a].phase, a_phase);
            assert_eq!(open.owners[&b].phase, b_phase);
            assert_eq!(open.owners[&a].request.statement, vec![3; 4096]);
        }
        assert!(LossRoster::replay(records.to_vec())?.is_none());
        for premature in [&records[5], &records[6]] {
            let mut prefix = records[..4].to_vec();
            prefix.push((*premature).clone());
            assert!(LossRoster::replay(prefix).is_err());
        }
        Ok(())
    }
    #[test]
    fn loss_roster_replay_after_one_declaration_does_not_repeat_it() -> Result<()> {
        let batch = Uuid::from_u128(10);
        let owners = [ShardId(1), ShardId(2)];
        let successor = |shard: ShardId| Uuid::from_u128(10 + u128::from(shard.0));
        let declare = |shard| ShardRecord::ShardLossDeclared {
            batch: Some(batch), shard, lost: Uuid::from_u128(1 + u128::from(shard.0)),
            successor: successor(shard), c0: 8,
        };
        let mut frames = vec![ShardRecord::LossBatch {
            batch, owners: owners.into_iter().map(|shard| LossBatchOwner {
                shard, epoch: 1, successor: successor(shard), keepers: vec![1, 2], statement: Vec::new(),
            }).collect(),
        }];
        for shard in owners {
            frames.push(ShardRecord::FenceIntent { shard, epoch: 1, batch: Some(batch) });
            frames.push(ShardRecord::LossOwnerDecided { batch, shard, outcome: LossDecision::Sealed });
        }
        frames.push(declare(owners[0]));
        let resumed = LossRoster::replay(frames.clone())?.unwrap();
        assert_eq!(resumed.owners[&owners[0]].phase, LossPhase::Finished(LossDecision::Sealed));
        assert_eq!(resumed.owners[&owners[1]].phase, LossPhase::Decided(LossDecision::Sealed));
        frames.push(declare(owners[1]));
        assert!(LossRoster::replay(frames)?.is_none());
        Ok(())
    }

}
