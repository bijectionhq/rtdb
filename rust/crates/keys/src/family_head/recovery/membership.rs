//! Exact membership replacement over a qualified consensus backend.

use std::{collections::BTreeSet, num::NonZeroU64};

use async_trait::async_trait;
use rtdb_value::error::{Anomaly, Result};
use uuid::Uuid;

use super::RecoveryActivation;
use crate::errors::{KEY_HOME, KEY_HOME_FAULT};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Voter {
    pub id: Uuid,
    pub region: String,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WitnessRoster {
    revision: NonZeroU64,
    voters: [Voter; 3],
    retired: BTreeSet<Uuid>,
}

impl WitnessRoster {
    /// Opens the backend's quorum-committed three-region membership and its retired-ID set.
    pub fn from_committed(revision: NonZeroU64, voters: [Voter; 3], retired: BTreeSet<Uuid>) -> Result<Self> {
        let ids = voters.iter().map(|voter| voter.id).collect::<BTreeSet<_>>();
        let regions = voters.iter().map(|voter| voter.region.as_str()).collect::<BTreeSet<_>>();
        if ids.len() != 3 || ids.contains(&Uuid::nil()) || regions.len() != 3 || regions.contains("")
            || !ids.is_disjoint(&retired)
        {
            return Err(invalid_membership());
        }
        Ok(Self { revision, voters, retired })
    }

    pub fn revision(&self) -> NonZeroU64 { self.revision }
    pub fn voters(&self) -> &[Voter; 3] { &self.voters }
    pub fn retired(&self) -> &BTreeSet<Uuid> { &self.retired }

    fn replacement(&self, lost: Uuid, replacement: Uuid) -> Result<Self> {
        if replacement.is_nil() || self.retired.contains(&replacement)
            || self.voters.iter().any(|voter| voter.id == replacement)
        {
            return Err(invalid_membership());
        }
        let mut next = self.clone();
        let recovered = next.voters.iter_mut().find(|voter| voter.id == lost).ok_or_else(invalid_membership)?;
        recovered.id = replacement;
        next.retired.insert(lost);
        next.revision = self.revision.checked_add(1).ok_or_else(invalid_membership)?;
        Ok(next)
    }
}

#[async_trait]
pub trait WitnessMembership: Send + Sync {
    /// A quorum-confirmed ReadIndex with leader leases disabled.
    async fn read_index(&self) -> Result<WitnessRoster>;
    /// The immutable original committed configuration at this revision.
    async fn committed_at(&self, revision: NonZeroU64) -> Result<WitnessRoster>;
    /// A committed membership transition that fences the old identity before the replacement can vote.
    async fn compare_and_replace(&self, expected: &WitnessRoster, replacement: &WitnessRoster) -> Result<()>;
}

pub async fn rejoin_after_disk_loss(
    _active: &RecoveryActivation, membership: &dyn WitnessMembership, expected: NonZeroU64,
    lost: Uuid, replacement: Uuid,
) -> Result<WitnessRoster> {
    let live = membership.read_index().await?;
    if live.revision() < expected {
        return Err(invalid_membership());
    }
    let previous = if live.revision() == expected { live.clone() } else { membership.committed_at(expected).await? };
    if previous.revision() != expected {
        return Err(invalid_membership());
    }
    let successor = previous.replacement(lost, replacement)?;

    if live == previous {
        let reply = membership.compare_and_replace(&previous, &successor).await;
        let observed = membership.read_index().await?;
        if observed.revision() < successor.revision() {
            reply?;
            return Err(invalid_membership());
        }
    }

    let committed = membership.committed_at(successor.revision()).await?;
    if committed != successor {
        return Err(Anomaly::from_code(KEY_HOME, "Another witness membership change won at the original revision"));
    }
    Ok(committed)
}

fn invalid_membership() -> Anomaly {
    Anomaly::from_code(KEY_HOME_FAULT, "Witness recovery requires an exact three-region roster and a fresh voter identity")
}

#[cfg(test)]
mod tests {
    use parking_lot::Mutex;

    use super::*;

    struct Journal(Mutex<Vec<WitnessRoster>>);

    #[async_trait]
    impl WitnessMembership for Journal {
        async fn read_index(&self) -> Result<WitnessRoster> {
            Ok(self.0.lock().last().unwrap().clone())
        }

        async fn committed_at(&self, revision: NonZeroU64) -> Result<WitnessRoster> {
            self.0.lock().iter().find(|roster| roster.revision() == revision).cloned().ok_or_else(invalid_membership)
        }

        async fn compare_and_replace(&self, expected: &WitnessRoster, replacement: &WitnessRoster) -> Result<()> {
            let mut committed = self.0.lock();
            assert_eq!(committed.last(), Some(expected));
            committed.push(replacement.clone());
            Err(Anomaly::from_code(KEY_HOME, "Witness membership reply lost"))
        }
    }

    #[tokio::test]
    async fn disk_loss_rejects_reused_voter_ids_and_recovers_the_original_membership_change() {
        let ids = [1, 2, 3, 4, 5].map(Uuid::from_u128);
        let voters = std::array::from_fn(|index| Voter { id: ids[index], region: ["east", "west", "central"][index].into() });
        let initial = WitnessRoster::from_committed(NonZeroU64::MIN, voters, BTreeSet::new()).unwrap();
        let journal = Journal(Mutex::new(vec![initial.clone()]));
        let active = RecoveryActivation(());
        let lost = ids[0];

        assert!(rejoin_after_disk_loss(&active, &journal, initial.revision(), lost, lost).await.is_err());
        let first = rejoin_after_disk_loss(&active, &journal, initial.revision(), lost, ids[3]).await.unwrap();
        assert_eq!(first.voters()[0], Voter { id: ids[3], region: "east".into() });
        assert!(first.retired().contains(&lost));
        assert!(rejoin_after_disk_loss(&active, &journal, first.revision(), ids[1], lost).await.is_err());
        let next = rejoin_after_disk_loss(&active, &journal, first.revision(), ids[1], ids[4]).await.unwrap();
        assert_eq!(next.voters()[1].id, ids[4]);

        assert_eq!(rejoin_after_disk_loss(&active, &journal, initial.revision(), lost, ids[3]).await.unwrap(), first);
        assert!(rejoin_after_disk_loss(&active, &journal, initial.revision(), lost, ids[4]).await.is_err());
    }
}
