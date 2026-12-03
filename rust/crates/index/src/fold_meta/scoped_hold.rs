use rtdb_format::data::StoredEvent;
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, IidKey, Result, TableRef, Timestamp, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

use super::FoldMeta;
use crate::visibility::{custody_group, written_basis};

const MAX_DATABASE_HOLDS: usize = 256;
const MAX_SCOPE_HOLDS: usize = 32;
const MAX_HOLD_MICROS: i64 = 3_600_000_000;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedHold {
    pub id: [u8; 16],
    pub owner: [u8; 32],
    pub basis: Basis,
    pub valid_at: Timestamp,
    pub expires_at: Timestamp,
    pub publication_table: TableRef,
    pub publication_id: EntityId,
    pub publication_written: Basis,
}

/// A folded scoped hold, with the history floor when it was decided.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct HeldScope {
    hold: ScopedHold,
    floor: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScopedHoldCommand {
    Retain(ScopedHold),
    Release { id: [u8; 16], owner: [u8; 32] },
}

impl ScopedHoldCommand {
    pub fn id(&self) -> [u8; 16] {
        match self {
            Self::Retain(hold) => hold.id,
            Self::Release { id, .. } => *id,
        }
    }

    pub fn owner(&self) -> [u8; 32] {
        match self {
            Self::Retain(hold) => hold.owner,
            Self::Release { owner, .. } => *owner,
        }
    }
}

impl FoldMeta {
    pub fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&ScopedHold> {
        self.scoped_holds.get(&(owner, id)).map(|held| &held.hold)
    }

    /// The lowest history floor any folded scoped hold was decided under, expired or not: the compaction horizon stays
    /// at or below it, so every version a held basis reads survives compaction.
    pub fn oldest_scoped_hold_floor(&self) -> Option<Timestamp> {
        self.scoped_holds.values().map(|held| held.floor).min()
    }

    /// `publication` is the hold's publication row as the holder's label scope sees it at the hold's basis and valid
    /// time, from the request's read set.
    pub fn open_scoped_hold(
        &self, id: [u8; 16], owner: [u8; 32], now: Timestamp, publication: Option<&StoredEvent>, iid_key: &IidKey,
    ) -> Result<&ScopedHold> {
        let hold = self.scoped_hold(id, owner).filter(|hold| now < hold.expires_at).ok_or_else(unavailable)?;
        self.check_scoped_publication(hold, publication, iid_key)?;
        Ok(hold)
    }

    pub fn check_scoped_hold_view(
        &self, id: [u8; 16], owner: [u8; 32], now: Timestamp, basis: Basis, publication: Option<&StoredEvent>, iid_key: &IidKey,
    ) -> Result<()> {
        let hold = self.scoped_hold(id, owner)
            .filter(|hold| now < hold.expires_at && hold.basis == basis)
            .ok_or_else(unavailable)?;
        self.check_scoped_publication(hold, publication, iid_key)
    }

    pub fn check_scoped_hold(
        &self, command: &ScopedHoldCommand, now: Timestamp, publication: Option<&StoredEvent>, iid_key: &IidKey,
    ) -> Result<()> {
        if command.id() == [0; 16] || command.owner() == [0; 32] {
            return Err(unavailable());
        }
        match command {
            ScopedHoldCommand::Retain(hold) => {
                if !(1..=MAX_HOLD_MICROS).contains(&hold.expires_at.0.saturating_sub(now.0))
                    || self.scoped_holds.contains_key(&(hold.owner, hold.id))
                {
                    return Err(unavailable());
                }
                let live_count = self.scoped_holds.values().filter(|prior| now < prior.hold.expires_at).count();
                let scope_count = self.scoped_holds.values()
                    .filter(|prior| prior.hold.owner == hold.owner && now < prior.hold.expires_at).count();
                if live_count >= MAX_DATABASE_HOLDS || scope_count >= MAX_SCOPE_HOLDS {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/scoped-hold-quota", "The projected retention quota is full"));
                }
                self.check_scoped_publication(hold, publication, iid_key)
            }
            ScopedHoldCommand::Release { id, owner } => self.scoped_holds.get(&(*owner, *id)).map(|_| ()).ok_or_else(unavailable),
        }
    }

    fn check_scoped_publication(&self, hold: &ScopedHold, publication: Option<&StoredEvent>, iid_key: &IidKey) -> Result<()> {
        if self.latest_custody_revocation.is_some_and(|revoked| revoked > hold.basis) {
            return Err(unavailable());
        }
        let iid = iid_key.table(&hold.publication_table).of(&hold.publication_id);
        let row = publication.filter(|row| row.iid == iid).ok_or_else(unavailable)?;
        if written_basis(row) != Some(hold.publication_written) || custody_group(row).is_some() {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) fn apply_scoped_hold(&mut self, command: ScopedHoldCommand, observed_at: Timestamp, floor: Timestamp) {
        let expired = self.scoped_holds.iter().filter(|(_, held)| held.hold.expires_at <= observed_at)
            .map(|(&id, _)| id).collect::<Vec<_>>();
        for id in expired {
            self.scoped_holds.remove(&id);
        }
        match command {
            ScopedHoldCommand::Retain(hold) => {
                self.scoped_holds.insert((hold.owner, hold.id), HeldScope { hold, floor });
            }
            ScopedHoldCommand::Release { id, owner } => {
                self.scoped_holds.remove(&(owner, id));
            }
        }
    }
}

fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/scoped-hold", "The projected hold is unavailable")
}
