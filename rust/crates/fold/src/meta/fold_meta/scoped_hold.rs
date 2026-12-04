use rtdb_format::data::{StoredEvent, StoredOperation};
use rtdb_types::{Anomaly, AnomalyCategory, EntityId, Iid, Result, TableRef, Timestamp, kernel::LabelScope, rtdb_v1::Basis};
use serde::{Deserialize, Serialize};

use super::{Addresses, FoldMeta, Visibility, retention::Retention};
use rtdb_format::protected_row::written_basis;
use rtdb_format::custody_group;

const MAX_DATABASE_HOLDS: usize = 256;
const MAX_SCOPE_HOLDS: usize = 32;
const MAX_HOLD_MICROS: i64 = 3_600_000_000;

/// A projected hold on a publication row: as fold metadata holds it, the row's [`PublicationAddress`]; as a request
/// names it, a [`PublicationRow`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedHold<P = PublicationAddress> {
    pub id: [u8; 16],
    pub owner: [u8; 32],
    pub basis: Basis,
    pub valid_at: Timestamp,
    pub expires_at: Timestamp,
    pub publication: P,
    pub publication_written: Basis,
}

/// The publication row a hold request names.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationRow {
    pub table: TableRef,
    pub id: EntityId,
}

/// The publication row as fold metadata holds it: its table's catalog oid and its keyed iid.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationAddress {
    pub table: u32,
    pub iid: Iid,
}

pub type HoldRequest = ScopedHold<PublicationRow>;

impl HoldRequest {
    pub fn address(&self, addresses: &Addresses<'_>) -> Result<ScopedHold> {
        let PublicationRow { table, id } = &self.publication;
        Ok(ScopedHold {
            id: self.id, owner: self.owner, basis: self.basis, valid_at: self.valid_at, expires_at: self.expires_at,
            publication: PublicationAddress { table: addresses.oid(table)?, iid: addresses.iid(table, id) },
            publication_written: self.publication_written,
        })
    }
}

impl<P> ScopedHold<P> {
    /// The publication's version among `events`, its row's events newest first, as `labels` reads it at system time
    /// `at` under the table's `visibility`.
    pub fn publication_version<'e>(
        &self, events: &'e [StoredEvent], at: Timestamp, visibility: &Visibility, labels: &LabelScope,
    ) -> Option<&'e StoredEvent> {
        let version = events.iter()
            .filter(|event| event.system_from <= at)
            .take_while(|event| !matches!(event.operation, StoredOperation::Erase))
            .find(|event| event.valid_time.contains(self.valid_at))?;
        match &version.operation {
            StoredOperation::Put(cells) if visibility.label(cells).is_some_and(|label| labels.read.contains(label)) => Some(version),
            _ => None,
        }
    }
}

/// A folded scoped hold, with the history floor when it was decided.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct HeldScope {
    hold: ScopedHold,
    floor: Timestamp,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScopedHoldCommand {
    Retain(HoldRequest),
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
    /// `publication` is the hold's publication row as the writer's label scope sees it at the hold's basis and valid
    /// time ([`ScopedHold::publication_version`]).
    pub fn open_scoped_hold(
        &self, id: [u8; 16], owner: [u8; 32], now: Timestamp, publication: Option<&StoredEvent>,
    ) -> Result<&ScopedHold> {
        let hold = self.retention.scoped_hold(id, owner).filter(|hold| now < hold.expires_at).ok_or_else(unavailable)?;
        self.check_scoped_publication(hold, publication)?;
        Ok(hold)
    }

    pub fn check_scoped_hold_view(
        &self, id: [u8; 16], owner: [u8; 32], now: Timestamp, basis: Basis, publication: Option<&StoredEvent>,
    ) -> Result<()> {
        let hold = self.retention.scoped_hold(id, owner)
            .filter(|hold| now < hold.expires_at && hold.basis == basis)
            .ok_or_else(unavailable)?;
        self.check_scoped_publication(hold, publication)
    }

    pub fn check_scoped_hold(
        &self, command: &ScopedHoldCommand, now: Timestamp, publication: Option<&StoredEvent>, addresses: &Addresses<'_>,
    ) -> Result<()> {
        if command.id() == [0; 16] || command.owner() == [0; 32] {
            return Err(unavailable());
        }
        match command {
            ScopedHoldCommand::Retain(hold) => {
                if !(1..=MAX_HOLD_MICROS).contains(&hold.expires_at.0.saturating_sub(now.0))
                    || self.retention.scoped.contains_key(&(hold.owner, hold.id))
                {
                    return Err(unavailable());
                }
                let live_count = self.retention.scoped.values().filter(|prior| now < prior.hold.expires_at).count();
                let scope_count = self.retention.scoped.values()
                    .filter(|prior| prior.hold.owner == hold.owner && now < prior.hold.expires_at).count();
                if live_count >= MAX_DATABASE_HOLDS || scope_count >= MAX_SCOPE_HOLDS {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/scoped-hold-quota", "The projected retention quota is full"));
                }
                self.check_scoped_publication(&hold.address(addresses)?, publication)
            }
            ScopedHoldCommand::Release { id, owner } => self.retention.scoped.get(&(*owner, *id)).map(|_| ()).ok_or_else(unavailable),
        }
    }

    fn check_scoped_publication(&self, hold: &ScopedHold, publication: Option<&StoredEvent>) -> Result<()> {
        if self.custody.latest_revocation.is_some_and(|revoked| revoked > hold.basis) {
            return Err(unavailable());
        }
        let row = publication.filter(|row| row.iid == hold.publication.iid).ok_or_else(unavailable)?;
        if written_basis(row) != Some(hold.publication_written) || custody_group(row).is_some() {
            return Err(unavailable());
        }
        Ok(())
    }
}

impl Retention {
    pub fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&ScopedHold> {
        self.scoped.get(&(owner, id)).map(|held| &held.hold)
    }

    /// The lowest history floor any folded scoped hold was decided under, expired or not: the compaction horizon stays
    /// at or below it, so every version a held basis reads survives compaction.
    pub fn oldest_scoped_hold_floor(&self) -> Option<Timestamp> {
        self.scoped.values().map(|held| held.floor).min()
    }

    /// The lowest history floor of the folded scoped holds not expired once keeper-witnessed time is past `witnessed`:
    /// what a collector keeps root objects for. With no witness every folded hold counts, which retires late, never early.
    pub fn live_scoped_hold_floor(&self, witnessed: Option<Timestamp>) -> Option<Timestamp> {
        self.scoped.values().filter(|held| witnessed.is_none_or(|lower| held.hold.expires_at > lower)).map(|held| held.floor).min()
    }

    pub(super) fn apply_scoped(
        &mut self, command: ScopedHoldCommand, observed_at: Timestamp, floor: Timestamp, addresses: Option<&Addresses<'_>>,
    ) -> Result<()> {
        let expired = self.scoped.iter().filter(|(_, held)| held.hold.expires_at <= observed_at)
            .map(|(&id, _)| id).collect::<Vec<_>>();
        for id in expired {
            self.scoped.remove(&id);
        }
        match command {
            ScopedHoldCommand::Retain(hold) => {
                let hold = hold.address(addresses.ok_or_else(super::unaddressed)?)?;
                self.scoped.insert((hold.owner, hold.id), HeldScope { hold, floor });
            }
            ScopedHoldCommand::Release { id, owner } => {
                self.scoped.remove(&(owner, id));
            }
        }
        Ok(())
    }
}

fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/scoped-hold", "The projected hold is unavailable")
}

#[cfg(test)]
mod tests {
    use rtdb_types::{Interval, StructFields, Value};

    use super::*;
    use crate::meta::fold_meta::FoldMetaEffect;
    use rtdb_types::applied_cut::Cut;
    use rtdb_types::rtdb_v1::WRITTEN_BASIS_COLUMN;
    use crate::table_catalog::TableCatalog;

    #[test]
    fn a_hold_view_finds_its_publication_by_the_keyed_iid_it_folded() -> Result<()> {
        let docs = TableRef::new("public", "docs");
        let catalog = TableCatalog::default().with_entries_for([docs.clone()])?;
        let key = rtdb_testkit::keys::lineage_keys();
        let written = Basis::new([1; 16], 1);
        let request = ScopedHold {
            id: [1; 16], owner: [2; 32], basis: written, valid_at: Timestamp(1), expires_at: Timestamp(1_000),
            publication: PublicationRow { table: docs.clone(), id: EntityId::Integer(7) }, publication_written: written,
        };
        let meta = FoldMeta::new([1; 16]).advance(Cut { basis: written, system_time: Timestamp(1) })?.apply_above(
            FoldMetaEffect::ScopedHold { command: ScopedHoldCommand::Retain(request), observed_at: Timestamp(1), floor: Timestamp::MIN },
            Timestamp::MIN, &Addresses::new(&catalog, &key),
        )?;
        let row = |id: i64| StoredEvent {
            position: None, origin: None, entity_key: None, iid: key.table(&docs).of(&EntityId::Integer(id)), system_from: Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([(WRITTEN_BASIS_COLUMN.into(), Value::Binary(written.to_bytes().to_vec()))])),
        };
        assert_eq!(meta.retention().live_scoped_hold_floor(Some(Timestamp(999))), Some(Timestamp::MIN));
        assert_eq!(meta.retention().live_scoped_hold_floor(Some(Timestamp(1_000))), None, "an expired hold the fold still holds keeps nothing");
        assert_eq!(meta.retention().live_scoped_hold_floor(None), Some(Timestamp::MIN), "unwitnessed, every folded hold counts");
        meta.check_scoped_hold_view([1; 16], [2; 32], Timestamp(10), written, Some(&row(7)))?;
        assert!(meta.open_scoped_hold([1; 16], [2; 32], Timestamp(10), Some(&row(7))).is_ok());
        assert!(meta.check_scoped_hold_view([1; 16], [2; 32], Timestamp(10), written, Some(&row(8))).is_err(),
            "another row of the publication's table does not satisfy the hold");
        Ok(())
    }
}
