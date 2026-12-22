use rtdb_format::event::{StoredEvent, StoredOperation};
use crate::scoped_hold::{HoldRequest, PublicationAddress, PublicationRow, ScopedHold, ScopedHoldCommand};
use rtdb_value::{budget::count_admits_one, labels::LabelScope, error::{Anomaly, Result}, timestamp::Timestamp, coord::Cut as Basis};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use rtdb_value::id::{EntityId, TableRef};

use {crate::history::DbHead, rtdb_value::labels::Visibility};

use super::{Addresses, HoldChange, Retention, ScopedHoldEdit};
use rtdb_format::event::written_basis;

/// The projected-retention hold budget of one database (Logkeeper `Budget.slots`), at two levels: each owner's scope is a
/// quota of [`MAX_SCOPE_HOLDS`] inside the database's installed total of [`MAX_DATABASE_HOLDS`]. A new hold is admitted
/// only when both admit it ([`count_admits_one`] over the live counts). Eight scopes at their full quota fill the total
/// exactly, so up to eight owners within their quotas are never refused by the total (`Budget.quotas_compose`); a ninth
/// owner's holds compete for the total, which refuses `SCOPED_HOLD_QUOTA`. This register is not the pin register: the
/// two budgets share no slot.
const MAX_DATABASE_HOLDS: usize = 256;
const MAX_SCOPE_HOLDS: usize = 32;
const MAX_HOLD_MICROS: i64 = 3_600_000_000;

fn scoped_hold_address(hold: &HoldRequest, addresses: &Addresses<'_>) -> Result<ScopedHold> {
    let PublicationRow { table, id } = &hold.publication;
    Ok(ScopedHold {
        id: hold.id, owner: hold.owner, basis: hold.basis, valid_at: hold.valid_at, expires_at: hold.expires_at,
        publication: PublicationAddress { table: addresses.oid(table)?, iid: addresses.iid(table, id) },
        publication_written: hold.publication_written,
    })
}

/// The publication's version among `events`, its row's events newest first, as `labels` reads it at system time
/// `at` under the table's `visibility`.
pub fn scoped_publication_version<'e, P>(
    hold: &ScopedHold<P>, events: &'e [StoredEvent], at: Timestamp, visibility: &Visibility, labels: &LabelScope,
) -> Option<&'e StoredEvent> {
    let version = crate::persisted::selected_event(events, hold.valid_at, Some(at))?;
    match &version.operation {
        StoredOperation::Put(cells) if visibility.label(cells).is_some_and(|label| labels.read.contains(label)) => Some(version),
        _ => None,
    }
}

/// A folded scoped hold, with the history floor when it was decided.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct HeldScope {
    pub(crate) hold: ScopedHold,
    pub(crate) floor: Timestamp,
}

impl DbHead {
    /// `publication` is the hold's publication row as the writer's label scope sees it at the hold's basis and valid
    /// time ([`scoped_publication_version`]).
    pub fn open_scoped_hold(
        &self, id: [u8; 16], owner: [u8; 32], now: Timestamp, publication: Option<&StoredEvent>,
    ) -> Result<&ScopedHold> {
        let hold = self.index.retention.scoped_hold(id, owner).filter(|hold| now < hold.expires_at).ok_or_else(unavailable)?;
        self.check_scoped_publication(hold, publication)?;
        Ok(hold)
    }

    pub fn check_scoped_hold_view(
        &self, id: [u8; 16], owner: [u8; 32], now: Timestamp, basis: Basis, publication: Option<&StoredEvent>,
    ) -> Result<()> {
        let hold = self.index.retention.scoped_hold(id, owner)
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
                    || self.index.retention.scoped.contains_key(&(hold.owner, hold.id))
                {
                    return Err(unavailable());
                }
                let live_count = self.index.retention.scoped.values().filter(|prior| now < prior.hold.expires_at).count();
                let scope_count = self.index.retention.scoped.values()
                    .filter(|prior| prior.hold.owner == hold.owner && now < prior.hold.expires_at).count();
                if !count_admits_one(live_count, MAX_DATABASE_HOLDS) || !count_admits_one(scope_count, MAX_SCOPE_HOLDS) {
                    return Err(Anomaly::from_code(crate::errors::SCOPED_HOLD_QUOTA, "The projected retention quota is full"));
                }
                self.check_scoped_publication(&scoped_hold_address(hold, addresses)?, publication)
            }
            ScopedHoldCommand::Release { id, owner } => self.index.retention.scoped.get(&(*owner, *id)).map(|_| ()).ok_or_else(unavailable),
        }
    }

    fn check_scoped_publication(&self, hold: &ScopedHold, publication: Option<&StoredEvent>) -> Result<()> {
        let row = publication.filter(|row| row.iid == hold.publication.iid).ok_or_else(unavailable)?;
        if written_basis(row) != Some(hold.publication_written) {
            return Err(unavailable());
        }
        Ok(())
    }
}

impl Retention {
    pub fn oldest_scoped_hold_basis(&self) -> Option<u64> {
        self.scoped.values().map(|held| held.hold.basis.position()).min()
    }

    pub fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&ScopedHold> {
        self.scoped.get(&(owner, id)).map(|held| &held.hold)
    }

    /// The lowest history floor any folded scoped hold was decided under, expired or not: the compaction horizon stays
    /// at or below it, so every version a held basis reads survives compaction.
    pub fn oldest_scoped_hold_floor(&self) -> Option<Timestamp> {
        self.scoped.values().map(|held| held.floor).min()
    }

    /// The lowest history floor of the folded scoped holds not expired once keeper-witnessed true-time lower bound
    /// `witnessed` is past their expiry (the one lapse law, [`rtdb_value::lapse::lapsed`]): what a collector keeps root
    /// objects for. With no witness every folded hold counts, which retires late, never early.
    pub fn live_scoped_hold_floor(&self, witnessed: Option<Timestamp>) -> Option<Timestamp> {
        self.scoped.values()
            .filter(|held| !rtdb_value::lapse::lapsed(held.hold.expires_at, witnessed))
            .map(|held| held.floor)
            .min()
    }

    /// The scoped holds [`Self::live_scoped_hold_floor`] counts: each one's id, floor and expiry.
    pub fn live_scoped_holds(&self, witnessed: Option<Timestamp>) -> impl Iterator<Item = ([u8; 16], Timestamp, Timestamp)> + '_ {
        self.scoped.values().filter(move |held| !rtdb_value::lapse::lapsed(held.hold.expires_at, witnessed))
            .map(|held| (held.hold.id, held.floor, held.hold.expires_at))
    }

    pub(crate) fn apply_scoped(
        &mut self, command: ScopedHoldCommand, observed_at: Timestamp, floor: Timestamp, addresses: Option<&Addresses<'_>>,
    ) -> Result<()> {
        self.hold_scoped(&ScopedHoldEdit::resolve(&command, observed_at, floor, addresses)?);
        Ok(())
    }

    /// Folds a scoped hold section: holds lapsed under `edit.observed_at` (which must be a keeper-witnessed safe lower
    /// bound, never a host wall clock or upper bound) are retired by [`rtdb_value::lapse::lapsed`], then it takes or
    /// releases its hold.
    pub(crate) fn hold_scoped(&mut self, edit: &ScopedHoldEdit) {
        let expired = self.scoped.iter()
            .filter(|(_, held)| rtdb_value::lapse::lapsed(held.hold.expires_at, Some(edit.observed_at)))
            .map(|(&id, _)| id).collect::<Vec<_>>();
        for id in expired {
            self.scoped.remove(&id);
        }
        match &edit.change {
            HoldChange::Retain { request, address } => {
                let hold = ScopedHoldEdit::held(request, *address);
                self.scoped.insert((hold.owner, hold.id), HeldScope { hold, floor: edit.floor });
            }
            HoldChange::Release { id, owner } => {
                self.scoped.remove(&(*owner, *id));
            }
        }
    }
}

fn unavailable() -> Anomaly {
    Anomaly::from_code(crate::errors::SCOPED_HOLD, "The projected hold is unavailable")
}

#[cfg(test)]
mod tests {
    use rtdb_value::{time::Interval, ordered::StructFields, value::Value};

    use super::*;
    use rtdb_value::coord::TimedCut as Cut;
    use rtdb_format::SystemColumn;
    use rtdb_catalog::TableCatalog;

    #[test]
    fn a_hold_view_finds_its_publication_by_the_keyed_iid_it_folded() -> Result<()> {
        let docs = TableRef::new("public", "docs");
        let catalog = TableCatalog::default().with_entries_for([docs.clone()])?;
        let key = rtdb_keys::memory::lineage_keys();
        let written = Basis::new([1; 16], 1);
        let request = ScopedHold {
            id: [1; 16], owner: [2; 32], basis: written, valid_at: Timestamp(1), expires_at: Timestamp(1_000),
            publication: PublicationRow { table: docs.clone(), id: EntityId::Integer(7) }, publication_written: written,
        };
        let meta = DbHead::genesis([1; 16]).advance(Cut { basis: written, system_time: Timestamp(1) })?.hold(
            ScopedHoldCommand::Retain(request), Timestamp(1), Timestamp::MIN, Some(&Addresses::new(&catalog, &key)),
        )?;
        let row = |id: i64| StoredEvent {
            admission: None,
            position: None, origin: None, entity_key: None, iid: key.table(&docs).of(&EntityId::Integer(id)), system_from: Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([(SystemColumn::WrittenBasis.name().into(), Value::Binary(written.to_bytes().to_vec()))])),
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
