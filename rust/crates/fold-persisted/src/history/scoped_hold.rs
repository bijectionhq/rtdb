#[path = "scoped_hold_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod scoped_hold_step;
use scoped_hold_step as step;

use rtdb_format::event::{StoredEvent, StoredOperation};
use crate::scoped_hold::{HoldFloor, ScopedHold, ScopedHoldCommand};
#[cfg(test)]
use crate::scoped_hold::PublicationRow;
use {rtdb_domain::scope::ScopeGrant, rtdb_storage_encoding::coord::Cut as Basis, rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}};
use serde::{Deserialize, Serialize};
#[cfg(test)]
use rtdb_value::id::{EntityId, TableRef};

use {crate::history::DbHead, rtdb_domain::scope::ScopeTagColumn};

use super::{Addresses, HoldChange, Retention, ScopedHoldEdit};
use rtdb_format::event::written_basis;

/// The publication's version among `events`, its row's events newest first, as `labels` reads it at system time
/// `at` under the table's `visibility`.
pub fn scoped_publication_version<'e, P>(
    hold: &ScopedHold<P>, events: &'e [StoredEvent], at: Timestamp, visibility: &ScopeTagColumn, labels: &ScopeGrant,
) -> Option<&'e StoredEvent> {
    let version = crate::persisted::selected_event(events, hold.valid_at, Some(at))?;
    let readable = match &version.operation {
        StoredOperation::Put(cells) => visibility.label(cells).map(|label| labels.read.contains(label)),
        StoredOperation::Delete(_) | StoredOperation::Erase | StoredOperation::Redacted => None,
    };
    step::visible(readable).then_some(version)
}

/// A folded scoped hold, with the history floor when it was decided.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct HeldScope {
    pub(crate) hold: ScopedHold,
    pub(crate) floor: HoldFloor,
}

fn cut(basis: Basis) -> (u128, u64) {
    (u128::from_be_bytes(basis.database_id()), basis.position())
}

impl DbHead {
    /// `publication` is the hold's publication row as the writer's label scope sees it at the hold's basis and valid
    /// time ([`scoped_publication_version`]).
    pub fn check_scoped_hold_view(
        &self, id: [u8; 16], owner: [u8; 32], now: Timestamp, basis: Basis, publication: Option<&StoredEvent>,
    ) -> Result<()> {
        let hold = self.index.retention.scoped_hold(id, owner)
            .filter(|hold| step::view_allowed(now.0, hold.expires_at.0.0, step::matches_cut(cut(hold.basis), cut(basis))))
            .ok_or_else(unavailable)?;
        self.check_scoped_publication(hold, publication)
    }

    fn check_scoped_publication(&self, hold: &ScopedHold, publication: Option<&StoredEvent>) -> Result<()> {
        let row = publication.filter(|row| {
            step::publication_matches(u128::from_be_bytes(row.iid.0), u128::from_be_bytes(hold.publication.iid.0))
        }).ok_or_else(unavailable)?;
        if !step::written_at(written_basis(row).map(cut), cut(hold.publication_written.0)) {
            return Err(unavailable());
        }
        Ok(())
    }
}

impl Retention {
    pub fn oldest_scoped_hold_basis(&self) -> Option<u64> {
        self.scoped.values().fold(None, |old, held| step::earlier_basis(old, held.hold.basis.position()))
    }

    pub fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&ScopedHold> {
        self.scoped.get(&(owner, id)).map(|held| &held.hold)
    }

    /// The lowest history floor any folded scoped hold was decided under, expired or not: the compaction horizon stays
    /// at or below it, so every version a held basis reads survives compaction.
    pub fn oldest_scoped_hold_floor(&self) -> Option<Timestamp> {
        self.scoped.values().fold(None, |old, held| step::earlier_floor(old, held.floor.0.0)).map(Timestamp)
    }

    /// The lowest history floor of the folded scoped holds not expired once keeper-witnessed true-time lower bound
    /// `witnessed` is past their expiry (the one lapse law, [`rtdb_domain::lapse::lapsed`]): what a collector keeps root
    /// objects for. With no witness every folded hold counts, which retires late, never early.
    pub fn live_scoped_hold_floor(&self, witnessed: Option<rtdb_domain::lapse::WitnessedLower>) -> Option<Timestamp> {
        self.scoped.values().fold(None, |old, held| {
            step::live_floor(old, held.floor.0.0, rtdb_domain::lapse::lapsed(held.hold.expires_at.0, witnessed))
        }).map(Timestamp)
    }

    pub(crate) fn apply_scoped(
        &mut self, command: ScopedHoldCommand, observed_at: Timestamp, floor: HoldFloor, addresses: Option<&Addresses<'_>>,
    ) -> Result<()> {
        self.hold_scoped(&ScopedHoldEdit::resolve(&command, observed_at, floor, addresses)?);
        Ok(())
    }

    /// Folds a scoped hold section: holds lapsed under `edit.observed_at` (which must be a keeper-witnessed safe lower
    /// bound, never a host wall clock or upper bound) are retired by [`rtdb_domain::lapse::lapsed`], then it takes or
    /// releases its hold.
    pub(crate) fn hold_scoped(&mut self, edit: &ScopedHoldEdit) {
        let observed = rtdb_domain::lapse::WitnessedLower::from_persisted_widened(edit.observed_at);
        let expired = self.scoped.iter()
            .filter(|(_, held)| rtdb_domain::lapse::lapsed(held.hold.expires_at.0, Some(observed)))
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
    use rtdb_storage_encoding::coord::TimedCut as Cut;
    use rtdb_schema_vocab::SystemColumn;
    use rtdb_catalog::TableCatalog;

    #[test]
    fn a_hold_view_finds_its_publication_by_the_keyed_iid_it_folded() -> Result<()> {
        let docs = TableRef::new("public", "docs");
        let catalog = TableCatalog::default().with_entries_for([docs.clone()])?;
        let key = rtdb_keys::memory::lineage_keys();
        let written = Basis::new([1; 16], 1);
        let request = ScopedHold {
            id: [1; 16], owner: [2; 32], basis: written, valid_at: Timestamp(1), expires_at: crate::scoped_hold::ExpiresAt(Timestamp(1_000)),
            publication: PublicationRow { table: docs.clone(), id: EntityId::Integer(7) }, publication_written: crate::scoped_hold::WrittenAt(written),
        };
        let meta = DbHead::genesis([1; 16]).advance(Cut { basis: written, system_time: Timestamp(1) })?.hold(
            ScopedHoldCommand::Retain(request), Timestamp(1), HoldFloor(Timestamp::MIN), Some(&Addresses::new(&catalog, &key)),
        )?;
        let row = |id: i64| StoredEvent {
            position: None, origin: None, entity_key: None, iid: key.table(&docs).of(&EntityId::Integer(id)), system_from: Timestamp(1),
            commit_position: 0, valid_time: Interval::ALL, recency: None,
            operation: StoredOperation::Put(StructFields::from([(SystemColumn::WrittenBasis.name().into(), Value::Binary(written.to_bytes().to_vec()))])),
        };
        let lower = |micros| Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(micros)));
        assert_eq!(meta.retention().live_scoped_hold_floor(lower(999)), Some(Timestamp::MIN));
        assert_eq!(meta.retention().live_scoped_hold_floor(lower(1_000)), None, "an expired hold the fold still holds keeps nothing");
        assert_eq!(meta.retention().live_scoped_hold_floor(None), Some(Timestamp::MIN), "unwitnessed, every folded hold counts");
        meta.check_scoped_hold_view([1; 16], [2; 32], Timestamp(10), written, Some(&row(7)))?;
        assert!(meta.check_scoped_hold_view([1; 16], [2; 32], Timestamp(10), written, Some(&row(8))).is_err(),
            "another row of the publication's table does not satisfy the hold");
        Ok(())
    }
}
