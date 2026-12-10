//! Family-wide masking and passive purge settlement for embedded storage.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
};

use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version},
    erasure_time::{legal_erase_by, purge_target},
    error::{Anomaly, IncorrectKind, Kind, NotFoundKind},
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};

use crate::{
    changes::ChangeAction,
    index::kept_total::KeptTotalIdentity,
    purge::{ErasureState, PurgeFacts},
    submit::erasure_of,
};

use super::{MemoryDatabase, Result, row_erased};

#[derive(Default)]
pub(super) struct Family {
    pub(super) units: BTreeSet<UnitDigest>,
    members: BTreeMap<DatabaseId, Weak<()>>,
    erases: BTreeMap<Version, CommittedErase>,
}

struct CommittedErase {
    erased: TimedCut,
    ids: BTreeSet<[u8; 16]>,
    target: Timestamp,
    erase_by: Timestamp,
    units: BTreeSet<UnitDigest>,
    held: u64,
    kept_totals: BTreeSet<KeptTotalIdentity>,
    members: BTreeMap<DatabaseId, MemberPurge>,
}

enum MemberPurge {
    Awaiting(Weak<()>),
    Settled { observed: Timestamp, work: PurgeWork },
}

#[derive(Default)]
pub(super) struct PurgeWork {
    snapshots: u64,
    sections: u64,
}

impl Family {
    pub(super) fn join(&mut self, id: DatabaseId) -> Result<Arc<()>> {
        if self.members.contains_key(&id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A fork requires a distinct database identity"));
        }
        let member = Arc::new(());
        self.members.insert(id, Arc::downgrade(&member));
        Ok(member)
    }

    pub(super) fn record(
        &mut self, erased: TimedCut, ids: &[[u8; 16]], units: BTreeSet<UnitDigest>, held: u64,
        kept_totals: BTreeSet<KeptTotalIdentity>,
    ) {
        self.units.extend(units.iter().copied());
        let members = self.members.iter().filter(|(_, member)| member.strong_count() > 0)
            .map(|(id, member)| (*id, MemberPurge::Awaiting(member.clone()))).collect();
        let receipt = CommittedErase {
            erased, ids: ids.iter().copied().collect(), units, held, kept_totals, members,
            target: purge_target(erased.system_time), erase_by: legal_erase_by(erased.system_time),
        };
        self.erases.insert(Version(erased.basis.position()), receipt);
    }
}

impl MemoryDatabase {
    /// Read the outcome of an erase this database recorded, even after its commit cut is reclaimed.
    pub fn erase_status(&self, id: &[u8; 16]) -> Result<ErasureState> {
        self.require_live()?;
        let (position, _) = erasure_of(*id).ok_or_else(|| {
            Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid erasure identity")
        })?;
        let family = self.erasures.lock().expect("memory erase ledger");
        let all_copies = family.erases.get(&position)
            .filter(|erase| erase.erased.basis.database_id() == self.id && erase.ids.contains(id))
            .ok_or_else(|| Anomaly::from_code(Kind::NotFound(NotFoundKind::NotFound).code(), "No such erase was recorded"))?;
        let (erased, target, erase_by) = (all_copies.erased, all_copies.target, all_copies.erase_by);
        if all_copies.members.values().any(|member| matches!(member, MemberPurge::Awaiting(lease) if lease.strong_count() > 0)) {
            return Ok(ErasureState::Pending { erased, target, erase_by, family_masked: true });
        }
        let (mut settled, mut pages, mut sections) = (erased.system_time, 0, 0);
        for member in all_copies.members.values() {
            if let MemberPurge::Settled { observed, work } = member {
                settled = settled.max(*observed);
                pages += work.snapshots;
                sections += work.sections;
            }
        }
        let observed = self.cut().system_time.max(settled);
        let issuer = DatabaseId(self.id);
        let databases = std::iter::once(issuer).chain(all_copies.members.keys().copied().filter(|db| *db != issuer)).collect();
        let evidence = PurgeFacts {
            erased, observed, databases, held: if self.retained(position.0).is_ok() { all_copies.held } else { 0 },
            backups: self.retention.pins_before(erased.system_time), pages, derived: 0, sections, settled: Some(settled),
            audited: &BTreeSet::new(), routers: &BTreeSet::new(), kept_totals: all_copies.kept_totals.clone(), durable: None,
        }.evidence();
        Ok(ErasureState::Purged { erased, observed, target, erase_by, evidence })
    }

    /// Settle the family erases observable at this witnessed time on this member's retained storage.
    /// The issuer settles its own copies when it submits. Forks settle each member's copies independently.
    pub fn purge(&mut self, observed: Timestamp) -> Result<()> {
        self.require_live()?;
        self.settle_erases(observed);
        Ok(())
    }

    pub(super) fn settle_erases(&mut self, observed: Timestamp) {
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        for erase in family.erases.values_mut().filter(|erase| erase.erased.system_time <= observed) {
            if let Some(member @ MemberPurge::Awaiting(_)) = erase.members.get_mut(&DatabaseId(self.id)) {
                let work = self.purge_payloads(&erase.units);
                *member = MemberPurge::Settled { observed, work };
            }
        }
    }

    pub(super) fn purge_payloads(&mut self, units: &BTreeSet<UnitDigest>) -> PurgeWork {
        self.masked_armings.extend(self.state.erased_armings(units));
        let versions: BTreeSet<_> = self.history.values().flat_map(|entry| entry.state.events())
            .filter(|event| event.erased(units)).map(|event| event.version).collect();
        let mut work = PurgeWork::default();
        let masked = &self.masked_armings;
        for entry in self.history.values_mut() {
            let removed_rows = entry.state.events().any(|event| versions.contains(&event.version));
            let ended_armings = entry.state.deadlines.values().any(|slots| slots.arming_events().any(|event| masked.contains(&event)));
            if removed_rows || ended_armings {
                let state = Arc::make_mut(&mut entry.state);
                if ended_armings {
                    state.deadlines.retain(|_, slots| {
                        slots.retain_armings(|event| !masked.contains(&event));
                        !slots.is_empty()
                    });
                }
                for event in state.tables.values_mut().flat_map(|table| table.rows.values_mut().flatten()) {
                    if versions.contains(&event.version) { event.row = None; }
                }
                for section in state.sections.values_mut() {
                    if section.entries().iter().any(|signed| versions.contains(&signed.version)) {
                        *section = section.retaining(|signed| !versions.contains(&signed.version));
                        work.sections += 1;
                    }
                }
                work.snapshots += 1;
            }
            for entries in entry.delta.values_mut() { entries.retain(|signed| !versions.contains(&signed.version)); }
            for changes in entry.changes.values_mut() { changes.images.retain(|(_, row)| !row_erased(row, units)); }
            entry.feed.retain_mut(|feed| {
                feed.change.before.retain(|row| !row_erased(row, units));
                !matches!(&feed.change.action, ChangeAction::Put(row) if row_erased(row, units))
            });
        }
        self.state = Arc::clone(&self.history[&self.head].state);
        work
    }
}
