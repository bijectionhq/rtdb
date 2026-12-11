//! Family-wide masking and passive purge settlement for embedded storage.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
};

use rtdb_history::erasure_time::{legal_erase_by, purge_target};
use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, NotFoundKind},
    timestamp::Timestamp,
    unit_digest::UnitDigest,
};

use crate::{changes::{ChangeAction, RowChange}, purge::{ErasureState, PurgeFacts}, submit::{TableChanges, erasure_of}};
use rtdb_index::kept_total::KeptTotalIdentity;

use super::{Effects, MemoryDatabase, Result, StoredChange, row_erased};

#[derive(Default)]
pub(super) struct Family {
    members: BTreeMap<DatabaseId, Member>,
    erases: BTreeMap<(DatabaseId, Version), CommittedErase>,
}

struct Member {
    parent: Option<DatabaseId>,
    lease: Weak<()>,
    terminal: bool,
    closed_units: BTreeSet<UnitDigest>,
}

impl Member {
    fn open(&self) -> bool { !self.terminal && self.lease.strong_count() > 0 }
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
    pub(super) fn join(&mut self, id: DatabaseId, parent: Option<DatabaseId>) -> Result<Arc<()>> {
        if self.members.contains_key(&id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A fork requires a distinct database identity"));
        }
        let member = Arc::new(());
        self.members.insert(id, Member { parent, lease: Arc::downgrade(&member), terminal: false, closed_units: BTreeSet::new() });
        Ok(member)
    }

    fn lineage(&self, id: DatabaseId) -> impl Iterator<Item = (DatabaseId, &Member)> {
        std::iter::successors(Some(id), |id| self.members[id].parent).map(|id| (id, &self.members[&id]))
    }

    pub(super) fn closed_units(&self, id: DatabaseId) -> BTreeSet<UnitDigest> {
        self.lineage(id).flat_map(|(_, member)| member.closed_units.iter().copied()).collect()
    }

    pub(super) fn has_open_ancestor(&self, id: DatabaseId) -> bool {
        self.lineage(id).skip(1).any(|(_, ancestor)| ancestor.open())
    }

    pub(super) fn seal(&mut self, id: DatabaseId) {
        self.members.get_mut(&id).expect("a memory database is registered").terminal = true;
    }

    pub(super) fn open(&self, id: DatabaseId) -> bool { self.members[&id].open() }

    pub(super) fn record(
        &mut self, erased: TimedCut, ids: &[[u8; 16]], units: BTreeSet<UnitDigest>, held: u64,
        kept_totals: BTreeSet<KeptTotalIdentity>,
    ) {
        let issuer = DatabaseId(erased.basis.database_id());
        self.members.get_mut(&issuer).expect("an erase issuer is registered").closed_units.extend(units.iter().copied());
        let members = self.members.iter().filter(|(id, member)| member.lease.strong_count() > 0
            && self.lineage(**id).any(|(ancestor, _)| ancestor == issuer))
            .map(|(id, member)| (*id, MemberPurge::Awaiting(member.lease.clone()))).collect();
        let receipt = CommittedErase {
            erased, ids: ids.iter().copied().collect(), units, held, kept_totals, members,
            target: purge_target(erased.system_time), erase_by: legal_erase_by(erased.system_time),
        };
        self.erases.insert((issuer, Version(erased.basis.position())), receipt);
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
        let all_copies = family.erases.get(&(DatabaseId(self.id), position))
            .filter(|erase| erase.ids.contains(id))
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

    /// Publish one ordered resolution for the witnessed outstanding ancestor erases and settle their storage.
    /// The issuer settles its own copies at the submit's commit.
    pub fn purge(&mut self, observed: Timestamp) -> Result<()> {
        self.require_live()?;
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        let own = DatabaseId(self.id);
        let pending: Vec<_> = family.erases.values_mut().filter(|erase| erase.erased.system_time <= observed
            && matches!(erase.members.get(&own), Some(MemberPurge::Awaiting(_)))).collect();
        if pending.is_empty() { return Ok(()); }

        let position = self.next_cut(observed)?;
        let units = pending.iter().flat_map(|erase| erase.units.iter().copied()).collect();
        let (changes, feed) = self.purge_changes(&units, Version(position));
        for erase in pending {
            let work = self.purge_payloads(&erase.units);
            erase.members.insert(own, MemberPurge::Settled { observed, work });
        }
        let mut state = self.state.as_ref().clone();
        state.time = Some(observed);
        self.publish(position, state, Effects { changes, feed, ..Effects::default() });
        Ok(())
    }

    pub(super) fn settle_issued(&mut self, family: &mut Family, position: Version, observed: Timestamp) {
        let own = DatabaseId(self.id);
        let erase = family.erases.get_mut(&(own, position)).expect("the issuer just recorded this erase");
        let work = self.purge_payloads(&erase.units);
        erase.members.insert(own, MemberPurge::Settled { observed, work });
    }

    fn purge_changes(&self, units: &BTreeSet<UnitDigest>, position: Version) -> (BTreeMap<crate::model::TableName, TableChanges>, Vec<StoredChange>) {
        let mut changes = BTreeMap::new();
        let mut rows = BTreeMap::new();
        for entry in self.history.values() {
            for (name, table) in &entry.state.tables {
                for (key, history) in &table.rows {
                    if history.iter().any(|event| event.erased(units)) {
                        changes.insert(name.clone(), TableChanges { wholesale: Some(position), ..TableChanges::default() });
                        rows.insert((name.clone(), key), &table.visibility);
                    }
                }
            }
        }
        let feed = rows.into_iter().filter_map(|((table, key), visibility)| {
            let (place, id) = rtdb_value::place::split_key(key)?;
            Some(StoredChange {
                visibility: visibility.clone(),
                change: RowChange { table, place: place.to_vec(), id: id.to_vec(), before: Vec::new(), action: ChangeAction::Erased },
            })
        }).collect();
        (changes, feed)
    }

    pub(super) fn purge_payloads(&mut self, units: &BTreeSet<UnitDigest>) -> PurgeWork {
        self.answers.get_mut().expect("memory answer holds").retain(|_, held| !held.erasure.intersects(|unit| units.contains(unit), |_, _| false));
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
            entry.expiry_transfers.retain(|(_, version)| !versions.contains(version));
            for changes in entry.changes.values_mut() { changes.images.retain(|(_, row)| !row_erased(row, units)); }
            for feed in &mut entry.feed {
                StoredChange::mask(&mut feed.change, units);
            }
        }
        self.state = Arc::clone(&self.history[&self.head].state);
        work
    }
}
