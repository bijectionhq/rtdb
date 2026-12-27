//! Family-wide masking and passive purge settlement for embedded storage.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, Weak},
};

use rtdb_history::erasure_time::{legal_erase_by, purge_target};
use rtdb_value::{
    coord::{DatabaseId, LogCut, LogId, TimedCut, Version},
    error::{Anomaly, FaultKind, IncorrectKind, Kind, NotFoundKind},
    timestamp::Timestamp,
    key_id::KeyId,
};

use rtdb_typed_model::{
    changes::{ChangeAction, EditSeen}, erase::binding::{BindingRef, BindingState, DescendantBindingProbe},
    index_projection::{counts_ended, folds_expired, keeps_on_erase, kept_group, maintained_keys},
    model::{PLACE, Row, TableName}, purge::{ErasureState, PurgeFacts},
    submit::{erasure_of, FamilyHoldVersion, Refusal, UnitVersion, Write},
};
use rtdb_typed_model::erase::binding::{self, AdoptionBirth};
use rtdb_typed_engine::judge::StoredRows;
use rtdb_index::{derive::ProjectableImage, kept_total::KeptTotalIdentity};

use rtdb_typed_model::instant::{Edit, Op, Sample};

use super::erase_turn::{EraseTurn, erase_turn};
use super::family::transition::{StoredTerminal, Terminal, TerminalAccess};
use super::purge_step;
use super::{
    CarryBook, Effects, Entry, ErasedAddresses, Event, EventList, Folded, MemoryDatabase, Result, Shared,
    State, StoredChange, Table, ancestry, row_erased, version_at,
};

#[path = "purge_w29_step.rs"]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purge_w29_step;

#[path = "purge_w43_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purge_w43_step;

type SeriesKey = (TableName, Vec<u8>, Vec<u8>);

/// The instants of the samples that an erase of `units` reaches in the retained cuts, and of those that stand, by series.
pub(super) struct SeriesInstants<'u> {
    units: &'u BTreeSet<KeyId>,
    gone: BTreeMap<SeriesKey, BTreeSet<i64>>,
    standing: BTreeMap<SeriesKey, BTreeSet<i64>>,
}

impl<'u> SeriesInstants<'u> {
    fn of(history: &imbl::OrdMap<u64, Arc<Entry>>, units: &'u BTreeSet<KeyId>) -> Self {
        let mut instants = Self { units, gone: BTreeMap::new(), standing: BTreeMap::new() };
        for entry in history.values() { instants.record_gone(entry); }
        let mut asked: BTreeSet<SeriesKey> = instants.gone.keys().cloned().collect();
        // The removals of the oldest cut are judged by what stands alone.
        asked.extend(history.values().next().into_iter().flat_map(|entry| Self::edits(entry)).map(Self::key));
        if asked.is_empty() { return instants; }
        for entry in history.values() { instants.record_standing(entry, &asked); }
        instants
    }

    fn record_gone(&mut self, entry: &Entry) {
        for (key, samples) in &entry.state.instant_series {
            for (_, sample) in samples.values() {
                if self.closes(sample) { self.gone.entry(key.clone()).or_default().insert(sample.at_micros); }
            }
        }
        for (key, sample) in Self::puts(entry) {
            if self.closes(sample) { self.gone.entry(key).or_default().insert(sample.at_micros); }
        }
    }

    fn record_standing(&mut self, entry: &Entry, asked: &BTreeSet<SeriesKey>) {
        for key in asked {
            let Some(samples) = entry.state.instant_series.get(key) else { continue };
            for (_, sample) in samples.values() {
                if !self.closes(sample) { self.standing.entry(key.clone()).or_default().insert(sample.at_micros); }
            }
        }
        for (key, sample) in Self::puts(entry) {
            if asked.contains(&key) && !self.closes(sample) {
                self.standing.entry(key).or_default().insert(sample.at_micros);
            }
        }
    }

    fn closes(&self, sample: &Sample) -> bool { sample.is_erased(|unit| self.units.contains(unit)) }

    fn has_in(map: &BTreeMap<SeriesKey, BTreeSet<i64>>, key: &SeriesKey, first: i64, last: i64) -> bool {
        map.get(key).is_some_and(|instants| instants.range(first..=last).next().is_some())
    }

    fn key(edit: &Edit) -> SeriesKey { (edit.table.clone(), edit.place.clone(), edit.series_id.clone()) }

    fn edits(entry: &Entry) -> impl Iterator<Item = &Edit> {
        entry.feed.iter().filter_map(|event| match &event.change.action {
            ChangeAction::InstantSeries(edit) => Some(edit),
            _ => None,
        })
    }

    fn puts(entry: &Entry) -> impl Iterator<Item = (SeriesKey, &Sample)> {
        Self::edits(entry).filter_map(|edit| match &edit.op {
            Op::Put(sample) => Some((Self::key(edit), sample)),
            Op::Point(_) | Op::Span { .. } => None,
        })
    }

    /// Takes each erased sample out of an edit that put or removed it, by the decision that the persisted store takes too
    /// ([`rtdb_typed_model::changes::edit_keeps`]).
    pub(super) fn forget(&self, edit: &mut Edit, ordinal: u64, cut: &EndedHere<'_>) {
        let put = match &edit.op {
            Op::Put(sample) if !self.closes(sample) => return,
            Op::Put(_) => true,
            Op::Point(_) | Op::Span { .. } => false,
        };
        let Some((first, last)) = edit.op.extent() else { return };
        let key = Self::key(edit);
        let within_gone = Self::has_in(&self.gone, &key, first, last);
        let has_gone_key = self.gone.contains_key(&key);
        let ended = if put || within_gone || has_gone_key { cut.standing(&key, (first, last), ordinal) } else { BTreeMap::new() };
        let flags = purge_step::series_forget_flags(
            put, within_gone, has_gone_key, ended.is_empty(), cut.before.is_none(),
            Self::has_in(&self.standing, &key, first, last),
        );
        edit.forget(EditSeen { reached: flags.reached, unseen: flags.unseen, stands: flags.stands }, &ended);
    }
}

/// The samples that the edits of one commit can have ended: those of the cut `before` it, which holds no erased one any more,
/// and those that the commit put itself.
pub(super) struct EndedHere<'c> {
    before: Option<&'c State>,
    put: BTreeMap<SeriesKey, Vec<(u64, i64, Vec<u8>)>>,
}

impl<'c> EndedHere<'c> {
    fn of(before: Option<&'c State>, entry: &Entry, instants: &SeriesInstants<'_>) -> Self {
        let mut put = BTreeMap::<SeriesKey, Vec<_>>::new();
        for event in entry.feed.iter() {
            if let ChangeAction::InstantSeries(edit) = &event.change.action && let Op::Put(sample) = &edit.op && !instants.closes(sample) {
                put.entry(SeriesInstants::key(edit)).or_default().push((event.series_ordinal, sample.at_micros, sample.label.clone()));
            }
        }
        Self { before, put }
    }

    /// The label of each sample from `first` to `last` that stood before the edit at `ordinal`, by instant.
    fn standing(&self, key: &SeriesKey, (first, last): (i64, i64), ordinal: u64) -> BTreeMap<i64, &[u8]> {
        self.before.and_then(|state| state.instant_series.get(key)).into_iter()
            .flat_map(|samples| samples.range(first..=last)).map(|(at, (_, sample))| (*at, sample.label.as_slice()))
            .chain(self.put.get(key).into_iter().flatten()
                .filter(|(put, at, _)| *put < ordinal && (first..=last).contains(at)).map(|(_, at, label)| (*at, label.as_slice())))
            .collect()
    }
}

#[derive(Clone, Default)]
pub(super) struct Family {
    members: Shared<BTreeMap<DatabaseId, Member>>,
    erases: Shared<BTreeMap<(DatabaseId, Version), CommittedErase>>,
    recent: rtdb_derivation::closure::Recent,
    epoch: usize,
}

#[derive(Clone)]
struct Member {
    parent: Option<(DatabaseId, Version)>,
    lease: Weak<MemberHistory>,
    terminal: Option<Terminal>,
    closed_units: Shared<BTreeSet<KeyId>>,
    mask_cover: Option<u64>,
    purged_generations: Shared<rtdb_value::key_id::PurgedGenerations>,
}

/// Weak access to the retained cuts while their database is alive.
#[derive(Default)]
pub(super) struct MemberHistory(Mutex<PublishedCuts>);

/// The positions changed since the enclosing directory's last publication.
/// A detached copy inherits that exact set and records further edits privately.
/// A new member owes a full first publication. Other profiles never track edits.
#[derive(Clone, Default)]
struct PublishedCuts {
    cuts: imbl::OrdMap<u64, RetainedCut>,
    changed: Option<imbl::OrdSet<u64>>,
}

impl PublishedCuts {
    fn note(&mut self, position: u64) {
        if let Some(changed) = &mut self.changed { changed.insert(position); }
    }
}

/// The lease on the copy of a member, or one that is not live where the member has no copy.
fn lease_of(histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>, id: &DatabaseId) -> Weak<MemberHistory> {
    histories.get(id).map(Arc::downgrade).unwrap_or_default()
}

type OpenCut = (Version, Arc<State>, Arc<Vec<StoredChange>>);

#[derive(Clone)]
struct RetainedCut {
    state: Weak<State>,
    feed: Weak<Vec<StoredChange>>,
}

impl RetainedCut {
    fn of(entry: &super::Entry) -> Self {
        Self { state: Arc::downgrade(&entry.state), feed: Arc::downgrade(&entry.feed) }
    }
}

impl MemberHistory {
    pub(super) fn snapshot_clone(&self) -> Arc<Self> {
        Arc::new(Self(Mutex::new(self.0.lock().expect("memory member history").clone())))
    }

    pub(super) fn remember(&self, position: u64, entry: &super::Entry) {
        let mut history = self.0.lock().expect("memory member history");
        history.cuts.insert(position, RetainedCut::of(entry));
        history.note(position);
    }

    fn replace(&self, position: u64, entry: &super::Entry) {
        let mut history = self.0.lock().expect("memory member history");
        if let Some(cut) = history.cuts.get_mut(&position) {
            *cut = RetainedCut::of(entry);
            history.note(position);
        }
    }

    pub(super) fn forget_before(&self, floor: u64) {
        let mut cuts = self.0.lock().expect("memory member history");
        let expired: Vec<_> = cuts.cuts.range(..floor).map(|(&at, _)| at).collect();
        for position in expired {
            cuts.cuts.remove(&position);
            cuts.note(position);
        }
    }

    pub(super) fn changed(&self) -> Option<imbl::OrdSet<u64>> {
        self.0.lock().expect("memory member history").changed.clone()
    }

    pub(super) fn begin_publication(&self, changed: imbl::OrdSet<u64>) {
        self.0.lock().expect("memory member history").changed = Some(changed);
    }

    fn latest(&self) -> Option<(Version, Arc<State>)> {
        let cuts = self.0.lock().expect("memory member history");
        let (position, cut) = cuts.cuts.get_max()?;
        Some((Version(*position), cut.state.upgrade()?))
    }

    fn newest_first(&self) -> Result<Vec<OpenCut>, Refusal> {
        self.0.lock().expect("memory member history").cuts.iter().rev().map(|(&position, cut)| {
            Ok((Version(position), cut.state.upgrade().ok_or(Refusal::EvidenceUnavailable)?,
                cut.feed.upgrade().ok_or(Refusal::EvidenceUnavailable)?))
        }).collect()
    }
}

impl Member {
    fn open(&self) -> bool { purge_step::member_is_open(self.terminal.is_some(), self.lease.strong_count()) }
}

#[derive(Clone)]
struct CommittedErase {
    /// Witness sampled after the local files no longer referenced this decision's old roots.
    published_at: Option<Timestamp>,
    sequence: usize,
    erased: TimedCut,
    ids: BTreeSet<[u8; 16]>,
    requested_at: Option<Timestamp>,
    target: Timestamp,
    erase_by: Timestamp,
    units: BTreeSet<KeyId>,
    /// The issuer's tables that held a version it closed.
    tables: BTreeSet<TableName>,
    held: u64,
    kept_totals: BTreeSet<KeptTotalIdentity>,
    members: BTreeMap<DatabaseId, MemberPurge>,
}

#[derive(Clone)]
enum MemberPurge {
    Awaiting(Weak<MemberHistory>),
    Settled { observed: Timestamp, work: PurgeWork },
}

/// Ledger entries stay in the family.
/// A member can settle once per erase and can only release the keys of a settled erase.
#[derive(Default)]
pub(crate) struct JournalErases {
    pub(crate) outstanding: Option<Version>,
    inherited: usize,
    keyless: usize,
}

impl JournalErases {
    pub(crate) fn discarded_since(&self, prior: &Self) -> bool {
        purge_w43_step::discarded((self.inherited, self.keyless), (prior.inherited, prior.keyless))
    }
}

impl MemberPurge {
    fn awaiting_live(&self) -> bool {
        purge_step::awaiting_member(match self {
            Self::Awaiting(history) => Some(history.strong_count()),
            Self::Settled { .. } => None,
        })
    }
}

#[derive(Clone, Default)]
pub(super) struct PurgeWork {
    snapshots: u64,
    sections: u64,
    /// The commit that tells which rows lost a version here, while it is still told. The keys of the rows stay for its readers,
    /// in the row history, in the change feed and in each snapshot, so such an erase is not settled.
    names_keys: Option<Version>,
}

impl Family {
    pub(super) fn join(&mut self, id: DatabaseId, parent: Option<(DatabaseId, Version)>) -> Result<Arc<MemberHistory>> {
        if self.members.contains_key(&id) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A fork requires a distinct database identity"));
        }
        let member = Arc::new(MemberHistory::default());
        self.members.insert(id, Member {
            parent, lease: Arc::downgrade(&member), terminal: None,
            closed_units: Shared::default(), mask_cover: None, purged_generations: Shared::default(),
        });
        Ok(member)
    }

    fn detach_members(&self, id: DatabaseId, lineage: &BTreeSet<DatabaseId>, own_lease: &Weak<MemberHistory>) -> BTreeMap<DatabaseId, Member> {
        let mut members = BTreeMap::new();
        for &member_id in lineage {
            let mut member = self.members[&member_id].clone();
            member.lease = if member_id == id { own_lease.clone() } else { Weak::new() };
            members.insert(member_id, member);
        }
        members
    }

    fn detach_erases(&self, id: DatabaseId, lineage: &BTreeSet<DatabaseId>, own_lease: &Weak<MemberHistory>) -> BTreeMap<(DatabaseId, Version), CommittedErase> {
        let mut erases = BTreeMap::new();
        for (key, erase) in self.erases.iter() {
            if !lineage.contains(&key.0) { continue; }
            let mut detached = erase.clone();
            for (&member_id, status) in detached.members.iter_mut() {
                if matches!(status, MemberPurge::Awaiting(_)) {
                    *status = MemberPurge::Awaiting(if member_id == id { own_lease.clone() } else { Weak::new() });
                }
            }
            erases.insert(*key, detached);
        }
        erases
    }

    /// Rebind every weak history and outstanding purge obligation to the copies
    /// in this snapshot. No live member may be silently left behind.
    pub(super) fn detach_family(&self, histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>) -> Result<Self> {
        let mut detached = self.clone();
        detached.rebind_members(histories)?;
        detached.rebind_obligations(histories);
        Ok(detached)
    }

    fn rebind_members(&mut self, histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>) -> Result<()> {
        if histories.keys().any(|id| !self.members.contains_key(id)) {
            return Err(super::snapshot::invalid());
        }
        for (id, member) in self.members.iter_mut() {
            let live = purge_step::history_retained(member.lease.strong_count());
            if !purge_w29_step::member_agrees(live, histories.contains_key(id)) {
                return Err(super::snapshot::invalid());
            }
            member.lease = lease_of(histories, id);
        }
        Ok(())
    }

    fn rebind_obligations(&mut self, histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>) {
        for erase in self.erases.values_mut() {
            for (id, obligation) in &mut erase.members {
                if let MemberPurge::Awaiting(history) = obligation {
                    *history = lease_of(histories, id);
                }
            }
        }
    }

    /// Create a completely detached copy-on-write snapshot of `id`'s erase family state.
    pub(super) fn detach_snapshot(&self, id: DatabaseId, lease: Option<Weak<MemberHistory>>) -> Self {
        let own_lease = match lease { Some(lease) => lease, None => Weak::new() };
        if purge_step::detach_is_singleton(self.members.len(), self.members.contains_key(&id)) {
            let mut family = self.clone();
            if let Some(member) = family.members.get_mut(&id) { member.lease = own_lease; }
            return family;
        }
        let lineage: BTreeSet<DatabaseId> = self.lineage(id).map(|(member_id, _)| member_id).collect();
        let members = self.detach_members(id, &lineage, &own_lease);
        let erases = self.detach_erases(id, &lineage, &own_lease);
        Self {
            members: Shared(Arc::new(members)), erases: Shared(Arc::new(erases)), epoch: self.epoch,
            recent: self.recent.restrict(|issuer| lineage.contains(&DatabaseId(issuer))),
        }
    }

    fn lineage(&self, id: DatabaseId) -> impl Iterator<Item = (DatabaseId, &Member)> {
        std::iter::successors(Some(id), |id| self.members[id].parent.map(|(parent, _)| parent)).map(|id| (id, &self.members[&id]))
    }

    /// What `issuer`, and each live member that `erase` reached, did for the units up to `erase`. An earlier erase of the same
    /// unit can have taken a version, and then `erase` finds none.
    fn settled<'f>(&'f self, issuer: DatabaseId, erase: &'f CommittedErase) -> impl Iterator<Item = (Timestamp, &'f PurgeWork)> {
        let live = move |id: DatabaseId| id == issuer
            || self.members.get(&id).is_some_and(|member| purge_step::history_retained(member.lease.strong_count()));
        self.erases.values().filter(move |other| other.sequence <= erase.sequence && !other.units.is_disjoint(&erase.units))
            .flat_map(|other| &other.members)
            .filter(move |(id, _)| erase.members.contains_key(id) && live(**id))
            .filter_map(|(_, purge)| match purge {
                MemberPurge::Settled { observed, work } => Some((*observed, work)),
                MemberPurge::Awaiting(_) => None,
            })
    }

    /// The newest local resolution still naming erased keys on each live
    /// history. The issuer position cannot stand in for a descendant's cut.
    pub(super) fn key_targets(&self) -> BTreeMap<[u8; 16], Version> {
        let mut targets = BTreeMap::new();
        for erase in self.erases.values() {
            for (&id, status) in &erase.members {
                let MemberPurge::Settled { work, .. } = status else { continue };
                let Some(at) = work.names_keys else { continue };
                if self.members.get(&id).is_some_and(|member| purge_step::history_retained(member.lease.strong_count())) {
                    let target = targets.entry(id.0).or_insert(at);
                    *target = Version(purge_step::latest_key_target(target.0, at.0));
                }
            }
        }
        targets
    }

    /// Whether the commit of `id` at `at` tells of rows that an erase reached.
    pub(super) fn names_keys_at(&self, id: DatabaseId, at: Version) -> bool {
        self.erases.values().any(|erase| matches!(erase.members.get(&id),
            Some(MemberPurge::Settled { work, .. }) if work.names_keys == Some(at)))
    }

    /// Settles each erase whose commit in `id` is below `told`, the first version still told there. No key of its rows is left,
    /// and its purge took until `now`.
    pub(super) fn release_keys(&mut self, id: DatabaseId, told: u64, now: Option<Timestamp>) {
        let ended: Vec<_> = self.erases.iter().filter(|(_, erase)| matches!(erase.members.get(&id),
            Some(MemberPurge::Settled { work, .. }) if purge_step::release_key_expired(work.names_keys.map(|at| at.0), told)))
            .map(|(key, _)| *key).collect();
        for key in &ended {
            if let Some(MemberPurge::Settled { observed, work }) = self.erases.get_mut(key).and_then(|erase| erase.members.get_mut(&id)) {
                work.names_keys = None;
                *observed = now.map_or(*observed, |now| now.max(*observed));
            }
        }
    }

    /// Whether `id` has no ancestor whose erase could mask it without a commit of its own.
    pub(super) fn independent(&self, id: DatabaseId) -> bool { self.members[&id].parent.is_none() }

    pub(super) fn adoption_birth(&self, parent: DatabaseId, descendant: DatabaseId) -> Option<AdoptionBirth> {
        let (_, through) = self.members.get(&descendant)?.parent?;
        if parent == descendant { return None; }
        for (id, member) in self.lineage(descendant) {
            if id == parent {
                // Memory forks take a retained cut and have no witnessed wall-clock upper bound for birth.
                return Some(AdoptionBirth { through, t_birth_hi: None, basis: BTreeMap::new() });
            }
            if !purge_step::history_retained(member.lease.strong_count()) { return None; }
        }
        None
    }

    fn descendant_erase_basis(&self, descendant: DatabaseId, position: Version) -> BTreeMap<DatabaseId, Version> {
        let lineage: BTreeSet<_> = self.lineage(descendant).map(|(issuer, _)| issuer).collect();
        self.erases.keys().filter(|(issuer, through)| {
            lineage.contains(issuer) && (*issuer != descendant || *through <= position)
        }).copied().collect()
    }

    fn validate_probe_target(
        &self,
        parent: &MemoryDatabase,
        visibility: &rtdb_domain::scope::DecisionScope,
        bindings: &[BindingRef],
    ) -> Result<(DatabaseId, AdoptionBirth, Version, Arc<State>), Refusal> {
        let descendant = bindings.first().and_then(|binding| binding.intent.descendant()).ok_or(Refusal::EvidenceUnavailable)?;
        if bindings.iter().any(|binding| binding.intent.descendant() != Some(descendant) || !visibility.admits_write_label(&binding.place)) {
            return Err(Refusal::ProtectedRowUnreadable);
        }
        let birth = self.adoption_birth(DatabaseId(parent.id), descendant).ok_or(Refusal::EvidenceUnavailable)?;
        let member = self.members[&descendant].lease.upgrade().ok_or(Refusal::EvidenceUnavailable)?;
        let (position, state) = member.latest().ok_or(Refusal::EvidenceUnavailable)?;
        Ok((descendant, birth, position, state))
    }

    fn prepare_binding_probe<'a>(
        parent: &MemoryDatabase,
        table: &'a Table,
        erased: &BTreeSet<KeyId>,
        time: Timestamp,
        binding: &BindingRef,
    ) -> Result<(Cow<'a, [Row]>, BindingState), Refusal> {
        let rows = match table.rows.get(&binding.key()) {
            Some(events) => table.row_versions(events, erased),
            None => Cow::Borrowed(&[][..]),
        };
        let point = binding.point(parent.binding_cell(&binding.place, &binding.subject));
        let state = binding::stored_unit(&rows, time.0, Some(point)).map_err(|_| Refusal::EvidenceUnavailable)?
            .map_or(BindingState::Vacant, BindingState::Live);
        Ok((rows, state))
    }

    fn check_binding_issued(result: DescendantBindingProbe, position: Version) -> Result<DescendantBindingProbe, Refusal> {
        if let DescendantBindingProbe::Live { issued, .. } = result
            && !purge_step::probe_binding_issued_valid(issued.0, position.0)
        {
            return Err(Refusal::EvidenceUnavailable);
        }
        Ok(result)
    }

    pub(super) fn probe_bindings(
        &self, parent: &MemoryDatabase, visibility: &rtdb_domain::scope::DecisionScope,
        bindings: &[BindingRef],
    ) -> Result<Vec<DescendantBindingProbe>, Refusal> {
        let (descendant, birth, position, state) = self.validate_probe_target(parent, visibility, bindings)?;
        let Some(table) = state.tables.get(&rtdb_typed_model::erase::binding::table()) else {
            return Ok(vec![DescendantBindingProbe::NotLive; bindings.len()]);
        };
        if table.def.def != binding::definition() || table.visibility.as_ref().is_none_or(|v| v.column != PLACE) {
            return Err(Refusal::EvidenceUnavailable);
        }
        let erased = self.closed_units(descendant);
        let basis = self.descendant_erase_basis(descendant, position);
        let time = match state.time { Some(t) => t, None => Timestamp::MIN };
        bindings.iter().map(|binding| {
            let (rows, state) = Self::prepare_binding_probe(parent, table, &erased, time, binding)?;
            let result = binding::descendant_probe(&rows, state, binding, time, birth.through, &basis)
                .map_err(|_| Refusal::EvidenceUnavailable)?;
            Self::check_binding_issued(result, position)
        }).collect()
    }

    /// Within one authenticated lineage each member's closure set is
    /// append-only. Its cardinality is therefore a monotone revision. Include
    /// the member identity as well, so a changed lineage cannot reuse it.
    /// Snapshot the copy-on-write roots without walking any unit set.
    pub(super) fn closure_index(&self, id: DatabaseId) -> rtdb_derivation::closure::Index {
        let (lineage, roots): (Vec<_>, Vec<_>) = self.lineage(id).map(|(issuer, member)| {
            ((issuer.0, member.closed_units.len() as u64), Arc::clone(&member.closed_units.0))
        }).unzip();
        rtdb_derivation::closure::Index::new(lineage, self.recent.clone(), move |unit|
            roots.iter().any(|root| root.contains(&KeyId(*unit))))
    }

    pub(super) fn closed_units(&self, id: DatabaseId) -> BTreeSet<KeyId> {
        self.lineage(id).flat_map(|(_, member)| member.closed_units.iter().copied()).collect()
    }

    /// Whether the decision at `cut` is in the history of `id`: on its own log, or on an ancestor's at or below each birth cut
    /// between the two.
    pub(super) fn inherits_decision(&self, id: DatabaseId, cut: &LogCut) -> bool {
        let mut shared = u64::MAX;
        for (line, member) in self.lineage(id) {
            if cut.log == LogId::of(line) { return purge_step::inherits_decision_step(cut.through.0, shared); }
            if let Some((_, birth)) = member.parent { shared = purge_step::shared_birth_min(shared, birth.0); }
        }
        false
    }

    /// Conservatively cover every admitted mask on this database's lineage.
    pub(super) fn mask_cover(&self, id: DatabaseId) -> Result<Option<u64>> {
        Ok(self.lineage(id).filter_map(|(_, member)| member.mask_cover).max())
    }

    pub(super) fn erase_epoch(&self) -> usize { self.epoch }

    /// Whether an erase after the family's `epoch` reached a fold of `folded` on database `id`. An inherited erase names
    /// the issuer's tables only, so it reaches every fold of a descendant.
    pub(super) fn reached_since(&self, id: DatabaseId, folded: &Folded, epoch: usize) -> bool {
        if folded.tables.is_empty() && !folded.any { return false; }
        self.lineage(id).any(|(issuer, _)| {
            self.erases.range((issuer, Version(0))..=(issuer, Version(u64::MAX)))
                .any(|(_, erase)| purge_step::reached_since_erase(erase.sequence, epoch, issuer == id, folded.reached_by(&erase.tables)))
        })
    }

    pub(super) fn purged_generation(&self, id: DatabaseId, protection: &[u8; 32]) -> Option<u64> {
        self.lineage(id).filter_map(|(_, member)| member.purged_generations.get(protection)).max()
    }

    pub(super) fn reflect<'s>(&self, id: DatabaseId, state: &'s State) -> Result<Cow<'s, CarryBook>> {
        if self.members[&id].parent.is_none() { return Ok(Cow::Borrowed(&state.carries)); }
        let force_reflect = rtdb_buggify::buggify!("typed_memory.purge.force_reflect_lineage", 150_000);
        if purge_step::reflect_skip_up_to_date(force_reflect, state.carries.reflected_erases, self.epoch) {
            return Ok(Cow::Borrowed(&state.carries));
        }
        let lineage: BTreeSet<_> = self.lineage(id).map(|(member, _)| member).collect();
        let mut masks = self.erases.iter().filter(|((issuer, _), _)| lineage.contains(issuer)).collect::<Vec<_>>();
        masks.sort_unstable_by_key(|(_, erase)| erase.sequence);
        if !masks.iter().any(|((issuer, _), erase)| purge_step::reflect_mask_applies(*issuer == id, erase.sequence, state.carries.reflected_erases)) {
            return Ok(Cow::Borrowed(&state.carries));
        }
        Self::apply_reflected_masks(id, state, masks, self.epoch)
    }

    fn apply_reflected_masks<'s>(
        id: DatabaseId,
        state: &'s State,
        masks: Vec<(&(DatabaseId, Version), &CommittedErase)>,
        epoch: usize,
    ) -> Result<Cow<'s, CarryBook>> {
        let mut reflected = state.carries.as_ref().clone();
        let mut previous = BTreeSet::new();
        for ((issuer, _), erase) in masks {
            if *issuer != id && erase.sequence > state.carries.reflected_erases {
                state.admit_inherited_carries(&mut reflected, erase.erased.system_time, &erase.units, &previous)?;
            }
            previous.extend(erase.units.iter().copied());
        }
        reflected.reflected_erases = epoch;
        Ok(Cow::Owned(reflected))
    }

    pub(super) fn is_root(&self, id: DatabaseId) -> bool {
        purge_step::registered_root(self.members.get(&id).map(|member| member.parent.is_some()))
    }

    fn awaiting(&self) -> impl Iterator<Item = [u8; 16]> + '_ {
        purge_step::scan_peers(self.members.len()).then_some(&self.erases).into_iter()
            .flat_map(|erases| erases.values()).flat_map(|erase| &erase.members)
            .filter_map(|(id, status)| status.awaiting_live().then_some(id.0))
    }

    pub(super) fn has_pending_members(&self) -> bool {
        self.awaiting().next().is_some()
    }

    pub(super) fn pending_members(&self) -> BTreeSet<[u8; 16]> {
        self.awaiting().collect()
    }

    /// The latest time of an ancestor erase that already masks `id` and has no position on its history yet.
    pub(super) fn latest_pending(&self, id: DatabaseId) -> Option<Timestamp> {
        self.erases.iter().filter(|((issuer, _), erase)| *issuer != id && matches!(erase.members.get(&id), Some(MemberPurge::Awaiting(_))))
            .map(|(_, erase)| erase.erased.system_time).max()
    }

    pub(super) fn has_open_ancestor(&self, id: DatabaseId) -> bool {
        self.lineage(id).skip(1).any(|(_, ancestor)| ancestor.open())
    }

    fn head_seen_versions(
        &self,
        issuer: DatabaseId,
        head: &State,
        digests: &BTreeSet<KeyId>,
        units: &BTreeSet<Vec<u8>>,
    ) -> BTreeSet<rtdb_index::projection::VersionId> {
        let closed = self.closed_units(issuer);
        head.tables.values().flat_map(|table| table.unit_events(digests))
            .filter(|event| Self::event_holds_units(event, units) && !event.erased(&closed))
            .map(|event| event.version).collect()
    }

    fn family_members_for(&self, issuer: DatabaseId) -> Vec<DatabaseId> {
        std::iter::once(issuer)
            .chain(self.members.keys().copied().filter(|id| *id != issuer && self.lineage(*id).any(|(a, _)| a == issuer)))
            .collect()
    }

    pub(super) fn hold_versions(
        &self, issuer: DatabaseId, head: &State, units: &BTreeSet<Vec<u8>>,
    ) -> Result<Vec<FamilyHoldVersion>, Refusal> {
        if units.is_empty() { return Ok(Vec::new()); }
        let mut series_seen = BTreeSet::new();
        let mut digests = units.iter().map(|unit| KeyId::of(unit)).collect();
        let mut seen = self.head_seen_versions(issuer, head, &digests, units);
        let mut copies = Vec::new();
        for id in self.family_members_for(issuer) {
            let Some(member) = self.members[&id].lease.upgrade() else { continue };
            let mut closed = self.closed_units(id);
            let mut incarnations = BTreeSet::new();
            for (position, state, feed) in member.newest_first()? {
                self.hold_series_winners(id, &state, units, &closed, &mut series_seen, &mut copies)?;
                Self::hold_series_feed_puts(id, position, &state, &feed, units, &closed, &mut copies)?;
                (digests, closed) = Self::hold_state_tables(&state, digests, units, closed, &mut incarnations, &mut seen, &mut copies);
            }
        }
        Ok(copies)
    }

    fn event_holds_units(event: &Event, units: &BTreeSet<Vec<u8>>) -> bool {
        event.row().is_some_and(|row| !row.units.is_disjoint(units))
    }

    fn hold_series_winners(
        &self,
        id: DatabaseId,
        state: &State,
        units: &BTreeSet<Vec<u8>>,
        closed: &BTreeSet<KeyId>,
        series_seen: &mut BTreeSet<(DatabaseId, SeriesKey, i64, Version)>,
        copies: &mut Vec<FamilyHoldVersion>,
    ) -> Result<(), Refusal> {
        for (key, rows) in &state.instant_series {
            for (version, sample) in rows.values() {
                if sample.units.is_disjoint(units) || sample.is_erased(|unit| closed.contains(unit)) { continue; }
                let (owner, _) = self.lineage(id).find(|(_, member)| member.parent.is_none_or(|(_, cap)| *version > cap))
                    .ok_or(Refusal::EvidenceUnavailable)?;
                if !series_seen.insert((owner, key.clone(), sample.at_micros, *version)) { continue; }
                Self::push_series_winner(state, key, *version, sample, owner, copies)?;
            }
        }
        Ok(())
    }

    fn push_series_winner(
        state: &State,
        key: &SeriesKey,
        version: Version,
        sample: &Sample,
        owner: DatabaseId,
        copies: &mut Vec<FamilyHoldVersion>,
    ) -> Result<(), Refusal> {
        let (name, place, series) = key;
        let table = state.tables.get(name).ok_or(Refusal::EvidenceUnavailable)?;
        let label_col = table.visibility.as_ref().map(|v| v.column.clone());
        copies.push(sample.hold_version(name, place, series, version.0, 0, owner, label_col).ok_or(Refusal::EvidenceUnavailable)?);
        Ok(())
    }

    fn is_duplicate_feed_winner(
        state: &State,
        position: Version,
        key: &SeriesKey,
        sample: &Sample,
        starts: &mut BTreeSet<(SeriesKey, i64)>,
    ) -> Result<bool, Refusal> {
        if starts.insert((key.clone(), sample.at_micros))
            && let Some((version, winner)) = state.instant_series.get(key).and_then(|rows| rows.get(&sample.at_micros))
            && *version == position
        {
            if winner != sample { return Err(Refusal::EvidenceUnavailable); }
            return Ok(true);
        }
        Ok(false)
    }

    fn hold_series_feed_puts(
        id: DatabaseId,
        position: Version,
        state: &State,
        feed: &[StoredChange],
        units: &BTreeSet<Vec<u8>>,
        closed: &BTreeSet<KeyId>,
        copies: &mut Vec<FamilyHoldVersion>,
    ) -> Result<(), Refusal> {
        let mut starts = BTreeSet::new();
        for event in feed.iter().rev() {
            let ChangeAction::InstantSeries(edit) = &event.change.action else { continue };
            let rtdb_typed_model::instant::Op::Put(sample) = &edit.op else { continue };
            let key = (edit.table.clone(), edit.place.clone(), edit.series_id.clone());
            if Self::is_duplicate_feed_winner(state, position, &key, sample, &mut starts)? { continue; }
            if sample.units.is_disjoint(units) || sample.is_erased(|unit| closed.contains(unit)) { continue; }
            let label_col = event.visibility.as_ref().map(|v| v.column.clone());
            copies.push(sample.hold_version(&edit.table, &edit.place, &edit.series_id, position.0, event.series_ordinal, id, label_col)
                .ok_or(Refusal::EvidenceUnavailable)?);
        }
        Ok(())
    }

    fn build_table_hold_version(name: &TableName, table: &Table, event: &Event) -> Option<FamilyHoldVersion> {
        let row = event.stored_row(&table.def)?;
        Some(FamilyHoldVersion {
            source: UnitVersion {
                table: name.clone(), key: row.key(), version: version_at(event.version), units: row.units.clone(),
                row: Some(row), origin: event.at,
            },
            database: DatabaseId(event.owner),
            label_column: table.visibility.as_ref().map(|visibility| visibility.column.clone()),
            presence: Default::default(),
        })
    }

    fn hold_state_tables(
        state: &State,
        digests: BTreeSet<KeyId>,
        units: &BTreeSet<Vec<u8>>,
        closed: BTreeSet<KeyId>,
        incarnations: &mut BTreeSet<(u64, TableName, u64)>,
        seen: &mut BTreeSet<rtdb_index::projection::VersionId>,
        copies: &mut Vec<FamilyHoldVersion>,
    ) -> (BTreeSet<KeyId>, BTreeSet<KeyId>) {
        let holds = |event: &Event| Self::event_holds_units(event, units);
        for (name, table) in &state.tables {
            if name.is_retention_hold() || !incarnations.insert((state.incarnation, name.clone(), table.generation)) { continue; }
            for event in table.unit_events(&digests).filter(|event| holds(event) && !event.erased(&closed) && seen.insert(event.version)) {
                if let Some(copy) = Self::build_table_hold_version(name, table, event) { copies.push(copy); }
            }
        }
        (digests, closed)
    }

    pub(super) fn live_child_of(&self, child: DatabaseId, parent: DatabaseId, at: Version) -> bool {
        self.members.get(&child).is_some_and(|entry| {
            purge_step::direct_child(
                entry.lease.strong_count(), entry.parent.is_some_and(|(id, _)| id == parent),
                entry.parent.map(|(_, birth)| birth.0), at.0,
            )
        })
    }

    pub(super) fn seal(&mut self, id: DatabaseId, closing: Terminal) -> TimedCut {
        self.members.get_mut(&id).expect("a memory database is registered").terminal.get_or_insert(closing).cut
    }

    pub(super) fn observe_terminal(&mut self, id: DatabaseId, now: Timestamp) -> Option<TerminalAccess> {
        Some(self.members.get_mut(&id)?.terminal.as_mut()?.observe(now))
    }

    pub(super) fn seal_record(&self, id: DatabaseId) -> Option<&Terminal> {
        self.members.get(&id).and_then(|member| member.terminal.as_ref())
    }

    pub(super) fn terminal(&self, id: DatabaseId) -> Option<TimedCut> {
        self.seal_record(id).map(|seal| seal.cut)
    }

    pub(super) fn open(&self, id: DatabaseId) -> bool { self.members[&id].open() }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record(
        &mut self, erased: TimedCut, requested_at: Option<Timestamp>, ids: &[[u8; 16]], units: BTreeSet<KeyId>, tables: BTreeSet<TableName>, held: u64,
        kept_totals: BTreeSet<KeptTotalIdentity>, purged: rtdb_value::key_id::PurgedGenerations, cover: Option<u64>,
    ) -> Result<()> {
        let from = Timestamp(purge_step::erase_deadline_origin(requested_at.map(|t| t.0), erased.system_time.0));
        let erase_by = legal_erase_by(from).ok_or_else(|| Anomaly::from_code(
            Kind::Fault(FaultKind::Internal).code(), "An erase's legal deadline would pass the timestamp range",
        ))?;
        let target = match purge_target(erased.system_time) { Some(t) => t, None => erase_by };
        let issuer = DatabaseId(erased.basis.database_id());
        let issuer_member = self.members.get_mut(&issuer).expect("an erase issuer is registered");
        issuer_member.mask_cover = issuer_member.mask_cover.max(cover);
        for unit in &units {
            if issuer_member.closed_units.insert(*unit) { self.recent.inserted(issuer.0, unit.0); }
        }
        issuer_member.purged_generations.join(&purged);
        let members = self.members.iter().filter(|(id, member)| purge_step::history_retained(member.lease.strong_count())
            && self.lineage(**id).any(|(ancestor, _)| ancestor == issuer))
            .map(|(id, member)| (*id, MemberPurge::Awaiting(member.lease.clone()))).collect();
        self.epoch += 1;
        let receipt = CommittedErase {
            published_at: None,
            sequence: self.epoch,
            erased, ids: ids.iter().copied().collect(), units, tables, held, kept_totals, members,
            requested_at, target, erase_by,
        };
        self.erases.insert((issuer, Version(erased.basis.position())), receipt);
        Ok(())
    }
}

impl Event {
    /// The advance of the versions and local refunds use the same event set.
    /// Only look up a unit mask when the previous observation leaves the event eligible.
    pub(super) fn excluded_from_purge(
        &self, owner: [u8; 16], units: &BTreeSet<KeyId>, closed: &BTreeSet<KeyId>,
    ) -> bool {
        let local = self.owner == owner;
        let reached = local && self.erased(units);
        let already_closed = reached && self.erased(closed);
        purge_step::purge_settled_event_excluded(local, reached, already_closed)
    }
}

impl Table {
    /// A row carrying several named units is visited once, in row-key order.
    pub(super) fn unit_row_keys(&self, units: &BTreeSet<KeyId>) -> BTreeSet<Vec<u8>> {
        units.iter().flat_map(|unit| {
            self.unit_keys.range(unit.0.to_vec()..).take_while(move |key| key.starts_with(&unit.0))
                .filter_map(|key| rtdb_typed_model::seek::unit_row(key))
        }).collect()
    }

    fn unit_events<'a>(&'a self, units: &BTreeSet<KeyId>) -> impl Iterator<Item = &'a Event> {
        self.unit_row_keys(units).into_iter().filter_map(move |key| self.rows.get(&key)).flat_map(EventList::iter)
    }

    pub(super) fn holds_erased(&self, units: &BTreeSet<KeyId>) -> bool { self.erased_unit_events(units).next().is_some() }

    pub(super) fn erased_unit_events<'a>(&'a self, units: &'a BTreeSet<KeyId>) -> impl Iterator<Item = &'a Event> {
        self.unit_events(units).filter(move |event| event.erased(units))
    }
}

impl State {
    fn admit_inherited_carries(
        &self, carries: &mut CarryBook, time: Timestamp, units: &BTreeSet<KeyId>, previous: &BTreeSet<KeyId>,
    ) -> Result<()> {
        for table in self.tables.values() {
            Self::admit_table_inherited_carries(table, carries, time, units, previous)?;
        }
        Ok(())
    }

    fn admit_table_inherited_carries(
        table: &Table, carries: &mut CarryBook, time: Timestamp, units: &BTreeSet<KeyId>, previous: &BTreeSet<KeyId>,
    ) -> Result<()> {
        let projections: Vec<_> = maintained_keys(&table.def, table.generation, time.0)
            .filter(|(_, projection, _, _)| keeps_on_erase(projection) || folds_expired(projection))
            .collect();
        if !projections.is_empty() {
            for history in table.unit_row_keys(units).into_iter().filter_map(|key| table.rows.get(&key)) {
                Self::admit_history_inherited_carries(table, &projections, history, carries, time, units, previous)?;
            }
        }
        Ok(())
    }

    fn admit_history_inherited_carries(
        table: &Table,
        projections: &[(&str, rtdb_index::projection::Projection, &[rtdb_typed_model::model::ColumnDef], rtdb_index::section::SectionKey)],
        history: &EventList,
        carries: &mut CarryBook,
        time: Timestamp,
        units: &BTreeSet<KeyId>,
        previous: &BTreeSet<KeyId>,
    ) -> Result<()> {
        let source = history.iter().rev().find(|event| event.version.system_from < time.0 && event.valid.contains(time.0));
        let Some(image) = source.filter(|event| event.erased(units) && !event.erased(previous)).and_then(|event| event.image(&table.def)) else { return Ok(()); };
        for (_, projection, added, section) in projections {
            if counts_ended(projection, image.row.expires, time.0) {
                let group = kept_group(&table.def, projection, &image.project(added))?;
                carries.admit(section.clone(), &image.row.place, image.version, group.as_ref(), time)?;
            }
        }
        Ok(())
    }
}

/// The rows a purge reads its bounds' ledgers from.
struct PurgedRows<'a> {
    state: &'a State,
    closed: &'a BTreeSet<KeyId>,
    at: Timestamp,
}

impl StoredRows for PurgedRows<'_> {
    fn versions(&self, table: &TableName, key: &[u8]) -> Result<Cow<'_, [Row]>, Refusal> {
        let Some(table) = self.state.tables.get(table) else { return Ok(Cow::Borrowed(&[])); };
        let Some(events) = table.rows.get(key) else { return Ok(Cow::Borrowed(&[])); };
        Ok(table.row_versions(events, self.closed))
    }

    fn time(&self) -> i64 { self.at.0 }
}

impl MemoryDatabase {
    /// Read the outcome of an erase this database recorded, even after its commit cut is reclaimed.
    ///
    /// An erase that reached a row stays pending until [`Self::reclaim`] has raised the floor to its commit in every member that
    /// it reached, also past `erase_by`: the content is gone, and the row's key stays for the readers of older cuts.
    ///
    /// The answer is about this engine and not about files. A checkpoint or a log that the caller wrote before the answer turned
    /// to purged can still hold the key. The caller may count the erase as purged only after it has stored a checkpoint
    /// taken since then, and has removed the older checkpoints and every log record from before it.
    fn erase_settled_totals(family: &Family, issuer: DatabaseId, all_copies: &CommittedErase, erased_at: Timestamp) -> (Timestamp, u64, u64) {
        let gone = family.settled(issuer, all_copies).map(|(observed, _)| observed).max();
        let mut settled = gone.map_or(erased_at, |gone| gone.max(erased_at));
        let (mut pages, mut sections) = (0u64, 0u64);
        for member in all_copies.members.values() {
            if let MemberPurge::Settled { observed, work } = member {
                settled = settled.max(*observed);
                pages += work.snapshots;
                sections += work.sections;
            }
        }
        (settled, pages, sections)
    }

    fn erase_is_pending(family: &Family, issuer: DatabaseId, all_copies: &CommittedErase) -> bool {
        let any_awaiting = all_copies.members.values().any(MemberPurge::awaiting_live);
        let any_keys = family.settled(issuer, all_copies).any(|(_, work)| work.names_keys.is_some());
        purge_step::erase_status_is_pending(any_awaiting, any_keys)
    }

    /// One representative per decision. All its ids name the same member work.
    /// Rebuild all obligations after installing the last complete WAL record.
    pub(crate) fn checkpoint_erases(&self) -> BTreeMap<Version, [u8; 16]> {
        let family = self.erasures.lock().expect("memory erase ledger");
        let issuer = DatabaseId(self.id);
        family.erases.iter().filter_map(|(&(owner, at), work)| {
            if !purge_w29_step::owes_receipt(owner == issuer, work.published_at.is_some()) { return None; }
            work.ids.first().map(|id| (at, *id))
        }).collect()
    }

    /// The newest receipt this issuer owes and the progress of this member in the shared ledger.
    pub(crate) fn journal_erases(&self) -> JournalErases {
        let family = self.erasures.lock().expect("memory erase ledger");
        let own = DatabaseId(self.id);
        let mut progress = JournalErases::default();
        for (&(issuer, at), erase) in family.erases.iter() {
            if purge_w29_step::owes_receipt(issuer == own, erase.published_at.is_some()) {
                progress.outstanding = Some(at);
            }
            if let Some(MemberPurge::Settled { work, .. }) = erase.members.get(&own) {
                let (inherited, keyless) = purge_w43_step::settled_counts(issuer == own, work.names_keys.is_some());
                progress.inherited += inherited;
                progress.keyless += keyless;
            }
        }
        progress
    }

    /// Whether `issuer` may publish the receipt of an erase of `owner` now: it still owes it, and nothing of the erase is left
    /// to purge.
    fn awaits_publication(family: &Family, issuer: DatabaseId, owner: DatabaseId, work: &CommittedErase) -> bool {
        purge_w29_step::owes_receipt(owner == issuer, work.published_at.is_some())
            && !Self::erase_is_pending(family, issuer, work)
    }

    /// Freeze eligible positions under the same lock as the checkpoint. A later
    /// reclamation, even at the same head, must wait for another publication.
    pub(crate) fn ready_for_publication(&self) -> Vec<Version> {
        let family = self.erasures.lock().expect("memory erase ledger");
        let issuer = DatabaseId(self.id);
        family.erases.iter().filter_map(|(&(owner, at), work)| {
            Self::awaits_publication(&family, issuer, owner, work).then_some(at)
        }).collect()
    }

    /// The caller has either completed both directory barriers or authenticated
    /// a subsequent WAL record. No retry may redate a published decision.
    pub(crate) fn record_publication(&self, positions: &[Version], observed: Timestamp) -> Result<()> {
        let mut family = self.erasures.lock().expect("memory erase ledger");
        let issuer = DatabaseId(self.id);
        let stated: Vec<u64> = positions.iter().map(|at| at.0).collect();
        let awaited = |at: &Version| family.erases.get(&(issuer, *at))
            .is_some_and(|work| Self::awaits_publication(&family, issuer, issuer, work));
        if !purge_w29_step::names_each_once(&stated) || !positions.iter().all(awaited) {
            return Err(super::snapshot::invalid());
        }
        for at in positions {
            let erase = family.erases.get_mut(&(issuer, *at)).ok_or_else(super::snapshot::invalid)?;
            erase.published_at = Some(observed);
        }
        Ok(())
    }

    /// Memory snapshots owe no file replacement of their own.
    pub fn erase_status(&self, id: &[u8; 16]) -> Result<ErasureState> {
        self.erase_evidence(id, false)
    }

    /// The local database and family directory both require a published
    /// receipt, even for an erase that reached zero rows.
    pub(crate) fn durable_erase_status(&self, id: &[u8; 16]) -> Result<ErasureState> {
        self.erase_evidence(id, true)
    }

    fn erase_evidence(&self, id: &[u8; 16], durable: bool) -> Result<ErasureState> {
        self.require_live()?;
        let (position, _) = erasure_of(*id).ok_or_else(|| {
            Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid erasure identity")
        })?;
        let family = self.erasures.lock().expect("memory erase ledger");
        let issuer = DatabaseId(self.id);
        let all_copies = family.erases.get(&(issuer, position))
            .filter(|erase| erase.ids.contains(id))
            .ok_or_else(|| Anomaly::from_code(Kind::NotFound(NotFoundKind::NotFound).code(), "No such erase was recorded"))?;
        let (erased, requested_at, target, erase_by) = (all_copies.erased, all_copies.requested_at, all_copies.target, all_copies.erase_by);
        if !purge_step::receipt_backed(durable, all_copies.published_at.is_some())
            || Self::erase_is_pending(&family, issuer, all_copies)
        {
            return Ok(ErasureState::Pending {
                erased, requested_at, target, erase_by, family_masked: true, replica_unavailable_regions: Default::default(),
            });
        }
        let (settled, pages, sections) = Self::erase_settled_totals(&family, issuer, all_copies, erased.system_time);
        let databases = std::iter::once(issuer).chain(all_copies.members.keys().copied().filter(|db| *db != issuer)).collect();
        let evidence = PurgeFacts {
            erased, databases, held: all_copies.held,
            backups: self.retention.pins_before(erased.system_time), pages, derived: 0, sections, settled: Some(settled),
            audited: &BTreeSet::new(), routers: &BTreeSet::new(), routers_at: None, kept_totals: all_copies.kept_totals.clone(), durable: None, family_mask_digest: None,
        }.evidence_at_local_barrier(all_copies.published_at);
        let observed = evidence.record_at().ok_or_else(|| Anomaly::from_code(
            Kind::Fault(FaultKind::Internal).code(), "An in-memory purge settles every line with its time"))?;
        Ok(ErasureState::Purged { erased, requested_at, observed, target, erase_by, evidence })
    }

    /// Each member that the erase `id` reached, with the time at which its content was purged.
    #[cfg(test)]
    pub(super) fn purged_members(&self, id: &[u8; 16]) -> Vec<(DatabaseId, Option<Timestamp>)> {
        let (position, _) = erasure_of(*id).expect("an erasure id");
        self.erasures.lock().expect("memory erase ledger").erases[&(DatabaseId(self.id), position)].members.iter()
            .map(|(member, purge)| (*member, match purge {
                MemberPurge::Settled { observed, .. } => Some(*observed),
                MemberPurge::Awaiting(_) => None,
            })).collect()
    }

    /// Publish one ordered resolution for the witnessed outstanding ancestor erases and settle their storage.
    /// The issuer settles its own copies at the submit's commit.
    pub fn purge(&mut self, observed: Timestamp) -> Result<()> {
        self.require_live()?;
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        self.settle_inherited(&mut family, observed)
    }

    /// What this member owes its ancestors' erases before a write at `write` is decided.
    pub(super) fn erase_turn(&self, family: &Family, write: Timestamp) -> EraseTurn {
        erase_turn(family.latest_pending(DatabaseId(self.id)).map(|at| at.0), self.state.time.map(|at| at.0), write.0)
    }

    /// Resolves the ancestor erases this member owes before it decides a write at `time`, as a hosted member does
    /// (`MemberResolvesFamilyEraseInOrder`). A row the write replaces is then ended and refunded first, and every guard is
    /// judged against an erase that has its position. A write with no room after the resolution is refused where it is decided.
    pub(super) fn resolve_before_write(&mut self, time: Timestamp) -> Result<()> {
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        if self.require_live().is_err() || !family.open(DatabaseId(self.id)) { return Ok(()); }
        match self.erase_turn(&family, time) {
            EraseTurn::At(at) => self.settle_inherited(&mut family, Timestamp(at)),
            EraseTurn::Settled | EraseTurn::NoRoom(_) => Ok(()),
        }
    }

    fn pending_inherited_erases(family: &Family, own: DatabaseId, observed: Timestamp) -> Vec<(DatabaseId, Version)> {
        family.erases.iter().filter(|(_, erase)| erase.erased.system_time <= observed
            && matches!(erase.members.get(&own), Some(MemberPurge::Awaiting(_)))).map(|(key, _)| *key).collect()
    }

    pub(super) fn settle_inherited(&mut self, family: &mut Family, observed: Timestamp) -> Result<()> {
        let own = DatabaseId(self.id);
        let pending = Self::pending_inherited_erases(family, own, observed);
        if pending.is_empty() { return Ok(()); }
        let position = self.next_cut(observed)?;
        let units: BTreeSet<KeyId> = pending.iter().flat_map(|key| family.erases[key].units.iter().copied()).collect();
        let (erased, feed) = self.purge_changes(&units, &family.closed_units(own));
        let lost = self.history.values().flat_map(|entry| entry.erased_series(&units)).collect();
        let interests = self.state.decide_interests(Version(position), None, &[], &erased, &lost)?;
        let settled = self.purge_settlement(&units, &family.settled_closed_units(own), observed)?;
        let refunds = State::prepare_settlement(&settled, observed)?;
        let advance = self.state.purge_change(self.id, &units, &family.settled_closed_units(own));
        let names_keys = self.reaches_rows(&units).then_some(Version(position));
        self.reflect_history(family)?;
        for key in pending {
            let erase = family.erases.get_mut(&key).expect("a pending erase exists");
            let work = self.purge_payloads(&erase.units);
            erase.members.insert(own, MemberPurge::Settled { observed, work: PurgeWork { names_keys, ..work } });
        }
        let mut state = self.state.as_ref().clone();
        state.apply_interests(interests).expect("an erase declares no interest");
        Arc::make_mut(&mut state.table_versions).advance(&advance);
        state.time = Some(observed);
        let mut effects = Effects { erased, feed, ..Effects::default() };
        state.apply_settlement(self.id, refunds, position, observed, &family.closed_units(own), &mut effects);
        self.publish(position, state, effects, &ancestry::Step::Resolved(&units));
        self.redact_receipts(family);
        Ok(())
    }

    fn collect_table_settled_rows<'a>(
        table: &'a Table,
        owner: [u8; 16],
        units: &BTreeSet<KeyId>,
        closed: &BTreeSet<KeyId>,
        at: Timestamp,
        ended: &mut Vec<(&'a rtdb_typed_model::model::Defined, Cow<'a, Row>)>,
    ) {
        for events in table.unit_row_keys(units).into_iter().filter_map(|key| table.rows.get(&key)) {
            ended.extend(table.visible(events, |event| event.excluded_from_purge(owner, units, closed))
                .filter(|(row, _)| table.def.def.valid_time() || row.valid.contains(at.0))
                .map(|(row, _)| (&table.def, row)));
        }
    }

    /// The ledger rows of the bounds that charged the rows `units` end here at `at`.
    fn purge_settlement(&self, units: &BTreeSet<KeyId>, closed: &BTreeSet<KeyId>, at: Timestamp) -> Result<Vec<Write>> {
        let mut ended = Vec::new();
        for table in self.state.tables.values() {
            Self::collect_table_settled_rows(table, self.id, units, closed, at, &mut ended);
        }
        if ended.is_empty() { return Ok(Vec::new()); }
        let stored = PurgedRows { state: &self.state, closed, at };
        let whole = BTreeSet::new();
        rtdb_typed_engine::judge::settle_erased(&stored, ended.iter().map(|(defined, row)| (*defined, row.as_ref(), &whole))).map_err(|_| {
            Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), "A purged row's bound has no ledger to refund")
        })
    }

    pub(super) fn reflect_history(&mut self, family: &Family) -> Result<()> {
        let own = DatabaseId(self.id);
        let replacements = self.history.iter().filter_map(|(position, entry)| match family.reflect(own, &entry.state) {
            Ok(Cow::Borrowed(_)) => None,
            Ok(Cow::Owned(state)) => Some(Ok((*position, Arc::new(state)))),
            Err(error) => Some(Err(error)),
        }).collect::<Result<Vec<_>>>()?;
        for (position, carries) in replacements {
            let entry = self.history.get_mut(&position).expect("a reflected cut exists");
            let entry = Arc::make_mut(entry);
            Arc::make_mut(&mut entry.state).carries = carries;
            if let Some(member) = &self.member {
                member.replace(position, entry);
            }
        }
        self.state = Arc::clone(&self.history[&self.head].state);
        Ok(())
    }

    pub(super) fn settle_issued(&mut self, family: &mut Family, position: Version, observed: Timestamp) {
        let own = DatabaseId(self.id);
        let erase = family.erases.get_mut(&(own, position)).expect("the issuer just recorded this erase");
        let names_keys = self.reaches_rows(&erase.units).then_some(position);
        let work = self.purge_payloads(&erase.units);
        erase.members.insert(own, MemberPurge::Settled { observed, work: PurgeWork { names_keys, ..work } });
        self.redact_receipts(family);
    }

    /// Whether a retained cut holds a version of a row under one of `units`.
    fn reaches_rows(&self, units: &BTreeSet<KeyId>) -> bool {
        self.history.values().any(|entry| entry.state.erased_events(units).next().is_some())
    }

    fn record_table_purge_changes<'a>(
        name: &TableName,
        table: &'a Table,
        units: &BTreeSet<KeyId>,
        addresses: &mut BTreeSet<(TableName, Vec<u8>, rtdb_typed_model::model::ValidTime)>,
        labels: &mut BTreeMap<TableName, BTreeSet<Vec<u8>>>,
        rows: &mut BTreeMap<(TableName, Vec<u8>), &'a Option<rtdb_domain::scope::ScopeTagColumn>>,
    ) {
        for key in table.unit_row_keys(units) {
            let Some(history) = table.rows.get(&key) else { continue };
            if !history.iter().any(|event| event.erased(units)) { continue; }
            for event in history.iter().filter(|event| event.erased(units)) {
                addresses.insert((name.clone(), key.clone(), event.valid));
                if let Some(label) = table.visibility.as_ref().and_then(|label| event.row()?.scope_label(&label.column)) {
                    labels.entry(name.clone()).or_default().insert(label.to_vec());
                }
            }
            rows.insert((name.clone(), key), &table.visibility);
        }
    }

    fn surviving_for_purge(&self, table: &TableName, key: &[u8], units: &BTreeSet<KeyId>, closed: &BTreeSet<KeyId>) -> Vec<Row> {
        let Some(held) = self.state.tables.get(table) else { return Vec::new(); };
        let Some(events) = held.rows.get(key) else { return Vec::new(); };
        held.surviving(events, |event| event.erased(units) || event.erased(closed))
    }

    /// The addresses an ancestor's erases remove from this member's retained history, and their feed changes.
    fn purge_changes(&self, units: &BTreeSet<KeyId>, closed: &BTreeSet<KeyId>) -> (ErasedAddresses, Vec<StoredChange>) {
        let (mut addresses, mut labels, mut rows) = (BTreeSet::new(), BTreeMap::new(), BTreeMap::new());
        let mut erased = ErasedAddresses { inherited: true, ..ErasedAddresses::default() };
        for entry in self.history.values() {
            erased.record_series(entry, units);
            for (name, table) in &entry.state.tables {
                Self::record_table_purge_changes(name, table, units, &mut addresses, &mut labels, &mut rows);
            }
        }
        erased.labels = labels;
        for (table, key, valid) in addresses { erased.by_table.entry(table).or_default().push((key, valid)); }
        let feed = rows.into_iter().flat_map(|((table, key), visibility)| {
            let surviving = self.surviving_for_purge(&table, &key, units, closed);
            StoredChange::erase(&table, &key, visibility, surviving)
        }).collect();
        (erased, feed)
    }

    fn purge_state_series(state: &mut State, affected_series: Vec<SeriesKey>, units: &BTreeSet<KeyId>) {
        for key in affected_series {
            let series = Arc::make_mut(state.instant_series.get_mut(&key).expect("a masked series exists"));
            series.retain(|sample| !sample.is_erased(|unit| units.contains(unit)));
            if series.is_empty() { state.instant_series.remove(&key); }
        }
    }

    fn purge_state_armings(state: &mut State, masked: &BTreeSet<uuid::Uuid>) {
        state.deadlines.retain(|_, slots| {
            slots.retain_armings(|event| !masked.contains(&event));
            !slots.is_empty()
        });
    }

    fn purge_state_tables(state: &mut State, affected_tables: Vec<TableName>, versions: &BTreeSet<rtdb_index::projection::VersionId>) {
        for name in affected_tables {
            if let Some(table) = state.tables.get_mut(&name) {
                let table = Arc::make_mut(table);
                for version in versions {
                    if let Some((key, index)) = table.version_keys.get(version).cloned() { table.purge(&key, index); }
                }
                table.stats.mark_erased();
            }
        }
    }

    fn purge_state_sections(state: &mut State, versions: &BTreeSet<rtdb_index::projection::VersionId>, work: &mut PurgeWork) {
        let affected_sections: Vec<rtdb_index::section::SectionKey> = state.sections.iter()
            .filter(|(_, section)| section.entries().any(|signed| versions.contains(&signed.version)))
            .map(|(key, _)| key.clone()).collect();
        for key in affected_sections {
            if let Some(section) = state.sections.get_mut(&key) {
                *section = section.retaining(|signed| !versions.contains(&signed.version));
                work.sections += 1;
            }
        }
    }

    fn state_has_masked_armings(state: &State, masked: &BTreeSet<uuid::Uuid>) -> bool {
        state.deadlines.values().any(|slots| slots.arming_events().any(|event| masked.contains(&event)))
    }

    fn affected_cut_tables(state: &State, versions: &BTreeSet<rtdb_index::projection::VersionId>) -> Vec<TableName> {
        state.tables.iter()
            .filter(|(_, table)| versions.iter().any(|version| table.version_keys.contains_key(version)))
            .map(|(name, _)| name.clone()).collect()
    }

    fn affected_cut_series(state: &State, units: &BTreeSet<KeyId>) -> Vec<SeriesKey> {
        state.instant_series.iter()
            .filter(|(_, series)| series.values().any(|(_, sample)| sample.is_erased(|unit| units.contains(unit))))
            .map(|(key, _)| key.clone()).collect()
    }

    fn purge_cut_entry_deltas(entry: &mut Entry, units: &BTreeSet<KeyId>, versions: &BTreeSet<rtdb_index::projection::VersionId>) {
        for entries in entry.delta.values_mut() { entries.retain(|signed| !versions.contains(&signed.version)); }
        entry.expiry_transfers.retain(|(_, version)| !versions.contains(version));
        for changes in entry.changes.values_mut() { changes.images.retain(|(_, row)| !row_erased(row, units)); }
    }

    #[allow(clippy::too_many_arguments)]
    fn purge_cut_entry(
        entry: &mut Entry,
        units: &BTreeSet<KeyId>,
        versions: &BTreeSet<rtdb_index::projection::VersionId>,
        masked: &BTreeSet<uuid::Uuid>,
        work: &mut PurgeWork,
    ) {
        let affected_tables = Self::affected_cut_tables(&entry.state, versions);
        let ended_interests = entry.state.has_erased_interests(units);
        let ended_armings = Self::state_has_masked_armings(&entry.state, masked);
        let affected_series = Self::affected_cut_series(&entry.state, units);
        if purge_step::cut_needs_payload_purge(!affected_tables.is_empty(), ended_armings || ended_interests, !affected_series.is_empty()) {
            let state = Arc::make_mut(&mut entry.state);
            Self::purge_state_series(state, affected_series, units);
            if ended_interests { state.end_erased_interests(units); }
            if ended_armings { Self::purge_state_armings(state, masked); }
            Self::purge_state_tables(state, affected_tables, versions);
            Self::purge_state_sections(state, versions, work);
            work.snapshots += 1;
        }
        Self::purge_cut_entry_deltas(entry, units, versions);
    }

    pub(super) fn purge_payloads(&mut self, units: &BTreeSet<KeyId>) -> PurgeWork {
        self.answers.get_mut().expect("memory answer holds").retain(|_, held| !held.erasure.intersects(|unit| units.contains(unit), |_, _| false));
        self.masked_armings.extend(self.state.erased_armings(units));
        let versions: BTreeSet<_> = self.history.values().flat_map(|entry| entry.state.erased_events(units)).map(|event| event.version).collect();
        let mut work = PurgeWork::default();
        let series = SeriesInstants::of(&self.history, units);
        let mut before: Option<Arc<State>> = None;
        for position in self.history.keys().copied().collect::<Vec<_>>() {
            let entry = Arc::make_mut(self.history.get_mut(&position).expect("a retained cut exists"));
            Self::purge_cut_entry(entry, units, &versions, &self.masked_armings, &mut work);
            let edits_series = SeriesInstants::edits(entry).next().is_some();
            if edits_series { self.keyed_history.forget(position, &entry.feed, &self.row_iids); }
            {
                let cut = EndedHere::of(before.as_deref(), entry, &series);
                for feed in Arc::make_mut(&mut entry.feed) { feed.purge(units, &series, &cut); }
            }
            if edits_series { self.keyed_history.record(position, &entry.feed, &self.row_iids); }
            if let Some(member) = &self.member { member.replace(position, entry); }
            before = Some(Arc::clone(&entry.state));
        }
        self.state = Arc::clone(&self.history[&self.head].state);
        work
    }
}

impl Family {
    pub(super) fn encode_snapshot(&self, id: DatabaseId, out: &mut Vec<u8>) -> Result<()> {
        let member = self.members.get(&id).ok_or_else(super::snapshot::invalid)?;
        if !purge_step::single_snapshot_allowed(self.members.len(), member.parent.is_some()) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Linked databases require a family checkpoint"));
        }
        snapshot_write!(out, (member.terminal.as_ref().map(Terminal::store), member.mask_cover, &*member.purged_generations, self.erases.len()));
        for erase in self.erases.values() {
            let Some(MemberPurge::Settled { observed, work }) = erase.members.get(&id) else {
                return Err(super::snapshot::invalid());
            };
            snapshot_write!(out, (erase.erased, erase.requested_at, &erase.ids, &erase.units, &erase.tables, erase.held,
                &erase.kept_totals, observed, work.snapshots, work.sections, work.names_keys, erase.published_at));
        }
        Ok(())
    }

    pub(super) fn decode_snapshot(id: DatabaseId, head: u64, input: &mut &[u8]) -> Result<(Self, Arc<MemberHistory>)> {
        let (terminal, cover, generations, count): (Option<StoredTerminal>, Option<u64>, _, usize) = snapshot_read!(input);
        let mut family = Self::default();
        let lease = family.join(id, None)?;
        let mut previous = 0;
        for _ in 0..count {
            let (cut, requested_at, ids, units, tables, held, totals, observed, snapshots, sections, names_keys, published_at):
                (TimedCut, _, Vec<[u8; 16]>, _, _, _, _, Timestamp, _, _, Option<Version>, Option<Timestamp>) = snapshot_read!(input);
            let at = cut.basis.position();
            if !purge_step::snapshot_key_matches(at, names_keys.map(|target| target.0), published_at.is_some()) {
                return Err(super::snapshot::invalid());
            }
            if !purge_step::snapshot_erase_entry_valid(
                cut.basis.database_id() == id.0, at, previous, head, ids.is_empty(), observed.0, cut.system_time.0,
            ) {
                return Err(super::snapshot::invalid());
            }
            family.record(cut, requested_at, &ids, units, tables, held, totals, Default::default(), cover)?;
            let erase = family.erases.get_mut(&(id, Version(at))).ok_or_else(super::snapshot::invalid)?;
            erase.published_at = published_at;
            erase.members.insert(id, MemberPurge::Settled { observed, work: PurgeWork { snapshots, sections, names_keys } });
            previous = at;
        }
        let member = family.members.get_mut(&id).ok_or_else(super::snapshot::invalid)?;
        member.terminal = terminal.map(|seal| Terminal::load(id.0, seal)).transpose()?;
        member.mask_cover = cover;
        member.purged_generations = Shared(Arc::new(generations));
        Ok((family, lease))
    }

    pub(super) fn settled_closed_units(&self, id: DatabaseId) -> BTreeSet<KeyId> {
        let mut closed = self.closed_units(id);
        for erase in self.erases.values() {
            if matches!(erase.members.get(&id), Some(MemberPurge::Awaiting(_))) {
                for unit in &erase.units {
                    closed.remove(unit);
                }
            }
        }
        closed
    }

    pub(super) fn has_member(&self, id: DatabaseId) -> bool {
        self.members.contains_key(&id)
    }

    pub(super) fn encode_full_snapshot(&self, id: DatabaseId, out: &mut impl std::io::Write) -> Result<()> {
        if !self.members.contains_key(&id) {
            return Err(super::snapshot::invalid());
        }
        snapshot_write!(out, (self.epoch, self.members.len()));
        for (&member_id, member) in self.members.iter() {
            snapshot_write!(out, (
                member_id,
                member.parent,
                member.terminal.as_ref().map(Terminal::store),
                &*member.closed_units,
                member.mask_cover,
                &*member.purged_generations,
            ));
        }
        snapshot_write!(out, self.erases.len());
        for (&(issuer, at), erase) in self.erases.iter() {
            snapshot_write!(out, (issuer, at, erase.sequence, erase.erased, erase.requested_at, &erase.ids, erase.target));
            // A replacement may fill the entire image budget before the
            // retirement barrier. Charge the witness slot even while pending.
            let publication = (erase.published_at.is_some(), erase.published_at.unwrap_or(Timestamp(0)));
            snapshot_write!(out, (erase.erase_by, &erase.units, &erase.tables, erase.held, &erase.kept_totals, erase.members.len(), publication));
            for (&member_id, status) in &erase.members {
                let encoded = match status {
                    MemberPurge::Awaiting(_) => None,
                    MemberPurge::Settled { observed, work } => Some((*observed, work.snapshots, work.sections, work.names_keys)),
                };
                snapshot_write!(out, (member_id, encoded));
            }
        }
        Ok(())
    }

    fn decode_full_snapshot_members(
        histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>,
        member_count: usize,
        input: &mut &[u8],
    ) -> Result<BTreeMap<DatabaseId, Member>> {
        let mut members = BTreeMap::new();
        for _ in 0..member_count {
            let (member_id, parent, terminal, closed_units, mask_cover, purged_generations): (
                DatabaseId, Option<(DatabaseId, Version)>, Option<StoredTerminal>, BTreeSet<KeyId>, Option<u64>,
                rtdb_value::key_id::PurgedGenerations,
            ) = snapshot_read!(input);
            let member = Member {
                parent, lease: histories.get(&member_id).map(Arc::downgrade).unwrap_or_default(),
                terminal: terminal.map(|seal| Terminal::load(member_id.0, seal)).transpose()?,
                closed_units: Shared(Arc::new(closed_units)), mask_cover, purged_generations: Shared(Arc::new(purged_generations)),
            };
            if members.insert(member_id, member).is_some() { return Err(super::snapshot::invalid()); }
        }
        Ok(members)
    }

    fn verify_snapshot_lineage(id: DatabaseId, members: &BTreeMap<DatabaseId, Member>) -> Result<()> {
        if !members.contains_key(&id) { return Err(super::snapshot::invalid()); }
        let mut visited = BTreeSet::new();
        let mut current = Some(id);
        while let Some(member_id) = current {
            if !visited.insert(member_id) { return Err(super::snapshot::invalid()); }
            let Some(member) = members.get(&member_id) else { return Err(super::snapshot::invalid()); };
            current = member.parent.map(|(parent_id, _)| parent_id);
        }
        if visited.len() != members.len() { return Err(super::snapshot::invalid()); }
        Ok(())
    }

    fn decode_full_snapshot_purge_members(
        histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>,
        purge_count: usize,
        erased_time: Timestamp,
        input: &mut &[u8],
    ) -> Result<BTreeMap<DatabaseId, MemberPurge>> {
        let mut purge_members = BTreeMap::new();
        for _ in 0..purge_count {
            let (member_id, encoded): (DatabaseId, Option<(Timestamp, u64, u64, Option<Version>)>) = snapshot_read!(input);
            let status = match encoded {
                None => MemberPurge::Awaiting(histories.get(&member_id).map(Arc::downgrade).unwrap_or_default()),
                Some((observed, snapshots, sections, names_keys)) => {
                    if !purge_step::settled_observed_time_valid(observed.0, erased_time.0) {
                        return Err(super::snapshot::invalid());
                    }
                    MemberPurge::Settled { observed, work: PurgeWork { snapshots, sections, names_keys } }
                }
            };
            if purge_members.insert(member_id, status).is_some() { return Err(super::snapshot::invalid()); }
        }
        Ok(purge_members)
    }

    fn decode_full_snapshot_erase(
        heads: &BTreeMap<DatabaseId, u64>,
        epoch: usize,
        members: &BTreeMap<DatabaseId, Member>,
        histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>,
        input: &mut &[u8],
    ) -> Result<((DatabaseId, Version), CommittedErase)> {
        let (issuer, at, sequence, erased, requested_at, ids, target): (
            DatabaseId, Version, usize, TimedCut, Option<Timestamp>, BTreeSet<[u8; 16]>, Timestamp,
        ) = snapshot_read!(input);
        let (erase_by, units, tables, held, kept_totals, purge_count, publication): (
            Timestamp, BTreeSet<KeyId>, BTreeSet<TableName>, u64, BTreeSet<KeptTotalIdentity>, usize, (bool, Timestamp),
        ) = snapshot_read!(input);
        let published_at = match publication {
            (true, observed) => Some(observed),
            (false, Timestamp(0)) => None,
            (false, _) => return Err(super::snapshot::invalid()),
        };
        if !purge_step::full_snapshot_erase_valid(
            members.contains_key(&issuer), erased.basis.database_id() == issuer.0,
            erased.basis.position() == at.0, heads.contains_key(&issuer), at.0, heads.get(&issuer).copied().unwrap_or_default(), sequence, epoch, ids.is_empty(),
        ) {
            return Err(super::snapshot::invalid());
        }
        let purge_members = Self::decode_full_snapshot_purge_members(histories, purge_count, erased.system_time, input)?;
        Ok(((issuer, at), CommittedErase {
            published_at, sequence, erased, ids, requested_at, target, erase_by, units, tables, held, kept_totals, members: purge_members,
        }))
    }

    pub(super) fn decode_full_snapshot(id: DatabaseId, head: u64, input: &mut &[u8]) -> Result<(Self, Arc<MemberHistory>)> {
        let lease = Arc::new(MemberHistory::default());
        let histories = BTreeMap::from([(id, Arc::clone(&lease))]);
        let family = Self::decode_ledger(&BTreeMap::from([(id, head)]), &histories, input)?;
        Self::verify_snapshot_lineage(id, &family.members)?;
        Ok((family, lease))
    }

    fn decode_ledger(
        heads: &BTreeMap<DatabaseId, u64>, histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>, input: &mut &[u8],
    ) -> Result<Self> {
        let (epoch, member_count): (usize, usize) = snapshot_read!(input);
        let members = Self::decode_full_snapshot_members(histories, member_count, input)?;
        let erase_count: usize = snapshot_read!(input);
        let mut erases = BTreeMap::new();
        let mut sequences = BTreeSet::new();
        for _ in 0..erase_count {
            let (key, erase) = Self::decode_full_snapshot_erase(heads, epoch, &members, histories, input)?;
            let new_sequence = sequences.insert(erase.sequence);
            if !purge_w29_step::is_new_entry(new_sequence, erases.insert(key, erase).is_some()) {
                return Err(super::snapshot::invalid());
            }
        }
        // The authenticated issuer sets restore the revision. A cold suffix can
        // only force another traversal if the revision has moved.
        Ok(Self {
            members: Shared(Arc::new(members)), erases: Shared(Arc::new(erases)), epoch,
            recent: Default::default(),
        })
    }

    pub(super) fn decode_cohort(
        heads: &BTreeMap<DatabaseId, u64>, histories: &BTreeMap<DatabaseId, Arc<MemberHistory>>, input: &mut &[u8],
    ) -> Result<Self> {
        let family = Self::decode_ledger(heads, histories, input)?;
        if family.erases.values().any(|erase| erase.members.keys().any(|id| !family.members.contains_key(id))) {
            return Err(super::snapshot::invalid());
        }
        Ok(family)
    }

    /// The directory owns birth order and the erase ledger owns each member's physical parent cut.
    pub(super) fn snapshot_parents(&self) -> impl Iterator<Item = (DatabaseId, Option<(DatabaseId, Version)>, bool)> + '_ {
        self.members.iter().map(|(id, member)| (*id, member.parent, purge_step::history_retained(member.lease.strong_count())))
    }
}

#[cfg(test)]
mod journal_edit_tests {
    use super::MemoryDatabase;

    #[test]
    fn detached_members_track_replacements_and_removals_at_stationary_positions() {
        let db = MemoryDatabase::create([1; 16], [2; 32]);
        let member = db.member.as_ref().unwrap();
        let entry = db.history.get(&0).unwrap();
        assert!(member.changed().is_none());
        member.begin_publication(Default::default());
        member.replace(0, entry);
        let copy = member.snapshot_clone();
        member.begin_publication(Default::default());
        assert!(copy.changed().unwrap().contains(&0));
        copy.remember(1, entry);
        copy.begin_publication(Default::default());
        copy.forget_before(1);
        let changed = copy.changed().unwrap();
        assert_eq!(changed.len(), 1);
        assert!(changed.contains(&0));
        assert!(member.changed().unwrap().is_empty());
    }
}
