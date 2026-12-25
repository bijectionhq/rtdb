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
    unit_digest::UnitDigest,
};

use rtdb_typed::{
    changes::{ChangeAction, EditSeen},
    erase::binding::{self, AdoptionBirth, BindingRef, BindingState, DescendantBindingProbe},
    judge::StoredRows,
    model::{PLACE, Row, TableName},
    submit::{Refusal, Write},
    index_projection::{counts_ended, folds_expired, keeps_on_erase, kept_group, maintained_keys},
    purge::{ErasureState, PurgeFacts},
    submit::{FamilyHoldVersion, UnitVersion, erasure_of},
};
use rtdb_index::{derive::ProjectableImage, kept_total::KeptTotalIdentity};

use rtdb_typed::instant::{Edit, Op, Sample};

use super::ended_rows::{Cuts, first_told};
use super::erase_turn::{EraseTurn, erase_turn};
use super::{
    CarryBook, Effects, Entry, ErasedAddresses, Event, EventList, Folded, MemoryDatabase, Result, Shared,
    State, StoredChange, Table, ancestry, row_erased, version_at,
};

type SeriesKey = (TableName, Vec<u8>, Vec<u8>);

/// The instants of the samples that an erase of `units` reaches in the retained cuts, and of those that stand, by series.
pub(super) struct SeriesInstants<'u> {
    units: &'u BTreeSet<UnitDigest>,
    gone: BTreeMap<SeriesKey, BTreeSet<i64>>,
    standing: BTreeMap<SeriesKey, BTreeSet<i64>>,
}

impl<'u> SeriesInstants<'u> {
    fn of(history: &imbl::OrdMap<u64, Arc<Entry>>, units: &'u BTreeSet<UnitDigest>) -> Self {
        let mut instants = Self { units, gone: BTreeMap::new(), standing: BTreeMap::new() };
        for entry in history.values() {
            for (key, samples) in &entry.state.instant_series {
                for (_, sample) in samples.values() {
                    if instants.closes(sample) { instants.gone.entry(key.clone()).or_default().insert(sample.at_micros); }
                }
            }
            for (key, sample) in Self::puts(entry) {
                if instants.closes(sample) { instants.gone.entry(key).or_default().insert(sample.at_micros); }
            }
        }
        let mut asked: BTreeSet<SeriesKey> = instants.gone.keys().cloned().collect();
        // The removals of the oldest cut are judged by what stands alone.
        asked.extend(history.values().next().into_iter().flat_map(|entry| Self::edits(entry)).map(Self::key));
        if asked.is_empty() { return instants; }
        for entry in history.values() {
            for key in &asked {
                let Some(samples) = entry.state.instant_series.get(key) else { continue };
                for (_, sample) in samples.values() {
                    if !instants.closes(sample) { instants.standing.entry(key.clone()).or_default().insert(sample.at_micros); }
                }
            }
            for (key, sample) in Self::puts(entry) {
                if asked.contains(&key) && !instants.closes(sample) {
                    instants.standing.entry(key).or_default().insert(sample.at_micros);
                }
            }
        }
        instants
    }

    fn closes(&self, sample: &Sample) -> bool { sample.is_erased(|unit| self.units.contains(unit)) }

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
    /// ([`rtdb_typed::changes::edit_keeps`]). The edit keeps an address only where it ended a sample that stands, and then the
    /// extent and the label of that one. No retained cut shows what an edit of the oldest one removed, so there only a sample
    /// that stands keeps the key.
    ///
    /// A removal that ended no sample that stands, such as a repeated delete, counts as reached where the erase took any sample
    /// of its series, because it names the same series.
    pub(super) fn forget(&self, edit: &mut Edit, ordinal: u64, cut: &EndedHere<'_>) {
        let put = match &edit.op {
            Op::Put(sample) if !self.closes(sample) => return,
            Op::Put(_) => true,
            Op::Point(_) | Op::Span { .. } => false,
        };
        let Some((first, last)) = edit.op.extent() else { return };
        let key = Self::key(edit);
        let within = |instants: &BTreeMap<SeriesKey, BTreeSet<i64>>| instants.get(&key)
            .is_some_and(|instants| instants.range(first..=last).next().is_some());
        let hit = put || within(&self.gone);
        let named = hit || self.gone.contains_key(&key);
        let ended = if named { cut.standing(&key, (first, last), ordinal) } else { BTreeMap::new() };
        let kept = !ended.is_empty() || cut.before.is_none() && within(&self.standing);
        let reached = hit || named && !kept;
        let stands = if reached { !ended.is_empty() } else { within(&self.standing) };
        edit.forget(EditSeen { reached, unseen: cut.before.is_none(), stands }, &ended);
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
    epoch: usize,
}

#[derive(Clone)]
struct Member {
    parent: Option<(DatabaseId, Version)>,
    lease: Weak<MemberHistory>,
    terminal: bool,
    closed_units: Shared<BTreeSet<UnitDigest>>,
    mask_cover: Option<u64>,
    purged_generations: Shared<rtdb_value::unit_digest::PurgedGenerations>,
}

/// Weak access to the retained cuts while their database is alive.
#[derive(Default)]
pub(super) struct MemberHistory(Mutex<imbl::OrdMap<u64, RetainedCut>>);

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
        self.0.lock().expect("memory member history").insert(position, RetainedCut::of(entry));
    }

    fn replace(&self, position: u64, entry: &super::Entry) {
        if let Some(cut) = self.0.lock().expect("memory member history").get_mut(&position) {
            *cut = RetainedCut::of(entry);
        }
    }

    pub(super) fn forget_before(&self, floor: u64) {
        let mut cuts = self.0.lock().expect("memory member history");
        let expired: Vec<_> = cuts.range(..floor).map(|(&at, _)| at).collect();
        for position in expired {
            cuts.remove(&position);
        }
    }

    fn latest(&self) -> Option<(Version, Arc<State>)> {
        let cuts = self.0.lock().expect("memory member history");
        let (position, cut) = cuts.get_max()?;
        Some((Version(*position), cut.state.upgrade()?))
    }

    fn newest_first(&self) -> Result<Vec<OpenCut>, Refusal> {
        self.0.lock().expect("memory member history").iter().rev().map(|(&position, cut)| {
            Ok((Version(position), cut.state.upgrade().ok_or(Refusal::EvidenceUnavailable)?,
                cut.feed.upgrade().ok_or(Refusal::EvidenceUnavailable)?))
        }).collect()
    }
}

impl Member {
    fn open(&self) -> bool { !self.terminal && self.lease.strong_count() > 0 }
}

#[derive(Clone)]
struct CommittedErase {
    sequence: usize,
    erased: TimedCut,
    ids: BTreeSet<[u8; 16]>,
    requested_at: Option<Timestamp>,
    target: Timestamp,
    erase_by: Timestamp,
    units: BTreeSet<UnitDigest>,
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
            parent, lease: Arc::downgrade(&member), terminal: false,
            closed_units: Shared::default(), mask_cover: None, purged_generations: Shared::default(),
        });
        Ok(member)
    }

    /// Create a completely detached copy-on-write snapshot of `id`'s erase family state.
    ///
    /// For a standalone root database this is O(1) and shares the erase ledger and closed-unit
    /// sets copy-on-write without copying them. For a member of a multi-database logical fork
    /// family, this retains `id`'s lineage (all inherited closed units, covers, purged
    /// generations, and pending ancestral erases) while severing every external weak lease so
    /// subsequent mutations or erasures on the parent, siblings, or children cannot alias it.
    pub(super) fn detach_snapshot(&self, id: DatabaseId, lease: Option<Weak<MemberHistory>>) -> Self {
        if self.members.len() == 1 && self.members.contains_key(&id) {
            let mut family = self.clone();
            if let Some(member) = family.members.get_mut(&id) {
                member.lease = lease.unwrap_or_default();
            }
            return family;
        }
        let lineage: BTreeSet<DatabaseId> = self.lineage(id).map(|(member_id, _)| member_id).collect();
        let mut members = BTreeMap::new();
        for &member_id in &lineage {
            let mut member = self.members[&member_id].clone();
            member.lease = if member_id == id { lease.clone().unwrap_or_default() } else { Weak::new() };
            members.insert(member_id, member);
        }
        let mut erases = BTreeMap::new();
        for (key, erase) in self.erases.iter() {
            if !lineage.contains(&key.0) {
                continue;
            }
            let mut detached = erase.clone();
            for (&member_id, status) in detached.members.iter_mut() {
                if matches!(status, MemberPurge::Awaiting(_)) {
                    *status = if member_id == id {
                        MemberPurge::Awaiting(lease.clone().unwrap_or_default())
                    } else {
                        MemberPurge::Awaiting(Weak::new())
                    };
                }
            }
            erases.insert(*key, detached);
        }
        Self {
            members: Shared(Arc::new(members)),
            erases: Shared(Arc::new(erases)),
            epoch: self.epoch,
        }
    }

    fn lineage(&self, id: DatabaseId) -> impl Iterator<Item = (DatabaseId, &Member)> {
        std::iter::successors(Some(id), |id| self.members[id].parent.map(|(parent, _)| parent)).map(|id| (id, &self.members[&id]))
    }

    /// What `issuer`, and each live member that `erase` reached, did for the units up to `erase`. An earlier erase of the same
    /// unit can have taken a version, and then `erase` finds none.
    fn settled<'f>(&'f self, issuer: DatabaseId, erase: &'f CommittedErase) -> impl Iterator<Item = (Timestamp, &'f PurgeWork)> {
        let live = move |id: DatabaseId| id == issuer || self.members.get(&id).is_some_and(|member| member.lease.strong_count() > 0);
        self.erases.values().filter(move |other| other.sequence <= erase.sequence && !other.units.is_disjoint(&erase.units))
            .flat_map(|other| &other.members)
            .filter(move |(id, _)| erase.members.contains_key(id) && live(**id))
            .filter_map(|(_, purge)| match purge {
                MemberPurge::Settled { observed, work } => Some((*observed, work)),
                MemberPurge::Awaiting(_) => None,
            })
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
            Some(MemberPurge::Settled { work, .. }) if work.names_keys.is_some_and(|at| at.0 < told)))
            .map(|(key, _)| *key).collect();
        for key in &ended {
            if let Some(MemberPurge::Settled { observed, work }) = self.erases.get_mut(key).and_then(|erase| erase.members.get_mut(&id)) {
                work.names_keys = None;
                *observed = now.map_or(*observed, |now| now.max(*observed));
            }
        }
    }

    /// Finds again after a snapshot was read which commits of `id` still tell of erased rows. The issuer's erase stands at its
    /// own version, and an inherited one at the cut that has the time of its purge. An erase can take a version that only an
    /// older cut held, and its commit does not name that row. So each one that is still told counts while any row lacks an
    /// image that an erase took.
    pub(super) fn recall_keys(&mut self, id: DatabaseId, cuts: &Cuts) {
        let told = first_told(cuts);
        let purged = cuts.values().any(|entry| entry.state.tables.values().any(|table| table.rows.values().any(|events| events.purged)));
        for ((issuer, at), erase) in self.erases.iter_mut() {
            let Some(MemberPurge::Settled { observed, work }) = erase.members.get_mut(&id) else { continue };
            let commit = if *issuer == id {
                (at.0 >= told).then_some(*at)
            } else {
                cuts.iter().find(|(_, entry)| entry.erased.inherited && entry.state.time == Some(*observed)).map(|(at, _)| Version(*at))
            };
            work.names_keys = commit.filter(|at| purged || cuts.get(&at.0).is_some_and(|entry| !entry.erased.by_table.is_empty()));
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
            if member.lease.strong_count() == 0 { return None; }
        }
        None
    }

    pub(super) fn probe_bindings(
        &self, parent: &MemoryDatabase, visibility: &rtdb_value::labels::DecisionVisibility,
        bindings: &[BindingRef],
    ) -> Result<Vec<DescendantBindingProbe>, Refusal> {
        let descendant = bindings.first().and_then(|binding| binding.intent.descendant())
            .ok_or(Refusal::EvidenceUnavailable)?;
        if bindings.iter().any(|binding| binding.intent.descendant() != Some(descendant)
            || !visibility.admits_write_label(&binding.place))
        {
            return Err(Refusal::ProtectedRowUnreadable);
        }
        let birth = self.adoption_birth(DatabaseId(parent.id), descendant).ok_or(Refusal::EvidenceUnavailable)?;
        let member = self.members[&descendant].lease.upgrade().ok_or(Refusal::EvidenceUnavailable)?;
        let (position, state) = member.latest().ok_or(Refusal::EvidenceUnavailable)?;
        let Some(table) = state.tables.get(&binding::table()) else {
            return Ok(vec![DescendantBindingProbe::NotLive; bindings.len()]);
        };
        if table.def.def != binding::definition()
            || table.visibility.as_ref().is_none_or(|visibility| visibility.column != PLACE)
        {
            return Err(Refusal::EvidenceUnavailable);
        }
        let erased = self.closed_units(descendant);
        let lineage: BTreeSet<_> = self.lineage(descendant).map(|(issuer, _)| issuer).collect();
        let basis = self.erases.keys().filter(|(issuer, through)| {
            lineage.contains(issuer) && (*issuer != descendant || *through <= position)
        }).copied().collect();
        let time = state.time.unwrap_or(Timestamp::MIN);
        bindings.iter().map(|binding| {
            let rows = table.rows.get(&binding.key()).map(|events| table.row_versions(events, &erased)).unwrap_or_default();
            let point = binding.point(parent.binding_cell(&binding.place, &binding.subject));
            let state = binding::stored_unit(&rows, time.0, Some(point)).map_err(|_| Refusal::EvidenceUnavailable)?
                .map_or(BindingState::Vacant, BindingState::Live);
            let result = binding::descendant_probe(&rows, state, binding, time, birth.through, &basis)
                .map_err(|_| Refusal::EvidenceUnavailable)?;
            if matches!(result, DescendantBindingProbe::Live { issued, .. } if issued > position) {
                return Err(Refusal::EvidenceUnavailable);
            }
            Ok(result)
        }).collect()
    }

    pub(super) fn closed_units(&self, id: DatabaseId) -> BTreeSet<UnitDigest> {
        self.lineage(id).flat_map(|(_, member)| member.closed_units.iter().copied()).collect()
    }

    /// Whether the decision at `cut` is in the history of `id`: on its own log, or on an ancestor's at or below each birth cut
    /// between the two.
    pub(super) fn inherits_decision(&self, id: DatabaseId, cut: &LogCut) -> bool {
        let mut shared = Version(u64::MAX);
        for (line, member) in self.lineage(id) {
            if cut.log == LogId::of(line) { return cut.through <= shared; }
            if let Some((_, birth)) = member.parent { shared = shared.min(birth); }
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
                .any(|(_, erase)| erase.sequence > epoch && (issuer != id || folded.reached_by(&erase.tables)))
        })
    }

    pub(super) fn purged_generation(&self, id: DatabaseId, protection: &[u8; 32]) -> Option<u64> {
        self.lineage(id).filter_map(|(_, member)| member.purged_generations.get(protection)).max()
    }

    pub(super) fn reflect<'s>(&self, id: DatabaseId, state: &'s State) -> Result<Cow<'s, CarryBook>> {
        if self.members[&id].parent.is_none() {
            return Ok(Cow::Borrowed(&state.carries));
        }
        let force_reflect = rtdb_effects::buggify!("typed_memory.purge.force_reflect_lineage", 150_000);
        if !force_reflect && state.carries.reflected_erases == self.epoch {
            return Ok(Cow::Borrowed(&state.carries));
        }
        let lineage: BTreeSet<_> = self.lineage(id).map(|(member, _)| member).collect();
        let mut masks = self.erases.iter().filter(|((issuer, _), _)| lineage.contains(issuer)).collect::<Vec<_>>();
        masks.sort_unstable_by_key(|(_, erase)| erase.sequence);
        if !masks.iter().any(|((issuer, _), erase)| *issuer != id && erase.sequence > state.carries.reflected_erases) {
            return Ok(Cow::Borrowed(&state.carries));
        }
        let mut reflected = state.carries.as_ref().clone();
        let mut previous = BTreeSet::new();
        for ((issuer, _), erase) in masks {
            if *issuer != id && erase.sequence > state.carries.reflected_erases {
                state.admit_inherited_carries(&mut reflected, erase.erased.system_time, &erase.units, &previous)?;
            }
            previous.extend(erase.units.iter().copied());
        }
        reflected.reflected_erases = self.epoch;
        Ok(Cow::Owned(reflected))
    }

    /// The latest time of an ancestor erase that already masks `id` and has no position on its history yet.
    fn latest_pending(&self, id: DatabaseId) -> Option<Timestamp> {
        self.erases.iter().filter(|((issuer, _), erase)| *issuer != id && matches!(erase.members.get(&id), Some(MemberPurge::Awaiting(_))))
            .map(|(_, erase)| erase.erased.system_time).max()
    }

    pub(super) fn has_open_ancestor(&self, id: DatabaseId) -> bool {
        self.lineage(id).skip(1).any(|(_, ancestor)| ancestor.open())
    }

    pub(super) fn hold_versions(
        &self, issuer: DatabaseId, head: &State, units: &BTreeSet<Vec<u8>>,
    ) -> Result<Vec<FamilyHoldVersion>, Refusal> {
        if units.is_empty() { return Ok(Vec::new()); }
        let mut series_seen = BTreeSet::new();
        let digests = units.iter().map(|unit| UnitDigest::of(unit)).collect();
        let closed = self.closed_units(issuer);
        let holds = |event: &Event| event.row().is_some_and(|row| !row.units.is_disjoint(units));
        let mut seen: BTreeSet<_> = head.tables.values().flat_map(|table| table.unit_events(&digests))
            .filter(|event| holds(event) && !event.erased(&closed)).map(|event| event.version).collect();
        let mut copies = Vec::new();
        let descendants = self.members.keys().copied().filter(|id| {
            *id != issuer && self.lineage(*id).any(|(ancestor, _)| ancestor == issuer)
        });
        for id in std::iter::once(issuer).chain(descendants) {
            let Some(member) = self.members[&id].lease.upgrade() else { continue };
            let closed = self.closed_units(id);
            let mut incarnations = BTreeSet::new();
            for (position, state, feed) in member.newest_first()? {
                // A fork can retain an inherited winner after its parent's cut was reclaimed.
                for (key, rows) in &state.instant_series {
                    let (name, place, series) = key;
                    for (version, sample) in rows.values() {
                        if sample.units.is_disjoint(units) || sample.is_erased(|unit| closed.contains(unit)) { continue; }
                        let (owner, _) = self.lineage(id).find(|(_, member)| member.parent.is_none_or(|(_, cap)| *version > cap))
                            .ok_or(Refusal::EvidenceUnavailable)?;
                        if !series_seen.insert((owner, key.clone(), sample.at_micros, *version)) { continue; }
                        let table = state.tables.get(name).ok_or(Refusal::EvidenceUnavailable)?;
                        copies.push(sample.hold_version(name, place, series, version.0, 0, owner,
                            table.visibility.as_ref().map(|visibility| visibility.column.clone()))
                            .ok_or(Refusal::EvidenceUnavailable)?);
                    }
                }
                // Equal-address events retain writer order. Only the last Put at a surviving
                // start is already represented above. Retractions may leave no winner at all.
                let mut starts = BTreeSet::new();
                for event in feed.iter().rev() {
                    let ChangeAction::InstantSeries(edit) = &event.change.action else { continue };
                    let rtdb_typed::instant::Op::Put(sample) = &edit.op else { continue };
                    let key = (edit.table.clone(), edit.place.clone(), edit.series_id.clone());
                    if starts.insert((key.clone(), sample.at_micros))
                        && let Some((version, winner)) = state.instant_series.get(&key).and_then(|rows| rows.get(&sample.at_micros))
                        && *version == position
                    {
                        if winner != sample { return Err(Refusal::EvidenceUnavailable); }
                        continue;
                    }
                    if sample.units.is_disjoint(units) || sample.is_erased(|unit| closed.contains(unit)) { continue; }
                    copies.push(sample.hold_version(&edit.table, &edit.place, &edit.series_id, position.0,
                        event.series_ordinal, id, event.visibility.as_ref().map(|visibility| visibility.column.clone()))
                        .ok_or(Refusal::EvidenceUnavailable)?);
                }
                for (name, table) in &state.tables {
                    // A restore may reuse a table generation without its undone versions.
                    if name.is_legal_hold() || !incarnations.insert((state.incarnation, name.clone(), table.generation)) {
                        continue;
                    }
                    for event in table.unit_events(&digests)
                        .filter(|event| holds(event) && !event.erased(&closed) && seen.insert(event.version))
                    {
                        let Some(row) = event.stored_row(&table.def) else { continue };
                        copies.push(FamilyHoldVersion {
                            source: UnitVersion {
                                table: name.clone(), key: row.key(), version: version_at(event.version), units: row.units.clone(),
                                row: Some(row), origin: event.at,
                            },
                            database: DatabaseId(event.owner),
                            label_column: table.visibility.as_ref().map(|visibility| visibility.column.clone()),
                            presence: Default::default(),
                        });
                    }
                }
            }
        }
        Ok(copies)
    }

    pub(super) fn seal(&mut self, id: DatabaseId) {
        self.members.get_mut(&id).expect("a memory database is registered").terminal = true;
    }

    pub(super) fn open(&self, id: DatabaseId) -> bool { self.members[&id].open() }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn record(
        &mut self, erased: TimedCut, requested_at: Option<Timestamp>, ids: &[[u8; 16]], units: BTreeSet<UnitDigest>, tables: BTreeSet<TableName>, held: u64,
        kept_totals: BTreeSet<KeptTotalIdentity>, purged: rtdb_value::unit_digest::PurgedGenerations, cover: Option<u64>,
    ) -> Result<()> {
        // The one arming rule refuses past the timestamp range; an erase that cannot state its legal deadline is not
        // recorded, and its purge target is the legal deadline when it has no earlier one. The deadline runs from the
        // request where that came before the commit.
        let from = requested_at.map_or(erased.system_time, |requested| requested.min(erased.system_time));
        let erase_by = legal_erase_by(from).ok_or_else(|| Anomaly::from_code(
            Kind::Fault(FaultKind::Internal).code(), "An erase's legal deadline would pass the timestamp range",
        ))?;
        let target = purge_target(erased.system_time).unwrap_or(erase_by);
        let issuer = DatabaseId(erased.basis.database_id());
        let issuer_member = self.members.get_mut(&issuer).expect("an erase issuer is registered");
        issuer_member.mask_cover = issuer_member.mask_cover.max(cover);
        issuer_member.closed_units.extend(units.iter().copied());
        issuer_member.purged_generations.join(&purged);
        let members = self.members.iter().filter(|(id, member)| member.lease.strong_count() > 0
            && self.lineage(**id).any(|(ancestor, _)| ancestor == issuer))
            .map(|(id, member)| (*id, MemberPurge::Awaiting(member.lease.clone()))).collect();
        self.epoch += 1;
        let receipt = CommittedErase {
            sequence: self.epoch,
            erased, ids: ids.iter().copied().collect(), units, tables, held, kept_totals, members,
            requested_at, target, erase_by,
        };
        self.erases.insert((issuer, Version(erased.basis.position())), receipt);
        Ok(())
    }
}

impl Table {
    fn unit_events<'a>(&'a self, units: &BTreeSet<UnitDigest>) -> impl Iterator<Item = &'a Event> {
        let keys: BTreeSet<_> = units.iter().flat_map(|unit| {
            self.unit_keys.range(unit.0.to_vec()..).take_while(move |key| key.starts_with(&unit.0))
                .filter_map(|key| rtdb_typed::seek::unit_row(key))
        }).collect();
        keys.into_iter().filter_map(move |key| self.rows.get(&key)).flat_map(EventList::iter)
    }

    pub(super) fn holds_erased(&self, units: &BTreeSet<UnitDigest>) -> bool { self.erased_unit_events(units).next().is_some() }

    pub(super) fn erased_unit_events<'a>(&'a self, units: &'a BTreeSet<UnitDigest>) -> impl Iterator<Item = &'a Event> {
        self.unit_events(units).filter(move |event| event.erased(units))
    }
}

impl State {
    fn admit_inherited_carries(
        &self, carries: &mut CarryBook, time: Timestamp, units: &BTreeSet<UnitDigest>, previous: &BTreeSet<UnitDigest>,
    ) -> Result<()> {
        for table in self.tables.values() {
            let projections: Vec<_> = maintained_keys(&table.def, table.generation, time.0)
                .filter(|(_, projection, _, _)| keeps_on_erase(projection) || folds_expired(projection))
                .collect();
            if projections.is_empty() { continue; }
            let keys: BTreeSet<_> = units.iter().flat_map(|unit| {
                table.unit_keys.range(unit.0.to_vec()..).take_while(move |key| key.starts_with(&unit.0))
                    .filter_map(|key| rtdb_typed::seek::unit_row(key))
            }).collect();
            for history in keys.into_iter().filter_map(|key| table.rows.get(&key)) {
                let source = history.iter().rev().find(|event| event.version.system_from < time.0 && event.valid.contains(time.0));
                let Some(event) = source.filter(|event| event.erased(units) && !event.erased(previous)) else { continue; };
                let Some(image) = event.image(&table.def) else { continue; };
                for (_, projection, added, section) in &projections {
                    if counts_ended(projection, image.row.expires, time.0) {
                        let group = kept_group(&table.def, projection, &image.project(added))?;
                        carries.admit(section.clone(), &image.row.place, image.version, group.as_ref(), time)?;
                    }
                }
            }
        }
        Ok(())
    }
}

/// The rows a purge reads its bounds' ledgers from.
struct PurgedRows<'a> {
    state: &'a State,
    closed: &'a BTreeSet<UnitDigest>,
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
    pub fn erase_status(&self, id: &[u8; 16]) -> Result<ErasureState> {
        self.require_live()?;
        let (position, _) = erasure_of(*id).ok_or_else(|| {
            Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid erasure identity")
        })?;
        let family = self.erasures.lock().expect("memory erase ledger");
        let all_copies = family.erases.get(&(DatabaseId(self.id), position))
            .filter(|erase| erase.ids.contains(id))
            .ok_or_else(|| Anomaly::from_code(Kind::NotFound(NotFoundKind::NotFound).code(), "No such erase was recorded"))?;
        let (erased, requested_at) = (all_copies.erased, all_copies.requested_at);
        let (target, erase_by) = (all_copies.target, all_copies.erase_by);
        if all_copies.members.values().any(|member| matches!(member, MemberPurge::Awaiting(lease) if lease.strong_count() > 0))
            || family.settled(DatabaseId(self.id), all_copies).any(|(_, work)| work.names_keys.is_some())
        {
            return Ok(ErasureState::Pending {
                erased, requested_at, target, erase_by, family_masked: true, replica_unavailable_regions: Default::default(),
            });
        }
        let gone = family.settled(DatabaseId(self.id), all_copies).map(|(observed, _)| observed).max();
        let (mut settled, mut pages, mut sections) = (gone.map_or(erased.system_time, |gone| gone.max(erased.system_time)), 0, 0);
        for member in all_copies.members.values() {
            if let MemberPurge::Settled { observed, work } = member {
                settled = settled.max(*observed);
                pages += work.snapshots;
                sections += work.sections;
            }
        }
        let issuer = DatabaseId(self.id);
        let databases = std::iter::once(issuer).chain(all_copies.members.keys().copied().filter(|db| *db != issuer)).collect();
        let evidence = PurgeFacts {
            erased, databases, held: all_copies.held,
            backups: self.retention.pins_before(erased.system_time), pages, derived: 0, sections, settled: Some(settled),
            audited: &BTreeSet::new(), routers: &BTreeSet::new(), routers_at: None, kept_totals: all_copies.kept_totals.clone(), durable: None, family_mask_digest: None,
        }.evidence();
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

    fn settle_inherited(&mut self, family: &mut Family, observed: Timestamp) -> Result<()> {
        let own = DatabaseId(self.id);
        let pending: Vec<_> = family.erases.iter().filter(|(_, erase)| erase.erased.system_time <= observed
            && matches!(erase.members.get(&own), Some(MemberPurge::Awaiting(_)))).map(|(key, _)| *key).collect();
        if pending.is_empty() { return Ok(()); }

        let position = self.next_cut(observed)?;
        let units: BTreeSet<UnitDigest> = pending.iter().flat_map(|key| family.erases[key].units.iter().copied()).collect();
        let (erased, mut feed) = self.purge_changes(&units, &family.closed_units(own));
        let deadline_state = if !self.state.reactions.is_empty() {
            let mut state = self.state.as_ref().clone();
            let lost = self.history.values().flat_map(|entry| entry.erased_series(&units)).collect();
            state.apply_reactions(Version(position), None, &[], self, &mut feed, &BTreeSet::new(), super::Taken::Inherited(&units), &erased, &lost)?;
            Some(state)
        } else {
            None
        };
        let settled = self.purge_settlement(&units, &family.settled_closed_units(own), observed)?;
        let advance = self.state.purge_change(self.id, &units, &family.settled_closed_units(own));
        let names_keys = self.reaches_rows(&units).then_some(Version(position));
        self.reflect_history(family)?;
        for key in pending {
            let erase = family.erases.get_mut(&key).expect("a pending erase exists");
            let work = self.purge_payloads(&erase.units);
            erase.members.insert(own, MemberPurge::Settled { observed, work: PurgeWork { names_keys, ..work } });
        }
        let mut state = self.state.as_ref().clone();
        if let Some(staged) = deadline_state {
            state.deadlines = staged.deadlines;
            state.reaction_progress = staged.reaction_progress;
        }
        Arc::make_mut(&mut state.epochs).advance(&advance);
        state.time = Some(observed);
        let mut effects = Effects { erased, feed, ..Effects::default() };
        state.apply_settlement(self.id, &settled, position, observed, &family.closed_units(own), &mut effects)?;
        self.publish(position, state, effects, &ancestry::Step::Resolved(&units));
        self.redact_receipts(family);
        Ok(())
    }

    /// The ledger rows of the bounds that charged the rows `units` end here at `at`, as a hosted member's resolution
    /// refunds them (`MemberResolvesFamilyEraseInOrder`). A row another member wrote is masked rather than ended, and its
    /// bound stays charged.
    fn purge_settlement(&self, units: &BTreeSet<UnitDigest>, closed: &BTreeSet<UnitDigest>, at: Timestamp) -> Result<Vec<Write>> {
        let mut ended = Vec::new();
        for table in self.state.tables.values() {
            let keys: BTreeSet<_> = units.iter().flat_map(|unit| {
                table.unit_keys.range(unit.0.to_vec()..).take_while(move |key| key.starts_with(&unit.0))
                    .filter_map(|key| rtdb_typed::seek::unit_row(key))
            }).collect();
            for events in keys.into_iter().filter_map(|key| table.rows.get(&key)) {
                ended.extend(table.visible(events, |event| event.owner != self.id || !event.erased(units) || event.erased(closed))
                    .filter(|(row, _)| table.def.def.valid_time() || row.valid.contains(at.0))
                    .map(|(row, _)| (&table.def, row)));
            }
        }
        if ended.is_empty() { return Ok(Vec::new()); }
        let stored = PurgedRows { state: &self.state, closed, at };
        let whole = BTreeSet::new();
        rtdb_typed::judge::settle_erased(&stored, ended.iter().map(|(defined, row)| (*defined, row.as_ref(), &whole))).map_err(|_| {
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
    fn reaches_rows(&self, units: &BTreeSet<UnitDigest>) -> bool {
        self.history.values().any(|entry| entry.state.erased_events(units).next().is_some())
    }

    /// The addresses an ancestor's erases remove from this member's retained history, and their feed changes: each row's
    /// marker and the slices its current history still holds under every unit `closed` on this member's line.
    fn purge_changes(&self, units: &BTreeSet<UnitDigest>, closed: &BTreeSet<UnitDigest>) -> (ErasedAddresses, Vec<StoredChange>) {
        let mut addresses = BTreeSet::new();
        let mut labels = BTreeMap::<_, BTreeSet<Vec<u8>>>::new();
        let mut rows = BTreeMap::new();
        let mut erased = ErasedAddresses { inherited: true, ..ErasedAddresses::default() };
        for entry in self.history.values() {
            erased.record_series(entry, units);
            for (name, table) in &entry.state.tables {
                let keys: BTreeSet<_> = units.iter().flat_map(|unit| {
                    table.unit_keys.range(unit.0.to_vec()..).take_while(move |key| key.starts_with(&unit.0))
                        .filter_map(|key| rtdb_typed::seek::unit_row(key))
                }).collect();
                for key in keys {
                    if let Some(history) = table.rows.get(&key)
                        && history.iter().any(|event| event.erased(units))
                    {
                        for event in history.iter().filter(|event| event.erased(units)) {
                            addresses.insert((name.clone(), key.clone(), event.valid));
                            let label = table.visibility.as_ref().and_then(|label| event.row()?.visibility_label(&label.column));
                            if let Some(label) = label { labels.entry(name.clone()).or_default().insert(label.to_vec()); }
                        }
                        rows.insert((name.clone(), key), &table.visibility);
                    }
                }
            }
        }
        erased.labels = labels;
        for (table, key, valid) in addresses {
            erased.by_table.entry(table).or_default().push((key, valid));
        }
        let feed = rows.into_iter().flat_map(|((table, key), visibility)| {
            let surviving = self.state.tables.get(&table).and_then(|held| {
                held.rows.get(&key).map(|events| held.surviving(events, |event| event.erased(units) || event.erased(closed)))
            }).unwrap_or_default();
            StoredChange::erase(&table, &key, visibility, surviving)
        }).collect();
        (erased, feed)
    }

    pub(super) fn purge_payloads(&mut self, units: &BTreeSet<UnitDigest>) -> PurgeWork {
        self.answers.get_mut().expect("memory answer holds").retain(|_, held| !held.erasure.intersects(|unit| units.contains(unit), |_, _| false));
        self.masked_armings.extend(self.state.erased_armings(units));
        let versions: BTreeSet<_> = self.history.values().flat_map(|entry| entry.state.erased_events(units)).map(|event| event.version).collect();
        let mut work = PurgeWork::default();
        let series = SeriesInstants::of(&self.history, units);
        let mut before: Option<Arc<State>> = None;
        let masked = &self.masked_armings;
        for position in self.history.keys().copied().collect::<Vec<_>>() {
            let entry = Arc::make_mut(self.history.get_mut(&position).expect("a retained cut exists"));
            let affected_tables: Vec<rtdb_typed::model::TableName> = entry.state.tables.iter()
                .filter(|(_, table)| versions.iter().any(|version| table.version_keys.contains_key(version)))
                .map(|(name, _)| name.clone())
                .collect();
            let removed_rows = !affected_tables.is_empty();
            let ended_armings = entry.state.deadlines.values().any(|slots| slots.arming_events().any(|event| masked.contains(&event)));
            let erased_sample = |sample: &rtdb_typed::instant::Sample| sample.is_erased(|unit| units.contains(unit));
            let affected_series: Vec<_> = entry.state.instant_series.iter()
                .filter(|(_, series)| series.values().any(|(_, sample)| erased_sample(sample)))
                .map(|(key, _)| key.clone()).collect();
            if removed_rows || ended_armings || !affected_series.is_empty() {
                let state = Arc::make_mut(&mut entry.state);
                for key in affected_series {
                    let series = Arc::make_mut(state.instant_series.get_mut(&key).expect("a masked series exists"));
                    series.retain(|sample| !erased_sample(sample));
                    if series.is_empty() { state.instant_series.remove(&key); }
                }
                if ended_armings {
                    state.deadlines.retain(|_, slots| {
                        slots.retain_armings(|event| !masked.contains(&event));
                        !slots.is_empty()
                    });
                }
                for name in affected_tables {
                    if let Some(table) = state.tables.get_mut(&name) {
                        let table = Arc::make_mut(table);
                        for version in &versions {
                            if let Some((key, index)) = table.version_keys.get(version).cloned() {
                                table.purge(&key, index);
                            }
                        }
                        table.stats.mark_erased();
                    }
                }
                let affected_sections: Vec<rtdb_index::section::SectionKey> = state.sections.iter()
                    .filter(|(_, section)| section.entries().any(|signed| versions.contains(&signed.version)))
                    .map(|(key, _)| key.clone())
                    .collect();
                for key in affected_sections {
                    if let Some(section) = state.sections.get_mut(&key) {
                        *section = section.retaining(|signed| !versions.contains(&signed.version));
                        work.sections += 1;
                    }
                }
                work.snapshots += 1;
            }
            for entries in entry.delta.values_mut() { entries.retain(|signed| !versions.contains(&signed.version)); }
            entry.expiry_transfers.retain(|(_, version)| !versions.contains(version));
            for changes in entry.changes.values_mut() { changes.images.retain(|(_, row)| !row_erased(row, units)); }
            // An edit of a series can lose its series here, and its postings are found by it.
            let edits_series = SeriesInstants::edits(entry).next().is_some();
            if edits_series { self.keyed_history.forget(position, &entry.feed, &self.row_iids); }
            {
                let cut = EndedHere::of(before.as_deref(), entry, &series);
                for feed in Arc::make_mut(&mut entry.feed) { feed.purge(units, &series, &cut); }
            }
            if edits_series { self.keyed_history.record(position, &entry.feed, &self.row_iids); }
            if let Some(member) = &self.member {
                member.replace(position, entry);
            }
            before = Some(Arc::clone(&entry.state));
        }
        self.state = Arc::clone(&self.history[&self.head].state);
        work
    }
}

impl Family {
    pub(super) fn encode_snapshot(&self, id: DatabaseId, out: &mut Vec<u8>) -> Result<()> {
        let member = self.members.get(&id).ok_or_else(super::snapshot::invalid)?;
        if self.members.len() != 1 || member.parent.is_some() {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Linked databases require a family checkpoint"));
        }
        snapshot_write!(out, (member.terminal, member.mask_cover, &*member.purged_generations, self.erases.len()));
        for erase in self.erases.values() {
            let Some(MemberPurge::Settled { observed, work }) = erase.members.get(&id) else {
                return Err(super::snapshot::invalid());
            };
            snapshot_write!(out, (erase.erased, erase.requested_at, &erase.ids, &erase.units, &erase.tables, erase.held,
                &erase.kept_totals, observed, work.snapshots, work.sections));
        }
        Ok(())
    }

    pub(super) fn decode_snapshot(id: DatabaseId, head: u64, input: &mut &[u8]) -> Result<(Self, Arc<MemberHistory>)> {
        let (terminal, cover, generations, count): (bool, Option<u64>, _, usize) = snapshot_read!(input);
        let mut family = Self::default();
        let lease = family.join(id, None)?;
        let mut previous = 0;
        for _ in 0..count {
            let (cut, requested_at, ids, units, tables, held, totals, observed, snapshots, sections):
                (TimedCut, _, Vec<[u8; 16]>, _, _, _, _, Timestamp, _, _) = snapshot_read!(input);
            let at = cut.basis.position();
            if cut.basis.database_id() != id.0 || at <= previous || at > head || ids.is_empty() || observed < cut.system_time {
                return Err(super::snapshot::invalid());
            }
            family.record(cut, requested_at, &ids, units, tables, held, totals, Default::default(), cover)?;
            let erase = family.erases.get_mut(&(id, Version(at))).ok_or_else(super::snapshot::invalid)?;
            erase.members.insert(id, MemberPurge::Settled { observed, work: PurgeWork { snapshots, sections, names_keys: None } });
            previous = at;
        }
        let member = family.members.get_mut(&id).ok_or_else(super::snapshot::invalid)?;
        member.terminal = terminal;
        member.mask_cover = cover;
        member.purged_generations = Shared(Arc::new(generations));
        Ok((family, lease))
    }

    pub(super) fn settled_closed_units(&self, id: DatabaseId) -> BTreeSet<UnitDigest> {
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

    pub(super) fn encode_full_snapshot(&self, id: DatabaseId, out: &mut Vec<u8>) -> Result<()> {
        if !self.members.contains_key(&id) {
            return Err(super::snapshot::invalid());
        }
        snapshot_write!(out, (self.epoch, self.members.len()));
        for (&member_id, member) in self.members.iter() {
            snapshot_write!(out, (
                member_id,
                member.parent,
                member.terminal,
                &*member.closed_units,
                member.mask_cover,
                &*member.purged_generations,
            ));
        }
        snapshot_write!(out, self.erases.len());
        for (&(issuer, at), erase) in self.erases.iter() {
            snapshot_write!(out, (issuer, at, erase.sequence, erase.erased, erase.requested_at, &erase.ids, erase.target));
            snapshot_write!(out, (erase.erase_by, &erase.units, &erase.tables, erase.held, &erase.kept_totals, erase.members.len()));
            for (&member_id, status) in &erase.members {
                let encoded = match status {
                    MemberPurge::Awaiting(_) => None,
                    MemberPurge::Settled { observed, work } => Some((*observed, work.snapshots, work.sections)),
                };
                snapshot_write!(out, (member_id, encoded));
            }
        }
        Ok(())
    }

    pub(super) fn decode_full_snapshot(id: DatabaseId, head: u64, input: &mut &[u8]) -> Result<(Self, Arc<MemberHistory>)> {
        let (epoch, member_count): (usize, usize) = snapshot_read!(input);
        let lease = Arc::new(MemberHistory::default());
        let mut members = BTreeMap::new();
        for _ in 0..member_count {
            let (member_id, parent, terminal, closed_units, mask_cover, purged_generations): (
                DatabaseId,
                Option<(DatabaseId, Version)>,
                bool,
                BTreeSet<UnitDigest>,
                Option<u64>,
                rtdb_value::unit_digest::PurgedGenerations,
            ) = snapshot_read!(input);
            let member = Member {
                parent,
                lease: if member_id == id { Arc::downgrade(&lease) } else { Weak::new() },
                terminal,
                closed_units: Shared(Arc::new(closed_units)),
                mask_cover,
                purged_generations: Shared(Arc::new(purged_generations)),
            };
            if members.insert(member_id, member).is_some() {
                return Err(super::snapshot::invalid());
            }
        }
        if !members.contains_key(&id) {
            return Err(super::snapshot::invalid());
        }
        let mut visited = BTreeSet::new();
        let mut current = Some(id);
        while let Some(member_id) = current {
            if !visited.insert(member_id) {
                return Err(super::snapshot::invalid());
            }
            let Some(member) = members.get(&member_id) else {
                return Err(super::snapshot::invalid());
            };
            current = member.parent.map(|(parent_id, _)| parent_id);
        }
        if visited.len() != members.len() {
            return Err(super::snapshot::invalid());
        }
        let erase_count: usize = snapshot_read!(input);
        let mut erases = BTreeMap::new();
        for _ in 0..erase_count {
            let (issuer, at, sequence, erased, requested_at, ids, target): (
                DatabaseId,
                Version,
                usize,
                TimedCut,
                Option<Timestamp>,
                BTreeSet<[u8; 16]>,
                Timestamp,
            ) = snapshot_read!(input);
            let (erase_by, units, tables, held, kept_totals, purge_count): (
                Timestamp,
                BTreeSet<UnitDigest>,
                BTreeSet<TableName>,
                u64,
                BTreeSet<KeptTotalIdentity>,
                usize,
            ) = snapshot_read!(input);
            if !members.contains_key(&issuer)
                || erased.basis.database_id() != issuer.0
                || erased.basis.position() != at.0
                || (issuer == id && at.0 > head)
                || sequence == 0
                || sequence > epoch
                || ids.is_empty()
            {
                return Err(super::snapshot::invalid());
            }
            let mut purge_members = BTreeMap::new();
            for _ in 0..purge_count {
                let (member_id, encoded): (DatabaseId, Option<(Timestamp, u64, u64)>) = snapshot_read!(input);
                let status = match encoded {
                    None => MemberPurge::Awaiting(if member_id == id {
                        Arc::downgrade(&lease)
                    } else {
                        Weak::new()
                    }),
                    Some((observed, snapshots, sections)) => {
                        if observed < erased.system_time {
                            return Err(super::snapshot::invalid());
                        }
                        MemberPurge::Settled { observed, work: PurgeWork { snapshots, sections, names_keys: None } }
                    }
                };
                if purge_members.insert(member_id, status).is_some() {
                    return Err(super::snapshot::invalid());
                }
            }
            let erase = CommittedErase {
                sequence,
                erased,
                ids,
                requested_at,
                target,
                erase_by,
                units,
                tables,
                held,
                kept_totals,
                members: purge_members,
            };
            if erases.insert((issuer, at), erase).is_some() {
                return Err(super::snapshot::invalid());
            }
        }
        Ok((
            Self {
                members: Shared(Arc::new(members)),
                erases: Shared(Arc::new(erases)),
                epoch,
            },
            lease,
        ))
    }
}
