//! The interest index of one typed change feed: the interests a client registered, each a selection under the id it
//! chose and the authority it was admitted under, indexed by table and then by place, place family and every-place, so
//! a touched row finds the interests that read it without visiting the others.
//!
//! The index is a passive value. A live change feed amends it one registration or renewal at a
//! time, charges interests and their shared authorities to feed memory; a sealed read builds one
//! for its request alone, every interest under the request's authority.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod admission_step;
mod held_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interests_step;
#[path = "interests_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interests_w46_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval_tree;
mod place;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod posting_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod recheck_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_step;
mod witnesses;

use rtdb_adapter_feeds::read_progress::{FeedWatch, WatchChange};
use place::{Shape, TablePostings, destinations, pinned};
use posting_step::{Found, concerned, delist, enlist, no_table, only_places, unlisted};
use read_step::{each_tested, takes_every_row};
use witnesses::{Witnesses, premise};
pub use witnesses::{Recheck, WatchedWitness};

use rtdb_read::summary_witness::SummaryWitness;
use rtdb_adapter_feeds::feeds::PlaceRows;
use rtdb_read::filter::{Filter, PartitionSelection, ValidSelect, WitnessSelection};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_changes::interest::{IndexedSelection, Selection};
use rtdb_query::interest::PrefixRows;
use rtdb_changes::changes::KeyedSelection;
use rtdb_budget::memory::MemoryReservation;
use bijection_effects::WallTime;
use rtdb_schema::model::TableName;
use rtdb_domain::scope::ScopeFilter;
use tonic::Status;

use crate::protocol::{Outcome, lapse_step::micros_until_lapse, proto};
use futures::StreamExt as _;
use rtdb_adapter_api::{status::field_refused, told::field::present, typed as typed_wire};

/// The most interests of one place whose filters a page asks for each row that changed there. With more, it reads every row.
const MAX_ID_FILTERS: usize = 64;

/// The most authorities of one feed that are asked at the same time.
const AUTHORITIES_ASKED_AT_ONCE: usize = 32;

/// The id a client gives an interest, distinct among its feed's live interests.
pub type InterestId = u64;

/// The identity of one registered authority on a feed.
pub type AuthorityHandle = u64;

/// What one interest reads under: the authority `A` that admitted it, the label scope that authority reads (absent,
/// every label), and when that authority lapses unless it is renewed (absent, never).
pub struct Admission<A> {
    pub authority: A,
    pub scope: ScopeFilter,
    pub lapses_at: Option<WallTime>,
}

impl Admission<()> {
    /// The admission of a sealed read's interests: the request's own authority, read under `scope`, checked once for the
    /// whole request.
    pub fn request(scope: ScopeFilter) -> Self { Self { authority: (), scope, lapses_at: None } }
}

/// The interests and authority entries of one feed, owned by its command loop.
pub struct InterestIndex<A = ()> {
    interests: BTreeMap<InterestId, Registered>,
    tables: BTreeMap<TableName, TableInterests>,
    authorities: BTreeMap<AuthorityHandle, AuthorityEntry<A>>,
    keyed: BTreeSet<InterestId>,
    latest: BTreeSet<InterestId>,
    /// Row owners with explicit places, in wire order, including draining witnesses.
    ranged: BTreeSet<InterestId>,
    witnesses: Witnesses,
    applied_watch: FeedWatch,
    lapses: BTreeSet<(WallTime, AuthorityHandle)>,
}

impl<A> Default for InterestIndex<A> {
    fn default() -> Self {
        Self { interests: BTreeMap::new(), tables: BTreeMap::new(), authorities: BTreeMap::new(), keyed: BTreeSet::new(), latest: BTreeSet::new(), ranged: BTreeSet::new(), witnesses: Witnesses::default(), applied_watch: FeedWatch::default(), lapses: BTreeSet::new() }
    }
}

struct AuthorityEntry<A> {
    admission: Admission<A>,
    interests: BTreeSet<InterestId>,
    _charge: Option<Arc<MemoryReservation>>,
}

struct Registered {
    target: Target,
    shape: Option<Shape>,
    handle: AuthorityHandle,
    _charge: Option<Arc<MemoryReservation>>,
}

pub enum Target {
    Selection(Selection),
    LatestRows(PrefixRows),
    Witnessed(WatchedWitness),
    Keyed(KeyedSelection),
}

impl Target {
    // Row delivery outlives witness judgment while an invalidation drains.
    fn amend_rows(&self, watch: &mut FeedWatch, change: WatchChange) {
        if let Self::Keyed(keyed) = self {
            watch.place(keyed.rows().table.table_ref(), keyed.place(), change);
        } else if let Some(selection) = self.selection() {
            Self::amend_selection(selection, watch, change);
        }
    }

    fn def_kind(&self) -> interests_step::TargetDefKind {
        match self {
            Target::Keyed(_) => interests_step::TargetDefKind::Keyed,
            Target::LatestRows(_) => interests_step::TargetDefKind::LatestRows,
            Target::Selection(_) | Target::Witnessed(_) => interests_step::TargetDefKind::Other,
        }
    }

    fn amend_selection(selection: &Selection, watch: &mut FeedWatch, change: WatchChange) {
        match selection.partition_selection() {
            PartitionSelection::Listed(places) => for place in places.all() {
                watch.place(selection.table.table_ref(), place, change);
            },
            PartitionSelection::Every | PartitionSelection::Prefixes { .. } | PartitionSelection::Members => {
                watch.whole(selection.table.table_ref(), change);
            }
        }
    }

    fn selection(&self) -> Option<&Selection> {
        match self {
            Self::Selection(selection) => Some(selection),
            Self::LatestRows(rows) => Some(rows.selection()),
            Self::Witnessed(witness) => witness.interest.rows(),
            Self::Keyed(_) => None,
        }
    }
}

/// The interests of one table, by what each reads, and the distinct label scopes they read under, each with its
/// registered interests.
struct TableInterests {
    rows: TablePostings,
    scopes: Vec<(ScopeFilter, BTreeSet<InterestId>)>,
}

impl Default for TableInterests {
    fn default() -> Self { Self { rows: no_table(), scopes: Vec::new() } }
}

impl TableInterests {
    fn is_empty(&self) -> bool { unlisted(&self.rows) }

    fn proper_families<'a>(
        &'a self, place: &[u8], images: Option<(&held_keys::RowId, &Vec<&rtdb_schema::model::Row>)>, found: &mut Found<'a>,
    ) {
        let prefixes = &self.rows.families;
        if interests_step::scan_families(prefixes.len(), place.len()) {
            for (prefix, postings) in prefixes {
                if interests_step::proper_family(prefix.len(), place.len(), place.starts_with(prefix)) {
                    posting_step::hear(postings, images, found);
                }
            }
        } else {
            self.hear_prefixes(place, images, found);
        }
    }

    fn hear_prefixes<'a>(
        &'a self, place: &[u8], images: Option<(&held_keys::RowId, &Vec<&rtdb_schema::model::Row>)>, found: &mut Found<'a>,
    ) {
        for end in 1..place.len() {
            if let Some(postings) = place.get(..end).and_then(|prefix| self.rows.families.get(prefix)) {
                posting_step::hear(postings, images, found);
            }
        }
    }

    fn add_scope(&mut self, scope: &ScopeFilter, id: InterestId) {
        match self.scopes.iter_mut().find(|(held, _)| held == scope) {
            Some((_, ids)) => { ids.insert(id); }
            None => self.scopes.push((scope.clone(), BTreeSet::from([id]))),
        }
    }

    fn drop_scope(&mut self, scope: &ScopeFilter, id: InterestId) {
        if let Some((at, (_, ids))) = self.scopes.iter_mut().enumerate().find(|(_, (held, _))| held == scope) {
            ids.remove(&id);
            if interests_step::table_scope_remove_empty(ids.len()) { self.scopes.swap_remove(at); }
        }
    }
}

/// What one page reads of a table for the interests on it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TableRead {
    /// Every touched row of the table: some interest follows every place of it, or a place family, whose places are
    /// keyed under as many length prefixes as places can have, so no key range holds the family alone.
    Whole,
    /// Only the storage keys of the interests' explicit places, one range per place (its length and bytes as the key
    /// prefix), ascending and disjoint.
    Places(Vec<(Vec<u8>, Option<Vec<u8>>)>),
}

/// The storage keys of `place`'s rows: every key with its length and bytes as prefix ([`rtdb_storage_encoding::row_key::row_key`]),
/// or none when no storage key can hold a place that long.
fn place_keys(place: &[u8]) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    rtdb_storage_encoding::row_key::row_prefix_range(place)
}

/// A registration under an id that is already live.
#[derive(Debug, PartialEq, Eq)]
pub struct DuplicateInterest(pub InterestId);

/// The bounded selections in a sealed read, before the request acquires its scope.
pub struct SealedInterests {
    rows: Vec<(InterestId, Selection)>,
    indexed: BTreeMap<InterestId, IndexedSelection>,
}

impl SealedInterests {
    pub fn decode(interests: &[proto::Interest]) -> Result<Self, Status> {
        use super::fields::{interest, require};
        Self::check_count(interests)?;
        let mut ids = BTreeSet::new();
        let mut rows = Vec::with_capacity(interests.len());
        let mut indexed = BTreeMap::new();
        for entry in interests {
            let selection = interest(entry)?;
            let id = present("interest.id", entry.id).map_err(field_refused)?;
            require(ids.insert(id), "interest ids are distinct")?;
            match typed_wire::change_selection(selection)? {
                typed_wire::ChangeSelection::Rows(selection) => rows.push((id, selection)),
                typed_wire::ChangeSelection::Indexed(selection) => { indexed.insert(id, selection); }
            }
        }
        Ok(Self { rows, indexed })
    }

    fn check_count(interests: &[proto::Interest]) -> Result<(), Status> {
        use super::fields::{require, require_at_most};
        const MAX: usize = 64;
        if !interests_step::sealed_interest_count_valid(interests.len(), MAX) {
            require(!interests.is_empty(), "a paged change read names an interest")?;
            require_at_most(
                interests.len(), MAX, proto::refusal::LimitKind::BatchSize,
                "a paged change read names at most 64 interests",
            )?;
        }
        Ok(())
    }

    pub(crate) fn is_indexed(&self) -> bool { interests_step::sealed_has_indexed(self.indexed.len()) }

    #[allow(clippy::expect_used, reason = "`decode`, the only builder, refuses a repeated id.")]
    pub fn admit(self, scope: ScopeFilter) -> (InterestIndex, BTreeMap<InterestId, IndexedSelection>) {
        let mut index = InterestIndex::with_scope(scope);
        for (id, selection) in self.rows {
            index.register(id, selection, 0, None)
                .expect("decoded sealed interest ids are distinct");
        }
        (index, self.indexed)
    }
}

impl InterestIndex {
    pub(crate) fn with_scope(scope: ScopeFilter) -> Self {
        let mut index = Self::default();
        assert!(index.register_authority(0, Admission::request(scope), None));
        index
    }

    #[cfg(test)]
    pub(crate) fn register_scoped(
        &mut self, id: InterestId, selection: Selection, scope: ScopeFilter, charge: Option<Arc<MemoryReservation>>,
    ) -> Result<(), DuplicateInterest> {
        if self.admission(id).is_none() {
            assert!(self.register_authority(id, Admission::request(scope), None));
        }
        self.register(id, selection, id, charge)
    }
}

impl<A> InterestIndex<A> {
    pub fn register_authority(
        &mut self, handle: AuthorityHandle, admission: Admission<A>, charge: Option<Arc<MemoryReservation>>,
    ) -> bool {
        let std::collections::btree_map::Entry::Vacant(entry) = self.authorities.entry(handle) else { return false };
        if let Some(at) = admission.lapses_at {
            self.lapses.insert((at, handle));
        }
        entry.insert(AuthorityEntry { admission, interests: BTreeSet::new(), _charge: charge });
        true
    }

    pub fn admission(&self, handle: AuthorityHandle) -> Option<&Admission<A>> {
        self.authorities.get(&handle).map(|entry| &entry.admission)
    }

    pub fn renew_authority(
        &mut self, handle: AuthorityHandle, admission: Admission<A>, charge: Option<Arc<MemoryReservation>>,
    ) -> bool {
        let entry = self.authorities.get_mut(&handle);
        let scopes_equal = entry.as_ref().map(|e| e.admission.scope == admission.scope) == Some(true);
        let Some(entry) = interests_step::renewed_entry(entry, scopes_equal) else { return false };
        if let Some(at) = entry.admission.lapses_at {
            self.lapses.remove(&(at, handle));
        }
        if let Some(at) = admission.lapses_at {
            self.lapses.insert((at, handle));
        }
        entry.admission = admission;
        entry._charge = charge;
        true
    }

    pub fn unregister_authority(&mut self, handle: AuthorityHandle) -> bool {
        let entry = self.authorities.get(&handle);
        if !interests_step::authority_can_unregister(entry.is_some(), entry.map_or(0, |e| e.interests.len())) {
            return false;
        }
        self.end_authority(handle);
        true
    }

    pub fn end_authority(&mut self, handle: AuthorityHandle) -> BTreeSet<InterestId> {
        let Some(entry) = self.authorities.get_mut(&handle) else { return BTreeSet::new() };
        let ids = std::mem::take(&mut entry.interests);
        for &id in &ids {
            self.unregister(id);
        }
        if let Some(entry) = self.authorities.remove(&handle) && let Some(at) = entry.admission.lapses_at {
            self.lapses.remove(&(at, handle));
        }
        ids
    }

    /// Adds `selection` under an admitted authority, holding `charge` while the interest is live.
    pub fn register(
        &mut self, id: InterestId, selection: Selection, handle: AuthorityHandle, charge: Option<Arc<MemoryReservation>>,
    ) -> Result<(), DuplicateInterest> {
        self.register_target(id, Target::Selection(selection), handle, charge)
    }

    fn record_target_index(&mut self, id: InterestId, target: &Target) {
        match target {
            Target::Keyed(_) => { self.keyed.insert(id); }
            Target::LatestRows(_) => { self.latest.insert(id); }
            Target::Witnessed(witness) => self.witnesses.insert(id, witness, &mut self.applied_watch),
            Target::Selection(_) => {}
        }
    }

    #[allow(clippy::expect_used, reason = "Each caller reads or registers the authority in this index just before.")]
    pub fn register_target(
        &mut self, id: InterestId, target: Target, handle: AuthorityHandle, charge: Option<Arc<MemoryReservation>>,
    ) -> Result<(), DuplicateInterest> {
        if !interests_step::interest_registration_admitted(self.interests.contains_key(&id)) {
            return Err(DuplicateInterest(id));
        }
        let entry = self.authorities.get_mut(&handle).expect("the interest authority was admitted");
        let shape = target.selection().map(|selection| {
            let total = interests_step::selection_shape_places_total(selection.partition_in.len(), selection.partition_prefixes.len());
            let shape = Shape::of(selection.filter.as_ref(), total);
            let table = self.tables.entry(selection.table.clone()).or_default();
            enlist(&mut table.rows, &destinations(selection), &shape, id);
            if interests_step::selection_is_ranged(selection.partition_in.len()) { self.ranged.insert(id); }
            table.add_scope(&entry.admission.scope, id);
            shape
        });
        entry.interests.insert(id);
        self.record_target_index(id, &target);
        target.amend_rows(&mut self.applied_watch, WatchChange::Register);
        self.interests.insert(id, Registered { target, shape, handle, _charge: charge });
        Ok(())
    }

    fn delist_table_posting(&mut self, selection: &Selection, shape: &Shape, handle: AuthorityHandle, id: InterestId) {
        let Some(table) = self.tables.get_mut(&selection.table) else { return };
        delist(&mut table.rows, &destinations(selection), shape, id);
        if let Some(entry) = self.authorities.get(&handle) { table.drop_scope(&entry.admission.scope, id); }
        if table.is_empty() { self.tables.remove(&selection.table); }
    }

    fn remove_membership(&mut self, handle: AuthorityHandle, id: InterestId) {
        if let Some(entry) = self.authorities.get_mut(&handle) { entry.interests.remove(&id); }
    }

    /// Drops the interest `id`, releasing its charge; whether it was live.
    pub fn unregister(&mut self, id: InterestId) -> bool {
        let Some(Registered { target, shape, handle, .. }) = self.interests.remove(&id) else { return false };
        target.amend_rows(&mut self.applied_watch, WatchChange::Withdraw);
        self.remove_membership(handle, id);
        self.keyed.remove(&id);
        self.latest.remove(&id);
        self.ranged.remove(&id);
        if let Target::Witnessed(witness) = &target { self.witnesses.remove(id, witness, &mut self.applied_watch); }
        if let Some((selection, shape)) = interests_step::withdraw_posting(target.selection(), shape) {
            self.delist_table_posting(selection, &shape, handle, id);
        }
        true
    }

    pub fn is_empty(&self) -> bool { self.interests.is_empty() }

    pub fn len(&self) -> usize { self.interests.len() }

    /// The live interest `id`.
    pub fn get(&self, id: InterestId) -> Option<&Selection> {
        match self.target(id)? {
            Target::Keyed(keyed) => Some(keyed.rows()),
            target => target.selection(),
        }
    }

    pub fn target(&self, id: InterestId) -> Option<&Target> {
        self.interests.get(&id).map(|registered| &registered.target)
    }

    #[allow(clippy::unreachable, reason = "A posting without its target would leave a live interest without its changes, and nobody would know.")]
    pub fn latest_rows(&self) -> impl Iterator<Item = &PrefixRows> {
        self.latest.iter().map(move |&id| match &self.live(id).target {
            Target::LatestRows(rows) => rows,
            _ => unreachable!("the latest index names a latest-row target"),
        })
    }

    #[allow(clippy::unreachable, reason = "A posting without its target would leave a live interest without its changes, and nobody would know.")]
    pub fn keyed(&self) -> impl Iterator<Item = (InterestId, &KeyedSelection, &Admission<A>)> {
        self.keyed.iter().map(move |&id| {
            let registered = self.live(id);
            let Target::Keyed(keyed) = &registered.target else { unreachable!("the keyed index names a keyed target") };
            (id, keyed, self.held_admission(registered))
        })
    }

    pub fn applied_watch(&self) -> &FeedWatch { &self.applied_watch }

    pub fn has_witnesses(&self) -> bool { !self.witnesses.is_empty() }

    pub fn require_witness_judgment(&mut self) { self.witnesses.require_judgment(); }

    /// The node-clock instant at which the feed next asks the keepers whether a witness's premise has passed.
    pub fn next_witness_wake(&self) -> Option<WallTime> { self.witnesses.next_wake() }

    pub fn next_witness_premise(&self) -> Option<rtdb_value::timestamp::Timestamp> { self.witnesses.next_premise() }

    /// The witnesses a page judges at the ordered cut. `judged` is the keeper-witnessed lower bound the page judges at, when a keeper
    /// answered; `woken` is the node clock, which selects only witnesses whose recheck must be rescheduled.
    #[allow(clippy::unreachable, reason = "A posting without its target would leave a live interest without its changes, and nobody would know.")]
    pub fn witness_candidates<'a>(
        &'a self, activity: &rtdb_adapter_feeds::read_progress::FeedActivity,
        ordered: rtdb_value::timestamp::Timestamp, judged: Option<rtdb_value::timestamp::Timestamp>, woken: WallTime,
    ) -> impl Iterator<Item = (InterestId, &'a rtdb_index_witness::witness::WitnessEvidence<WitnessSelection, SummaryWitness>, &'a ScopeFilter)> + use<'a, A> {
        self.witnesses.candidates(activity, ordered, judged, woken).into_iter().map(move |id| {
            let registered = self.live(id);
            let Target::Witnessed(witness) = &registered.target else { unreachable!("the witness index names a witness") };
            (id, &witness.interest.evidence, &self.held_admission(registered).scope)
        })
    }

    pub(crate) fn witness_recheck(&self, id: InterestId) -> Option<Recheck> {
        self.witnesses.recheck(id)
    }

    pub fn witness_observed(&mut self, id: InterestId, recheck: Option<Recheck>) {
        self.witnesses.observed(id, recheck);
    }

    /// Withdraws the witness `id` from judgment. Its rows stay until its invalidation is delivered. Whether it was still judged.
    pub fn witness_invalidated(&mut self, id: InterestId) -> bool {
        match self.interests.get(&id).map(|registered| &registered.target) {
            Some(Target::Witnessed(witness)) => self.witnesses.remove(id, witness, &mut self.applied_watch),
            _ => false,
        }
    }

    pub fn valid(&self, id: InterestId) -> ValidSelect {
        match self.target(id) {
            Some(Target::Witnessed(witness)) => witness.interest.evidence.selection().valid,
            _ => ValidSelect::All,
        }
    }

    /// The interest that a posting names.
    #[allow(clippy::expect_used, reason = "A posting without its target would leave a live interest without its changes, and nobody would know.")]
    fn live(&self, id: InterestId) -> &Registered { self.interests.get(&id).expect("a posting names a live interest") }

    #[allow(clippy::indexing_slicing, reason = "An authority leaves the index only after `end_authority` has removed its interests.")]
    fn held_admission(&self, registered: &Registered) -> &Admission<A> {
        &self.authorities[&registered.handle].admission
    }

    pub fn active_authorities(&self) -> impl Iterator<Item = (AuthorityHandle, &A, &BTreeSet<InterestId>)> {
        self.authorities.iter().filter(|(_, entry)| !entry.interests.is_empty())
            .map(|(&handle, entry)| (handle, &entry.admission.authority, &entry.interests))
    }

    /// The distinct label scopes that the feed's interests read under, whatever they follow.
    pub fn read_scopes(&self) -> Vec<&ScopeFilter> {
        let mut scopes = Vec::new();
        for entry in self.authorities.values().filter(|entry| !entry.interests.is_empty()) {
            if !scopes.contains(&&entry.admission.scope) { scopes.push(&entry.admission.scope); }
        }
        scopes
    }

    #[cfg(test)]
    pub(crate) fn interest_authority(&self, id: InterestId) -> Option<&A> {
        self.interests.get(&id).map(|entry| &self.held_admission(entry).authority)
    }

    /// Asks each authority used by a live interest once at this authorization boundary. The questions are asked side by side, so
    /// a slow answer of one holds up no other.
    async fn authorities_asked<'a, T, F>(
        &'a self, now: WallTime, mut ask: impl FnMut(&'a A) -> F,
    ) -> Vec<(AuthorityHandle, Outcome<T>)>
    where
        F: std::future::Future<Output = Outcome<T>>,
    {
        let left = |entry: &AuthorityEntry<A>| entry.admission.lapses_at.map(|at| micros_until_lapse(at.as_micros(), now.as_micros()));
        let active = || self.authorities.iter().filter(|(_, entry)| !entry.interests.is_empty());
        let asked = active().map(|(&handle, entry)| {
            let answer = (left(entry) != Some(0)).then(|| ask(&entry.admission.authority));
            async move {
                (handle, match answer {
                    Some(answer) => answer.await,
                    None => Err(proto::Reason::Unauthorized(Default::default())),
                })
            }
        }).collect::<Vec<_>>();
        futures::stream::iter(asked).buffered(AUTHORITIES_ASKED_AT_ONCE).collect().await
    }

    /// The authorities that no longer hold, each with the reason.
    pub async fn authorities_lapsed<'a, F>(
        &'a self, now: WallTime, check: impl FnMut(&'a A) -> F,
    ) -> Vec<(AuthorityHandle, proto::Reason)>
    where
        F: std::future::Future<Output = Outcome<()>>,
    {
        self.authorities_asked(now, check).await.into_iter()
            .filter_map(|(handle, answer)| answer.err().map(|reason| (handle, reason))).collect()
    }

    /// Recheck every active authority and report whether any were present.
    pub async fn check_authorities<'a, F>(
        &'a self, now: WallTime, check: impl FnMut(&'a A) -> F,
    ) -> Result<bool, Vec<(AuthorityHandle, proto::Reason)>>
    where
        F: std::future::Future<Output = Outcome<()>>,
    {
        let answers = self.authorities_asked(now, check).await;
        let asked = answers.len();
        let lapsed: Vec<_> = answers.into_iter()
            .filter_map(|(handle, answer)| answer.err().map(|reason| (handle, reason))).collect();
        interests_w46_step::checked(asked, lapsed.len()).ok_or(lapsed)
    }

    pub fn next_lapse(&self) -> Option<WallTime> { self.lapses.first().map(|(at, _)| *at) }

    pub fn lapsed(&self, at: WallTime) -> Vec<AuthorityHandle> {
        self.lapses.iter()
            .take_while(|(lapses, _)| interests_step::authority_lapsed_at(micros_until_lapse(lapses.as_micros(), at.as_micros())))
            .map(|(_, handle)| *handle).collect()
    }

    /// The tables some interest reads, ascending.
    pub fn tables(&self) -> impl Iterator<Item = &TableName> { self.tables.keys() }

    /// The distinct label scopes the interests of `table` read under.
    pub fn scopes(&self, table: &TableName) -> impl Iterator<Item = &ScopeFilter> {
        self.tables.get(table).into_iter().flat_map(|interests| interests.scopes.iter().map(|(scope, _)| scope))
    }

    /// The interests of `table` that read under `scope`, whatever rows they select.
    pub fn following<'a>(&'a self, table: &TableName, scope: &ScopeFilter) -> impl Iterator<Item = InterestId> + use<'a, A> {
        self.tables.get(table).and_then(|interests| interests.scopes.iter().find(|(held, _)| held == scope))
            .into_iter().flat_map(|(_, ids)| ids.iter().copied())
    }

    /// The interests of `table` that no page under `def` can answer, each with its refusal.
    pub fn unanswerable(&self, table: &TableName, def: &rtdb_schema::model::TableDef) -> Vec<(InterestId, proto::Reason)> {
        self.of_table(table).filter_map(|(id, target, selection)| {
            let kind = target.def_kind();
            let refused = if interests_step::unanswerable_target_rejects_def(kind, def.instant_series(), def.valid_time()) {
                proto::Reason::InvalidRequest(Default::default())
            } else {
                proto::Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(&selection.check_projection(def).err()?))
            };
            Some((id, refused))
        }).collect()
    }

    /// The interests that read rows of `table`, each with what it reads.
    pub fn of_table<'a>(&'a self, table: &'a TableName) -> impl Iterator<Item = (InterestId, &'a Target, &'a Selection)> {
        self.interests.keys().filter_map(|&id| Some((id, self.target(id)?, self.get(id)?)))
            .filter(move |(.., selection)| selection.table == *table)
    }

    /// Storage shares a scan only among interests on the same table under the same reader scope.
    pub fn scan_columns(
        &self, table: &TableName, scope: &ScopeFilter, def: &rtdb_schema::model::TableDef,
    ) -> Outcome<Option<BTreeSet<String>>> {
        let internal = || proto::Reason::Internal(proto::Empty {});
        let (_, ids) = self.tables.get(table)
            .and_then(|interests| interests.scopes.iter().find(|(held, _)| held == scope))
            .ok_or_else(internal)?;
        let mut columns = Some(BTreeSet::new());
        for &id in ids {
            let selection = self.get(id).ok_or_else(internal)?;
            selection.check_projection(def).map_err(|error| proto::Reason::InvalidPredicate(proto::refusal::InvalidPredicateDetail::from_anomaly(&error)))?;
            selection.include_fields(&mut columns);
        }
        Ok(columns)
    }

    #[allow(clippy::expect_used, reason = "A posting without its target would leave a live interest without its changes, and nobody would know.")]
    pub fn range_completeness(&self, through: u64, partial: bool) -> impl Iterator<Item = proto::ChangeRangeCompleteness> + '_ {
        self.ranged.iter().copied()
            .flat_map(move |interest| {
                let selection = self.get(interest).expect("a range posting owns a row selection");
                rtdb_changes::changes::range_completeness(selection, rtdb_storage_encoding::coord::Version(through), partial)
                    .map(move |bound| proto::ChangeRangeCompleteness {
                        interest,
                        range: Some(proto::ByteRange { start: bound.start.into(), end: bound.end.map(Into::into) }),
                        complete_through: bound.complete_through.0,
                    })
            })
    }

    /// An address alone proves only table membership.
    pub fn reading_markers<'a>(&'a self, table: &TableName)
        -> impl Iterator<Item = (InterestId, &'a ScopeFilter)> + 'a
    {
        self.tables.get(table).into_iter().flat_map(|interests| interests.rows.every.all.iter().copied())
            .filter_map(|id| {
                let registered = self.interests.get(&id)?;
                let selection = registered.target.selection()?;
                takes_every_row(selection.every_place(), selection.filter.is_some()).then_some((id, &self.held_admission(registered).scope))
            })
    }

    /// What a page reads of `table` for its interests: only the key ranges of their explicit places, unless one follows
    /// every place or a family. A table no interest reads is read whole by no page ([`Self::tables`] omits it).
    pub fn table_read(&self, table: &TableName) -> TableRead {
        let interests = self.tables.get(table);
        if !interests_step::table_read_uses_places(interests.is_some(), interests.is_some_and(|i| only_places(&i.rows))) {
            return TableRead::Whole;
        }
        let Some(interests) = interests else { return TableRead::Whole };
        let mut ranges = interests.rows.places.keys().map(Vec::as_slice).filter_map(place_keys).collect::<Vec<_>>();
        ranges.sort();
        TableRead::Places(ranges)
    }

    /// The rows that a page needs of each explicit place whose every interest reads row ids: a write of another row
    /// reaches none of them. Nothing is pinned while an interest follows every place or a family.
    pub fn pinned_rows(&self, table: &TableName) -> BTreeMap<Vec<u8>, PlaceRows> {
        self.tables.get(table).filter(|interests| only_places(&interests.rows)).into_iter().flat_map(|interests| &interests.rows.places)
            .filter_map(|(place, interests)| {
                let rows = match pinned(interests) {
                    Some(ids) => PlaceRows::Named(ids.map(<[u8]>::to_vec).collect()),
                    None => PlaceRows::Selected(self.id_filters(&interests.all)?),
                };
                Some((place.clone(), rows))
            })
            .collect()
    }

    /// The filter of each of `interests`, if they are few and every one of them reads the id of a row.
    fn id_filters(&self, interests: &BTreeSet<InterestId>) -> Option<Vec<Filter>> {
        if !interests_step::id_filters_within_limit(interests.len(), MAX_ID_FILTERS) { return None; }
        let filters = interests.iter().map(|&id| self.get(id).and_then(|selection| selection.filter.as_ref())).collect();
        each_tested(&filters, Filter::tests_id).map(|held| held.into_iter().cloned().collect())
    }

    /// Candidates for a put, including each before image so a row leaving a selection produces a delete.
    /// For an erase or delete, consider all place subscribers: a visible address can be delivered without an image.
    pub fn reading<'a>(
        &'a self, table: &TableName, place: &[u8],
        put: Option<(&[u8], &[Arc<rtdb_schema::model::Row>], &Arc<rtdb_schema::model::Row>)>,
    ) -> impl Iterator<Item = (InterestId, &'a Selection, &'a ScopeFilter)> + use<'a, A> {
        let mut ids = BTreeSet::new();
        if let Some(interests) = self.tables.get(table) {
            let touched = put.map(|(id, before, after)| {
                (Arc::<[u8]>::from(id), before.iter().chain([after]).map(Arc::as_ref).collect::<Vec<&rtdb_schema::model::Row>>())
            });
            let mut found = Found { ids: Vec::new(), sets: Vec::new() };
            let images = touched.as_ref().map(|(id, images)| (id, images));
            let exact = place.to_vec();
            concerned(&interests.rows, &exact, &exact, images, &mut found);
            interests.proper_families(place, images, &mut found);
            ids.extend(found.ids);
            for set in found.sets { ids.extend(set); }
        }
        ids.into_iter().filter_map(move |id| {
            let registered = self.interests.get(&id)?;
            Some((id, registered.target.selection()?, &self.held_admission(registered).scope))
        })
    }

}

pub(crate) fn interest_kind(target: Option<&proto::interest::Target>) -> admission_step::InterestKind {
    use admission_step::InterestKind;
    use proto::interest::Target;
    match target {
        None => InterestKind::Unnamed,
        Some(Target::Selection(_)) => InterestKind::Rows,
        Some(Target::LatestRows(_)) => InterestKind::LatestRows,
        Some(Target::KeyedRows(_)) => InterestKind::KeyedRows,
        Some(Target::Witnessed(_)) => InterestKind::Witness,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> TableName {
        typed_wire::selection(&proto::Selection {
            table: Some(proto::Table { schema: "app".into(), name: name.into() }), ..Default::default()
        }).unwrap().table
    }

    fn selection(name: &str, places: &[&[u8]], families: &[&[u8]]) -> Selection {
        Selection {
            table: table(name),
            partition_in: places.iter().map(|place| place.to_vec()).collect(),
            partition_prefixes: families.iter().map(|family| family.to_vec()).collect(),
            filter: None,
            projection: rtdb_changes::interest::ChangeProjection::Full,
        }
    }

    fn reading(index: &InterestIndex, name: &str, place: &[u8]) -> Vec<InterestId> {
        index.reading(&table(name), place, None).map(|(id, ..)| id).collect()
    }

    #[test]
    fn a_touched_place_finds_only_the_interests_that_read_it() {
        let mut index = InterestIndex::default();
        index.register_scoped(1, selection("items", &[b"home"], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(2, selection("items", &[b"away"], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(3, selection("items", &[], &[b"tenant"]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(4, selection("items", &[], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(5, selection("other", &[b"home"], &[]), ScopeFilter::Database, None).unwrap();
        assert_eq!(reading(&index, "items", b"home"), [1, 4]);
        assert_eq!(reading(&index, "items", b"tenant\0member"), [3, 4]);
        assert_eq!(reading(&index, "items", b"elsewhere"), [4]);
        assert_eq!(reading(&index, "other", b"home"), [5]);
        assert!(reading(&index, "absent", b"home").is_empty());
    }

    #[test]
    fn subscriptions_match_overlapping_binary_prefixes_once() {
        let mut index = InterestIndex::default();
        for (id, prefixes) in [(1, vec![b"t".as_slice(), b"te"]), (2, vec![b"te\0a"]), (3, vec![b"tea"])] {
            index.register_scoped(id, selection("items", &[], &prefixes), ScopeFilter::Database, None).unwrap();
        }
        assert_eq!(reading(&index, "items", b"te\0ab"), [1, 2]);
        assert_eq!(reading(&index, "items", b"tea"), [1, 3]);
    }

    #[test]
    fn membership_posts_absent_ids_once_and_unregisters_each_posting() {
        use rtdb_read::filter::{Column, Filter};
        use rtdb_schema::model::{Row, ValidTime, Value};

        let mut index = InterestIndex::with_scope(ScopeFilter::Database);
        for (interest, ids) in [(1, vec![1, 2, 1]), (2, vec![2, 3]), (3, vec![3; 5])] {
            let mut selected = selection("items", &[b"home"], &[]);
            selected.filter = Some(Filter::In {
                column: Column::Id, values: ids.into_iter().map(|id| Value::Id(vec![id])).collect(),
            });
            index.register(interest, selected, 0, None).unwrap();
        }
        let candidates = |index: &InterestIndex, id| {
            let row = Arc::new(Row {
                key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![id] }, units: Default::default(), valid: ValidTime::ALWAYS,
                expires: None, columns: BTreeMap::new(),
            });
            index.reading(&table("items"), b"home", Some((&row.key.suffix, &[], &row))).map(|(id, ..)| id).collect::<Vec<_>>()
        };
        assert_eq!(candidates(&index, 1), [1, 3]);
        assert_eq!(candidates(&index, 2), [1, 2, 3]);
        assert_eq!(candidates(&index, 4), [3]);
        assert_eq!(reading(&index, "items", b"home"), [1, 2, 3]);
        assert!(index.unregister(1));
        assert_eq!(candidates(&index, 1), [3]);
        assert_eq!(candidates(&index, 2), [2, 3]);

        let mut multiple = selection("items", &[b"home", b"work"], &[]);
        multiple.filter = Some(Filter::In { column: Column::Id, values: vec![Value::Id(vec![1]), Value::Id(vec![2])] });
        index.register(4, multiple, 0, None).unwrap();
        assert_eq!(candidates(&index, 4), [3]);
        assert_eq!(candidates(&index, 1), [3, 4]);
        let work = Arc::new(Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"work".to_vec(), suffix: vec![2] }, units: Default::default(), valid: ValidTime::ALWAYS,
            expires: None, columns: BTreeMap::new(),
        });
        assert_eq!(index.reading(&table("items"), &work.key.prefix, Some((&work.key.suffix, &[], &work)))
            .map(|(id, ..)| id).collect::<Vec<_>>(), [4]);

        let mut oversized = selection("items", &[b"home", b"work"], &[]);
        oversized.filter = Some(Filter::In {
            column: Column::Id, values: (1..=3).map(|id| Value::Id(vec![id])).collect(),
        });
        index.register(5, oversized, 0, None).unwrap();
        assert_eq!(candidates(&index, 4), [3, 5]);
        let outside = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![4] }, units: Default::default(), valid: ValidTime::ALWAYS,
            expires: None, columns: BTreeMap::new(),
        };
        for id in [3, 4, 5] {
            assert!(!index.get(id).unwrap().matches(&outside));
        }
        assert!(index.unregister(4));
        assert!(index.unregister(5));
        assert!(reading(&index, "items", b"work").is_empty());
    }

    #[test]
    fn shaped_candidates_preserve_the_linear_projection_for_generated_puts() {
        use rtdb_changes::changes::{ChangeAction, PutOrigin, RowChange};
        use rtdb_read::filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey};
        use rtdb_schema::model::{Row, ValidTime, Value};

        let row = |id, score, name: &str| Arc::new(Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: vec![id] }, units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("score".into(), Value::Int64(score)), ("name".into(), Value::Utf8(name.into()))]),
        });
        let equal = |score| Filter::Compare { column: Column::Field("score".into()), op: Compare::Eq, value: Value::Int64(score) };
        let prefix = Filter::Prefix { column: Column::Field("name".into()), prefix: Value::Utf8("ok".into()) };
        let mut index = InterestIndex::with_scope(ScopeFilter::Database);
        for id in 0..192u64 {
            let score = (id * 73 % 23) as i64;
            let order = vec![OrderKey { column: Column::Field("score".into()), descending: id % 2 == 0 }];
            let filter = match id % 7 {
                0 => Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(vec![(id % 17) as u8]) },
                1 => equal(score),
                2 => Filter::And(vec![equal(score), prefix.clone()]),
                3 | 4 => {
                    let scores = if order[0].descending { [score + 5, score] } else { [score, score + 5] };
                    Filter::And(vec![
                        Filter::Keyset { key: Keyset::of(&order, &row(0, scores[0], "")), order: order.clone(), side: KeysetSide::After },
                        Filter::Keyset { key: Keyset::of(&order, &row(5, scores[1], "")), order, side: KeysetSide::Through },
                    ])
                }
                5 => Filter::And(vec![
                    Filter::In { column: Column::Id, values: vec![Value::Id(vec![(id % 17) as u8]), Value::Id(vec![5])] },
                    prefix.clone(),
                ]),
                _ => Filter::Or(vec![prefix.clone(), equal(score)]),
            };
            let mut selected = selection("items", &[b"home"], &[]);
            selected.filter = Some(filter);
            index.register(id, selected, 0, None).unwrap();
        }
        for id in (0..192u64).step_by(7) { assert!(index.unregister(id)); }
        let name = table("items");
        for bits in 0..257u32 {
            let id = (bits * 47 % 17) as u8;
            let before = row(id, i64::from(bits * 73 % 31), if bits % 3 == 0 { "ok earlier" } else { "earlier" });
            let after = row(id, i64::from(bits * 59 % 31), if bits % 3 == 1 { "ok later" } else { "later" });
            let change = RowChange {
                table: name.clone(), place: b"home".to_vec(), id: vec![id],
                before: vec![before], action: ChangeAction::Put(after),
            };
            let ChangeAction::Put(after) = &change.action else { unreachable!() };
            let project = |(id, selection, _): (InterestId, &Selection, &ScopeFilter)| {
                let action = change.clone().select_valid(selection, ValidSelect::All, true, 0, None, PutOrigin::Unstated, std::convert::identity).unwrap()?.change.action;
                Some((id, action))
            };
            let shaped = index.reading(&name, b"home", Some((&[id], &change.before, after))).filter_map(project).collect::<Vec<_>>();
            let linear = index.reading(&name, b"home", None).filter_map(project).collect::<Vec<_>>();
            assert_eq!(shaped, linear, "generated row {bits}");
        }
    }

    #[test]
    fn before_images_probe_intervals_and_residuals_still_decide_delivery() {
        use rtdb_changes::changes::{ChangeAction, PutOrigin, RowChange};
        use rtdb_read::filter::{Column, Filter, Keyset, KeysetSide, OrderKey};
        use rtdb_schema::model::{Row, ValidTime, Value};
        let row = |score| Arc::new(Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: b"a".to_vec() }, units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
            columns: BTreeMap::from([("score".into(), Value::Int64(score)), ("name".into(), Value::Utf8("included".into()))]),
        });
        let order = vec![OrderKey { column: Column::Field("score".into()), descending: false }];
        let range = Filter::Keyset { key: Keyset::of(&order, &row(10)), order, side: KeysetSide::Through };
        let mut index = InterestIndex::with_scope(ScopeFilter::Database);
        for (id, filter) in [
            (1, range),
            (2, Filter::Prefix { column: Column::Field("name".into()), prefix: Value::Utf8("excluded".into()) }),
            (3, Filter::Prefix { column: Column::Field("name".into()), prefix: Value::Utf8("included".into()) }),
        ] {
            let mut selected = selection("items", &[b"home"], &[]);
            selected.filter = Some(filter);
            index.register(id, selected, 0, None).unwrap();
        }
        let name = table("items");
        let before = [row(3)];
        let after = row(15);
        let change = RowChange {
            table: name.clone(), place: b"home".to_vec(), id: b"a".to_vec(),
            before: before.to_vec(), action: ChangeAction::Put(Arc::clone(&after)),
        };
        let candidates = index.reading(&name, b"home", Some((b"a", &before, &after))).collect::<Vec<_>>();
        assert_eq!(candidates.iter().map(|(id, ..)| *id).collect::<Vec<_>>(), [1, 2, 3]);
        let projected = candidates.into_iter().filter_map(|(id, selection, _)| {
            Some((id, change.clone().select_valid(selection, ValidSelect::All, true, 0, None, PutOrigin::Unstated, std::convert::identity).unwrap()?.change.action))
        }).collect::<Vec<_>>();
        assert_eq!(projected, [(1, ChangeAction::Delete), (3, ChangeAction::Put(after))]);
    }

    #[test]
    fn an_interest_reading_a_place_twice_is_found_once() {
        let mut index = InterestIndex::default();
        index.register_scoped(7, selection("items", &[b"tenant\0member"], &[b"tenant"]), ScopeFilter::Database, None).unwrap();
        assert_eq!(reading(&index, "items", b"tenant\0member"), [7]);
    }

    #[test]
    fn a_live_id_is_registered_once_and_an_unregistered_interest_matches_nothing() {
        let mut index = InterestIndex::default();
        index.register_scoped(1, selection("items", &[b"home"], &[]), ScopeFilter::Database, None).unwrap();
        assert_eq!(index.register_scoped(1, selection("items", &[b"away"], &[]), ScopeFilter::Database, None), Err(DuplicateInterest(1)));
        assert_eq!(reading(&index, "items", b"away"), Vec::<InterestId>::new(), "the refused registration left no trace");
        assert!(index.unregister(1));
        assert!(!index.unregister(1));
        assert!(index.is_empty());
        assert_eq!(index.tables().count(), 0, "a table no interest reads leaves the index");
        index.register_scoped(1, selection("items", &[b"away"], &[]), ScopeFilter::Database, None).unwrap();
        assert_eq!(reading(&index, "items", b"away"), [1], "an unregistered id may be registered again");
    }

    #[test]
    fn more_than_sixty_four_interests_are_indexed() {
        let mut index = InterestIndex::default();
        for id in 0..1000u64 {
            let place = id.to_be_bytes();
            index.register_scoped(id, selection("items", &[&place], &[]), ScopeFilter::Database, None).unwrap();
        }
        assert_eq!(index.len(), 1000);
        assert_eq!(reading(&index, "items", &999u64.to_be_bytes()), [999]);
    }

    #[test]
    fn an_interest_charge_is_released_when_it_is_unregistered() {
        let budget = rtdb_budget::memory::MemoryBudget::new(1024);
        let mut index = InterestIndex::default();
        index.register_scoped(1, selection("items", &[b"home"], &[]), ScopeFilter::Database, Some(budget.reserve(512).unwrap())).unwrap();
        assert_eq!(budget.used_bytes(), 512);
        index.unregister(1);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn a_table_of_placed_interests_is_read_only_at_their_places() {
        let mut index = InterestIndex::default();
        index.register_scoped(1, selection("items", &[b"home"], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(2, selection("items", &[b"away", b"home"], &[]), ScopeFilter::Database, None).unwrap();
        let range = |place: &[u8]| {
            let start = rtdb_storage_encoding::row_key::row_key(place, &[]);
            let mut end = start.clone();
            *end.last_mut().unwrap() += 1;
            (start, Some(end))
        };
        assert_eq!(index.table_read(&table("items")), TableRead::Places(vec![range(b"away"), range(b"home")]));
        let TableRead::Places(ranges) = index.table_read(&table("items")) else { unreachable!() };
        let (start, end) = &ranges[1];
        let held = |key: &[u8]| key >= start.as_slice() && end.as_ref().is_none_or(|end| key < end.as_slice());
        assert!(held(&rtdb_storage_encoding::row_key::row_key(b"home", b"id")));
        assert!(!held(&rtdb_storage_encoding::row_key::row_key(b"homes", b"id")), "a longer place sharing the bytes is another prefix");
        assert!(!held(&rtdb_storage_encoding::row_key::row_key(b"hom", b"eid")));
    }

    #[test]
    fn a_row_reaches_every_interest_whose_number_it_equals_or_follows() {
        use rtdb_read::filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey};
        use rtdb_schema::model::{Row, ValidTime, Value};

        let field = || Column::Field("n".into());
        let decimal = |unscaled, scale| Value::Decimal { scale, unscaled };
        let equals = |value| Filter::Compare { column: field(), op: Compare::Eq, value };
        let after = |value| Filter::Keyset {
            order: vec![OrderKey { column: field(), descending: false }],
            key: Keyset(vec![value, Value::Id(b"m".to_vec())]), side: KeysetSide::After,
        };
        let filters = [
            equals(decimal(500, 2)), equals(decimal(50, 1)), equals(Value::Int64(5)), equals(decimal(5005, 3)),
            after(decimal(49, 1)), after(Value::Int64(4)), after(decimal(5005, 3)), after(Value::Utf8("x".into())), after(Value::Int64(9)),
        ];
        let mut index = InterestIndex::default();
        for (id, filter) in (1..).zip(&filters) {
            let selected = Selection { filter: Some(filter.clone()), ..selection("items", &[b"home"], &[]) };
            index.register_scoped(id, selected, ScopeFilter::Database, None).unwrap();
        }
        for held in [decimal(500, 2), decimal(5, 0), Value::Int64(5), decimal(5005, 3), decimal(501, 2), decimal(1000, 2)] {
            let row = Arc::new(Row {
                key: rtdb_schema::model::PrimaryKey { prefix: b"home".to_vec(), suffix: b"a".to_vec() }, units: Default::default(), valid: ValidTime::ALWAYS,
                expires: None, columns: BTreeMap::from([("n".to_owned(), held.clone())]),
            });
            let reached: Vec<_> = index.reading(&table("items"), b"home", Some((&row.key.suffix, &[], &row))).map(|(id, ..)| id).collect();
            let matched: Vec<_> = (1..).zip(&filters).filter(|(_, filter)| filter.matches(&row)).map(|(id, _)| id).collect();
            assert_eq!(reached, matched, "{held:?}");
        }
        for id in (1..).take(filters.len()) { assert!(index.unregister(id)); }
        assert!(reading(&index, "items", b"home").is_empty());
    }

    #[test]
    fn a_place_pins_its_rows_only_while_every_interest_of_it_pins_one() {
        use rtdb_read::filter::{Column, Compare, Filter};
        use rtdb_schema::model::Value;

        let id = |id: &[u8]| Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id.to_vec()) };
        let body = Filter::Compare { column: Column::Field("body".into()), op: Compare::Eq, value: Value::Utf8("y".into()) };
        let filtered = |filter: Filter| Selection { filter: Some(filter), ..selection("items", &[b"home"], &[]) };
        let pinned = BTreeMap::from([(b"home".to_vec(), PlaceRows::Named(BTreeSet::from([b"a".to_vec(), b"b".to_vec()])))]);
        let mut index = InterestIndex::default();
        index.register_scoped(1, filtered(id(b"b")), ScopeFilter::Database, None).unwrap();
        index.register_scoped(2, filtered(Filter::And(vec![id(b"a"), body.clone()])), ScopeFilter::Database, None).unwrap();
        assert_eq!(index.pinned_rows(&table("items")), pinned);
        for (interest, wider) in [(3, body.clone()), (4, Filter::Not(Box::new(body.clone())))] {
            index.register_scoped(interest, filtered(wider), ScopeFilter::Database, None).unwrap();
            assert!(index.pinned_rows(&table("items")).is_empty(), "one interest can select another row");
            index.unregister(interest);
        }
        let prefix = Filter::Prefix { column: Column::Id, prefix: Value::Binary(b"job/".to_vec()) };
        index.register_scoped(3, filtered(prefix.clone()), ScopeFilter::Database, None).unwrap();
        let filters = PlaceRows::Selected(vec![id(b"b"), Filter::And(vec![id(b"a"), body.clone()]), prefix]);
        assert_eq!(index.pinned_rows(&table("items")), BTreeMap::from([(b"home".to_vec(), filters)]), "every filter reads the id");
        index.unregister(3);
        index.register_scoped(5, selection("items", &[b"away"], &[]), ScopeFilter::Database, None).unwrap();
        assert_eq!(index.pinned_rows(&table("items")), pinned, "another place's interest leaves these rows pinned");
        assert_eq!(index.table_read(&table("items")), TableRead::Places(vec![place_keys(b"away").unwrap(), place_keys(b"home").unwrap()]));
        index.register_scoped(6, selection("items", &[], &[]), ScopeFilter::Database, None).unwrap();
        assert!(index.pinned_rows(&table("items")).is_empty(), "an interest in every place reads the other rows too");
    }

    #[test]
    fn an_every_place_or_family_interest_widens_its_table_to_the_whole_table() {
        let mut index = InterestIndex::default();
        index.register_scoped(1, selection("items", &[b"home"], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(2, selection("items", &[], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(3, selection("other", &[b"home"], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(4, selection("other", &[], &[b"tenant"]), ScopeFilter::Database, None).unwrap();
        assert_eq!(index.table_read(&table("items")), TableRead::Whole);
        assert_eq!(index.table_read(&table("other")), TableRead::Whole);
        index.unregister(2);
        assert!(matches!(index.table_read(&table("items")), TableRead::Places(ranges) if ranges.len() == 1));
    }

    #[test]
    fn ordered_prefixes_always_have_an_exclusive_upper_bound() {
        assert_eq!(place_keys(&[u8::MAX; 2]).unwrap().1, Some(vec![255, 255, 0, 2]));
        let place = vec![u8::MAX; usize::from(u16::MAX)];
        assert!(place_keys(&place).unwrap().1.is_some());
        assert!(place_keys(&vec![0; usize::from(u16::MAX) + 1]).is_some());
    }


    fn admitted(authority: &'static str, scope: ScopeFilter, lapses_at: Option<i64>) -> Admission<&'static str> {
        Admission { authority, scope, lapses_at: lapses_at.map(WallTime::from_micros) }
    }

    #[test]
    fn range_owners_survive_independent_scope_withdrawal_and_stop_at_whole_cuts() {
        let mut index = InterestIndex::default();
        for (handle, scope) in [(1, ScopeFilter::Denied), (2, ScopeFilter::Database)] {
            assert!(index.register_authority(handle, admitted("reader", scope, None), None));
        }
        index.register(9, selection("items", &[b"home"], &[]), 1, None).unwrap();
        index.register(3, selection("items", &[b"home"], &[]), 2, None).unwrap();
        index.register(5, selection("items", &[], &[]), 2, None).unwrap();
        assert!(!index.renew_authority(1, admitted("reader", ScopeFilter::Database, None), None));
        assert!(index.register(9, selection("items", &[], &[]), 2, None).is_err());
        let bounds = |index: &InterestIndex<&str>, partial| index.range_completeness(7, partial)
            .map(|range| (range.interest, range.complete_through)).collect::<Vec<_>>();
        assert_eq!(bounds(&index, true), [(3, 6), (9, 6)]);
        assert_eq!(index.end_authority(1), BTreeSet::from([9]));
        assert!(!index.unregister(9));
        assert_eq!(bounds(&index, false), [(3, 7)]);
        assert_eq!(index.scopes(&table("items")).collect::<Vec<_>>(), [&ScopeFilter::Database]);
        assert!(index.unregister(3));
        assert!(bounds(&index, false).is_empty());
        assert_eq!(index.reading(&table("items"), b"home", None).map(|(id, _, _)| id).collect::<Vec<_>>(), [5]);
    }

    #[test]
    fn each_interest_reads_under_its_own_scope_and_a_table_lists_each_scope_once() {
        let mut index = InterestIndex::default();
        assert!(index.register_authority(1, admitted("reader", ScopeFilter::Denied, None), None));
        assert!(index.register_authority(2, admitted("writer", ScopeFilter::Database, None), None));
        index.register(1, selection("items", &[b"home"], &[]), 1, None).unwrap();
        index.register(2, selection("items", &[], &[]), 2, None).unwrap();
        index.register(3, selection("items", &[b"home"], &[]), 1, None).unwrap();
        assert_eq!(index.scopes(&table("items")).collect::<Vec<_>>(), [&ScopeFilter::Denied, &ScopeFilter::Database]);
        let read = index.reading(&table("items"), b"home", None).map(|(id, _, scope)| (id, scope.clone())).collect::<Vec<_>>();
        assert_eq!(read, [(1, ScopeFilter::Denied), (2, ScopeFilter::Database), (3, ScopeFilter::Denied)]);
        assert_eq!(index.active_authorities().map(|(id, authority, _)| (id, authority)).collect::<Vec<_>>(), [(1, &"reader"), (2, &"writer")]);
        index.unregister(2);
        assert_eq!(index.scopes(&table("items")).collect::<Vec<_>>(), [&ScopeFilter::Denied]);
    }

    #[tokio::test]
    async fn ten_thousand_interests_cost_one_authority_check_at_each_page_boundary() {
        let mut index = InterestIndex::default();
        assert!(index.register_authority(7, admitted("reader", ScopeFilter::Database, None), None));
        for id in 0..10_000 {
            index.register(id, selection("items", &[b"home"], &[]), 7, None).unwrap();
        }
        let checks = std::cell::Cell::new(0);
        for expected in [1, 2] {
            let lapsed = index.authorities_lapsed(WallTime::from_micros(1), |principal| {
                assert_eq!(*principal, "reader");
                checks.set(checks.get() + 1);
                std::future::ready(Ok(()))
            }).await;
            assert!(lapsed.is_empty());
            assert_eq!(checks.get(), expected);
        }
    }

    #[tokio::test]
    async fn only_expired_authorities_lapse_on_a_shared_page() {
        let now = WallTime::from_micros(1_000);
        let ended = async |lapses: &[Option<i64>]| {
            let mut index = InterestIndex::default();
            for (handle, &lapses_at) in (1..).zip(lapses) {
                assert!(index.register_authority(handle, admitted("reader", ScopeFilter::Database, lapses_at), None));
                index.register(handle, selection("items", &[b"home"], &[]), handle, None).unwrap();
            }
            let checked = index.check_authorities(now, |_| std::future::ready(Ok(()))).await;
            let lapsed = index.authorities_lapsed(now, |_| std::future::ready(Ok(()))).await;
            match checked {
                Ok(active) => {
                    assert!(lapsed.is_empty());
                    assert_eq!(active, !lapses.is_empty());
                }
                Err(failed) => {
                    assert!(!lapsed.is_empty());
                    assert_eq!(failed, lapsed);
                }
            }
            assert!(lapsed.iter().all(|(_, reason)| matches!(reason, proto::Reason::Unauthorized(_))));
            lapsed.into_iter().map(|(handle, _)| handle).collect::<Vec<_>>()
        };
        assert!(ended(&[]).await.is_empty());
        assert_eq!(ended(&[Some(999), None]).await, [1]);
        assert_eq!(ended(&[Some(1_000), Some(1_001), Some(999)]).await, [1, 3]);
        assert!(ended(&[Some(1_001), Some(1_002)]).await.is_empty());
    }

    #[tokio::test]
    async fn a_slow_authority_holds_up_no_other() {
        let mut index = InterestIndex::default();
        for (handle, name) in [(1, "slow"), (2, "ready")] {
            assert!(index.register_authority(handle, admitted(name, ScopeFilter::Database, None), None));
            index.register(handle, selection("items", &[b"home"], &[]), handle, None).unwrap();
        }
        let ready = tokio::sync::Notify::new();
        let lapsed = index.authorities_lapsed(WallTime::from_micros(1), |name| {
            let ready = &ready;
            async move {
                if *name == "slow" { ready.notified().await } else { ready.notify_one() }
                Ok(())
            }
        }).await;
        assert!(lapsed.is_empty(), "the second is asked while the first still waits");
    }

    #[test]
    fn one_renewal_replaces_the_authority_for_all_its_interests_and_keeps_their_admission() {
        let budget = rtdb_budget::memory::MemoryBudget::new(1024);
        let mut index = InterestIndex::default();
        assert!(index.register_authority(7, admitted("first", ScopeFilter::Database, Some(100)), Some(budget.reserve(256).unwrap())));
        assert!(index.register_authority(8, admitted("other", ScopeFilter::Database, Some(200)), None));
        index.register(1, selection("items", &[b"home"], &[]), 7, None).unwrap();
        index.register(2, selection("items", &[b"away"], &[]), 7, None).unwrap();
        index.register(3, selection("items", &[b"home"], &[]), 8, None).unwrap();
        assert_eq!(index.lapsed(WallTime::from_micros(150)), [7]);
        assert!(!index.renew_authority(7, admitted("changed scope", ScopeFilter::Denied, Some(400)), None));
        assert!(index.renew_authority(7, admitted("renewed", ScopeFilter::Database, Some(400)), Some(budget.reserve(128).unwrap())));
        assert_eq!(budget.used_bytes(), 128);
        assert_eq!(index.next_lapse(), Some(WallTime::from_micros(200)));
        assert_eq!(index.lapsed(WallTime::from_micros(400)), [8, 7]);
        assert_eq!(index.interest_authority(1), Some(&"renewed"));
        assert_eq!(index.interest_authority(2), Some(&"renewed"));
        assert_eq!(index.interest_authority(3), Some(&"other"));
        assert!(!index.unregister_authority(7));
        assert_eq!(index.end_authority(7), BTreeSet::from([1, 2]));
        assert_eq!(index.reading(&table("items"), b"home", None).map(|(id, ..)| id).collect::<Vec<_>>(), [3]);
        assert_eq!(budget.used_bytes(), 0);
    }

    #[test]
    fn only_the_interests_that_a_new_definition_cannot_answer_are_named() {
        use rtdb_read::filter::{Column, Compare, Filter};
        use rtdb_changes::interest::ChangeProjection;
        use rtdb_schema::model::{ColumnDef, ColumnType, TableDef, Value};

        let mut index = InterestIndex::default();
        let columns = |name: &str| Selection { projection: ChangeProjection::Columns([name.to_owned()].into()), ..selection("items", &[b"home"], &[]) };
        index.register_scoped(1, columns("gone"), ScopeFilter::Database, None).unwrap();
        index.register_scoped(2, selection("items", &[b"home"], &[]), ScopeFilter::Database, None).unwrap();
        index.register_scoped(3, Selection { table: table("other"), ..columns("gone") }, ScopeFilter::Database, None).unwrap();
        let numbered = |value| Selection {
            filter: Some(Filter::Compare { column: Column::Field("n".into()), op: Compare::Eq, value }),
            ..selection("items", &[b"home"], &[])
        };
        index.register_scoped(4, numbered(Value::Int64(1)), ScopeFilter::Database, None).unwrap();
        index.register_scoped(5, numbered(Value::Utf8("one".into())), ScopeFilter::Database, None).unwrap();
        let n = ColumnDef { name: "n".into(), ty: ColumnType::Utf8, nullable: true, backfill: None };
        let def = TableDef {
            table: table("items"), columns: vec![n], indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
        };
        let refused = index.unanswerable(&table("items"), &def);
        assert!(matches!(refused.as_slice(), [(1, proto::Reason::InvalidPredicate(_)), (4, proto::Reason::InvalidPredicate(_))]), "{refused:?}");
    }

    #[test]
    fn a_request_reusing_an_interest_id_is_refused() {
        let interest = |id| proto::Interest {
            id: Some(id),
            target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(proto::Table { schema: "app".into(), name: "items".into() }), ..Default::default() })),
        };
        assert_eq!(SealedInterests::decode(&[interest(1), interest(2)]).unwrap().admit(ScopeFilter::Database).0.len(), 2);
        assert!(SealedInterests::decode(&[interest(1), interest(1)]).is_err());
        assert!(SealedInterests::decode(&[proto::Interest { id: Some(3), target: None }]).is_err());
        assert!(SealedInterests::decode(&[proto::Interest { id: None, ..interest(1) }]).is_err());
    }
}
