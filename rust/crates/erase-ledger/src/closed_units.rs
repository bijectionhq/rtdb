//! The units that the settled erases of a ledger closed, in runs of pages in the bucket, with a small filter for each run.
//!
//! A closed unit is refused for ever, so every one of them has to be found for as long as the database lives. Two questions are
//! enough for that: [`close`] writes what the settled entries closed, and [`ClosedUnits::is_closed`] asks for one unit. Only the
//! filters are in memory, about ten bits for each unit. A filter that says no is always right, and otherwise one page is read.
//! A page that cannot be read is an error, never a "no".
//!
//! A run is written whole under a name of its own: its pages and its filter, then their keys, then the copies for the recovery
//! region. Only then an empty marker names it, with the entries that it holds. So a crash leaves objects that no marker names,
//! and a retry takes another name. Nothing is changed or deleted until the disposal of the database sweeps the ledger. The runs
//! that count are chosen from the markers ([`runs::cover`]).
//!
//! The runs end at the settled entries ([`crate::settled`]), whose rows and units no kept root shows any more.
//!
//! A lost marker is a gap, and the runs behind it do not count. So whoever asks says on how many entries it relies ([`Relied`]),
//! as the masking mark confirms them, and is refused where the runs end before them. Without that, a unit behind the gap would be
//! answered as not closed. It says so with each question, because an entry can be retired after the runs were opened.
//!
//! A database opens the runs of each ledger that retired an entry, beside the masks of the same reading ([`OpenRuns`]). No
//! decision reads a page in its turn: it refuses, the page is fetched beside it, and the repeat finds the answer ([`kept`]). A
//! write that is ordered again by itself reads the pages between its turns, and keeps its own answers ([`own`]).

use bytes::Bytes;
use rtdb_unit_contract::{error::Error as BlobError, key::ObjectKey};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_core::erasure::{ReadingPage, RunsOfUnits};
use rtdb_scalar::packed_bits::PackedBits;
use rtdb_format_keys::trie::{read_filter, write_filter};
use rtdb_store::ObjectRead;
use rtdb_keys::keyrings::{KeyLeaseTime, PublicationKeys};
use rtdb_unit_contract::scoped_path::ScopedObjectPath;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_storage_encoding::{coord::DatabaseId, format_tag};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::ordered_hex::{parse_simple_uuid, parse_u64_hex16}};
use std::{collections::BTreeMap, fmt, ops::ControlFlow, sync::{Arc, Mutex, MutexGuard, PoisonError}};
use async_lock::OnceCell;
use rtdb_unit_store::unit_store::PageReads;
use uuid::Uuid;

use crate::{
    entry_read::entry, ledger_storage::{corrupt, entry_key, fresh, put_once, put_unit, stored_positions},
    retirement::{self, window::following}, settled::Settled,
};
use kept::{LEAST_KEPT, LONGEST_LINE, SLOT_BYTES, Slot, Step, Waiting, call, may_leave, most_kept, price, room, stand, step};
use pages::{Answer, Said, answer, asks_for, dealt, filter_of, gather, is_in, page_with, pages_for};
pub(crate) use relied::{Relied, Uncounted, relied_on};
use runs::{Cover, Span, cover, is_due, joined_from, reaches};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pages;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod kept;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod own;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod relied;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod runs;

const FILTER: &[u8] = format_tag::named(b"rtdb/closed-units-filter/v1\0");
const PAGE: &[u8] = format_tag::named(b"rtdb/closed-units-page/v1\0");

/// A checked page keeps the store's bytes alive for a lookup or a join.
struct ClosedUnitPage(Bytes);

impl ClosedUnitPage {
    fn decode(key: &ObjectKey, mut bytes: Bytes) -> Result<Self> {
        if !pages::complete_page(format_tag::body(PAGE, &bytes)) {
            return Err(corrupt(format!("{key} is no page of closed units")));
        }
        bytes::Buf::advance(&mut bytes, PAGE.len());
        Ok(Self(bytes))
    }
}

impl std::ops::Deref for ClosedUnitPage {
    type Target = [[u8; 32]];

    fn deref(&self) -> &Self::Target { self.0.as_chunks::<32>().0 }
}

/// The directory of the markers of `issuer`'s runs in `domain`.
pub(crate) fn markers(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/erase-ledger/closed"), issuer)?)
}

/// The directory of the pages and filters of `issuer`'s runs in `domain`, apart from the markers, so that their listing is short.
pub(crate) fn stored(domain: &str, issuer: Uuid) -> Result<ScopedObjectPath> {
    Ok(ScopedObjectPath::new(format!("data/{domain}/erase-ledger/closed-pages"), issuer)?)
}

/// A run as its marker names it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Run {
    span: Span,
    units: u64,
    /// The name of its pages and its filter.
    run: Uuid,
    /// Tells two markers of one run apart.
    marker: Uuid,
}

impl Run {
    fn name(&self) -> String {
        let Span { from, to, through } = self.span;
        format!("{from:016x}.{to:016x}.{through:016x}.{:016x}.{}.{}", self.units, self.run.simple(), self.marker.simple())
    }

    fn parse(directory: &ScopedObjectPath, key: &ObjectKey) -> Result<Self> {
        let read = |name: &str| {
            let mut parts = name.split('.');
            let mut number = || parse_u64_hex16(parts.next()?);
            let span = Span { from: number()?, to: number()?, through: number()? };
            let units = number()?;
            let (run, marker) = (parse_simple_uuid(parts.next()?)?, parse_simple_uuid(parts.next()?)?);
            parts.next().is_none().then_some(Run { span, units, run, marker })
        };
        directory.name(key.as_str()).and_then(read)
            .ok_or_else(|| corrupt(format!("Unexpected name of a run of closed units {}", key.as_str())))
    }

    fn filter(&self, domain: &str, issuer: Uuid) -> Result<ObjectKey> {
        Ok(stored(domain, issuer)?.object(format!("{}/filter", self.run.simple()))?)
    }

    fn page(&self, domain: &str, issuer: Uuid, page: u32) -> Result<ObjectKey> {
        Ok(stored(domain, issuer)?.object(format!("{}/{page:08x}", self.run.simple()))?)
    }

    async fn read_page(&self, store: &UnitStore, domain: &str, issuer: Uuid, page: u32) -> Result<ClosedUnitPage> {
        let key = self.page(domain, issuer, page)?;
        let bytes = store.read_object(&key, ObjectRead::Whole).await?;
        ClosedUnitPage::decode(&key, bytes)
    }

    async fn read_filter(&self, store: &UnitStore, domain: &str, issuer: Uuid) -> Result<PackedBits> {
        let key = self.filter(domain, issuer)?;
        let bytes = store.read_object(&key, ObjectRead::Whole).await?;
        format_tag::body(FILTER, &bytes).and_then(|body| read_filter(body).ok())
            .ok_or_else(|| corrupt(format!("{key} is no filter of closed units")))
    }
}

/// The complete listing is needed only to find another marker of a run for recovery.
struct ListedRuns {
    /// Every marker, a repeated one too.
    named: Vec<Run>,
    selected: Standing,
}

impl ListedRuns {
    fn entries(&self) -> u64 { self.selected.entries() }
}

/// Only the selected cover lives as long as a reader.
struct Standing {
    /// The runs that answer, in the order of their entries.
    chosen: Vec<Run>,
    /// The last entry that they hold.
    reached: Option<Settled>,
}

impl Standing {
    fn entries(&self) -> u64 { self.reached.map_or(0, |reached| reached.entries) }
}

/// The refusal of runs that end at `entries`, before an entry whose units only they know.
fn short(issuer: Uuid, entries: u64) -> Anomaly {
    Anomaly::from_code(crate::errors::CLOSED_UNITS_SHORT, format!(
        "The runs of closed units of {issuer} end at entry {entries}, and the units of a later one are looked for there"))
}

/// The runs that stand. No marker is opened, so one whose writer stopped before it published its key counts too: its run was
/// complete.
async fn listed(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<ListedRuns> {
    let directory = markers(domain, issuer)?;
    let objects = store.list(Some(directory.key())).await?;
    let mut named = Vec::with_capacity(objects.len());
    for object in objects { named.push(Run::parse(&directory, &object.key)?); }
    let spans: Vec<Span> = named.iter().map(|run| run.span).collect();
    let Cover { runs, entries } = cover(&spans);
    let chosen: Vec<Run> = runs.into_iter().filter_map(|at| named.get(at).copied()).collect();
    let reached = chosen.last().map(|last| Settled { through: last.span.through, entries });
    Ok(ListedRuns { named, selected: Standing { chosen, reached } })
}

/// Whether a marker names a run of `issuer`. A run holds settled entries, so its ledger had a mark over them.
pub(crate) async fn is_named(store: &UnitStore, domain: &str, issuer: Uuid) -> Result<bool> {
    Ok(!store.list(Some(markers(domain, issuer)?.key())).await?.is_empty())
}

/// The runs that stand, where they hold each of the first `through` entries, and [`crate::errors::CLOSED_UNITS_SHORT`] where they
/// end before.
async fn standing(store: &UnitStore, domain: &str, issuer: Uuid, through: u64) -> Result<ListedRuns> {
    let standing = listed(store, domain, issuer).await?;
    if !reaches(standing.entries(), through) { return Err(short(issuer, standing.entries())); }
    Ok(standing)
}

/// The closed units of one ledger through the last entry that its runs hold.
pub struct ClosedUnits {
    store: UnitStore,
    domain: String,
    issuer: Uuid,
    standing: Standing,
    filters: Vec<Arc<PackedBits>>,
}

impl ClosedUnits {
    /// Reads the markers and the filter of each run that counts. Refuses where a filter cannot be read, or where the runs end
    /// before an entry that the caller relies on. The caller takes `relied` first
    /// ([`relied_on`]), so each run that held a retired entry stands by then. The filters of `known` are not read again.
    async fn open(store: &UnitStore, domain: &str, issuer: Uuid, relied: Relied, known: Option<&Self>) -> Result<Self> {
        let standing = listed(store, domain, issuer).await?;
        if !relied.is_held(DatabaseId(*issuer.as_bytes()), standing.entries()) { return Err(short(issuer, standing.entries())); }
        Self::over(store, domain, issuer, standing, known).await.map(|(closed, _)| closed)
    }

    async fn over(
        store: &UnitStore, domain: &str, issuer: Uuid, listed: ListedRuns, known: Option<&Self>,
    ) -> Result<(Self, Vec<Run>)> {
        let ListedRuns { named, selected: standing } = listed;
        let known = known.map_or_else(BTreeMap::new, Self::filters_by_run);
        let mut filters = Vec::with_capacity(standing.chosen.len());
        for run in &standing.chosen {
            filters.push(match known.get(&run.run) {
                Some(&filter) => Arc::clone(filter),
                None => Arc::new(run.read_filter(store, domain, issuer).await?),
            });
        }
        Ok((Self { store: store.clone(), domain: domain.to_owned(), issuer, standing, filters }, named))
    }

    /// No object of a run ever changes. Reuse the first filter for each run across a refresh.
    fn filters_by_run(&self) -> BTreeMap<Uuid, &Arc<PackedBits>> {
        let mut known = BTreeMap::new();
        for (run, filter) in self.standing.chosen.iter().zip(&self.filters) {
            let first = runs::first_filter(known.get(&run.run).copied(), filter);
            known.insert(run.run, first);
        }
        known
    }

    /// Whether an erase through the last entry of these runs closed `unit`, for a reader that relies on `relied`. An entry that was
    /// retired since they were opened may lie behind them. Then the answer is [`crate::errors::CLOSED_UNITS_SHORT`], and the caller
    /// opens again. Another error says that a page could not be read and that no other one holds the unit: nobody knows, and the
    /// caller refuses.
    async fn is_closed(&self, relied: Relied, unit: &[u8; 32]) -> Result<bool> {
        if !relied.is_held(DatabaseId(*self.issuer.as_bytes()), self.standing.entries()) {
            return Err(short(self.issuer, self.standing.entries()));
        }
        self.holds(unit).await
    }

    /// What one of the runs says of `unit`, and why where its page could not be read.
    async fn read_run(&self, run: &Run, marks: &PackedBits, unit: &[u8; 32]) -> (Said, Option<Anomaly>) {
        if !asks_for(marks, unit) { return (Said::NotAdmitted, None); }
        match run.read_page(&self.store, &self.domain, self.issuer, page_with(unit, pages_for(run.units))).await {
            Ok(page) => (Said::Read(is_in(&page, unit)), None),
            Err(error) => (Said::Unread, Some(error)),
        }
    }

    async fn holds(&self, unit: &[u8; 32]) -> Result<bool> {
        let (mut said, mut unread) = (Vec::with_capacity(self.filters.len()), None);
        for (run, marks) in self.standing.chosen.iter().zip(&self.filters) {
            let (answer, refused) = self.read_run(run, marks, unit).await;
            said.push(answer);
            unread = refused.or(unread);
        }
        match answer(&said) {
            Answer::Closed => Ok(true),
            Answer::Open => Ok(false),
            Answer::NotKnown => Err(unread_page(unread)),
        }
    }
}

/// The refusal of a question that a page would have answered.
fn unread_page(refused: Option<Anomaly>) -> Anomaly {
    match refused {
        Some(error) => error,
        None => corrupt("A page of closed units was not read"),
    }
}

/// Takes the slots that may leave out of `slots`.
fn release(slots: &mut BTreeMap<[u8; 32], Slot>, now: u64) { slots.retain(|_, slot| !may_leave(*slot, now)); }

/// What was asked of some runs, by unit, and the units that wait for a place.
struct Place {
    slots: BTreeMap<[u8; 32], Slot>,
    line: Vec<Waiting>,
    /// The pages that are being read, by unit. Each entry ends with the last one who waits for it.
    reads: BTreeMap<[u8; 32], Arc<OnceCell<Option<bool>>>>,
    /// How many slots there are at most ([`most_kept`]).
    most: usize,
    /// Pays for the slots beyond the least ([`price`]). A reader whose memory nobody counts has none, and only the least slots.
    charge: Option<Arc<MemoryReservation>>,
}

impl Place {
    /// How many slots are free for those in the line. Slots that may leave go first, and only then more memory is asked for. A node
    /// that has none left keeps the line waiting.
    fn room(&mut self, now: u64) -> usize {
        let wanted = self.slots.len().saturating_add(self.line.len());
        if wanted > self.paid_for(0) { release(&mut self.slots, now); }
        let wanted = self.slots.len().saturating_add(self.line.len()).min(self.most);
        let paid = self.pay(wanted);
        room(self.slots.len(), self.most, paid)
    }

    /// How many slots there can be with the memory for `places`.
    fn paid_for(&mut self, places: usize) -> usize {
        let paid = self.pay(places);
        room(0, self.most, paid)
    }

    /// Asks for the memory of `places`, and answers how much is held.
    fn pay(&mut self, places: usize) -> usize {
        self.charge.as_mut().and_then(Arc::get_mut).map_or(0, |charge| {
            charge.cover(price(places)).ok();
            charge.bytes()
        })
    }
}

struct Answers(Mutex<Place>);

impl Answers {
    fn charged_to(memory: Option<&Arc<MemoryBudget>>) -> Self {
        Self(Mutex::new(Place {
            slots: BTreeMap::new(), line: Vec::new(), reads: BTreeMap::new(), most: most_kept(memory.map_or(0, |memory| memory.limit_bytes())),
            charge: memory.and_then(|memory| memory.try_reserve(0)),
        }))
    }

    fn place(&self) -> MutexGuard<'_, Place> { self.0.lock().unwrap_or_else(PoisonError::into_inner) }

    /// Answers a question about `unit`, or enters it in the line. Then it gives the free slots to the first of those who wait, and
    /// tells the caller to fetch them all. Of all who ask for a unit, one is told.
    fn ask(&self, unit: &[u8; 32], now: u64) -> (Option<bool>, Vec<[u8; 32]>) {
        let mut place = self.place();
        match step(place.slots.get(unit).copied(), now) {
            Step::Say(closed) => return (Some(closed), Vec::new()),
            Step::Wait => return (None, Vec::new()),
            Step::Stand => {}
        }
        place.slots.remove(unit);
        // A full line does not take the unit. Those in it go on all the same.
        stand(&mut place.line, unit, now);
        let room = place.room(now);
        let called = call(&mut place.line, room, now);
        for one in &called { place.slots.insert(one.unit, Slot::Fetching { since: now }); }
        drop(place);
        (None, called.into_iter().map(|one| one.unit).collect())
    }

    /// Keeps what a fetch found. One that found nothing leaves the slot free, so that the unit is fetched again. A fetch whose slot
    /// was given away meanwhile keeps nothing.
    fn found(&self, unit: [u8; 32], closed: Option<bool>, now: u64) {
        let mut place = self.place();
        if !matches!(place.slots.get(&unit), Some(Slot::Fetching { .. })) { return; }
        match closed {
            Some(closed) => { place.slots.insert(unit, Slot::Known { closed, read: now }); }
            None => { place.slots.remove(&unit); }
        }
    }

    /// The answer about `unit`, where a slot keeps one.
    fn kept(&self, unit: &[u8; 32]) -> Option<bool> {
        match self.place().slots.get(unit) {
            Some(Slot::Known { closed, .. }) => Some(*closed),
            _ => None,
        }
    }

    /// Joins those who read the page of `unit` now.
    fn join(self: &Arc<Self>, unit: [u8; 32]) -> Joined {
        let page = Arc::clone(self.place().reads.entry(unit).or_default());
        Joined { answers: Arc::clone(self), unit, page }
    }

    /// Gives back the memory of the slots that may leave.
    fn give_back(&self, now: u64) {
        let mut place = self.place();
        let Place { slots, charge, .. } = &mut *place;
        let Some(charge) = charge.as_mut().and_then(Arc::get_mut) else { return };
        if charge.bytes() == 0 { return; }
        release(slots, now);
        charge.settle_to(price(slots.len())).ok();
    }
}

/// One who reads the page of a unit together with others.
struct Joined {
    answers: Arc<Answers>,
    unit: [u8; 32],
    page: Arc<OnceCell<Option<bool>>>,
}

impl Drop for Joined {
    fn drop(&mut self) {
        let mut place = self.answers.place();
        // Each reader gives its page back under the lock, so of two who stop at once the second one sees that it is the last.
        drop(std::mem::take(&mut self.page));
        if place.reads.get(&self.unit).is_some_and(|page| Arc::strong_count(page) == 1) { place.reads.remove(&self.unit); }
    }
}

/// A fetch beside a turn. It always reports, also where its task is dropped before it ran to its end, as the tasks of a runtime that
/// has ended are. Then the slot is free at once, and the next question starts another fetch.
struct Fetch {
    answers: Arc<Answers>,
    clock: Arc<dyn KeyLeaseTime>,
    unit: [u8; 32],
    found: Option<bool>,
}

impl Drop for Fetch {
    fn drop(&mut self) { self.answers.found(self.unit, self.found, millis(self.clock.as_ref())); }
}

/// The runs of a ledger and the count of the reading that opened them, as one value. So nobody asks them with another count.
/// The answers belong to these runs. A later reading that finds the same runs goes on with them.
pub(crate) struct OpenRuns {
    closed: Arc<ClosedUnits>,
    relied: Relied,
    answers: Arc<Answers>,
    clock: Arc<dyn KeyLeaseTime>,
    /// Shared across refreshes that keep these answers. Tasks hold the answers but never this group.
    fetches: Arc<PageReads>,
}

impl OpenRuns {
    /// Opens the runs of `issuer` for the reading that counted `relied`. `known` are those of the reading before.
    /// `memory` pays for the answers.
    pub(crate) async fn open(
        store: &UnitStore, domain: &str, issuer: Uuid, relied: Relied, known: Option<&Self>, clock: Arc<dyn KeyLeaseTime>,
        memory: Option<&Arc<MemoryBudget>>,
    ) -> Result<Self> {
        let closed = ClosedUnits::open(store, domain, issuer, relied, known.map(|known| known.closed.as_ref())).await?;
        let same = known.filter(|known| known.closed.standing.chosen.iter().map(|run| run.run).eq(closed.standing.chosen.iter().map(|run| run.run)));
        let answers = same.map_or_else(|| Arc::new(Answers::charged_to(memory)), |known| Arc::clone(&known.answers));
        let fetches = same.map_or_else(|| Arc::new(store.page_reads()), |known| Arc::clone(&known.fetches));
        Ok(Self { closed: Arc::new(closed), relied, answers, clock, fetches })
    }

    /// The memory of the filters, of the least slots and of the line. The slots beyond the least pay for themselves.
    pub(crate) fn bytes(&self) -> usize {
        let filters: usize = self.closed.filters.iter().map(|filter| filter.len().div_ceil(8)).sum();
        filters + LEAST_KEPT * SLOT_BYTES + LONGEST_LINE * size_of::<Waiting>()
    }

    /// Gives back the memory of the answers that were kept long enough.
    pub(crate) fn give_back(&self) { self.answers.give_back(millis(self.clock.as_ref())); }

    /// Reads the page of `unit` beside the caller and keeps the answer.
    fn fetch(&self, unit: [u8; 32]) {
        let (closed, relied) = (Arc::clone(&self.closed), self.relied);
        let mut fetch = Fetch { answers: Arc::clone(&self.answers), clock: Arc::clone(&self.clock), unit, found: None };
        self.fetches.start(async move {
            fetch.found = read_once(&closed, relied, &fetch.answers, unit).await;
        });
    }
}

/// Reads the page of `unit`, or waits for the one who reads it. Where that one stops, the next one reads.
async fn read_once(closed: &ClosedUnits, relied: Relied, answers: &Arc<Answers>, unit: [u8; 32]) -> Option<bool> {
    let joined = answers.join(unit);
    *joined.page.get_or_init(|| async {
        closed.is_closed(relied, &unit).await
            .inspect_err(|error| tracing::warn!(issuer = %closed.issuer, code = error.code.name, "A page of closed units could not be read. The writes that need it are refused until it can"))
            .ok()
    }).await
}

fn millis(clock: &dyn KeyLeaseTime) -> u64 { u64::try_from(clock.now().as_millis()).unwrap_or(u64::MAX) }

impl fmt::Debug for OpenRuns {
    fn fmt(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result {
        to.debug_struct("OpenRuns").field("reached", &self.closed.standing.reached).field("relied", &self.relied).finish_non_exhaustive()
    }
}

impl RunsOfUnits for OpenRuns {
    fn through(&self) -> u64 { self.closed.standing.reached.map_or(0, |reached| reached.through) }

    fn admits(&self, unit: &[u8; 32]) -> bool { self.closed.filters.iter().any(|filter| asks_for(filter, unit)) }

    fn ask(&self, unit: &[u8; 32]) -> Option<bool> {
        let (said, called) = self.answers.ask(unit, millis(self.clock.as_ref()));
        for unit in called { self.fetch(unit); }
        said
    }

    fn issuer(&self) -> [u8; 16] { *self.closed.issuer.as_bytes() }

    fn kept(&self, unit: &[u8; 32]) -> Option<bool> { self.answers.kept(unit) }

    fn read(&self, unit: [u8; 32]) -> ReadingPage<'_> { Box::pin(read_once(&self.closed, self.relied, &self.answers, unit)) }
}

/// The runs that stand, the last entry that they hold, and the units of the settled entries behind it.
type DueUnits = (Standing, u64, Vec<[u8; 32]>);

/// One try of [`collect_due_units`] over the first `retired` entries. It goes on only where another pass overtook this one.
async fn collect_once(
    store: &UnitStore, domain: &str, issuer: Uuid, retired: u64, settled: Settled, awaited: bool,
) -> Result<ControlFlow<Option<DueUnits>>> {
    let standing = standing(store, domain, issuer, retired).await?;
    drop(standing.named);
    let standing = standing.selected;
    let held = standing.entries();
    if !is_due(held, settled.entries, awaited) { return Ok(ControlFlow::Break(None)); }
    match units_between(store, domain, issuer, standing.reached, settled).await {
        Ok(units) => Ok(ControlFlow::Break(Some((standing, held, units)))),
        // Another pass may have written these entries into a run and retired them since. Then the runs go on further.
        Err(missing) => {
            let entries = self::standing(store, domain, issuer, retired).await?.entries();
            if runs::retry_was_overtaken(entries, held) { Ok(ControlFlow::Continue(())) } else { Err(missing) }
        }
    }
}

async fn collect_due_units(
    store: &UnitStore, domain: &str, issuer: Uuid, settled: Settled, awaited: bool,
) -> Result<Option<DueUnits>> {
    // The units of a retired entry are in the runs only. A lost head needs no other check here: the entries that it counted are
    // missing below, and that is refused.
    let retired = retirement::entries(retirement::frontier(store, domain, issuer).await?);
    loop {
        if let ControlFlow::Break(due) = collect_once(store, domain, issuer, retired, settled, awaited).await? { return Ok(due); }
    }
}

/// Gathers every page of the `joined` runs.
async fn gather_joined(store: &UnitStore, domain: &str, issuer: Uuid, joined: &[Run], units: &mut Vec<[u8; 32]>) -> Result<()> {
    // joined_from caps the sum of these marker counts at MOST_UNITS.
    // The pages themselves still supply every digest, including repeats.
    units.reserve_exact(joined.iter().map(|run| run.units as usize).sum());
    for run in joined {
        for page in 0..pages_for(run.units) { gather(units, &run.read_page(store, domain, issuer, page).await?); }
    }
    Ok(())
}

/// Writes the filter and the pages of `run`, and answers their names.
async fn write_run(marking: &UnitStore, domain: &str, issuer: Uuid, run: &Run, units: &[[u8; 32]]) -> Result<Vec<ObjectKey>> {
    let filter = run.filter(domain, issuer)?;
    put_unit(marking, filter.clone(), Bytes::from([FILTER, &write_filter(&filter_of(units))].concat())).await?;
    let mut names = vec![filter];
    for (page, units) in (0..).zip(dealt(units, pages_for(run.units))) {
        let key = run.page(domain, issuer, page)?;
        put_unit(marking, key.clone(), Bytes::from([PAGE, units.as_flattened()].concat())).await?;
        names.push(key);
    }
    Ok(names)
}

/// Writes the units of the entries that `settled` counts and no run holds yet, once enough of them stand there or an entry
/// waits to leave the ledger (`awaited`). `marking` writes under the keyring `marks` of the issuer's family.
pub async fn close(
    store: &UnitStore, marks: &PublicationKeys, marking: &UnitStore, domain: &str, issuer: Uuid, settled: Settled, awaited: bool,
) -> Result<()> {
    let Some((Standing { chosen, .. }, held, mut units)) = collect_due_units(store, domain, issuer, settled, awaited).await? else {
        return Ok(());
    };
    // Nothing is written while the recovery region does not take what the ledger holds: each try would leave another run without
    // a marker.
    store.publish_erase_closure([entry_key(domain, issuer, settled.through)?]).await?;
    let sizes: Vec<u64> = chosen.iter().map(|run| run.units).collect();
    let joined: Vec<Run> = chosen.into_iter().skip(joined_from(&sizes, units.len() as u64)).collect();
    gather_joined(store, domain, issuer, &joined, &mut units).await?;
    // No entry lies between the joined runs, so the new one holds each entry from the first of them on.
    let from = joined.first().map_or(held + 1, |first| first.span.from);
    let run = Run {
        span: Span { from, to: settled.entries, through: settled.through }, units: units.len() as u64, run: fresh(marking.keys().entropy().as_ref())?, marker: fresh(marking.keys().entropy().as_ref())?,
    };
    let names = write_run(marking, domain, issuer, &run, &units).await?;
    marks.publish().await?;
    store.publish_erase_closure(names).await?;
    name_run(store, marks, marking, domain, issuer, run).await
}

/// Writes the marker of a complete `run`. From then on the run counts.
async fn name_run(store: &UnitStore, marks: &PublicationKeys, marking: &UnitStore, domain: &str, issuer: Uuid, run: Run) -> Result<()> {
    let marker = markers(domain, issuer)?.object(run.name())?;
    put_once(marking, &marker).await?;
    marks.publish().await?;
    Ok(store.publish_erase_closure([marker]).await?)
}

/// The positions of the entries behind `reached` through `settled`.
async fn unheld_positions(store: &UnitStore, domain: &str, issuer: Uuid, reached: Option<Settled>, settled: Settled) -> Result<Vec<u64>> {
    let reached = reached.map(|reached| reached.through);
    let mut positions = stored_positions(store, domain, issuer).await?;
    positions.retain(|&position| runs::is_unheld(position, reached, settled.through));
    Ok(positions)
}

/// The units of the entries behind `reached` through `settled`, read from the ledger. Refuses where one of them is missing.
async fn units_between(store: &UnitStore, domain: &str, issuer: Uuid, reached: Option<Settled>, settled: Settled) -> Result<Vec<[u8; 32]>> {
    let mut last = reached.map(|reached| (reached.through, reached.entries));
    let mut units = Vec::new();
    for position in unheld_positions(store, domain, issuer, reached, settled).await? {
        let entry = entry(store, domain, issuer, position).await?;
        let Some((_, number)) = following(last, position, entry.number) else {
            return Err(corrupt(format!("The ledger of {issuer} lacks a settled entry before {position}")));
        };
        gather(&mut units, &entry.units);
        last = Some((position, number));
    }
    if last != Some((settled.through, settled.entries)) {
        return Err(corrupt(format!("The ledger of {issuer} lacks its settled entry at {}", settled.through)));
    }
    Ok(units)
}

/// Keep every alternative for a chosen run in listing order, including ones whose key might not open.
fn chosen_markers(chosen: &[Run], named: Vec<Run>) -> BTreeMap<Uuid, Vec<Run>> {
    let mut markers = BTreeMap::new();
    for run in chosen { markers.entry(run.run).or_insert_with(|| Vec::with_capacity(1)); }
    for marker in named {
        if let Some(alternatives) = markers.get_mut(&marker.run) { runs::append_marker(alternatives, marker); }
    }
    markers
}

/// Puts a marker of `run` that opens, one of `named` or a new one, into the recovery region.
async fn keep_marker(
    store: &UnitStore, marks: &PublicationKeys, marking: &UnitStore, domain: &str, issuer: Uuid, named: &[Run], run: &Run,
) -> Result<()> {
    match opened_marker(store, domain, issuer, named, run.run).await? {
        Some(marker) => Ok(store.publish_erase_closure([marker]).await?),
        None => name_run(store, marks, marking, domain, issuer, Run { marker: fresh(marking.keys().entropy().as_ref())?, ..*run }).await,
    }
}

/// Refuses unless `entry`, which closed `units`, may leave the ledger: the runs hold it, each of its units is found there, and
/// the markers of the runs are in the recovery region with their pages.
pub async fn outlives(
    store: &UnitStore, marks: &PublicationKeys, marking: &UnitStore, domain: &str, issuer: Uuid, entry: Settled, units: &[[u8; 32]],
) -> Result<()> {
    let closed = ClosedUnits::over(store, domain, issuer, standing(store, domain, issuer, entry.entries).await?, None).await?;
    let (closed, named) = closed;
    let markers = chosen_markers(&closed.standing.chosen, named);
    for run in &closed.standing.chosen {
        let alternatives = markers.get(&run.run).ok_or_else(|| corrupt("A chosen run lacks its marker list"))?;
        keep_marker(store, marks, marking, domain, issuer, alternatives, run).await?;
    }
    drop(markers);
    for unit in units {
        if !closed.holds(unit).await? {
            return Err(corrupt(format!("The runs of {issuer} lack a unit that its erase at {} closed", entry.through)));
        }
    }
    Ok(())
}

/// Whether `marker` opens. One whose key was never published or is gone opens for nobody.
async fn opens(store: &UnitStore, marker: &ObjectKey) -> Result<bool> {
    match store.read_object(marker, ObjectRead::Fresh).await {
        Ok(_) => return Ok(true),
        Err(BlobError::UnitKeyMissing { .. } | BlobError::KeyPunctured { .. }) => {}
        Err(error) => return Err(error.into()),
    }
    Ok(false)
}

/// A marker of `run` among `named` that opens. The writer of a marker may have stopped before it published the key, and then
/// nobody opens or ships that one any more. A marker that could not be read for another reason is an error, not a lost one.
async fn opened_marker(store: &UnitStore, domain: &str, issuer: Uuid, named: &[Run], run: Uuid) -> Result<Option<ObjectKey>> {
    let directory = markers(domain, issuer)?;
    for named in named.iter().filter(|named| named.run == run) {
        let marker = directory.object(named.name())?;
        if opens(store, &marker).await? { return Ok(Some(marker)); }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    const DOMAIN: &str = "test";
    const ISSUER: Uuid = Uuid::from_u128(1);

    fn unit(number: u8) -> [u8; 32] { [number; 32] }

    #[test]
    fn a_checked_page_borrows_complete_units_from_the_original_buffer() {
        let key = stored(DOMAIN, ISSUER).unwrap().object("page").unwrap();
        let units = [unit(1), unit(2), unit(1)];
        let bytes = Bytes::from([PAGE, units.as_flattened()].concat());
        let body = bytes.as_ptr().wrapping_add(PAGE.len());
        let page = ClosedUnitPage::decode(&key, bytes).unwrap();
        assert_eq!(page.as_flattened().as_ptr(), body);
        assert_eq!(&*page, &units);
        assert!(is_in(&page, &unit(2)));
        assert!(!is_in(&page, &unit(3)));
        let mut joined = vec![unit(0)];
        gather(&mut joined, &page);
        assert_eq!(joined, [unit(0), unit(1), unit(2), unit(1)]);
        assert!(ClosedUnitPage::decode(&key, Bytes::from_static(PAGE)).unwrap().is_empty());
        assert!(ClosedUnitPage::decode(&key, Bytes::from([PAGE, &[7]].concat())).is_err());
        assert!(ClosedUnitPage::decode(&key, Bytes::from([PAGE, units.as_flattened(), &[7; 31]].concat())).is_err());
        assert!(ClosedUnitPage::decode(&key, Bytes::from([FILTER, units.as_flattened()].concat())).is_err());
    }

    struct Ledger {
        store: Arc<UnitStore>,
        marks: Arc<PublicationKeys>,
        marking: Arc<UnitStore>,
    }

    impl Ledger {
        /// A ledger whose entry `n` stands at position `10 * n` and closed the unit `n`.
        async fn of(entries: std::ops::RangeInclusive<u8>) -> Self { Self::over(rtdb_unit_store::memory::units(), entries).await }

        async fn over(store: UnitStore, entries: std::ops::RangeInclusive<u8>) -> Self {
            let store = Arc::new(store);
            let marks = Arc::new(PublicationKeys::new(Arc::clone(store.keys()), rtdb_keys::names::LineageId(*ISSUER.as_bytes())));
            let marking = store.sealing(Arc::clone(&marks), rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&store), ISSUER, 0));
            let ledger = Self { store, marks, marking };
            for number in entries { ledger.enter(number).await; }
            ledger
        }

        async fn enter(&self, number: u8) {
            crate::erase_ledger::enter_units(&self.marking, DOMAIN, ISSUER, 10 * u64::from(number), number.into(), &[unit(number)]).await.unwrap();
            self.marks.publish().await.unwrap();
        }

        async fn close(&self, entries: u8, awaited: bool) -> Result<()> {
            let settled = Settled { through: 10 * u64::from(entries), entries: entries.into() };
            close(&self.store, &self.marks, &self.marking, DOMAIN, ISSUER, settled, awaited).await
        }

        /// The runs as they stand, for a caller that relies on none of their entries.
        async fn opened(&self) -> ClosedUnits {
            let listed = listed(&self.store, DOMAIN, ISSUER).await.unwrap();
            ClosedUnits::over(&self.store, DOMAIN, ISSUER, listed, None).await.unwrap().0
        }

        async fn marker_count(&self) -> usize { listed(&self.store, DOMAIN, ISSUER).await.unwrap().named.len() }

        async fn outlives(&self, entry: u8) -> Result<()> {
            let units = [unit(entry)];
            let entry = Settled { through: 10 * u64::from(entry), entries: entry.into() };
            outlives(&self.store, &self.marks, &self.marking, DOMAIN, ISSUER, entry, &units).await
        }
    }

    #[test]
    fn a_join_appends_each_chosen_run_after_the_new_units_in_marker_order() {
        crate::run(async {
            let ledger = Ledger::of(1..=3).await;
            ledger.close(2, true).await.unwrap();
            ledger.close(3, true).await.unwrap();
            let standing = listed(&ledger.store, DOMAIN, ISSUER).await.unwrap().selected;
            assert_eq!(standing.chosen.len(), 2);
            let mut units = vec![unit(1), unit(4), unit(4)];
            gather_joined(&ledger.store, DOMAIN, ISSUER, &standing.chosen, &mut units).await.unwrap();
            assert_eq!(units, [unit(1), unit(4), unit(4), unit(1), unit(2), unit(3)]);
        })
    }

    #[test]
    fn recovery_keeps_only_alternatives_of_selected_runs_in_the_order_listed() {
        let marker = |run: u128, marker: u128| Run {
            run: Uuid::from_u128(run), marker: Uuid::from_u128(marker),
            span: Span { from: 1, to: 2, through: 20 }, units: 2,
        };
        let named = vec![marker(4, 9), marker(1, 3), marker(2, 1), marker(4, 5), marker(1, 7), marker(4, 9)];
        let selected = [marker(1, 3), marker(4, 5)];
        let alternatives = chosen_markers(&selected, named);
        assert_eq!(alternatives.len(), 2);
        assert_eq!(alternatives[&selected[0].run], [marker(1, 3), marker(1, 7)]);
        assert_eq!(alternatives[&selected[1].run], [marker(4, 9), marker(4, 5), marker(4, 9)]);
    }

    #[test]
    fn a_repeated_run_reuses_its_first_filter() {
        crate::run(async {
            let ledger = Ledger::of(1..=1).await;
            ledger.close(1, true).await.unwrap();
            let mut closed = ledger.opened().await;
            closed.standing.chosen.push(closed.standing.chosen[0]);
            closed.filters.push(Arc::new(filter_of(&[unit(1)])));
            let known = closed.filters_by_run();
            assert_eq!(known.len(), 1);
            assert!(Arc::ptr_eq(known[&closed.standing.chosen[0].run], &closed.filters[0]));
        })
    }

    #[test]
    fn refreshing_reuses_the_filters_of_surviving_runs_and_replaces_the_joined_suffix() {
        crate::run(async {
            let ledger = Ledger::of(1..=6).await;
            ledger.close(4, true).await.unwrap();
            ledger.close(5, true).await.unwrap();
            let before = ledger.opened().await;
            assert_eq!(before.filters.len(), 2);
            ledger.close(6, true).await.unwrap();
            let relied = relied_on(DatabaseId(*ISSUER.as_bytes()), &[10, 20, 30, 40, 50, 60], Some(60), 6, None).unwrap();
            let refreshed = ClosedUnits::open(&ledger.store, DOMAIN, ISSUER, relied, Some(&before)).await.unwrap();
            assert_eq!(ledger.marker_count().await, 3);
            assert_eq!(refreshed.standing.chosen.len(), 2);
            assert!(Arc::ptr_eq(&before.filters[0], &refreshed.filters[0]));
            assert!(!Arc::ptr_eq(&before.filters[1], &refreshed.filters[1]));
            for number in 1..=6 { assert!(refreshed.holds(&unit(number)).await.unwrap()); }
            assert!(!refreshed.holds(&unit(7)).await.unwrap());
            ledger.outlives(6).await.unwrap();
        })
    }

    /// Unrun.
    #[test]
    fn a_unit_of_a_settled_entry_is_closed_for_ever_and_no_other_unit_is() {
        crate::run(async {
            let ledger = Ledger::of(1..=5).await;
            ledger.close(2, false).await.unwrap();
            assert!(ledger.opened().await.standing.reached.is_none(), "two entries are too few for a run that nobody waits for");
            for entries in [2, 2, 3] { ledger.close(entries, true).await.unwrap(); }
            let closed = ledger.opened().await;
            assert_eq!((ledger.marker_count().await, closed.standing.chosen.len()), (2, 2), "a repeat writes nothing");
            assert_eq!(closed.standing.reached, Some(Settled { through: 30, entries: 3 }));
            for number in 1..=3 { assert!(closed.holds(&unit(number)).await.unwrap(), "{number}"); }
            for number in [4, 5, 9] { assert!(!closed.holds(&unit(number)).await.unwrap(), "{number} is not settled or not closed"); }
            ledger.close(4, true).await.unwrap();
            let closed = ledger.opened().await;
            assert_eq!(closed.standing.chosen.len(), 1, "both runs are joined with the new unit");
            for number in 1..=4 { assert!(closed.holds(&unit(number)).await.unwrap(), "{number}"); }
            ledger.outlives(4).await.unwrap();
            assert_eq!(ledger.outlives(5).await.unwrap_err().code, crate::errors::CLOSED_UNITS_SHORT);
        })
    }

    /// A recovery region that takes every copy while it is there.
    #[derive(Clone, Default)]
    struct Region(Arc<std::sync::atomic::AtomicBool>);

    impl Region {
        fn is_away(&self, away: bool) { self.0.store(away, std::sync::atomic::Ordering::Relaxed); }

        fn answers(&self, key: &ObjectKey) -> rtdb_unit_contract::error::Result<()> {
            if self.0.load(std::sync::atomic::Ordering::Relaxed) {
                return Err(BlobError::Remote { key: key.to_string(), message: "The recovery region is away".into() });
            }
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl rtdb_unit_store::unit_store::RecoveryCopies for Region {
        fn bucket_name(&self) -> &str { "region" }
        async fn ship(&self, key: &ObjectKey, _: Bytes) -> rtdb_unit_contract::error::Result<()> { self.answers(key) }
        async fn read(&self, key: &ObjectKey) -> rtdb_unit_contract::error::Result<Option<Bytes>> { self.answers(key).map(|()| None) }
        async fn retire(&self, key: &ObjectKey) -> rtdb_unit_contract::error::Result<()> { self.answers(key) }
    }

    /// Unrun.
    #[test]
    fn no_try_writes_an_object_while_the_recovery_region_is_away() {
        crate::run(async {
            let region = Region::default();
            let ledger = Ledger::over(rtdb_unit_store::memory::units().with_recovery_history(region.clone()), 1..=2).await;
            let written = async || {
                let mut keys = Vec::new();
                for directory in [markers(DOMAIN, ISSUER).unwrap(), stored(DOMAIN, ISSUER).unwrap()] {
                    for object in ledger.store.list(Some(directory.key())).await.unwrap() { keys.push(object.key); }
                }
                keys
            };
            region.is_away(true);
            for _ in 0..3 { assert!(ledger.close(1, true).await.is_err()); }
            assert!(written().await.is_empty(), "each try would have left another run");
            region.is_away(false);
            ledger.close(1, true).await.unwrap();
            let first = written().await;
            assert_eq!(first.len(), 3, "a marker, a filter and a page");
            region.is_away(true);
            for _ in 0..3 { assert!(ledger.close(2, true).await.is_err() && ledger.outlives(1).await.is_err()); }
            assert_eq!(written().await, first);
            region.is_away(false);
            ledger.close(2, true).await.unwrap();
            ledger.outlives(2).await.unwrap();
        })
    }

    type Act = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

    /// A store where another pass acts just before the first read of `target`.
    struct Meanwhile {
        inner: Arc<dyn rtdb_blob::BlobStore>,
        target: ObjectKey,
        act: std::sync::Mutex<Option<Act>>,
    }

    #[async_trait::async_trait]
    impl rtdb_blob::BlobStore for Meanwhile {
        fn namespace(&self) -> &rtdb_blob::NamespaceId { self.inner.namespace() }

        async fn read(
            &self, key: &ObjectKey, range: Option<std::ops::Range<u64>>, ctx: &rtdb_blob::ReadContext,
        ) -> rtdb_unit_contract::error::Result<Bytes> {
            if key == &self.target {
                let act = self.act.lock().unwrap().take();
                if let Some(act) = act { act.await; }
            }
            self.inner.read(key, range, ctx).await
        }

        async fn head(&self, key: &ObjectKey, ctx: &rtdb_blob::ReadContext) -> rtdb_unit_contract::error::Result<rtdb_blob::BlobMeta> {
            self.inner.head(key, ctx).await
        }
        async fn get_tagged(
            &self, key: &ObjectKey, ctx: &rtdb_blob::ReadContext,
        ) -> rtdb_unit_contract::error::Result<Option<(Bytes, rtdb_blob::Tag)>> { self.inner.get_tagged(key, ctx).await }
        async fn list_page(
            &self, prefix: Option<&ObjectKey>, after: Option<&rtdb_blob::ListContinuation>, limit: usize, ctx: &rtdb_blob::ReadContext,
        ) -> rtdb_unit_contract::error::Result<rtdb_blob::ListPage> { self.inner.list_page(prefix, after, limit, ctx).await }
        async fn create(&self, _: &ObjectKey, _: Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::CreateOutcome> { unreachable!() }
        async fn replace(&self, _: &ObjectKey, _: &rtdb_blob::Tag, _: Bytes) -> rtdb_unit_contract::error::Result<rtdb_blob::ReplaceOutcome> {
            unreachable!()
        }
        async fn delete_tagged(&self, _: &ObjectKey, _: &rtdb_blob::Tag) -> rtdb_unit_contract::error::Result<rtdb_blob::DeleteOutcome> {
            unreachable!()
        }
        async fn stage(&self, _: &ObjectKey, _: rtdb_blob::StagePayload) -> rtdb_unit_contract::error::Result<rtdb_blob::UploadToken> {
            unreachable!()
        }
        async fn complete(&self, _: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::CreateOutcome> { unreachable!() }
        async fn abort(&self, _: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<rtdb_blob::AbortOutcome> { unreachable!() }
        async fn completed(&self, _: &rtdb_blob::UploadToken) -> rtdb_unit_contract::error::Result<Option<rtdb_blob::BlobMeta>> {
            unreachable!()
        }
        fn certifies_tagged_absence(&self) -> bool { true }
    }

    /// Unrun. The late pass listed the entries before the other one wrote its run, retired entry 1 and removed it.
    #[test]
    fn a_pass_that_was_overtaken_reports_no_missing_entry_and_writes_nothing() {
        crate::run(async {
            use crate::retirement::{Retirement, tests::plant};

            let memory = Arc::new(rtdb_unit_store::memory::MemoryUnits::new());
            let ledger = Arc::new(Ledger::over(memory.reader(|inner| inner), 1..=2).await);
            let first = entry_key(DOMAIN, ISSUER, 10).unwrap();
            let act: Act = Box::pin({
                let (memory, ledger, first) = (Arc::clone(&memory), Arc::clone(&ledger), first.clone());
                async move {
                    ledger.close(2, true).await.unwrap();
                    ledger.outlives(1).await.unwrap();
                    plant(&ledger.store, DOMAIN, ISSUER, None, Retirement { through: 10, floor: 11, digest: [0; 32], entries: 1 }).await;
                    memory.retire(&first).await.unwrap();
                }
            });
            let target = ObjectKey::new(rtdb_unit_contract::FamilySpace::Unit.prefix()).unwrap().join(&first).unwrap();
            let late = memory.reader(|inner| Arc::new(Meanwhile { inner, target, act: std::sync::Mutex::new(Some(act)) }));
            let settled = Settled { through: 20, entries: 2 };
            close(&late, &ledger.marks, &ledger.marking, DOMAIN, ISSUER, settled, true).await.unwrap();
            assert_eq!(retirement::entries(retirement::frontier(&ledger.store, DOMAIN, ISSUER).await.unwrap()), 1, "the other pass acted");
            assert!(crate::erase_ledger::stored_positions(&ledger.store, DOMAIN, ISSUER).await.unwrap() == [20]);
            let closed = ledger.opened().await;
            assert_eq!(ledger.marker_count().await, 1, "the late pass wrote no second run");
            for number in 1..=2 { assert!(closed.holds(&unit(number)).await.unwrap(), "{number}"); }
        })
    }

    /// Unrun. The filter and the page of a run stand, and its writer stopped before the marker.
    #[test]
    fn a_run_without_a_marker_does_not_count_and_is_written_again() {
        crate::run(async {
            let ledger = Ledger::of(1..=2).await;
            ledger.close(1, true).await.unwrap();
            let unnamed = Run { run: Uuid::from_u128(7), ..ledger.opened().await.standing.chosen[0] };
            put_unit(&ledger.marking, unnamed.page(DOMAIN, ISSUER, 0).unwrap(), Bytes::from([PAGE, &unit(2)].concat())).await.unwrap();
            assert!(!ledger.opened().await.holds(&unit(2)).await.unwrap() && ledger.outlives(2).await.is_err());
            ledger.close(2, true).await.unwrap();
            assert!(ledger.opened().await.holds(&unit(2)).await.unwrap() && ledger.outlives(2).await.is_ok());
        })
    }

    /// Unrun.
    #[test]
    fn a_page_that_is_not_there_refuses_and_a_missing_entry_stops_the_runs() {
        crate::run(async {
            let ledger = Ledger::of(1..=2).await;
            ledger.close(2, true).await.unwrap();
            // The marker of a run whose page was lost, over the same entries and one more.
            let lost = Run { span: Span { from: 1, to: 3, through: 30 }, run: Uuid::from_u128(7), ..ledger.opened().await.standing.chosen[0] };
            let filter = Bytes::from([FILTER, &write_filter(&filter_of(&[unit(1), unit(3)]))].concat());
            put_unit(&ledger.marking, lost.filter(DOMAIN, ISSUER).unwrap(), filter).await.unwrap();
            name_run(&ledger.store, &ledger.marks, &ledger.marking, DOMAIN, ISSUER, lost).await.unwrap();
            assert!(ledger.opened().await.holds(&unit(3)).await.is_err(), "a page that is not read is no answer");
            assert!(ledger.outlives(3).await.is_err());

            let gap = Ledger::of(1..=1).await;
            gap.enter(3).await;
            assert!(gap.close(3, true).await.is_err(), "entry 2 is missing");
            assert!(gap.opened().await.standing.reached.is_none());
        })
    }

    /// Unrun. The runs that hold entry 2 and entry 3 are written, and the marker of the first is lost.
    #[test]
    fn an_entry_behind_a_lost_marker_does_not_count_as_held() {
        crate::run(async {
            let ledger = Ledger::of(1..=3).await;
            ledger.close(1, true).await.unwrap();
            let first = ledger.opened().await.standing.chosen[0];
            let run = |entry: u64| Run { span: Span { from: entry, to: entry, through: 10 * entry }, run: Uuid::from_u128(entry.into()), ..first };
            let name = async |run: Run| name_run(&ledger.store, &ledger.marks, &ledger.marking, DOMAIN, ISSUER, run).await.unwrap();
            name(run(3)).await;
            for relied in [2, 3] {
                let refused = standing(&ledger.store, DOMAIN, ISSUER, relied).await.err().expect("the runs end at entry 1");
                assert_eq!(refused.code, crate::errors::CLOSED_UNITS_SHORT);
            }
            assert!(standing(&ledger.store, DOMAIN, ISSUER, 1).await.is_ok());
            name(run(2)).await;
            assert_eq!(standing(&ledger.store, DOMAIN, ISSUER, 3).await.unwrap().entries(), 3);
        })
    }

    /// Unrun. The entries 1 and 2 were retired and removed, so only the runs know their units. First the head of the retirement and
    /// the marker are lost together, then the marker alone. At last entry 3 is retired while the runs are open.
    #[test]
    fn no_unit_of_a_retired_entry_is_open_whatever_was_lost_with_it() {
        crate::run(async {
            use crate::{erase_ledger::MaskingMarks, masking_mark::MaskingMarkRegisters, retirement::{Retirement, tests::plant}};
            use rtdb_store::register::Db;

            let ledger = Ledger::of(3..=4).await;
            let registers = rtdb_store::register::RegisterStore::in_memory();
            let marks = MaskingMarks::new(registers.clone(), DOMAIN.into(), Arc::new(rtdb_keys::memory::ManualLeaseClock::default()));
            let register = MaskingMarkRegisters::new(&registers);
            register.open_masking_mark(DOMAIN, Db(ISSUER)).await.unwrap();
            for entry in 1..=4_u64 {
                let before = (entry > 1).then(|| 10 * (entry - 1));
                register.advance_masking_mark(DOMAIN, Db(ISSUER), 10 * entry, before, entry).await.unwrap();
            }
            let relied = async || -> Result<Relied> {
                let mark = marks.read(ISSUER).await?;
                let retired = crate::retirement::frontier(&ledger.store, DOMAIN, ISSUER).await?;
                let positions = crate::erase_ledger::listed(&ledger.store, DOMAIN, ISSUER).await?;
                marks.committed(&ledger.store, ISSUER, mark, retired, positions).await
                    .map(|(_, relied)| relied.expect("mark covers retired entries"))
            };
            assert_eq!(relied().await.unwrap_err().code, crate::errors::ERASE_LEDGER, "two entries are missing and no head counts them");

            let head = |entry: u64| Retirement { through: 10 * entry, floor: 10 * entry + 1, digest: [0; 32], entries: entry };
            plant(&ledger.store, DOMAIN, ISSUER, None, head(2)).await;
            let two = relied().await.unwrap();
            let refused = ClosedUnits::open(&ledger.store, DOMAIN, ISSUER, two, None).await.err().expect("no run stands");
            assert_eq!(refused.code, crate::errors::CLOSED_UNITS_SHORT);

            let units = [unit(1), unit(2)];
            let run = Run { span: Span { from: 1, to: 2, through: 20 }, units: 2, run: Uuid::from_u128(7), marker: Uuid::from_u128(8) };
            for (key, bytes) in [
                (run.filter(DOMAIN, ISSUER).unwrap(), [FILTER, &write_filter(&filter_of(&units))].concat()),
                (run.page(DOMAIN, ISSUER, 0).unwrap(), [PAGE, units.as_flattened()].concat()),
            ] { put_unit(&ledger.marking, key, Bytes::from(bytes)).await.unwrap(); }
            name_run(&ledger.store, &ledger.marks, &ledger.marking, DOMAIN, ISSUER, run).await.unwrap();
            let closed = ClosedUnits::open(&ledger.store, DOMAIN, ISSUER, two, None).await.unwrap();
            assert!(closed.is_closed(two, &unit(2)).await.unwrap() && !closed.is_closed(two, &unit(9)).await.unwrap());

            plant(&ledger.store, DOMAIN, ISSUER, Some(head(2)), head(3)).await;
            let three = relied().await.unwrap();
            let refused = closed.is_closed(three, &unit(3)).await.unwrap_err();
            assert_eq!(refused.code, crate::errors::CLOSED_UNITS_SHORT, "these runs were opened before entry 3 was retired");
        })
    }

    /// Unrun. The writer of the only marker stopped before it published the key.
    #[test]
    fn a_marker_that_does_not_open_is_replaced_once() {
        crate::run(async {
            let ledger = Ledger::of(1..=1).await;
            ledger.close(1, true).await.unwrap();
            let closed = ledger.opened().await.standing.chosen[0];
            let marks = Arc::new(PublicationKeys::new(Arc::clone(ledger.store.keys()), rtdb_keys::names::LineageId(*ISSUER.as_bytes())));
            let tag = rtdb_unit_store::publication::UploadTag::erase_job(Arc::clone(&ledger.store), ISSUER, 0);
            let unopened = Run { marker: Uuid::from_u128(9), ..closed };
            let marker = markers(DOMAIN, ISSUER).unwrap().object(unopened.name()).unwrap();
            put_once(&ledger.store.sealing(marks, tag), &marker).await.unwrap();
            let found = opened_marker(&ledger.store, DOMAIN, ISSUER, &[unopened], closed.run).await.unwrap();
            assert_eq!(found, None);
            for _ in 0..2 { ledger.outlives(1).await.unwrap(); }
            assert_eq!(ledger.marker_count().await, 2, "the marker that opens is enough");
        })
    }

    /// Unrun.
    #[test]
    fn a_marker_says_the_same_again() {
        let run = Run { span: Span { from: 1, to: 9, through: 70 }, units: 12, run: Uuid::from_u128(3), marker: Uuid::from_u128(4) };
        let directory = markers(DOMAIN, ISSUER).unwrap();
        assert_eq!(Run::parse(&directory, &directory.object(run.name()).unwrap()).unwrap(), run);
        assert!(Run::parse(&directory, &directory.object(format!("{}.0", run.name())).unwrap()).is_err());
    }

    fn numbered(number: usize) -> [u8; 32] {
        let mut unit = [0; 32];
        unit[..8].copy_from_slice(&number.to_be_bytes());
        unit
    }

    /// Unrun.
    #[test]
    fn one_question_fetches_and_whoever_waits_gets_the_next_place_in_turn() {
        use kept::KEPT_MILLIS;

        let answers = Answers::charged_to(None);
        assert_eq!(answers.ask(&unit(1), 5), (None, vec![unit(1)]));
        assert_eq!(answers.ask(&unit(1), 6), (None, vec![]));
        answers.found(unit(1), None, 7);
        assert_eq!(answers.ask(&unit(1), 8), (None, vec![unit(1)]), "a fetch that failed is not kept");
        answers.found(unit(1), Some(true), 9);
        assert_eq!(answers.ask(&unit(1), 9 + 2 * KEPT_MILLIS), (Some(true), vec![]), "nobody needs its slot");

        // Everybody else asks at once. Nothing goes before its time, and whoever came first goes first.
        for number in 1..LEAST_KEPT { assert_eq!(answers.ask(&numbered(number), 10), (None, vec![numbered(number)])); }
        for number in [2, 3, 2] { assert_eq!(answers.ask(&unit(number), 11), (None, vec![]), "it waits"); }
        assert_eq!(answers.ask(&unit(1), 12), (Some(true), vec![]));
        assert_eq!(answers.ask(&unit(3), 10 + KEPT_MILLIS), (None, vec![unit(2)]), "unit 1 was asked for a moment ago, and goes all the same");
        assert_eq!(answers.ask(&unit(2), 10 + KEPT_MILLIS), (None, vec![]), "its fetch runs");
        answers.found(unit(1), Some(false), 10 + KEPT_MILLIS);
        assert_eq!(answers.ask(&unit(1), 10 + KEPT_MILLIS), (None, vec![]), "a late fetch takes no slot, and unit 3 is ahead");
        assert_eq!(answers.ask(&unit(1), 11 + KEPT_MILLIS), (None, vec![unit(3), unit(1)]));
    }

    /// Unrun.
    #[test]
    fn the_answers_are_paid_for_and_a_node_without_memory_keeps_the_line_waiting() {
        let memory = MemoryBudget::new(8 << 30);
        let answers = Answers::charged_to(Some(&memory));
        let ask = |numbers: std::ops::Range<usize>, now| numbers.map(|number| answers.ask(&numbered(number), now).1.len()).sum::<usize>();
        assert_eq!((ask(0..LEAST_KEPT, 1), memory.used_bytes()), (LEAST_KEPT, 0));
        assert_eq!((ask(LEAST_KEPT..LEAST_KEPT + 10, 1), memory.used_bytes()), (10, 10 * SLOT_BYTES));

        let others = memory.reserve(memory.available_bytes()).unwrap();
        assert_eq!(ask(300..310, 1), 0);
        drop(others);
        assert_eq!(ask(300..301, 2), 10, "those who wait go on as soon as there is memory");

        answers.give_back(3);
        assert_eq!(memory.used_bytes(), 20 * SLOT_BYTES);
        answers.give_back(3 + kept::KEPT_MILLIS);
        assert_eq!(memory.used_bytes(), 0);
    }

    /// Unrun.
    #[test]
    fn a_repeat_finds_the_answer_that_the_first_question_had_fetched() {
        crate::run(async {
            let ledger = Ledger::of(1..=2).await;
            ledger.close(1, true).await.unwrap();
            let clock: Arc<dyn KeyLeaseTime> = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let open = async |known: Option<&OpenRuns>| {
                let relied = relied_on(DatabaseId(*ISSUER.as_bytes()), &[10, 20], Some(20), 2, None).ok().unwrap();
                OpenRuns::open(&ledger.store, DOMAIN, ISSUER, relied, known, Arc::clone(&clock), None).await.unwrap()
            };
            let runs = open(None).await;
            for (number, closed) in [(1, true), (9, false)] {
                assert_eq!(runs.ask(&unit(number)), None, "no question reads");
                let said = loop {
                    rtdb_effects::yield_now().await;
                    if let Some(said) = runs.ask(&unit(number)) { break said; }
                };
                assert_eq!(said, closed);
            }
            assert_eq!(open(Some(&runs)).await.ask(&unit(1)), Some(true), "the same runs keep their answers");
            ledger.close(2, true).await.unwrap();
            assert_eq!(open(Some(&runs)).await.ask(&unit(1)), None, "other runs are asked anew");
        })
    }

    /// Unrun. Whoever reads for himself waits for no task. Where the one who reads the page stops, the next one reads it.
    #[test]
    fn nobody_waits_for_a_fetch_that_never_ends() {
        crate::run(async {
            let ledger = Ledger::of(1..=1).await;
            ledger.close(1, true).await.unwrap();
            let relied = relied_on(DatabaseId(*ISSUER.as_bytes()), &[10], Some(10), 1, None).ok().unwrap();
            let clock: Arc<dyn KeyLeaseTime> = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let runs = OpenRuns::open(&ledger.store, DOMAIN, ISSUER, relied, None, clock, None).await.unwrap();
            let answers = Arc::clone(&runs.answers);
            assert_eq!(runs.ask(&unit(1)), None);
            drop(runs);
            rtdb_effects::yield_now().await;
            assert!(answers.place().slots.is_empty(), "dropping the owner releases the pending slot");

            let clock = Arc::new(rtdb_keys::memory::ManualLeaseClock::default());
            let runs = OpenRuns::open(&ledger.store, DOMAIN, ISSUER, relied, None, clock, None).await.unwrap();
            let (mut first, second) = (runs.read(unit(1)), runs.read(unit(1)));
            let read = futures::poll!(&mut first);
            assert!(!matches!(read, std::task::Poll::Ready(None)));
            drop(first);
            assert_eq!(second.await, Some(true));
            assert!(runs.answers.place().reads.is_empty(), "the last reader leaves nothing behind");
        })
    }
}
