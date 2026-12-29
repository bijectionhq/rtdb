#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod read_progress_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wake_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod watch_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod watched;

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, sync::OnceLock};
use rtdb_fold_persisted::{HeadState, history::AddressCoverage};
use rtdb_storage_encoding::id::Iid;
use rtdb_storage_encoding::id::TableRef;
use crate::read_capture::UnopenedHead;
pub use watched::WatchChange;
use watch_step::{Counts, Edge, Names, Places, Wake, count, follow, idle, named, translated, wakes};
use wake_step::{any_wakes, woken};
use watched::{Gaps, Look};

impl WatchChange {
    #[allow(clippy::expect_used, reason = "A count that lost a registration would leave a live feed asleep with no error.")]
    fn count(self, count: &mut usize) {
        *count = self.counted(*count).expect("a feed withdraws only a live posting, and its registrations fit in memory");
    }
}

/// The passive applied-wake index. A broader registration never overwrites
/// narrower registrations that will outlive it.
#[derive(Default)]
pub struct FeedWatch {
    tables: BTreeMap<TableRef, WatchedPlaces>,
    witness_tables: BTreeMap<TableRef, usize>,
    router_tables: BTreeMap<TableRef, usize>,
}

/// What a feed watches of one table. The names are translated once, when a touch first asks for them, and the feed stays in
/// one lineage, so a later registration edits the same translation in place.
struct WatchedPlaces {
    posted: Places<Vec<u8>, Iid>,
    translated: OnceLock<Translated>,
}

impl Default for WatchedPlaces {
    fn default() -> Self {
        Self { posted: Places { whole: 0, names: BTreeMap::new(), digests: BTreeMap::new() }, translated: OnceLock::new() }
    }
}

struct Translated {
    by: ChangePlaces,
    names: Names<Iid, Vec<u8>>,
}

/// The signed addresses of one table's places in one lineage.
struct ChangePlaces {
    keys: rtdb_keys::lineage::LineageKeys,
    table: TableRef,
}

impl ChangePlaces {
    fn address(&self) -> impl Fn(&Vec<u8>) -> Iid + '_ {
        move |name| self.keys.change_place(&self.table, name)
    }
}

impl WatchedPlaces {
    fn observes(&self, keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, place: Option<Iid>) -> bool {
        let wake_is_yes = matches!(wakes(&self.posted, place.as_ref()), Wake::Yes);
        let named_matches = match (wake_is_yes, place) {
            (false, Some(place)) => named(&self.translated.get_or_init(|| {
                let by = ChangePlaces { keys: keys.clone(), table: table.clone() };
                let names = translated(&self.posted.names.keys().cloned().collect(), &by.address());
                Translated { by, names }
            }).names, &place),
            _ => false,
        };
        read_progress_step::observes_watched_place(wake_is_yes, place.is_some(), named_matches)
    }
}

/// A count that lost a registration would leave a live feed asleep with no error.
#[allow(clippy::expect_used, reason = "A feed withdraws only a live posting, and its registrations fit in memory.")]
fn post<K: Ord>(counts: &mut Counts<K>, key: K, change: WatchChange) -> Edge {
    count(counts, key, change).expect("a feed withdraws only a live posting, and its registrations fit in memory")
}

impl FeedWatch {
    fn amend(&mut self, table: TableRef, edit: impl FnOnce(&mut WatchedPlaces)) {
        let places = self.tables.entry(table.clone()).or_default();
        edit(places);
        if idle(&places.posted) { self.tables.remove(&table); }
    }

    pub fn whole(&mut self, table: TableRef, change: WatchChange) {
        self.amend(table, |places| change.count(&mut places.posted.whole));
    }

    pub fn place(&mut self, table: TableRef, place: &[u8], change: WatchChange) {
        self.amend(table, |places| {
            let edge = post(&mut places.posted.names, place.to_vec(), change);
            if let Some(Translated { by, names }) = places.translated.get_mut() { follow(names, &by.address(), place.to_vec(), edge); }
        });
    }

    pub fn place_digest(&mut self, table: TableRef, place: Iid, change: WatchChange) {
        self.amend(table, |places| { post(&mut places.posted.digests, place, change); });
    }

    pub fn witness_table(&mut self, table: TableRef, change: WatchChange) {
        post(&mut self.witness_tables, table, change);
    }

    pub fn router_table(&mut self, table: TableRef, change: WatchChange) {
        post(&mut self.router_tables, table, change);
    }

    pub fn watches_router_table(&self, table: &TableRef) -> bool {
        self.router_tables.contains_key(table)
    }

    pub(crate) fn applied<'a>(&'a self, head: &'a HeadState) -> AppliedFeedWatch<'a> {
        AppliedFeedWatch { watch: self, keys: head.snapshot().lineage_keys() }
    }
}

/// Place names translated by the same lineage key that the writer used for its signed addresses.
pub struct AppliedFeedWatch<'a> {
    watch: &'a FeedWatch,
    keys: &'a rtdb_keys::lineage::LineageKeys,
}

impl AppliedFeedWatch<'_> {
    pub fn watches_router(&self) -> bool { !self.watch.router_tables.is_empty() }

    pub fn observes_router(&self, table: &TableRef, place: Iid) -> bool {
        let watches = self.watch.watches_router_table(table);
        let observes = watches && self.observes(table, Some(place));
        read_progress_step::router_place_observed(watches, observes)
    }

    pub fn observes(&self, table: &rtdb_storage_encoding::id::TableRef, place: Option<rtdb_storage_encoding::id::Iid>) -> bool {
        self.watch.tables.get(table).is_some_and(|places| places.observes(self.keys, table, place))
    }

    /// Whether a touch of this newly applied window wakes the feed.
    pub(crate) fn touched(&self, head: &HeadState, after: u64, through: u64) -> bool {
        woken(gaps(head, after).look(after, through), applied_touches(head, self.keys, after, through), |(table, place)| {
            let obs = self.observes(table, *place);
            let witness = place.is_none() && self.watch.witness_tables.contains_key(table.as_ref());
            read_progress_step::applied_touch_wakes(obs, place.is_some(), witness)
        })
    }

    /// Whether the feed watches a place whose routing changed.
    pub fn rerouted(&self, places: BTreeSet<(TableRef, Vec<u8>)>) -> bool {
        any_wakes(places.into_iter(), |(table, place)| self.observes_router(table, self.keys.change_place(table, place)))
    }
}

/// The versions above `after` and through `through`.
fn versions(after: u64, through: u64) -> Option<std::ops::RangeInclusive<rtdb_storage_encoding::coord::Version>> {
    use rtdb_storage_encoding::{coord::Version, stretch::Stretch};
    Stretch::past(after, through).ends().map(|(first, last)| Version(first)..=Version(last))
}

/// Every table and place that the versions of the window touched: the definitions that changed, the signed addresses and
/// the edits of series. A touch without a place may have reached the whole table.
fn applied_touches<'a>(
    head: &'a HeadState, keys: &'a rtdb_keys::lineage::LineageKeys, after: u64, through: u64,
) -> impl Iterator<Item = (Cow<'a, TableRef>, Option<Iid>)> + 'a {
    let index = head.meta.index();
    let defined = index.changed_tables_after(rtdb_storage_encoding::coord::Version(after)).map(|table| (Cow::Borrowed(table), None));
    let signed = versions(after, through).into_iter().flat_map(move |versions| index.row_addresses(versions))
        .flat_map(|commit| commit.touches()).map(|(table, place)| (Cow::Borrowed(table), place));
    let series = series_touches(index.instant_series(), keys, after, through).map(|(table, place)| (Cow::Owned(table), Some(place)));
    defined.chain(signed).chain(series)
}

/// Series edits are transaction metadata, so a series-only commit can
/// carry no row slots. Probe the same retained events that delivery reads.
/// This is only a candidate, never authority to disclose a label or image.
fn series_touches<'a>(
    manifest: &'a rtdb_fold_persisted::history::InstantSeriesManifest,
    keys: &'a rtdb_keys::lineage::LineageKeys, after: u64, through: u64,
) -> impl Iterator<Item = (TableRef, Iid)> + 'a {
    versions(after, through).into_iter().flat_map(move |versions| manifest.events().range(versions))
        .flat_map(|(_, edits)| edits.iter())
        .map(move |(_, edit)| {
            let table = edit.table.table_ref();
            let place = keys.change_place(&table, &edit.place);
            (table, place)
        })
}

fn gaps(head: &HeadState, after: u64) -> Gaps {
    Gaps {
        erased: head.has_erase_above(after),
        restored: head.meta.restored_after(after),
        // The read floor takes the edits of a series without an ordered raise.
        floor: read_progress_step::gaps_floor_version(head.meta.floor_version().0, head.meta.instant_series().retained_floor().0),
        signed: head.meta.index().address_coverage(rtdb_storage_encoding::coord::Version(after).next_or_last()) == AddressCoverage::Whole,
    }
}

/// Whether the signed row addresses above `after` can miss a change to a row.
pub(crate) fn activity_uncertain(head: &HeadState, after: u64) -> bool { gaps(head, after).uncertain(after) }

/// An applied touch without any row material.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum FeedTouch {
    Table(rtdb_storage_encoding::id::TableRef),
    Place(rtdb_storage_encoding::id::TableRef, rtdb_storage_encoding::id::Iid),
    Router(TableRef, Iid),
}

#[derive(Default)]
pub struct FeedActivity {
    uncertain: bool,
    touches: BTreeSet<FeedTouch>,
}

impl FeedActivity {
    pub fn record(&mut self, touch: FeedTouch) { self.touches.insert(touch); }

    pub fn is_uncertain(&self) -> bool { self.uncertain }

    pub fn touches(&self) -> impl Iterator<Item = &FeedTouch> { self.touches.iter() }

    pub fn require_judgment(&mut self) { self.uncertain = true; }

    pub fn add_applied(&mut self, head: &HeadState, after: u64, through: u64) {
        match gaps(head, after).look(after, through) {
            Look::Nothing => {}
            Look::Judge => self.require_judgment(),
            Look::Addresses => self.touches.extend(applied_touches(head, head.snapshot().lineage_keys(), after, through).map(|(table, place)| {
                let table = table.into_owned();
                match place { None => FeedTouch::Table(table), Some(place) => FeedTouch::Place(table, place) }
            })),
        }
    }
}

pub fn router_rows_changed(head: &HeadState, after: u64) -> bool {
    use rtdb_index::generation::{router_generations_table, router_models_table};
    let after = rtdb_storage_encoding::coord::Version(after);
    any_wakes([router_generations_table(), router_models_table()].into_iter(), |table| head.may_have_written_since(table, after))
}

#[cfg(test)]
#[test]
fn series_only_activity_includes_retractions_and_replacements_at_the_exclusive_resume() {
    use rtdb_schema::instant::Sample;
    use rtdb_series::instant::{Edit, Op};
    use rtdb_storage_encoding::coord::Version;
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[7; 32]).unwrap();
    let mut manifest = rtdb_fold_persisted::history::InstantSeriesManifest::default();
    let edit = |label: &[u8], op| Edit {
        table: rtdb_schema::model::TableName::new("app", "series").unwrap(),
        place: b"home".to_vec(), series_id: vec![1], key_payload: vec![2], label: label.to_vec(), op,
    };
    manifest.record_edits(Version(2), &[edit(b"A", Op::Span { from: 5, to: Some(11) })]);
    manifest.record_edits(Version(3), &[edit(b"B", Op::Put(Sample {
        at_micros: 5, accepted_micros: Some(3), expires_after_micros: None, expires_micros: None,
        value: vec![3], label: b"B".to_vec(), units: Default::default(),
    })), edit(b"B", Op::Point(5))]);
    let table = TableRef::new("app", "series");
    let place = keys.change_place(&table, b"home");
    let mut watch = FeedWatch::default();
    watch.place(table.clone(), b"home", WatchChange::Register);
    let applied = AppliedFeedWatch { watch: &watch, keys: &keys };
    assert!(series_touches(&manifest, &keys, 1, 2).any(|(t, p)| applied.observes(&t, Some(p))));
    let mut activity = FeedActivity::default();
    for (t, p) in series_touches(&manifest, &keys, 2, 3) { activity.record(FeedTouch::Place(t, p)); }
    assert_eq!(activity.touches().cloned().collect::<Vec<_>>(), [FeedTouch::Place(table, place)]);
    assert!(series_touches(&manifest, &keys, 3, 4).next().is_none());
}

#[cfg(test)]
#[test]
fn withdrawal_preserves_shadowed_shared_and_translated_postings() {
    use WatchChange::{Register, Withdraw};
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[7; 32]).unwrap();
    let table = TableRef::new("app", "series");
    let home = keys.change_place(&table, b"home");
    let away = keys.change_place(&table, b"away");
    let sees = |watch: &FeedWatch, place| watch.tables.get(&table)
        .is_some_and(|places| places.observes(&keys, &table, Some(place)));
    let mut watch = FeedWatch::default();
    watch.place(table.clone(), b"home", Register);
    assert!(sees(&watch, home));
    let routed = |watch: &FeedWatch| AppliedFeedWatch { watch, keys: &keys }.observes_router(&table, home);
    watch.router_table(TableRef::new("app", "other"), Register);
    assert!(!routed(&watch));
    watch.router_table(table.clone(), Register);
    assert!(routed(&watch));
    watch.router_table(table.clone(), Withdraw);
    assert!(!routed(&watch) && sees(&watch, home));
    watch.whole(table.clone(), Register);
    watch.place(table.clone(), b"away", Register);
    watch.place(table.clone(), b"home", Register);
    watch.place(table.clone(), b"home", Withdraw);
    watch.whole(table.clone(), Withdraw);
    assert!(sees(&watch, home) && sees(&watch, away));
    watch.place_digest(table.clone(), home, Register);
    watch.place(table.clone(), b"home", Withdraw);
    assert!(sees(&watch, home));
    watch.place_digest(table.clone(), home, Withdraw);
    assert!(!sees(&watch, home) && sees(&watch, away));
    watch.place(table.clone(), b"away", Withdraw);
    assert!(watch.tables.is_empty());
}


impl UnopenedHead {
    pub fn router_rows_changed(&self, after: u64) -> bool {
        router_rows_changed(self.registers().fold(), after)
    }
}

impl FeedWatch {
    pub fn for_feed<'a>(&'a self, head: &'a UnopenedHead) -> AppliedFeedWatch<'a> {
        self.applied(head.registers().state())
    }
}

impl AppliedFeedWatch<'_> {
    pub fn touched_feed(&self, head: &UnopenedHead, after: u64, through: u64) -> bool {
        self.touched(head.registers().state(), after, through)
    }
}
