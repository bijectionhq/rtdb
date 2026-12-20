use std::{collections::{BTreeMap, BTreeSet}, future::Future, sync::{Arc, OnceLock}, time::Duration};

use logkeeper_contract::Lsn;
use logkeeper_contract::effects::{Monotonic, Tick};
use rtdb_fold_persisted::{HeadState};
use rtdb_fold_core::{erasure::LineageErasures};
use rtdb_fold_core::erasure::{EraseBasis, EraseHead, EraseInflight, require_within};
use rtdb_log::{AppliedWatch, FreshProbe, QuorumHead};
use rtdb_value::{error::{Anomaly, BusyKind, Kind, Result}, timestamp::Timestamp};
use rtdb_writer::WriterHandle;
use rtdb_value::id::{Iid, TableRef};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::replica::AppliedHead;

pub(crate) const READ_CUT_WAIT: Duration = Duration::from_secs(30);

/// Progress of an attached database, without a lease on the attachment.
pub struct AppliedProgress(AppliedWatch);

impl AppliedProgress {
    pub(crate) fn watch(applied: AppliedWatch) -> Self {
        Self(applied)
    }

    pub fn mark_seen(&mut self) {
        self.0.mark_seen();
    }

    pub async fn changed(&mut self, until: Instant) -> Result<()> {
        self.0.changed(until).await
    }

    pub async fn local_changed(&mut self) -> Result<()> {
        self.0.local_changed().await
    }
}

/// Progress that can admit a statement cut, whether it names a raw or a projected position.
pub(crate) enum ReadCutProgress {
    Replica(watch::Receiver<AppliedHead>),
    Attachment(AppliedProgress),
    /// A cut view's head never advances (`CutView` CV2): a cut above it refuses at once.
    Fixed,
}

impl ReadCutProgress {
    pub(crate) async fn admit<T, F>(
        &mut self, clock: &dyn Monotonic, wait: Duration, mut try_cut: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let deadline = clock.now().saturating_add(wait);
        loop {
            // Mark before capture so an advance racing with the cut check can wake it.
            let can_advance = match self {
                Self::Replica(applied) => {
                    let state = applied.borrow_and_update();
                    !state.ended && state.fault.is_none()
                }
                Self::Attachment(applied) => {
                    applied.mark_seen();
                    true
                }
                Self::Fixed => false,
            };
            let result = try_cut().await;
            match &result {
                Err(error) if error.is(&Kind::Busy(BusyKind::BasisAhead)) && can_advance && clock.now() < deadline => {
                    self.changed(clock, deadline).await?;
                }
                _ => return result,
            }
        }
    }

    async fn changed(&mut self, clock: &dyn Monotonic, deadline: Tick) -> Result<()> {
        match self {
            // The replica drives its own log reads. A record waiting to be folded is not apply progress.
            Self::Replica(applied) => tokio::select! {
                changed = applied.changed() => changed.map_err(|_| crate::replica::replica_closed()),
                () = clock.sleep_until(deadline) => Ok(()),
            },
            Self::Attachment(applied) => applied.changed(tokio::time::Instant::from_std(deadline.into_std())).await,
            Self::Fixed => Ok(()),
        }
    }
}

/// Evidence that an attached mirror still agrees with the live read quorum.
#[derive(Clone, Copy)]
pub(crate) struct MirrorEvidence(QuorumHead);

impl MirrorEvidence {
    pub(crate) async fn probe(source: &FreshProbe) -> Result<Self> {
        source.quorum_head().await.map(Self)
    }

    pub(crate) fn agrees_through(self, position: Lsn) -> Result<bool> {
        self.0.agrees_through(position)
    }
}

/// What one piece of work in flight reads under: the head it was opened at and the masks it holds.
#[derive(Clone, Debug)]
pub struct InflightBasis {
    position: u64,
    masks: Arc<LineageErasures>,
}

/// A registration contributes each of its postings once. Only its owner
/// removes it, including when a witness detaches before its rows drain.
#[derive(Clone, Copy)]
pub enum WatchChange { Register, Withdraw }

impl WatchChange {
    fn count(self, count: &mut usize) {
        *count = match self {
            Self::Register => count.checked_add(1).expect("feed registration count fits in memory"),
            Self::Withdraw => count.checked_sub(1).expect("withdrawing a live posting"),
        };
    }

    fn post<K: Ord>(self, postings: &mut BTreeMap<K, usize>, key: K) {
        use std::collections::btree_map::Entry;
        match postings.entry(key) {
            Entry::Vacant(slot) => {
                let mut count = 0;
                self.count(&mut count);
                slot.insert(count);
            }
            Entry::Occupied(mut slot) => {
                self.count(slot.get_mut());
                if *slot.get() == 0 { slot.remove(); }
            }
        }
    }
}

/// The passive applied-wake index. A broader registration never overwrites
/// narrower registrations that will outlive it.
#[derive(Default)]
pub struct FeedWatch {
    tables: BTreeMap<TableRef, WatchedPlaces>,
    witness_tables: BTreeMap<TableRef, usize>,
    router_tables: BTreeMap<TableRef, usize>,
    control: usize,
}

#[derive(Default)]
struct WatchedPlaces {
    whole: usize,
    logical: BTreeMap<Vec<u8>, usize>,
    digests: BTreeMap<Iid, usize>,
    translated: OnceLock<Translated>,
}

/// Translation is lazy until the first receipt probe. The feed stays in
/// one lineage. A later registration edits the same translation in place.
struct Translated {
    keys: rtdb_keys::lineage::LineageKeys,
    places: BTreeMap<Iid, usize>,
}

impl WatchedPlaces {
    fn observes(&self, keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, place: Option<Iid>) -> bool {
        self.whole != 0 || place.is_none_or(|place| {
            self.digests.contains_key(&place) || self.translated.get_or_init(|| {
                let mut places = BTreeMap::<Iid, usize>::new();
                for (name, count) in &self.logical {
                    *places.entry(keys.change_place(table, name)).or_default() += *count;
                }
                Translated { keys: keys.clone(), places }
            }).places.contains_key(&place)
        })
    }
}

impl FeedWatch {
    fn amend(&mut self, table: TableRef, edit: impl FnOnce(&mut WatchedPlaces, &TableRef)) {
        let places = self.tables.entry(table.clone()).or_default();
        edit(places, &table);
        if places.whole == 0 && places.logical.is_empty() && places.digests.is_empty() {
            self.tables.remove(&table);
        }
    }

    pub fn whole(&mut self, table: TableRef, change: WatchChange) {
        self.amend(table, |places, _| change.count(&mut places.whole));
    }

    pub fn place(&mut self, table: TableRef, place: &[u8], change: WatchChange) {
        self.amend(table, |places, table| {
            change.post(&mut places.logical, place.to_vec());
            if let Some(translated) = places.translated.get_mut() {
                change.post(&mut translated.places, translated.keys.change_place(table, place));
            }
        });
    }

    pub fn place_digest(&mut self, table: TableRef, place: Iid, change: WatchChange) {
        self.amend(table, |places, _| change.post(&mut places.digests, place));
    }

    pub fn witness_table(&mut self, table: TableRef, change: WatchChange) {
        change.post(&mut self.witness_tables, table);
    }

    pub fn router_table(&mut self, table: TableRef, change: WatchChange) {
        change.post(&mut self.router_tables, table);
    }

    pub fn control(&mut self, change: WatchChange) { change.count(&mut self.control); }

    pub(crate) fn control_progress(&self) -> bool { self.control != 0 }

    pub fn watches_router_table(&self, table: &TableRef) -> bool {
        self.router_tables.contains_key(table)
    }

    pub(crate) fn applied<'a>(&'a self, head: &'a HeadState) -> AppliedFeedWatch<'a> {
        AppliedFeedWatch { watch: self, keys: head.snapshot().lineage_keys() }
    }
}

/// Place names translated by the same lineage key that the writer used for its signed addresses.
pub(crate) struct AppliedFeedWatch<'a> {
    watch: &'a FeedWatch,
    keys: &'a rtdb_keys::lineage::LineageKeys,
}

impl AppliedFeedWatch<'_> {
    pub(crate) fn watches_router(&self) -> bool { !self.watch.router_tables.is_empty() }

    pub(crate) fn observes_router(&self, table: &TableRef, place: Iid) -> bool {
        self.watch.watches_router_table(table) && self.observes(table, Some(place))
    }

    pub(crate) fn observes(&self, table: &rtdb_value::id::TableRef, place: Option<rtdb_value::id::Iid>) -> bool {
        self.watch.tables.get(table).is_some_and(|places| places.observes(self.keys, table, place))
    }

    /// Inspect writer receipts in this newly applied window. Unknown locations are table-wide.
    pub(crate) fn touched(&self, head: &HeadState, after: u64, through: u64) -> bool {
        use rtdb_value::coord::Version;
        if through <= after { return false; }
        if activity_uncertain(head, after) {
            return true;
        }
        let index = head.meta.index();
        index.changed_tables_after(Version(after)).any(|table| {
            self.watch.tables.contains_key(table) || self.watch.witness_tables.contains_key(table)
        }) || index.row_addresses(Version(after + 1)..=Version(through))
            .any(|commit| commit.touches().any(|(table, place)| self.observes(table, place)))
            || series_touches(index.instant_series(), self.keys, after, through)
                .any(|(table, place)| self.observes(&table, Some(place)))
    }
}

/// Series edits are transaction metadata, so a series-only commit can
/// carry no row slots. Probe the same retained events that delivery reads.
/// This is only a candidate, never authority to disclose a label or image.
fn series_touches<'a>(
    manifest: &'a rtdb_fold_persisted::history::InstantSeriesManifest,
    keys: &'a rtdb_keys::lineage::LineageKeys, after: u64, through: u64,
) -> impl Iterator<Item = (TableRef, Iid)> + 'a {
    use rtdb_value::coord::Version;
    use std::ops::Bound::{Excluded, Included};
    manifest.events.range((Excluded(Version(after)), Included(Version(through))))
        .flat_map(|(_, edits)| edits)
        .map(move |(_, edit)| {
            let table = edit.table.table_ref();
            let place = keys.change_place(&table, &edit.place);
            (table, place)
        })
}

fn activity_uncertain(head: &HeadState, after: u64) -> bool {
    use rtdb_fold_persisted::sections::RowAddresses;
    use rtdb_value::schema::Schema;

    // Erasure, placement or retained-history boundaries require the ordinary witness judgment.
    !head.erases_above(after).is_empty()
        || head.meta.restores().last().is_some_and(|restore| restore.at > after)
        || head.meta.raised_floor().is_some_and(|floor| floor.position > after)
        || !head.meta.admitted_schemas().schemas()
            .any(|(family, id)| family == RowAddresses::NAME && id == RowAddresses::ID)
}

/// An applied touch without any row material.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum FeedTouch {
    Table(rtdb_value::id::TableRef),
    Place(rtdb_value::id::TableRef, rtdb_value::id::Iid),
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

    pub(crate) fn require_judgment(&mut self) { self.uncertain = true; }

    pub(crate) fn add_applied(&mut self, head: &HeadState, after: u64, through: u64) {
        use rtdb_value::coord::Version;
        if through <= after { return; }
        if activity_uncertain(head, after) {
            self.require_judgment();
            return;
        }
        let index = head.meta.index();
        self.touches.extend(index.changed_tables_after(Version(after)).cloned().map(FeedTouch::Table));
        self.touches.extend(series_touches(index.instant_series(), head.snapshot().lineage_keys(), after, through)
            .map(|(table, place)| FeedTouch::Place(table, place)));
        self.touches.extend(index.row_addresses(Version(after + 1)..=Version(through)).flat_map(|commit| {
            commit.touches().map(|(table, place)| {
                place.map_or_else(|| FeedTouch::Table(table.clone()), |place| FeedTouch::Place(table.clone(), place))
            })
        }));
    }
}

pub(crate) fn router_rows_changed(head: &HeadState, after: u64) -> bool {
    use rtdb_tx::typed::routers::{router_generations_table, router_models_table, router_table_changed};
    [router_generations_table(), router_models_table()].iter().any(|table| router_table_changed(head, table, after))
}

/// The immutable family baseline of an open change feed.
pub struct FeedFamilyBasis(pub(crate) Arc<LineageErasures>);

pub enum FeedAdvance {
    Applied,
    FamilyMaskAdvanced,
}

impl InflightBasis {
    pub fn of(basis: &impl EraseBasis) -> Self {
        Self { position: basis.erase_position(), masks: basis.erase_masks() }
    }

    pub(crate) fn require_family_unchanged(&self, masks: &LineageErasures) -> Result<()> {
        if masks.family_advanced_since(&self.masks) {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The held read missed a fork-family erasure; re-open it"));
        }
        Ok(())
    }

    /// The erases `current` holds that this basis does not: those of a ledger its masks read through an earlier
    /// entry, by their earliest recorded deadline, `unrecorded` giving one for an erase that recorded none, and the
    /// database's own folded above its position, whose recorded bounds its ledger holds.
    fn missed(&self, current: &impl EraseHead, unrecorded: EraseInflight) -> Option<Missed> {
        let masks = current.erase_masks();
        let ledgers = if Arc::ptr_eq(&masks, &self.masks) { None } else {
            masks.earliest_unheld_deadline(&self.masks, |t_e| unrecorded.deadline(t_e))
        };
        let own = current.erases_above(self.position);
        (ledgers.is_some() || !own.is_empty()).then_some(Missed { ledgers, own })
    }
}

/// The erases a piece of work in flight misses.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Missed {
    /// The earliest in-flight deadline of those its chain's ledgers hold.
    pub ledgers: Option<Timestamp>,
    /// Its own database's, by position, with their admission times.
    pub own: Vec<(u64, Timestamp)>,
}

impl Missed {
    /// The earliest deadline of every missed erase, `bound` giving each own erase's recorded bound by its position.
    fn deadline(&self, mut bound: impl FnMut(u64) -> Result<EraseInflight>) -> Result<Timestamp> {
        let mut earliest = self.ledgers;
        for (position, t_e) in &self.own {
            let deadline = bound(*position)?.deadline(*t_e);
            earliest = Some(earliest.map_or(deadline, |earliest| earliest.min(deadline)));
        }
        earliest.ok_or_else(|| Anomaly::from_code(crate::errors::NO_MISSED_ERASE, "Work missed no erase"))
    }
}

/// Checks outstanding in-flight erasures against fresh signed keeper time: the work is served only while the witnessed
/// upper bound lies strictly before the earliest missed deadline less [`EraseInflight::DELIVERY_MARGIN`], so its round
/// provably began with enough margin to finish delivery before the deadline (X-7, per answer).
pub(crate) async fn check_erased_since(
    writes: &WriterHandle, head: &HeadState, basis: &InflightBasis,
) -> Result<()> {
    use rtdb_erase_ledger::retirement;
    let site = writes.erase_site().await?;
    retirement::require_basis(&site.store, &site.domain, site.database, basis.position).await?;
    for ancestor in head.meta.ancestors() {
        let database = uuid::Uuid::from_bytes(ancestor.database_id);
        let retired = retirement::frontier(&site.store, &site.domain, database).await?.map(|record| record.through);
        if retired > basis.masks.ancestor_read_through_entry(ancestor.database_id) {
            return Err(retirement::erase_retired());
        }
    }
    let positions = head.erases_above(basis.position).into_iter().map(|(position, _)| position).collect();
    let (current, bounds, keeper_time) = writes.erase_inflight(positions).await?;
    let Some(missed) = basis.missed(head, current) else { return Ok(()) };
    let deadline = missed.deadline(|position| Ok(bounds[&position]))?;
    let witnessed = match keeper_time {
        Some(time) => time.witness_scope().await,
        None => Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "no seat")),
    };
    match witnessed {
        Ok(now) => require_within(deadline, now.upper()),
        Err(error) => Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS, format!(
            "This work's basis predates an erase whose in-flight deadline is {}, and no keeper witness places it before it ({}): re-open it",
            deadline.0, error.code))),
    }
}

#[cfg(test)]
#[test]
fn series_only_activity_includes_retractions_and_replacements_at_the_exclusive_resume() {
    use rtdb_typed::instant::{Edit, Op, Sample};
    use rtdb_value::coord::Version;
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[7; 32]).unwrap();
    let mut manifest = rtdb_fold_persisted::history::InstantSeriesManifest::default();
    let edit = |label: &[u8], op| Edit {
        table: rtdb_typed::model::TableName::new("app", "series").unwrap(),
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

#[cfg(test)]
#[test]
fn mirror_evidence_rejects_a_regressed_head_and_reports_new_masking() {
    let evidence = MirrorEvidence(QuorumHead { head: Lsn(12), last_masking: Lsn(10) });
    assert!(evidence.agrees_through(Lsn(10)).unwrap());
    assert!(!evidence.agrees_through(Lsn(9)).unwrap());
    assert_eq!(evidence.agrees_through(Lsn(13)).unwrap_err().code.name, "rtdb/log-regressed");
}

#[cfg(test)]
#[test]
fn missed_erase_uses_the_bound_recorded_at_its_position() {
    let hour = std::time::Duration::from_secs(60 * 60);
    let missed = Missed { ledgers: None, own: vec![(7, Timestamp(100))] };
    let recorded = EraseInflight::recorded(hour).unwrap();
    assert_eq!(missed.deadline(|position| { assert_eq!(position, 7); Ok(recorded) }).unwrap(), Timestamp(100 + i64::try_from(hour.as_micros()).unwrap()));
    assert_eq!(Missed { ledgers: Some(Timestamp(50)), ..missed }.deadline(|_| Ok(recorded)).unwrap(), Timestamp(50));
}
