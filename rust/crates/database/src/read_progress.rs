#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod read_progress_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod wake_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod watch_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod watched;

use std::{borrow::Cow, collections::{BTreeMap, BTreeSet}, future::Future, sync::{Arc, OnceLock}, time::Duration};

use rtdb_log::physical::Lsn;
use bijection_effects::{Monotonic, Tick};
use rtdb_fold_persisted::{HeadState, history::AddressCoverage};
use rtdb_fold_core::{erasure::LineageErasures};
use rtdb_fold_core::erasure::{EraseBasis, require_within};
use rtdb_log::{AppliedWatch, FreshProbe, QuorumHead};
use rtdb_value::error::{
    Anomaly, BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind,
    Kind, NotFoundKind, Result, RouteRefusal, UnavailableKind, UnsupportedKind,
};
use rtdb_value::timestamp::Timestamp;
use rtdb_typed::read::{PageLoss, PageTold, page_told};
use rtdb_value::id::{Iid, TableRef};
use tokio::sync::watch;
use tokio::time::Instant;

use crate::replica::AppliedHead;
pub use watched::WatchChange;
use watch_step::{Counts, Edge, Names, Places, Wake, count, follow, idle, named, translated, wakes};
use wake_step::{any_wakes, woken};
use watched::{Gaps, Look};

pub(crate) const READ_CUT_WAIT: Duration = Duration::from_secs(30);

/// Progress of an attached database, without a lease on the attachment.
pub struct AppliedProgress(Applied);

enum Applied {
    Seat(AppliedWatch),
    /// A replica drives its own log reads and publishes what it applied. A record that it has not published is no progress
    /// here: a waiter that asked the log for one would find it again at once, for as long as the replica holds it back.
    Replica { applied: watch::Receiver<AppliedHead>, seen: (Lsn, bool) },
}

/// What a waiter for a replica can notice: the position it published, and that it follows no further.
fn published(head: &AppliedHead) -> (Lsn, bool) { (head.position, head.ended) }

impl AppliedProgress {
    pub(crate) fn watch(applied: AppliedWatch) -> Self {
        Self(Applied::Seat(applied))
    }

    pub(crate) fn follow(applied: watch::Receiver<AppliedHead>) -> Self {
        let seen = published(&applied.borrow());
        Self(Applied::Replica { applied, seen })
    }

    pub fn mark_seen(&mut self) {
        match &mut self.0 {
            Applied::Seat(applied) => applied.mark_seen(),
            Applied::Replica { applied, seen } => *seen = published(&applied.borrow()),
        }
    }

    pub async fn changed(&mut self, until: Instant) -> Result<()> {
        if let Applied::Seat(applied) = &mut self.0 { return applied.changed(until).await; }
        tokio::select! {
            biased;
            changed = self.local_changed() => changed,
            () = tokio::time::sleep_until(until) => Ok(()),
        }
    }

    pub async fn local_changed(&mut self) -> Result<()> {
        match &mut self.0 {
            Applied::Seat(applied) => applied.local_changed().await,
            Applied::Replica { applied, seen } => applied.wait_for(|head| {
                let (pos, ended) = published(head);
                read_progress_step::replica_progress_changed(pos.0, ended, seen.0.0, seen.1)
            }).await
                .map(drop).map_err(|_| crate::replica::replica_closed()),
        }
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
    fn prepare_cut_attempt(&mut self) -> bool {
        match self {
            Self::Replica(applied) => {
                let state = applied.borrow_and_update();
                let _ = read_progress_step::replica_can_advance(state.ended, state.fault.is_some());
                read_progress_step::cut_progress_can_advance(
                    read_progress_step::CutProgressKind::Replica,
                    state.ended,
                    state.fault.is_some(),
                )
            }
            Self::Attachment(applied) => {
                applied.mark_seen();
                read_progress_step::cut_progress_can_advance(
                    read_progress_step::CutProgressKind::Attachment,
                    false,
                    false,
                )
            }
            Self::Fixed => read_progress_step::cut_progress_can_advance(
                read_progress_step::CutProgressKind::Fixed,
                false,
                false,
            ),
        }
    }

    pub(crate) async fn admit<T, F>(
        &mut self, clock: &dyn Monotonic, wait: Duration, mut try_cut: impl FnMut() -> F,
    ) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let deadline = clock.now().saturating_add(wait);
        loop {
            // Mark before capture so an advance racing with the cut check can wake it.
            let can_advance = self.prepare_cut_attempt();
            if rtdb_effects::buggify!("database::stall_after_progress_mark") {
                rtdb_effects::yield_now().await;
            }
            let result = try_cut().await;
            let basis_ahead = result.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::BasisAhead)));
            if read_progress_step::cut_admit_should_wait(basis_ahead, can_advance, clock.now() < deadline) {
                self.changed(clock, deadline).await?;
                continue;
            }
            return result;
        }
    }

    async fn changed(&mut self, clock: &dyn Monotonic, deadline: Tick) -> Result<()> {
        match self {
            // The replica drives its own log reads. A record waiting to be folded is not apply progress.
            Self::Replica(applied) => tokio::select! {
                biased;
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
    head: rtdb_value::coord::Cut,
    restore: Option<rtdb_value::coord::Version>,
    masks: Arc<LineageErasures>,
}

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
    control: usize,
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

    pub fn control(&mut self, change: WatchChange) { change.count(&mut self.control); }

    pub(crate) fn control_progress(&self) -> bool { read_progress_step::control_has_progress(self.control) }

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
        let watches = self.watch.watches_router_table(table);
        let observes = watches && self.observes(table, Some(place));
        read_progress_step::router_place_observed(watches, observes)
    }

    pub(crate) fn observes(&self, table: &rtdb_value::id::TableRef, place: Option<rtdb_value::id::Iid>) -> bool {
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
    pub(crate) fn rerouted(&self, places: BTreeSet<(TableRef, Vec<u8>)>) -> bool {
        any_wakes(places.into_iter(), |(table, place)| self.observes_router(table, self.keys.change_place(table, place)))
    }
}

/// The versions above `after` and through `through`.
fn versions(after: u64, through: u64) -> Option<std::ops::RangeInclusive<rtdb_value::coord::Version>> {
    use rtdb_value::{coord::Version, stretch::Stretch};
    Stretch::past(after, through).ends().map(|(first, last)| Version(first)..=Version(last))
}

/// Every table and place that the versions of the window touched: the definitions that changed, the signed addresses and
/// the edits of series. A touch without a place may have reached the whole table.
fn applied_touches<'a>(
    head: &'a HeadState, keys: &'a rtdb_keys::lineage::LineageKeys, after: u64, through: u64,
) -> impl Iterator<Item = (Cow<'a, TableRef>, Option<Iid>)> + 'a {
    let index = head.meta.index();
    let defined = index.changed_tables_after(rtdb_value::coord::Version(after)).map(|table| (Cow::Borrowed(table), None));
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
    versions(after, through).into_iter().flat_map(move |versions| manifest.events.range(versions))
        .flat_map(|(_, edits)| edits)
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
        signed: head.meta.index().address_coverage(rtdb_value::coord::Version(after.saturating_add(1))) == AddressCoverage::Whole,
    }
}

/// Whether the signed row addresses above `after` can miss a change to a row.
pub(crate) fn activity_uncertain(head: &HeadState, after: u64) -> bool { gaps(head, after).uncertain(after) }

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

pub(crate) fn router_rows_changed(head: &HeadState, after: u64) -> bool {
    use rtdb_tx::typed::routers::{router_generations_table, router_models_table};
    let after = rtdb_value::coord::Version(after);
    [router_generations_table(), router_models_table()].iter().any(|table| head.may_have_written_since(table, after))
}

/// The immutable family baseline of an open change feed.
pub struct FeedFamilyBasis(pub(crate) Arc<LineageErasures>);

pub enum FeedAdvance {
    Applied,
    FamilyMaskAdvanced,
}

pub use rtdb_fold_core::errors::ERASED_SINCE_BASIS;

/// Whether `error` says that an erase outran the masks of a read. A new read at a fresh basis takes the masks again.
/// An error that came over gRPC has the code of its kind and keeps the name of this one beside it, so the name decides.
pub fn erased_since_basis(error: &Anomaly) -> bool { error.busy_code() == Some(ERASED_SINCE_BASIS.name) }

fn conflict_loss_tag(kind: &ConflictKind) -> read_progress_step::PageLossKindTag {
    use read_progress_step::PageLossKindTag;
    match kind {
        // An entry retires only after its erase, so a page that needs one is older than an erase.
        ConflictKind::EraseRetired => PageLossKindTag::EraseRetired,
        ConflictKind::CutUndone | ConflictKind::IncarnationChanged => PageLossKindTag::Restored,
        ConflictKind::RankedContinuationStale => PageLossKindTag::RankedStale,
        ConflictKind::Conflict | ConflictKind::OptimisticConflict | ConflictKind::SerializationFailure
            | ConflictKind::AssertFailed | ConflictKind::PreparedQueryOutOfDate | ConflictKind::FusionImageConflict
            | ConflictKind::ReadExpired | ConflictKind::KeyConflict | ConflictKind::PublicationMoved { .. }
            | ConflictKind::PublicationAbandoned { .. } | ConflictKind::StagedErased { .. }
            | ConflictKind::StagedRestored { .. } | ConflictKind::RetryUnverifiable { .. } | ConflictKind::RetryBirthRebound
            | ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace | ConflictKind::Suspended
            | ConflictKind::HeadMoved | ConflictKind::Fenced | ConflictKind::WriterEpochStale | ConflictKind::Quarantined
            | ConflictKind::NameTaken | ConflictKind::ForkReservationMissing | ConflictKind::ForkAttachSelected
            | ConflictKind::ForkDiscardSelected | ConflictKind::ForkIdSpent | ConflictKind::BirthEndedUnborn
            | ConflictKind::BirthPoolUncovered | ConflictKind::RestoreGivenUp | ConflictKind::LedgerOvertaken
            | ConflictKind::ClockRefused | ConflictKind::SuccessorMoved | ConflictKind::LossRefuted
            | ConflictKind::StandingState | ConflictKind::Erased { .. } | ConflictKind::GenerationBelowFloor
            | ConflictKind::UnitErasedSinceDecision | ConflictKind::Expired | ConflictKind::RowAbsent
            | ConflictKind::Duplicate | ConflictKind::CapacityExceeded | ConflictKind::ReservationStockExhausted(_)
            | ConflictKind::GenerationEnded | ConflictKind::PoolNotEmpty | ConflictKind::PoolClosed
            | ConflictKind::GrantRootRotationStale | ConflictKind::ShardLate | ConflictKind::FenceValueChanged
            | ConflictKind::FencesUnconfirmed | ConflictKind::FenceLineageSuperseded | ConflictKind::GlobalChanged
            | ConflictKind::ReactionFiringNotPending | ConflictKind::ReactionSourcesRetired
            | ConflictKind::LayoutGenerationStale | ConflictKind::HoldGated | ConflictKind::FenceRebuildConflict => PageLossKindTag::Other,
    }
}

fn non_conflict_loss_tag(kind: &Kind) -> read_progress_step::PageLossKindTag {
    use read_progress_step::PageLossKindTag;
    match kind {
        Kind::NotFound(NotFoundKind::CutRetired | NotFoundKind::NotRetained)
        | Kind::Incorrect(IncorrectKind::InvalidReadWitness) => PageLossKindTag::RetiredOrWitness,
        Kind::Incorrect(IncorrectKind::Invalid | IncorrectKind::ProtocolViolation
            | IncorrectKind::TransactionCharacteristicsFixed | IncorrectKind::NumericValueOutOfRange
            | IncorrectKind::InputOutOfOrder | IncorrectKind::InvalidEntityId | IncorrectKind::UnindexedTx
            | IncorrectKind::InvalidArgText | IncorrectKind::InvalidArgBinary | IncorrectKind::UnknownBasis
            | IncorrectKind::LimitExceeded(_) | IncorrectKind::InvalidPredicate | IncorrectKind::RowPageUnbounded
            | IncorrectKind::ErasedAggregateField
            | IncorrectKind::PinConflict | IncorrectKind::OutOfWindow | IncorrectKind::NotDisposed | IncorrectKind::NotEnded
            | IncorrectKind::UnitIdTooShort | IncorrectKind::MemberIpv4 | IncorrectKind::KeyColumnChanged
            | IncorrectKind::ReservedColumn | IncorrectKind::PublicationWrongDatabase | IncorrectKind::StaleWorkBoundLowered
            | IncorrectKind::FounderAuthorityIntegrity | IncorrectKind::NotAFounder
            | IncorrectKind::ClientAdmissionTagInvalid | IncorrectKind::ClientAdmissionTagTooLarge) => PageLossKindTag::Other,
        Kind::NotFound(NotFoundKind::NotFound | NotFoundKind::FounderUndeclared | NotFoundKind::FenceRebuildUnknown
            | NotFoundKind::Database | NotFoundKind::Table | NotFoundKind::MissingObject | NotFoundKind::KeyExpired
            | NotFoundKind::CutUnsealable | NotFoundKind::IncompleteHistory | NotFoundKind::NoHead) => PageLossKindTag::Other,
        Kind::Unsupported(UnsupportedKind::Unsupported | UnsupportedKind::BehindSchema | UnsupportedKind::ReservationDisabled)
        | Kind::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule
            | ForbiddenKind::OutOfScope | ForbiddenKind::IdTaken | ForbiddenKind::ImmutableLineage | ForbiddenKind::NotOwner
            | ForbiddenKind::GrantRootRotationNotAuthorized | ForbiddenKind::ProtectedRowUnreadable
            | ForbiddenKind::ConstraintAboveWriter | ForbiddenKind::FenceEnrolledCellMove
            | ForbiddenKind::ReactionAuthorityRevoked | ForbiddenKind::NoStableActor | ForbiddenKind::ConfigurationDrift) => PageLossKindTag::Other,
        _ => transient_or_fault_loss_tag(kind),
    }
}

fn transient_or_fault_loss_tag(kind: &Kind) -> read_progress_step::PageLossKindTag {
    use read_progress_step::PageLossKindTag;
    match kind {
        Kind::Busy(BusyKind::Busy | BusyKind::Overloaded(_) | BusyKind::ResourceExhausted | BusyKind::StagingExhausted
            | BusyKind::BasisAhead | BusyKind::ErasurePending | BusyKind::ErasureBehind | BusyKind::EraseStagingHeld
            | BusyKind::ErasureFenced | BusyKind::FlushPressure | BusyKind::LogFull | BusyKind::NeedReads
            | BusyKind::UncertifiedCoverage | BusyKind::ParkUnsettled | BusyKind::FencesUnenrolled
            | BusyKind::FenceRegistersUnavailable | BusyKind::FenceRegisterBehind | BusyKind::FenceRegisterRebuilt
            | BusyKind::FenceCensusUnsettled | BusyKind::SpanBusy | BusyKind::NoBirthPool)
        | Kind::Unavailable(UnavailableKind::Unavailable | UnavailableKind::Stopping | UnavailableKind::PeerIo
            | UnavailableKind::TerminalUnsealed | UnavailableKind::ReadRestartsExhausted
            | UnavailableKind::VectorUncalibrated | UnavailableKind::KeyMissing | UnavailableKind::OutcomeUnknown
            | UnavailableKind::LogUnavailable | UnavailableKind::SegmentExpired | UnavailableKind::ReplicationDiffers)
        | Kind::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::DeadlineExceeded
            | InterruptedKind::CompletionUnknown | InterruptedKind::Equivocated)
        | Kind::Fault(FaultKind::Internal | FaultKind::CorruptObject | FaultKind::KeyLost | FaultKind::Regressed
            | FaultKind::PlainCommitment | FaultKind::NonEraseRecord | FaultKind::DisposedMarkLost
            | FaultKind::ErasureIncident | FaultKind::UnrecordableDecision)
        | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. } | RouteRefusal::NotHere { .. }
            | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat)
        | Kind::Conflict(_) | Kind::Incorrect(_) | Kind::NotFound(_) | Kind::Unsupported(_) | Kind::Forbidden(_) => PageLossKindTag::Other,
    }
}

/// What `error` says of the state behind a page that a reader wants to continue, if it says something of it. Every kind is
/// listed, so a new one is judged where it is added.
fn page_loss(error: &Anomaly) -> Option<PageLoss> {
    let tag = match &error.kind {
        Kind::Conflict(conflict) => conflict_loss_tag(conflict),
        other => non_conflict_loss_tag(other),
    };
    read_progress_step::page_loss_from_tag(erased_since_basis(error), tag).map(|loss| match loss {
        read_progress_step::PageLossTag::Erased => PageLoss::Erased,
        read_progress_step::PageLossTag::Retired => PageLoss::Retired,
        read_progress_step::PageLossTag::Restored => PageLoss::Restored,
        read_progress_step::PageLossTag::Differs => PageLoss::Differs,
    })
}

/// The error that a read hears for `error`. One that goes on from an earlier page (`continues`) hears one refusal for each event
/// that ends the page, and the log has the cause.
pub fn page_refusal(continues: bool, error: Anomaly) -> Anomaly {
    let loss = page_loss(&error);
    match page_told(continues, loss) {
        PageTold::AsItIs => error,
        PageTold::BeginAgain => {
            tracing::info!(cause = ?loss, "A page could not be continued");
            rtdb_typed::query::page_ended()
        }
    }
}

/// The answer of `read`, which admits, captures and reads on its own. It runs once more where an erase outran the masks of its
/// first run, because nothing of that run left the server. What the first run counted into `report` is dropped.
pub(crate) async fn read_past_erase<T, F: Future<Output = Result<T>>>(
    report: Option<&rtdb_typed::read::ReadReport>, read: impl Fn() -> F,
) -> Result<T> {
    let first = read().await;
    let is_erased = first.as_ref().is_err_and(erased_since_basis);
    if read_progress_step::read_past_erase_retries(first.is_err(), is_erased) {
        if let Some(report) = report { report.discard(); }
        return read().await;
    }
    first
}

impl InflightBasis {
    pub fn of(basis: &impl EraseBasis) -> Self {
        let (head, restore) = basis.erase_head();
        Self { head, restore, masks: basis.erase_masks() }
    }

    pub(crate) fn require_family_unchanged(&self, masks: &LineageErasures) -> Result<()> {
        if masks.family_advanced_since(&self.masks) {
            return Err(Anomaly::from_code(rtdb_fold_core::errors::ERASED_SINCE_BASIS,
                "The held read missed a fork-family erasure; re-open it"));
        }
        Ok(())
    }

    fn ledger_deadline(&self, masks: &Arc<LineageErasures>) -> Result<Option<Timestamp>> {
        if Arc::ptr_eq(masks, &self.masks) { return Ok(None); }
        masks.earliest_unheld_deadline(&self.masks)
    }
}

/// Checks outstanding in-flight erasures against fresh signed keeper time: the work is served only while the witnessed
/// upper bound lies strictly before the earliest missed deadline less [`rtdb_fold_core::erasure::EraseInflight::DELIVERY_MARGIN`], so its round
/// provably began with enough margin to finish delivery before the deadline (X-7, per answer).
pub(crate) async fn check_erased_since(
    database: &crate::DatabaseHandle, basis: &InflightBasis,
) -> Result<rtdb_log::region_answer::RegionServed> {
    use rtdb_erase_ledger::retirement;
    let writes = &database.writes;
    let (meta, own_deadline, keeper_time) = writes.erase_inflight(basis.head, basis.restore).await?;
    let masks = &database.observe_family_mask().await?;
    basis.require_family_unchanged(masks)?;
    let site = writes.erase_site().await?;
    retirement::require_basis(&site.store, &site.domain, site.database, basis.head.position()).await?;
    for ancestor in meta.ancestors() {
        let database = uuid::Uuid::from_bytes(ancestor.database_id);
        let retired = retirement::frontier(&site.store, &site.domain, database).await?.map(|record| record.through);
        if read_progress_step::ancestor_retired_past_read(retired, basis.masks.ancestor_read_through_entry(ancestor.database_id)) {
            return Err(retirement::erase_retired());
        }
    }
    let ledger = basis.ledger_deadline(masks)?;
    let Some(deadline) = own_deadline.into_iter().chain(ledger).min() else { return database.require_region() };
    let witnessed = match keeper_time {
        Some(time) => time.witness_scope().await,
        None => Err(Anomaly::from_code(rtdb_log::errors::UNWITNESSED, "no seat")),
    };
    match witnessed {
        Ok(now) => {
            require_within(deadline, now.witnessed_upper())?;
            database.require_region()
        }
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
fn a_new_closure_constrains_delivery_without_an_own_erase() {
    let basis = InflightBasis { head: rtdb_value::coord::Cut::new([1; 16], 7), restore: None, masks: Arc::default() };
    assert_eq!(basis.ledger_deadline(&basis.masks).unwrap(), None);
    let mut masks = LineageErasures::default();
    masks.close_units([[1; 32]], Timestamp(50));
    masks.close_units([[2; 32]], Timestamp(40));
    assert_eq!(basis.ledger_deadline(&Arc::new(masks)).unwrap(), Some(Timestamp(40)));
}

#[cfg(test)]
#[test]
fn an_empty_erase_suffix_requires_the_captured_history() {
    use rtdb_value::coord::{Cut, SpaceId, Version};
    let store = rtdb_unit_store::memory::writer();
    let head = HeadState::empty(SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]),
        &store, rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        Default::default(), rtdb_keys::memory::lineage_keys());
    let captured = InflightBasis::of(&head);
    assert!(head.erases_since(captured.head, captured.restore).unwrap().is_empty());
    for stale in [
        InflightBasis { head: Cut::new([2; 16], 0), ..captured.clone() },
        InflightBasis { head: Cut::new([1; 16], 1), ..captured.clone() },
        InflightBasis { restore: Some(Version(1)), ..captured },
    ] {
        assert!(head.erases_since(stale.head, stale.restore).is_err());
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_read_that_an_erase_outran_runs_once_more_and_then_refuses() {
    let outran = || Anomaly::from_code(ERASED_SINCE_BASIS, "An erase outran the read");
    let other = || Anomaly::from_code(crate::errors::OPERATION_CANCELLED, "Operation was cancelled");
    for (refusals, runs, answers) in [(0, 1, true), (1, 2, true), (2, 2, false)] {
        let ran = std::cell::Cell::new(0);
        let answer = read_past_erase(None, || async {
            ran.set(ran.get() + 1);
            if ran.get() <= refusals { Err(outran()) } else { Ok(()) }
        }).await;
        assert_eq!((ran.get(), answer.is_ok()), (runs, answers));
        assert!(answer.err().is_none_or(|error| erased_since_basis(&error)));
    }
    let ran = std::cell::Cell::new(0);
    let refused = read_past_erase::<(), _>(None, || async {
        ran.set(ran.get() + 1);
        Err(other())
    }).await.unwrap_err();
    assert_eq!((ran.get(), refused.code), (1, crate::errors::OPERATION_CANCELLED));
}
