use std::{collections::VecDeque, sync::Arc};

use rtdb_format::journal::{Hold, Record, StoreHoldChange};
use rtdb_index::{
    catalog::{BoundedCatalog, CatalogEvent, PageCache},
    head::HeadState,
    store::{KeyRange, closure_fence::{check_unapplied_closures, needs_closure_check}},
};
use rtdb_store::ObjectStore;
use rtdb_stream_journal::{Epoch, HistoricalPublishedCut, JournalError, Lsn, Page, RetainedPrefix, WriterGrant, history::GrantHistory};
use rtdb_tx::transact::{Receipt, TransactState, TransactionRecord};
use rtdb_types::{Anomaly, Result, Timestamp, kernel::{Announce, ObjectRef, Pos}, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::journal::{Entry, Stream, journal_error, journal_head_regressed, journal_record_regressed, next, replay_order};
use crate::multi::{hold::Holds, store_hold::StoreHolds};

/// Maps journal positions to transaction positions.
/// Without in-database restores every database starts its positions at its own journal, so the offset is fixed at zero; the type stays so positions and LSNs are never mixed up.
#[derive(Clone, Copy, Default)]
pub(crate) struct JournalCoordinates {
    pub(crate) offset: u64,
}

impl JournalCoordinates {
    pub(crate) fn position(self, lsn: Lsn) -> Result<u64> {
        self.offset.checked_add(lsn.0).ok_or_else(|| invalid("The journal position overflows the basis"))
    }

    pub(crate) fn lsn(self, position: u64) -> Result<Lsn> {
        position.checked_sub(self.offset).map(Lsn)
            .ok_or_else(|| invalid("The basis precedes the journal suffix"))
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Rotation {
    /// The `Announce` the new key generation was announced under.
    pub(crate) cut: Lsn,
    pub(crate) generation: u64,
    pub(crate) committed: bool,
    pub(crate) retirement: Option<RetirementObservation>,
    pub(crate) retirement_armed: bool,
}

#[derive(Clone, Copy)]
pub(crate) struct RetirementObservation {
    pub(crate) observed_at: i64,
    pub(crate) unreadable_by: Option<i64>,
}

/// An applied `Announce` and its journal position.
#[derive(Clone)]
pub(crate) struct Announced {
    pub(crate) at: Lsn,
    pub(crate) announce: Announce,
    /// The top page the announcement names, written when the catalog folded its last event at `catalog_at`.
    pub(crate) root: ObjectRef,
    /// Trims keep this catalog record so a later open can still name the root.
    pub(crate) catalog_at: Lsn,
}

/// Why a replay stopped short of the position it was asked to reach.
pub(crate) enum ReplayError {
    /// The journal moved backwards (`rtdb/journal-regressed`): it ends below
    /// what this process applied, or holds another record at an applied position.
    Regressed(Anomaly),
    /// `resume` is the longest prefix replay had fully applied, which a later
    /// replay continues from instead of starting over.
    Failed { error: Anomaly, resume: Option<Box<Committed>> },
}

impl ReplayError {
    pub(crate) fn anomaly(self) -> Anomaly {
        match self {
            Self::Regressed(error) | Self::Failed { error, .. } => error,
        }
    }

    fn failed(error: Anomaly, resume: Option<Committed>) -> Self {
        // A state with no records was never seeded from the journal.
        let resume = resume.filter(|state| !state.records.is_empty()).map(Box::new);
        Self::Failed { error, resume }
    }
}

/// Where replay reads the catalog root it opens from.
#[derive(Clone)]
pub(crate) struct Catalogs {
    pub(crate) store: Arc<dyn ObjectStore>,
    pub(crate) cache: Arc<PageCache>,
}

/// The folded holder state through `head`: the transaction state over the head (live index, bounded catalog, fold metadata) and the control state of the retained journal.
/// Its memory is bounded by the unannounced budget: the live index holds only rows above the newest absorb, and `records` only the journal above the trim floor, which trails the newest `Announce` by at most one flush cut.
pub(crate) struct Committed {
    pub(crate) transactions: TransactState,
    pub(crate) floor: Lsn,
    pub(crate) journal_floor: Lsn,
    pub(crate) head: Lsn,
    pub(crate) epoch: Epoch,
    pub(crate) generation: u64,
    pub(crate) lease: Option<(Epoch, i64)>,
    pub(crate) released: Option<Epoch>,
    pub(crate) retired: Option<(Lsn, i64)>,
    pub(crate) records: Vec<Record>,
    record_charges: VecDeque<u64>,
    retained_bytes: u64,
    retained_bytes_complete: bool,
    pub(crate) rotation: Option<Rotation>,
    pub(crate) coordinates: JournalCoordinates,
    pub(crate) store_purge_floor: u64,
    pub(crate) store_holds: StoreHolds,
    /// The journal holds with no `Unhold` yet, which bound every trim (P7).
    pub(crate) holds: Holds,
    /// The `Announce` this state was opened from, whose `through` bounds the batches replay skipped.
    pub(crate) root: Option<Announced>,
    /// The previous and the newest applied `Announce`: the two recovery roots (K = 2).
    pub(crate) announces: Option<(Option<Announced>, Announced)>,
    /// The digest of the journal bytes at `head`, when this state read them.
    tail: Option<[u8; 32]>,
    /// The authenticated historical cut `(end, root)` whose full prefix through `head` this state verified.
    verified_cut: Option<(Lsn, [u8; 32])>,
}

/// For historical replay, every payload must be part of the one authenticated cut selected before replay began.
#[derive(Clone, Copy)]
struct ReplaySource<'a> {
    stream: &'a Stream,
    historical: Option<&'a HistoricalPublishedCut>,
    grants: Option<&'a GrantHistory>,
    allow_live_pages: bool,
}

impl<'a> ReplaySource<'a> {
    fn live(stream: &'a Stream) -> Self {
        Self { stream, historical: None, grants: None, allow_live_pages: true }
    }

    async fn retained_prefix(self) -> rtdb_stream_journal::Result<Option<RetainedPrefix>> {
        match self.historical {
            Some(cut) => Ok(Some(cut.prefix)),
            None => self.stream.retained_prefix().await,
        }
    }

    async fn read(self, from: Lsn) -> rtdb_stream_journal::Result<Page> {
        match self.historical {
            Some(cut) => {
                if self.allow_live_pages
                    && from >= cut.prefix.floor
                    && from <= cut.prefix.head
                    && let Ok(mut page) = self.stream.read(from).await
                    && page.floor == cut.prefix.floor
                    && page.head >= cut.prefix.head
                    && page.records.first().is_some_and(|(lsn, _)| *lsn == from)
                {
                    page.records.retain(|(lsn, _)| *lsn <= cut.prefix.head);
                    page.head = cut.prefix.head;
                    return Ok(page);
                }
                self.read_historical(cut, from).await
            }
            None => self.stream.read(from).await,
        }
    }

    async fn read_historical(self, cut: &HistoricalPublishedCut, at: Lsn) -> rtdb_stream_journal::Result<Page> {
        let prefix = cut.prefix;
        if at < prefix.floor {
            return Err(JournalError::Trimmed { floor: prefix.floor });
        }
        let records = if at <= prefix.head {
            let journal = self.stream.history.as_ref().ok_or(JournalError::Unavailable)?;
            let (bytes, _) = match journal.read_historical_record(&cut.proof, at).await {
                // Restart the inspection with a new proved cut if the bytes
                // were trimmed after this cut was selected.
                Err(JournalError::Trimmed { .. }) => return Err(JournalError::Unavailable),
                result => result?,
            };
            vec![(at, bytes)]
        } else {
            Vec::new()
        };
        Ok(Page { floor: prefix.floor, records, head: prefix.head })
    }
}

/// A decoded retained record, held only while open chooses its root.
struct Decoded {
    at: Lsn,
    entry: Entry,
    charge: u64,
    digest: [u8; 32],
}

impl Committed {
    /// Certify an unchanged complete prefix without moving it into replay.
    pub(crate) async fn verify_unchanged_head(&self, stream: &Stream) -> Result<bool> {
        if !self.retained_bytes_complete || self.tail.is_none() {
            return Ok(false);
        }
        let head = stream.head().await?;
        if head < self.head {
            return Err(journal_head_regressed(head, self.head));
        }
        if head > self.head {
            return Ok(false);
        }
        let page = match stream.read(self.head).await {
            Ok(page) => page,
            Err(JournalError::Trimmed { .. }) => return Ok(false),
            Err(error) => return Err(journal_error(error)),
        };
        if page.head < self.head {
            return Err(journal_head_regressed(page.head, self.head));
        }
        if page.head != self.head || page.floor != self.journal_floor {
            return Ok(false);
        }
        let [(at, bytes)] = page.records.as_slice() else { return Ok(false); };
        if *at != self.head {
            return Ok(false);
        }
        if !self.replayed(stream, *at, bytes).await? {
            return Err(journal_record_regressed(*at));
        }
        Ok(true)
    }

    /// A state over `head`, with no journal record applied yet.
    fn over(head: HeadState, floor: Lsn, root: Option<Announced>) -> Self {
        let announces = root.clone().map(|root| (None, root));
        Self {
            transactions: TransactState::new(head),
            floor,
            journal_floor: floor,
            head: Lsn(floor.0 - 1),
            epoch: Epoch(0),
            generation: 1,
            lease: None,
            released: None,
            retired: None,
            records: Vec::new(),
            record_charges: VecDeque::new(),
            retained_bytes: 0,
            retained_bytes_complete: true,
            rotation: None,
            coordinates: JournalCoordinates::default(),
            store_purge_floor: 0,
            store_holds: StoreHolds::default(),
            holds: Holds::default(),
            root,
            announces,
            tail: None,
            verified_cut: None,
        }
    }

    pub(crate) fn empty_for(database: Uuid, catalogs: &Catalogs, floor: Lsn) -> Self {
        Self::over(crate::head::empty(database, catalogs), floor, None)
    }

    pub(crate) async fn read_through(
        stream: &Stream,
        catalogs: &Catalogs,
        end: Lsn,
        previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        if stream.ordered_writer_grants {
            let (cut, previous) = Self::current_grant_history(stream, end, previous).await?;
            return Self::read_historical_to(stream, catalogs, &cut, end, previous, true).await;
        }
        Self::read_prefix(ReplaySource::live(stream), catalogs, end, previous, None).await
    }

    pub(crate) async fn read_published(
        stream: &Stream, catalogs: &Catalogs, published: RetainedPrefix, previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        let initial_retained = previous.is_none().then_some(published);
        Self::read_prefix(ReplaySource::live(stream), catalogs, published.head, previous, initial_retained).await
    }

    pub(crate) async fn read_historical(
        stream: &Stream, catalogs: &Catalogs, cut: &HistoricalPublishedCut, previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        Self::read_historical_to(stream, catalogs, cut, cut.prefix.head, previous, false).await
    }

    async fn read_historical_to(
        stream: &Stream, catalogs: &Catalogs, cut: &HistoricalPublishedCut, end: Lsn,
        mut previous: Option<Self>, allow_live_pages: bool,
    ) -> std::result::Result<Self, ReplayError> {
        if cut.proof.stream() != stream.id || cut.proof.end() != cut.prefix.head {
            return Err(ReplayError::failed(journal_error(JournalError::Corrupted), previous));
        }
        let Some(journal) = &stream.history else {
            return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous));
        };
        let grants = match cut.proof.verified_grant_history(journal.anchor()) {
            Ok(grants) => grants,
            Err(_) => return Err(ReplayError::failed(journal_error(JournalError::Corrupted), previous)),
        };
        let cut_identity = (cut.proof.end(), cut.proof.root());
        if allow_live_pages
            && end == cut.prefix.head
            && let Some(mut state) = previous.take_if(|state| {
                state.retained_bytes_complete
                    && state.head == cut.proof.end()
                    && state.journal_floor == cut.prefix.floor
                    && state.verified_cut == Some(cut_identity)
            })
        {
            if let Some(grant) = grants.tip() {
                state.apply_writer_grant(grant);
            }
            state.holds.discard_trimmed(state.journal_floor);
            return Ok(state);
        }
        let source = ReplaySource { stream, historical: Some(cut), grants: Some(&grants), allow_live_pages };
        let mut state = Self::read_prefix(source, catalogs, end, previous, None).await?;
        if state.head == cut.proof.end() {
            state.verified_cut = Some(cut_identity);
        }
        Ok(state)
    }

    async fn current_grant_history(stream: &Stream, minimum: Lsn, previous: Option<Self>)
        -> std::result::Result<(HistoricalPublishedCut, Option<Self>), ReplayError>
    {
        let Some(journal) = &stream.history else {
            return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous));
        };
        let cut = match journal.historical_published_cut(stream.id).await {
            Ok(cut) if cut.prefix.head >= minimum => cut,
            Ok(_) => return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous)),
            Err(error) => return Err(ReplayError::failed(journal_error(error), previous)),
        };
        Ok((cut, previous))
    }

    pub(crate) fn apply_writer_grant(&mut self, grant: WriterGrant) {
        if let Some(expires) = grant.expires {
            self.lease = Some((grant.generation, expires));
            self.released = grant.release.map(|_| grant.generation);
        } else if grant.release.is_some() {
            self.released = Some(grant.generation);
        }
    }

    pub(crate) async fn read_head(
        stream: &Stream, catalogs: &Catalogs, previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        if stream.ordered_writer_grants {
            let Some(journal) = &stream.history else {
                return Err(ReplayError::failed(journal_error(JournalError::Unavailable), previous));
            };
            let cut = match journal.historical_published_cut(stream.id).await {
                Ok(cut) => cut,
                Err(error) => return Err(ReplayError::failed(journal_error(error), previous)),
            };
            return Self::read_historical_to(stream, catalogs, &cut, cut.prefix.head, previous, true).await;
        }
        let retained = if previous.is_none() {
            stream.retained_prefix().await.map_err(|error| ReplayError::failed(journal_error(error), None))?
        } else {
            None
        };
        let end = match retained {
            Some(retained) => retained.head,
            None => match stream.head().await {
                Ok(end) => end,
                Err(error) => return Err(ReplayError::failed(error, previous)),
            },
        };
        Self::read_prefix(ReplaySource::live(stream), catalogs, end, previous, retained).await
    }

    /// Continues `previous` to `end`, or opens per §2.9 when there is none: the newest `Announce` at or below `end`, `BoundedCatalog::install` of its root, then the retained records above it.
    async fn read_prefix(
        source: ReplaySource<'_>,
        catalogs: &Catalogs,
        end: Lsn,
        mut previous: Option<Self>,
        mut initial_retained: Option<RetainedPrefix>,
    ) -> std::result::Result<Self, ReplayError> {
        let stream = source.stream;
        if let Some(state) = previous.as_ref().filter(|state| state.head > end) {
            return Err(ReplayError::Regressed(journal_head_regressed(end, state.head)));
        }
        let Some(mut state) = previous.take() else {
            return Self::open(source, catalogs, end, initial_retained.take()).await;
        };
        // The first page re-reads the last applied record and checks that it is still there.
        let mut verify = (!state.records.is_empty()).then_some(state.head);
        let mut from = match verify {
            Some(head) => head,
            None => next(state.head).map_err(|error| ReplayError::failed(error, None))?,
        };
        loop {
            let page = match source.read(from).await {
                Ok(page) => page,
                Err(error @ JournalError::Trimmed { floor }) => {
                    match replay_order::after_trim(from.0, verify.map(|at| at.0), end.0, floor.0) {
                        replay_order::TrimProgress::RetainPrefix => {
                            verify = None;
                            from = floor;
                            state.trim_to(floor);
                            continue;
                        }
                        // The records this state needs were trimmed: open again from the newest root.
                        replay_order::TrimProgress::Restart => return Self::open(source, catalogs, end, None).await,
                        replay_order::TrimProgress::Unavailable => {
                            return Err(ReplayError::failed(journal_error(error), Some(state)));
                        }
                    }
                }
                Err(error) => return Err(ReplayError::failed(journal_error(error), Some(state))),
            };
            if page.floor == Lsn(0) || page.head < Lsn(page.floor.0 - 1) {
                return Err(ReplayError::failed(invalid("The journal page has invalid bounds"), Some(state)));
            }
            if page.floor > state.floor {
                state.trim_to(page.floor);
            }
            state.journal_floor = page.floor;
            let mut records = page.records.into_iter().take_while(|(lsn, _)| *lsn <= end);
            if let Some(at) = verify.take() {
                let Some((lsn, bytes)) = records.next().filter(|(lsn, _)| {
                    replay_order::admits_page_position(page.floor.0, page.head.0, end.0, at.0, lsn.0)
                }) else {
                    return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state)));
                };
                match state.replayed(stream, lsn, &bytes).await {
                    Ok(true) => state.tail = Some(Sha256::digest(&bytes).into()),
                    Ok(false) => return Err(ReplayError::Regressed(journal_record_regressed(at))),
                    Err(error) => return Err(ReplayError::failed(error, Some(state))),
                }
            }
            for (lsn, bytes) in records {
                if !replay_order::following(state.head.0).is_some_and(|expected| {
                    replay_order::admits_page_position(page.floor.0, page.head.0, end.0, expected, lsn.0)
                }) {
                    return Err(ReplayError::failed(invalid("The journal page does not supply the next record"), Some(state)));
                }
                let (entry, charge) = match stream.decode_charged(lsn, &bytes).await {
                    Ok(entry) => entry,
                    Err(error) => return Err(ReplayError::failed(error, Some(state))),
                };
                if let Some(grant) = source.grants.and_then(|history| history.before(lsn)) {
                    state.apply_writer_grant(grant);
                }
                if let Err(error) = crate::head::make_resident(state.transactions.head(), &entry.record).await {
                    return Err(ReplayError::failed(error, Some(state)));
                }
                // A failed entry may have applied part of itself, so the state
                // is no longer a prefix of the journal.
                state.apply(lsn, entry, charge).map_err(|error| ReplayError::failed(error, None))?;
                state.tail = Some(Sha256::digest(&bytes).into());
            }
            match replay_order::after_page(from.0, state.head.0, end.0) {
                replay_order::PageProgress::Complete => {
                    if page.head == end
                        && let Some(grant) = source.grants.and_then(GrantHistory::tip)
                    {
                        state.apply_writer_grant(grant);
                    }
                    state.holds.discard_trimmed(state.journal_floor);
                    return Ok(state);
                }
                replay_order::PageProgress::Fetch(following) => from = Lsn(following),
                replay_order::PageProgress::Unavailable => {
                    return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state)));
                }
            }
        }
    }

    /// Opens at `end` (§2.9).
    /// The retained suffix is at most one flush cut plus the unannounced budget, so reading all of it before choosing the root is bounded by configuration.
    async fn open(
        source: ReplaySource<'_>, catalogs: &Catalogs, end: Lsn, retained: Option<RetainedPrefix>,
    ) -> std::result::Result<Self, ReplayError> {
        let stream = source.stream;
        let retained = match retained {
            Some(retained) => Some(retained),
            None => source.retained_prefix().await.map_err(|error| ReplayError::failed(journal_error(error), None))?,
        };
        let mut from = retained.map_or(Lsn(1), |retained| retained.floor);
        let mut floor = None;
        let mut decoded: Vec<Decoded> = Vec::new();
        while decoded.last().map_or(from <= end, |last| last.at < end) {
            let page = match source.read(from).await {
                Ok(page) => page,
                Err(JournalError::Trimmed { floor: trimmed }) if decoded.is_empty() => {
                    from = trimmed;
                    continue;
                }
                // A trim during the read moved the floor past records already decoded.
                Err(JournalError::Trimmed { .. }) => return Box::pin(Self::open(source, catalogs, end, None)).await,
                Err(error) => return Err(ReplayError::failed(journal_error(error), None)),
            };
            if page.floor == Lsn(0) || page.head < Lsn(page.floor.0 - 1) {
                return Err(ReplayError::failed(invalid("The journal page has invalid bounds"), None));
            }
            floor.get_or_insert(page.floor);
            if page.records.is_empty() {
                if page.head < end {
                    return Err(ReplayError::failed(journal_error(JournalError::Unavailable), None));
                }
                break;
            }
            for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= end) {
                let expected = decoded.last().map_or(Some(page.floor.max(from).0), |last| replay_order::following(last.at.0));
                if expected != Some(lsn.0) {
                    return Err(ReplayError::failed(invalid("The journal page does not supply the next record"), None));
                }
                let (entry, charge) = stream.decode_charged(lsn, &bytes).await
                    .map_err(|error| ReplayError::failed(error, None))?;
                decoded.push(Decoded { at: lsn, entry, charge, digest: Sha256::digest(&bytes).into() });
            }
            from = match decoded.last() {
                Some(last) => next(last.at).map_err(|error| ReplayError::failed(error, None))?,
                None => break,
            };
        }
        let floor = floor.unwrap_or(from);
        let mut catalog_at = None;
        let mut root = None;
        for decoded in &decoded {
            match &decoded.entry.record {
                Record::Publish(_) | Record::Removed { .. } => catalog_at = Some(decoded.at),
                Record::Announce(announce) => {
                    let catalog_at = catalog_at.ok_or_else(|| ReplayError::failed(
                        invalid("The retained journal does not hold the catalog record its announced root was written at"), None))?;
                    let position = Pos(stream_position(catalog_at));
                    root = Some(Announced {
                        at: decoded.at,
                        announce: announce.clone(),
                        root: crate::head::root(stream.database, position, announce),
                        catalog_at,
                    });
                }
                _ => {}
            }
        }
        if root.is_none() && floor != Lsn(1) {
            return Err(ReplayError::failed(invalid("The retained journal names no announced catalog root"), None));
        }
        let head = match &root {
            Some(root) => {
                let catalog = BoundedCatalog::install(root.root, &catalogs.store, Arc::clone(&catalogs.cache))
                    .await.map_err(|error| ReplayError::failed(error, None))?;
                if catalog.top_digest() != root.announce.root {
                    return Err(ReplayError::failed(invalid("The installed catalog does not match its announcement"), None));
                }
                crate::head::open(stream.database, catalog, &root.announce).map_err(|error| ReplayError::failed(error, None))?
            }
            None => crate::head::empty(stream.database, catalogs),
        };
        let mut state = Self::over(head, floor, root);
        for Decoded { at, entry, charge, digest } in decoded {
            if let Some(grant) = source.grants.and_then(|history| history.before(at)) {
                state.apply_writer_grant(grant);
            }
            crate::head::make_resident(state.transactions.head(), &entry.record).await
                .map_err(|error| ReplayError::failed(error, None))?;
            state.apply(at, entry, charge).map_err(|error| ReplayError::failed(error, None))?;
            state.tail = Some(digest);
        }
        if state.head < end {
            return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state)));
        }
        if let Some(grant) = source.grants.and_then(GrantHistory::tip) {
            state.apply_writer_grant(grant);
        }
        state.holds.discard_trimmed(state.journal_floor);
        Ok(state)
    }

    /// Drops the records a trim below `floor` removed.
    fn trim_to(&mut self, floor: Lsn) {
        let removed = usize::try_from(floor.0.saturating_sub(self.floor.0)).unwrap_or(usize::MAX).min(self.records.len());
        self.records.drain(..removed);
        self.record_charges.drain(..removed);
        self.retained_bytes = self.record_charges.iter().sum();
        self.retained_bytes_complete = true;
        self.floor = floor;
        self.journal_floor = floor;
        if let Some((previous, _)) = self.announces.as_mut()
            && previous.as_ref().is_some_and(|previous| previous.at < floor)
        {
            *previous = None;
        }
        self.holds.discard_trimmed(floor);
    }

    /// The batch position through which the opened root already holds every batch.
    fn rooted_through(&self) -> Option<u64> {
        self.root.as_ref().map(|root| root.announce.through.0)
    }

    pub(crate) fn changes_lost_through(&self, through: Lsn) -> Result<u64> {
        self.coordinates.position(through)
    }

    pub(crate) fn retained_bytes(&self) -> Option<u64> {
        self.retained_bytes_complete.then_some(self.retained_bytes)
    }

    pub(crate) fn retained_records(&self) -> u64 {
        self.head.0.saturating_sub(self.journal_floor.0 - 1)
    }

    pub(crate) fn retained_changes_after(&self) -> Result<u64> {
        Ok(self.changes_lost_through(Lsn(self.floor.0 - 1))?
            .max(self.rooted_through().unwrap_or(0))
            .max(self.store_purge_floor)
            .max(self.transactions.head().meta.store_history_floor()))
    }

    /// Validate a materialized Store reply against the current journal, without applying its suffix.
    pub(crate) async fn require_retained_store_delivery(&self, stream: &Stream, oldest: Basis, served: Basis, ranges: &[KeyRange]) -> Result<()> {
        let meta = &self.transactions.head().meta;
        let floor = self.store_purge_floor.max(meta.store_history_floor());
        if oldest.position() < floor {
            return Err(store_delivery_expired());
        }
        meta.require_store_closure_ready_at(ranges, served)?;
        let check_closures = ranges.iter().any(needs_closure_check);
        let end = stream.head().await?;
        if end < self.head {
            return Err(journal_head_regressed(end, self.head));
        }
        let verify_seed = !self.records.is_empty();
        if end == self.head && !verify_seed {
            return Ok(());
        }
        let from = if verify_seed { self.head } else { next(self.head)? };
        let page = stream.read(from).await.map_err(journal_error)?;
        let mut expected = from;
        for (lsn, bytes) in page.records.into_iter().take_while(|(lsn, _)| *lsn <= end) {
            if lsn != expected {
                return Err(journal_error(JournalError::Unavailable));
            }
            if verify_seed && lsn == self.head {
                if !self.replayed(stream, lsn, &bytes).await? {
                    return Err(journal_record_regressed(self.head));
                }
            } else {
                // This scan admits no transaction effects. Timed transaction
                // sidecars are verified by replay when it applies the prefix.
                match stream.decode_unproven(lsn, &bytes).await?.record {
                    Record::Tx { payload, .. } if check_closures => {
                        if let TransactionRecord::Tx(tx) = TransactionRecord::decode(&payload)? {
                            check_unapplied_closures(tx.effects(), ranges)?;
                        }
                    }
                    Record::StorePurgeFloor { keep_from, .. } | Record::StorePurgeReclaim { keep_from, .. }
                        if oldest.position() < keep_from => return Err(store_delivery_expired()),
                    Record::DeploymentRetirement { .. } => return Err(Anomaly::new(
                        rtdb_types::AnomalyCategory::NotFound, "rtdb/deployment-retired",
                        "The deployment has permanently closed admission",
                    )),
                    _ => {},
                }
            }
            if lsn == end {
                return Ok(());
            }
            expected = next(lsn)?;
        }
        Err(Anomaly::new(rtdb_types::AnomalyCategory::Unavailable, "rtdb/follower-unavailable",
            "The assigned follower must catch up before it can confirm the Store floor"))
    }

    /// Records the digest of the journal bytes of the record just applied at the head.
    pub(crate) fn read_back(&mut self, digest: [u8; 32]) {
        self.tail = Some(digest);
    }

    /// Whether `bytes` at `lsn`, the head, are the record this state applied there.
    async fn replayed(&self, stream: &Stream, lsn: Lsn, bytes: &[u8]) -> Result<bool> {
        if let Some(tail) = self.tail {
            return Ok(<[u8; 32]>::from(Sha256::digest(bytes)) == tail);
        }
        // A state that applied its head without the journal bytes compares the record decoded.
        let entry = stream.decode(lsn, bytes).await?;
        Ok(entry.epoch == self.epoch && entry.generation == self.generation
            && self.records.last() == Some(&entry.record))
    }

    /// Whether a batch record at `lsn` is already in the opened root's catalog.
    fn rooted(&self, lsn: Lsn) -> Result<bool> {
        let position = self.coordinates.position(lsn)?;
        Ok(self.rooted_through().is_some_and(|through| position <= through))
    }

    /// Whether a catalog record at `lsn` is already folded into the opened root.
    fn rooted_catalog(&self, lsn: Lsn) -> bool {
        self.root.as_ref().is_some_and(|root| lsn <= root.at)
    }

    /// Steps the catalog, whose touched tables `head::make_resident` already loaded.
    fn step_catalog(&mut self, lsn: Lsn, event: CatalogEvent) -> Result<()> {
        let at = Pos(self.coordinates.position(lsn)?);
        let stepped = crate::head::step(self.transactions.head(), at, &event)?;
        self.transactions.set_head(stepped);
        Ok(())
    }

    pub(crate) fn apply(&mut self, lsn: Lsn, entry: Entry, charge: u64) -> Result<Option<Receipt>> {
        if !replay_order::admits_entry(next(self.head)?.0, lsn.0, self.epoch.0, entry.epoch.0) {
            return Err(invalid("The journal records are out of order"));
        }
        if self.released == Some(entry.epoch) {
            return Err(invalid("A released writer epoch cannot append again"));
        }
        if self.retired.is_some() {
            return Err(invalid("A retired deployment cannot append again"));
        }
        if let Some(rotation) = self.rotation
            && !rotation.committed
            && lsn > rotation.cut
            && !matches!(&entry.record, Record::KeyRotate { .. })
        {
            return Err(invalid("The rotated announcement is awaiting key rotation"));
        }
        let mut receipt = None;
        let generation = match &entry.record {
            Record::Commissioned => {
                if lsn != Lsn(1) || entry.generation != 1 {
                    return Err(invalid("Commissioning requires the first record of a fresh history"));
                }
                self.generation
            }
            Record::Tx { payload, .. } => {
                let record = TransactionRecord::decode(payload)?;
                if !matches!(&record, TransactionRecord::Tx(_)) {
                    return Err(invalid("A Tx envelope must contain a resolved transaction"));
                }
                if !self.rooted(lsn)? {
                    receipt = self.transactions.apply(self.coordinates.position(lsn)?, record)?;
                }
                self.generation
            }
            Record::Settle { tx_lsn } | Record::Refuse { tx_lsn } => {
                if !self.rooted(lsn)? {
                    let tx_lsn = self.coordinates.position(Lsn(*tx_lsn))?;
                    let record = match &entry.record {
                        Record::Settle { .. } => TransactionRecord::Settle { tx_lsn },
                        _ => TransactionRecord::Refuse { tx_lsn },
                    };
                    receipt = self.transactions.apply(self.coordinates.position(lsn)?, record)?;
                }
                self.generation
            }
            Record::Publish(publication) => {
                if !self.rooted_catalog(lsn) {
                    self.step_catalog(lsn, crate::head::publish_event(publication)?)?;
                }
                self.generation
            }
            Record::Removed { names } => {
                if !self.rooted_catalog(lsn) {
                    self.step_catalog(lsn, CatalogEvent::Removed(names.clone()))?;
                }
                self.generation
            }
            Record::Announce(announce) => {
                if !self.rooted_catalog(lsn) {
                    if self.transactions.head().catalog.top_digest() != announce.root {
                        return Err(invalid("The announcement names a catalog root other than the applied one"));
                    }
                    if entry.generation != self.generation {
                        if self.generation.checked_add(1) != Some(entry.generation) {
                            return Err(invalid("The announcement skips a key generation"));
                        }
                        self.rotation = Some(Rotation {
                            cut: lsn,
                            generation: entry.generation,
                            committed: false,
                            retirement: None,
                            retirement_armed: false,
                        });
                    }
                    let catalog = &self.transactions.head().catalog;
                    let newest = Announced {
                        at: lsn,
                        announce: announce.clone(),
                        root: ObjectRef { name: catalog.top_name(), digest: announce.root },
                        catalog_at: self.coordinates.lsn(catalog.at().0)?,
                    };
                    self.announces = Some(match self.announces.take() {
                        Some((_, current)) => (Some(current), newest),
                        None => (None, newest),
                    });
                }
                entry.generation
            }
            Record::Lease { until } => {
                if self.lease.is_some_and(|(epoch, old)| entry.epoch == epoch && *until <= old) {
                    return Err(invalid("The writer lease did not advance"));
                }
                self.lease = Some((entry.epoch, *until));
                self.generation
            }
            Record::WriterRelease { lease_until } | Record::HoldingRelease { lease_until, .. } => {
                if self.lease != Some((entry.epoch, *lease_until))
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                    || self.rotation.is_some_and(|rotation| !rotation.retirement_armed)
                {
                    return Err(invalid("Writer release does not close a settled current lease"));
                }
                if let Record::HoldingRelease { hold, .. } = &entry.record {
                    self.holds.hold(Hold { id: *hold, from: lsn.0, until: None }, lsn.0)?;
                }
                self.lease = None;
                self.released = Some(entry.epoch);
                self.generation
            }
            Record::DeploymentRetirement { lease_until } => {
                if self.lease != Some((entry.epoch, *lease_until))
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                    || self.rotation.is_some_and(|rotation| !rotation.retirement_armed)
                    || self.transactions.head().meta.has_custody_groups()
                {
                    return Err(invalid("Deployment retirement requires a settled writer and custody closure"));
                }
                self.lease = None;
                self.retired = Some((lsn, *lease_until));
                self.generation
            }
            Record::StorePurgeFloor { since, keep_from } | Record::StorePurgeReclaim { since, keep_from, .. } => {
                if let Record::StorePurgeReclaim { clock, .. } = &entry.record
                    && (!clock.covers_census() || self.lease.is_none_or(|(_, until)| clock.lower_bound_micros >= until))
                {
                    return Err(invalid("The Store purge clock is outside its settled writer lease"));
                }
                let reclaim = matches!(&entry.record, Record::StorePurgeReclaim { .. });
                let meta = &self.transactions.head().meta;
                let advances = *keep_from > self.store_purge_floor || reclaim && *keep_from > meta.store_history_floor();
                if !advances
                    || self.lease.map(|(epoch, _)| epoch) != Some(entry.epoch)
                    || entry.generation != self.generation
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                {
                    return Err(invalid("The store purge floor must advance at a settled writer cut"));
                }
                meta.check_store_purge_guards(*since, *keep_from, &[])?;
                let lower = match &entry.record {
                    Record::StorePurgeReclaim { clock, .. } => clock.lower_bound_micros,
                    _ => i64::MIN,
                };
                self.store_holds.check_floor(*keep_from, lower)?;
                self.store_holds.expire(lower);
                if reclaim {
                    self.transactions.reclaim_store_history(*keep_from);
                }
                self.store_purge_floor = self.store_purge_floor.max(*keep_from);
                self.generation
            }
            Record::StoreHold { change, lower_bound_micros } => {
                if self.lease.is_none_or(|(epoch, until)| epoch != entry.epoch || *lower_bound_micros >= until)
                    || self.generation != entry.generation
                    || self.transactions.recover_pending().is_some()
                    || self.transactions.pending_erasure().is_some()
                {
                    return Err(invalid("A Store hold requires a settled writer and clock"));
                }
                let head = self.transactions.head();
                let hold = match change {
                    StoreHoldChange::Retain(hold) | StoreHoldChange::Release(hold)
                        | StoreHoldChange::DrainedWatch { turn: hold, .. } => hold,
                };
                if hold.basis.incarnation() != head.cut().basis.incarnation() {
                    return Err(invalid("A Store hold belongs to another incarnation"));
                }
                if matches!(change, StoreHoldChange::Retain(_)) {
                    if head.meta.has_custody_groups() || head.meta.has_visibility_history() {
                        return Err(invalid("The ordered-bytes store serves only an unlabelled database"));
                    }
                    if hold.basis.position() < self.store_purge_floor.max(head.meta.store_history_floor()) {
                        return Err(store_delivery_expired());
                    }
                }
                self.store_holds.apply(*change, *lower_bound_micros)?;
                self.generation
            }
            Record::KeyRotate { generation, at } => {
                let rotation = self
                    .rotation
                    .as_mut()
                    .filter(|rotation| {
                        !rotation.committed
                            && rotation.cut == Lsn(*at)
                            && rotation.generation == *generation
                    })
                    .ok_or_else(|| invalid("Key rotation has no announcement in its generation"))?;
                if rotation.cut.0.checked_add(1) != Some(lsn.0) {
                    return Err(invalid("Key rotation must follow its announcement"));
                }
                rotation.committed = true;
                *generation
            }
            Record::KeyRetirement { generation, rotation_lsn, observed_at, unreadable_by, armed } => {
                let rotation = self.rotation.as_mut().filter(|rotation| {
                    rotation.committed
                        && rotation.generation == *generation
                        && rotation.cut.0.checked_add(1) == Some(*rotation_lsn)
                }).ok_or_else(|| invalid("Key retirement does not match an unfenced rotation"))?;
                if unreadable_by.is_some_and(|deadline| deadline < *observed_at) {
                    return Err(invalid("The key retirement deadline precedes the rotation observation"));
                }
                if *armed {
                    let deadline = unreadable_by.ok_or_else(|| invalid("The armed retirement has no deadline"))?;
                    if rotation.retirement_armed || !rotation.retirement.is_some_and(|prior| {
                        prior.observed_at == *observed_at && prior.unreadable_by.is_none_or(|prior| prior == deadline)
                    }) {
                        return Err(invalid("The armed retirement changed the observed deadline"));
                    }
                    rotation.retirement_armed = true;
                    if let Some(basis) = self.transactions.pending_erasure() {
                        self.transactions.arm_erasure(basis, Timestamp(deadline))?;
                    }
                } else {
                    if rotation.retirement.is_some() {
                        return Err(invalid("The rotation already has a retirement observation"));
                    }
                    rotation.retirement = Some(RetirementObservation { observed_at: *observed_at, unreadable_by: *unreadable_by });
                }
                self.generation
            }
            // Pins name objects for the store's reachability; the holder folds nothing from them.
            Record::Pin(_) | Record::Unpin { .. } => self.generation,
            Record::Hold(hold) => {
                self.holds.hold(*hold, lsn.0)?;
                self.generation
            }
            Record::Unhold { id } => {
                self.holds.unhold(*id)?;
                self.generation
            }
        };
        if generation != entry.generation {
            return Err(invalid("The journal record uses an unexpected key generation"));
        }
        self.generation = generation;
        self.epoch = entry.epoch;
        self.head = lsn;
        self.tail = None;
        self.verified_cut = None;
        self.records.push(entry.record);
        self.record_charges.push_back(charge);
        self.retained_bytes += charge;
        Ok(receipt)
    }
}

fn store_delivery_expired() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::NotFound, "rtdb/cursor-expired",
        "The requested basis precedes the retained store history")
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/multi-replay", message)
}

/// Journal positions and batch positions coincide (`JournalCoordinates::offset` is zero).
fn stream_position(lsn: Lsn) -> u64 {
    lsn.0
}
