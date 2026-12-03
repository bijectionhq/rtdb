use std::{collections::VecDeque, sync::Arc};

use rtdb_format::journal::{Hold, Record, StoreHoldChange};
use rtdb_index::{
    catalog::{BoundedCatalog, CatalogEvent, FoldImage, PageCache},
    fold_meta::{FoldMeta, FoldMetaEffect, KeptFork, PinnedRoot, Restore},
    head::HeadState,
    store::{KeyRange, closure_fence::{check_unapplied_closures, needs_closure_check}},
};
use rtdb_store::ObjectStore;
use rtdb_stream_journal::{Epoch, JournalError, Lsn};
use rtdb_tx::transact::{Receipt, TransactState, TransactionRecord};
use rtdb_types::{Anomaly, Result, Timestamp, TransactionKey, kernel::{Announce, Cut, Lineage, ObjectRef, Pos}, rtdb_v1::Basis};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::journal::{Entry, Stream, journal_error, journal_head_regressed, journal_record_regressed, next, replay_order};
use crate::multi::{hold::Holds, store_hold::StoreHolds};

/// Maps virtual journal positions to application positions, starting at the parent cut for a fork.
#[derive(Clone, Copy)]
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
    /// The top page the announcement names.
    pub(crate) root: ObjectRef,
}

impl Announced {
    /// Whether `announce` names this root again: a root is its `through` and its digest together, and an equal image
    /// announced at a later `through` is another root.
    fn names_root_of(&self, announce: &Announce) -> bool {
        (self.announce.through, self.announce.root) == (announce.through, announce.root)
    }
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
    /// The budget the transaction state's decisions charge.
    pub(crate) memory: Arc<rtdb_types::MemoryBudget>,
    /// The caps on the fold metadata's maps, which an installed root does not carry.
    pub(crate) fold_meta_limits: rtdb_index::fold_meta::FoldMetaLimits,
    /// The key of the database's lineage, which every head it opens derives iids under.
    pub(crate) lineage_keys: rtdb_types::LineageKeys,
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
    /// The parent root this incarnation was forked from, when its first record is `Forked`.
    pub(crate) forked: Option<(Uuid, ForkPin)>,
    pub(crate) records: Vec<Record>,
    record_charges: VecDeque<u64>,
    retained_bytes: u64,
    retained_bytes_complete: bool,
    pub(crate) rotation: Option<Rotation>,
    pub(crate) coordinates: JournalCoordinates,
    pub(crate) store_purge_floor: u64,
    /// The journal holds with no `Unhold` yet, which bound every trim (P7).
    pub(crate) holds: Holds,
    /// The `Announce` this state was opened from, whose `through` bounds the records replay skipped.
    pub(crate) root: Option<Announced>,
    /// The previous and the newest applied `Announce`: the two recovery roots (K = 2).
    pub(crate) announces: Option<(Option<Announced>, Announced)>,
    /// The flush cut whose `FlushCut` is applied and whose `Announce` is not.
    pub(crate) cut: Option<PendingCut>,
    /// The catalog the newest root names: the base the next cut writes its page delta against.
    pub(crate) root_catalog: Option<Arc<BoundedCatalog>>,
    /// Opened from a flush root object at its `FlushCut`, whose `Announce` has not been applied: the publications
    /// between the two are already in the root's catalog. Cleared by the next `FlushCut` or `Announce`.
    opened_before_announce: bool,
    /// The newest keeper-witnessed interval an applied entry's header folded, from which a writer seated on this
    /// state resumes its time.
    pub(crate) witnessed: Option<rtdb_stream_journal::log::TimeWitness>,
    /// The folded witnesses by the last position of the append each witnessed, kept while a before-T write is pending
    /// so its terminal is judged by its own append's witness; otherwise only the newest.
    witnesses: std::collections::BTreeMap<Lsn, rtdb_stream_journal::log::TimeWitness>,
    /// The digest of the journal bytes at `head`, when this state read them.
    tail: Option<[u8; 32]>,
}

/// A flush cut between its `FlushCut` and its `Announce`: the live rows through `hi` are frozen in their own segment, and
/// the root the cut announces is the catalog with the cut's publications and `meta`, the fold metadata at the `FlushCut`
/// record at `at`.
#[derive(Clone)]
pub(crate) struct PendingCut {
    pub(crate) at: u64,
    pub(crate) hi: TransactionKey,
    pub(crate) meta: Arc<FoldMeta>,
}

/// A fork's basis, pinned by content: the catalog root announced at `at` and its top-page digest, read as of the
/// parent's system time `cap` when the fork is at a cut below the root.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct ForkPin {
    pub(crate) at: u64,
    pub(crate) root: [u8; 32],
    pub(crate) cap: Option<Timestamp>,
}

/// A decoded retained record, held only while open chooses its root.
struct Decoded {
    at: Lsn,
    entry: Entry,
    charge: u64,
    digest: [u8; 32],
}

impl Committed {
    /// Folds a Store hold change into the head's fold metadata, where a root carries it.
    fn fold_store_hold(&mut self, change: StoreHoldChange, lower_bound_micros: i64, generation: u64) -> Result<()> {
        if self.generation != generation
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
        let floor = head.catalog.fold().read_floor();
        let effect = self.store_holds().effect(change, lower_bound_micros, floor)?;
        self.transactions.fold_control(effect)?;
        Ok(())
    }

    pub(crate) fn store_holds(&self) -> StoreHolds<'_> { StoreHolds::of(&self.transactions.head().meta) }

    /// The compaction horizon: the history floor, lowered to the floor any folded scoped or Store hold was decided
    /// under. It reads the fold metadata and image alone, which a root carries, so every residence opened from a root
    /// computes the value its holder planned under. It never falls: the floor only rises, a new hold records a floor no
    /// lower than the current one, and a released hold only raises the minimum.
    pub(crate) fn compaction_horizon(&self) -> Timestamp {
        let head = self.transactions.head();
        [Some(head.catalog.fold().read_floor()), head.meta.oldest_scoped_hold_floor(), head.meta.oldest_store_hold_floor(), head.meta.oldest_pin()]
            .into_iter().flatten().min().unwrap_or(Timestamp::MIN)
    }

    /// Whether the head's catalog is still the newest root's, with that root's own announcement folded.
    pub(crate) fn names_newest_root(&self) -> Result<bool> {
        let (Some((_, newest)), Some(root)) = (&self.announces, &self.root_catalog) else { return Ok(false) };
        Ok(root.top_digest() == newest.announce.root && self.transactions.head().image()?.is_unchanged_since(root))
    }

    /// Certify an unchanged complete prefix without moving it into replay.
    pub(crate) async fn verify_unchanged_head(&self, stream: &Stream) -> Result<bool> {
        if !self.retained_bytes_complete || self.tail.is_none() {
            return Ok(false);
        }
        let head = stream.head().await.map_err(journal_error)?;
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
    fn over(head: HeadState, catalogs: &Catalogs, floor: Lsn, root: Option<Announced>) -> Self {
        let announces = root.clone().map(|root| (None, root));
        let root_catalog = root.as_ref().map(|_| Arc::clone(&head.catalog));
        let coordinates = JournalCoordinates {
            offset: head.meta.lineage().map_or(0, |lineage| lineage.predecessor.through.0),
        };
        Self {
            transactions: TransactState::new(head, Arc::clone(&catalogs.memory)),
            floor,
            journal_floor: floor,
            head: Lsn(floor.0 - 1),
            epoch: Epoch(0),
            generation: 1,
            forked: None,
            records: Vec::new(),
            record_charges: VecDeque::new(),
            retained_bytes: 0,
            retained_bytes_complete: true,
            rotation: None,
            coordinates,
            store_purge_floor: 0,
            holds: Holds::default(),
            root,
            announces,
            cut: None,
            root_catalog,
            opened_before_announce: false,
            witnessed: None,
            witnesses: std::collections::BTreeMap::new(),
            tail: None,
        }
    }

    pub(crate) fn empty_for(database: Uuid, catalogs: &Catalogs, floor: Lsn) -> Self {
        Self::over(crate::head::empty(database, catalogs), catalogs, floor, None)
    }

    /// The state a `Cold` head's root opens to, with no record of the log applied yet: the database's position is the
    /// root's `through`, and replay continues above it.
    pub(crate) async fn from_cold(database: Uuid, catalogs: &Catalogs, cold: &crate::multi::roots::ColdRoot) -> Result<Self> {
        use crate::multi::roots::ColdRoot;
        match cold {
            ColdRoot::Empty { window } => {
                let mut state = Self::empty_for(database, catalogs, Lsn(1));
                state.born_with_window(*window)?;
                Ok(state)
            }
            ColdRoot::Root(root) => {
                let object = crate::head::root(database, &root.announce);
                let head = crate::head::open(object, &root.announce, catalogs).await?;
                let announced = Announced { at: root.through, announce: root.announce.clone(), root: object };
                let mut state = Self::over(head, catalogs, next(root.through)?, Some(announced));
                // As `open` folds the `Announce` it opened from.
                let head = state.transactions.head().clone();
                let catalog = Arc::new(head.catalog.with_announced(root.announce.t_through, head.meta.readable_window(), head.meta.oldest_pin()));
                state.transactions.rebase(HeadState { catalog, ..head })?;
                state.require_depth(cold)?;
                state.opened_before_announce = true;
                Ok(state)
            }
            ColdRoot::Fork(fork) => {
                let pin = ForkPin { at: fork.at, root: fork.root, cap: fork.cap() };
                let mut head = crate::head::open_fork(database, fork.parent, pin, catalogs).await?;
                if fork.cut == crate::ForkCut::DeclaredLoss {
                    head.meta = Arc::new(FoldMeta::clone(&head.meta).succeeding_loss());
                }
                let mut state = Self::over(head, catalogs, Lsn(1), None);
                // The child's window is the one its fork root names, not the parent's its fold copied.
                state.born_with_window(fork.window)?;
                state.root_catalog = Some(Arc::clone(&state.transactions.head().catalog));
                state.require_depth(cold)?;
                Ok(state)
            }
        }
    }

    /// Folds the window a database is born with, ahead of its first record, so its first cut's floor trails by it.
    fn born_with_window(&mut self, window: std::time::Duration) -> Result<()> {
        let micros = u64::try_from(window.as_micros())
            .map_err(|_| Anomaly::incorrect("rtdb.multi/history-window", "A history window exceeds the microsecond range"))?;
        self.transactions.fold_control(FoldMetaEffect::SetHistoryWindow { micros })
    }

    /// The fork depth a root states is the one its fold carries: a fork child's fold is one deeper than the parent
    /// root it opened, and every root after it copies the fold's.
    fn require_depth(&self, cold: &crate::multi::roots::ColdRoot) -> Result<()> {
        if self.transactions.head().meta.fork_depth() != cold.depth() {
            return Err(Anomaly::fault("rtdb/fork-depth-mismatch", "A root's fork depth is not the one its fold carries"));
        }
        Ok(())
    }

    pub(crate) async fn read_through(
        stream: &Stream,
        catalogs: &Catalogs,
        end: Lsn,
        previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        Self::read_prefix(stream, catalogs, end, previous).await
    }

    pub(crate) async fn read_head(
        stream: &Stream, catalogs: &Catalogs, previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        let end = match stream.head().await {
            Ok(end) => end,
            Err(error) => return Err(ReplayError::failed(journal_error(error), previous)),
        };
        Self::read_prefix(stream, catalogs, end, previous).await
    }

    /// Continues `previous` to `end`, or opens per §2.9 when there is none: the newest `Announce` at or below `end`, `BoundedCatalog::install` of its root, then the retained records above it.
    async fn read_prefix(
        stream: &Stream,
        catalogs: &Catalogs,
        end: Lsn,
        mut previous: Option<Self>,
    ) -> std::result::Result<Self, ReplayError> {
        if let Some(state) = previous.as_ref().filter(|state| state.head > end) {
            return Err(ReplayError::Regressed(journal_head_regressed(end, state.head)));
        }
        let Some(mut state) = previous.take() else {
            return Self::open(stream, catalogs, end).await;
        };
        // The first page re-reads the last applied record and checks that it is still there.
        let mut verify = (!state.records.is_empty()).then_some(state.head);
        let mut from = match verify {
            Some(head) => head,
            None => next(state.head).map_err(|error| ReplayError::failed(error, None))?,
        };
        loop {
            let page = match stream.read(from).await {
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
                        replay_order::TrimProgress::Restart => return Self::open(stream, catalogs, end).await,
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
                if let Err(error) = state.make_resident(lsn, &entry).await {
                    return Err(ReplayError::failed(error, Some(state)));
                }
                // A failed entry may have applied part of itself, so the state
                // is no longer a prefix of the journal.
                state.apply(lsn, entry, charge).map_err(|error| ReplayError::failed(error, None))?;
                state.tail = Some(Sha256::digest(&bytes).into());
            }
            match replay_order::after_page(from.0, state.head.0, end.0) {
                replay_order::PageProgress::Complete => {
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
    async fn open(stream: &Stream, catalogs: &Catalogs, end: Lsn) -> std::result::Result<Self, ReplayError> {
        let mut from = Lsn(1);
        let mut floor = None;
        let mut decoded: Vec<Decoded> = Vec::new();
        while decoded.last().map_or(from <= end, |last| last.at < end) {
            let page = match stream.read(from).await {
                Ok(page) => page,
                Err(JournalError::Trimmed { floor: trimmed }) if decoded.is_empty() => {
                    from = trimmed;
                    continue;
                }
                // A trim during the read moved the floor past records already decoded.
                Err(JournalError::Trimmed { .. }) => return Box::pin(Self::open(stream, catalogs, end)).await,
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
        let root = decoded.iter().rev().find_map(|decoded| match &decoded.entry.record {
            Record::Announce(announce) => Some(Announced {
                at: decoded.at,
                announce: announce.clone(),
                root: crate::head::root(stream.database, announce),
            }),
            _ => None,
        });
        // A fork child with no root of its own opens from the parent root its first record pins.
        let forked = match decoded.first().map(|first| (first.at, &first.entry.record)) {
            Some((Lsn(1), Record::Forked { parent, at, root, cap })) => {
                Some((*parent, ForkPin { at: *at, root: *root, cap: cap.map(Timestamp) }))
            }
            _ => None,
        };
        if root.is_none() && floor != Lsn(1) {
            return Err(ReplayError::failed(invalid("The retained journal names no announced catalog root"), None));
        }
        if root.is_none() && forked.is_none() {
            require_floor_before_writes(decoded.iter().map(|decoded| &decoded.entry.record))
                .map_err(|error| ReplayError::failed(error, None))?;
        }
        let head = match (&root, forked) {
            (Some(root), _) => crate::head::open(root.root, &root.announce, catalogs).await
                .map_err(|error| ReplayError::failed(error, None))?,
            (None, Some((parent, pin))) => crate::head::open_fork(stream.database, parent, pin, catalogs).await
                .map_err(|error| ReplayError::failed(error, None))?,
            (None, None) => crate::head::empty(stream.database, catalogs),
        };
        let mut state = Self::over(head, catalogs, floor, root);
        if let Some(root) = &state.root {
            // The opened root's own `Announce` is rooted, so it is folded here, as the holder folded it on applying it.
            let head = state.transactions.head().clone();
            let catalog = Arc::new(head.catalog.with_announced(root.announce.t_through, head.meta.readable_window(), head.meta.oldest_pin()));
            state.transactions.rebase(HeadState { catalog, ..head }).map_err(|error| ReplayError::failed(error, None))?;
        }
        if state.root.is_none() && forked.is_some() {
            // The child's first cut writes its pages as a delta over the inherited catalog.
            state.root_catalog = Some(Arc::clone(&state.transactions.head().catalog));
        }
        for Decoded { at, entry, charge, digest } in decoded {
            state.make_resident(at, &entry).await.map_err(|error| ReplayError::failed(error, None))?;
            state.apply(at, entry, charge).map_err(|error| ReplayError::failed(error, None))?;
            state.tail = Some(digest);
        }
        if state.head < end {
            return Err(ReplayError::failed(journal_error(JournalError::Unavailable), Some(state)));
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

    /// The newest root the head reflects: the newest applied `Announce`, else the one this state was opened from.
    /// Leases and jobs name it; `root` stays the boundary of what replay skipped.
    pub(crate) fn newest_root(&self) -> Option<&Announced> {
        self.announces.as_ref().map(|(_, newest)| newest).or(self.root.as_ref())
    }

    /// The position through which the opened root already holds every record's effect.
    fn rooted_through(&self) -> Option<u64> {
        self.root.as_ref().map(|root| root.announce.through.0)
    }

    pub(crate) fn changes_lost_through(&self, through: Lsn) -> Result<u64> {
        self.coordinates.position(through)
    }

    pub(crate) fn retained_bytes(&self) -> Option<u64> {
        self.retained_bytes_complete.then_some(self.retained_bytes)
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
        let end = stream.head().await.map_err(journal_error)?;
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
                match stream.decode(lsn, &bytes).await?.record {
                    Record::Tx { payload, .. } if check_closures => {
                        if let TransactionRecord::Tx(tx) = TransactionRecord::decode(&payload)? {
                            check_unapplied_closures(tx.effects(), ranges)?;
                        }
                    }
                    Record::StorePurgeFloor { keep_from, .. } | Record::StorePurgeReclaim { keep_from, .. }
                        if oldest.position() < keep_from => return Err(store_delivery_expired()),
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

    /// Whether a transaction or control record at `lsn` is already folded into the opened root.
    fn rooted(&self, lsn: Lsn) -> Result<bool> {
        let position = self.coordinates.position(lsn)?;
        Ok(self.rooted_through().is_some_and(|through| position <= through))
    }

    /// Whether a catalog record at `lsn` is already folded into the opened root.
    fn rooted_catalog(&self, lsn: Lsn) -> bool {
        self.root.as_ref().is_some_and(|root| lsn <= root.at)
    }

    /// Whether `event` at `lsn` is a catalog record the root object this state opened from already folds. A flush
    /// root's object names its `FlushCut`, and the flush's own records follow that cut before its `Announce`: the
    /// catalog decides a folded publication `AlreadyApplied`, which stepping again would refuse, and a folded removal
    /// names no lifetime it still holds, which stepping again would only move the catalog's position for. A later
    /// writer's record is never already folded, so a root object that was never announced skips nothing of its
    /// successor's.
    fn folded_into_opened_root(&self, lsn: Lsn, event: &CatalogEvent) -> Result<bool> {
        if !self.opened_before_announce {
            return Ok(false);
        }
        let catalog = &self.transactions.head().catalog;
        Ok(match event {
            CatalogEvent::Removed(names) => !catalog.names_any_life(names)
                .map_err(|refusal| Anomaly::fault("rtdb/replay-removed", format!("The catalog refused a removal: {:?}", refusal.0)))?,
            _ => matches!(catalog.step(Pos(self.coordinates.position(lsn)?), event),
                Err(rtdb_index::catalog::CatalogRefusal(rtdb_index::catalog::Decision::AlreadyApplied))),
        })
    }

    /// Loads the catalog leaves the entry at `lsn` folds, ahead of the synchronous `apply` that steps them.
    /// An `Announce` of a new root, a catalog-only one or one with an equal image included, names the catalog as
    /// `BoundedCatalog::sealed_under` its generation derives it, whose re-sealing reads pages from the store, so the head
    /// adopts that catalog here; one that re-announces the newest root names it unchanged.
    pub(crate) async fn make_resident(&mut self, lsn: Lsn, entry: &Entry) -> Result<()> {
        if let Some(event) = crate::head::catalog_event(&entry.record) {
            let head = self.transactions.head();
            let resident = head.make_resident(&head.touched_tables(&event)).await?;
            self.transactions.rebase(resident)?;
        }
        if let Record::Announce(announce) = &entry.record
            && !self.rooted_catalog(lsn)
            && self.announces.as_ref().is_none_or(|(_, newest)| !newest.names_root_of(announce))
        {
            let head = self.transactions.head().clone();
            let key = rtdb_types::kernel::KeyName { domain: head.catalog.incarnation(), generation: entry.generation };
            let catalog = head.catalog.sealed_under(key).await?;
            self.transactions.rebase(HeadState { catalog: Arc::new(catalog), ..head })?;
        }
        Ok(())
    }

    /// Steps the catalog, whose touched tables `make_resident` already loaded.
    fn step_catalog(&mut self, lsn: Lsn, event: CatalogEvent) -> Result<()> {
        let at = Pos(self.coordinates.position(lsn)?);
        let stepped = self.transactions.head().step(at, &event)?;
        self.transactions.rebase(stepped)
    }

    pub(crate) fn apply(&mut self, lsn: Lsn, entry: Entry, charge: u64) -> Result<Option<Receipt>> {
        if !replay_order::admits_entry(next(self.head)?.0, lsn.0, self.epoch.0, entry.epoch.0) {
            return Err(invalid("The journal records are out of order"));
        }
        if let Some(rotation) = self.rotation
            && !rotation.committed
            && lsn > rotation.cut
            && !matches!(&entry.record, Record::KeyRotate { .. })
        {
            return Err(invalid("The rotated announcement is awaiting key rotation"));
        }
        for crate::FoldedWitness { through, witness } in &entry.witnessed {
            // The lower bound never falls, as the writer that folded it kept it.
            let lo = self.witnessed.as_ref().map_or(witness.lo, |folded| folded.lo.max(witness.lo));
            self.witnessed = Some(rtdb_stream_journal::log::TimeWitness { lo, ..witness.clone() });
            self.witnesses.insert(*through, witness.clone());
            self.transactions.fold_control(FoldMetaEffect::Witnessed { lo: Timestamp(witness.lo) })?;
        }
        if self.transactions.recover_pending().is_none() && self.witnesses.len() > 1 {
            let newest = self.witnesses.pop_last();
            self.witnesses.clear();
            self.witnesses.extend(newest);
        }
        let mut receipt = None;
        let generation = match &entry.record {
            Record::Fork { child, at, root } => {
                if !self.rooted(lsn)? {
                    let pin = PinnedRoot { at: *at, root: *root };
                    self.transactions.fold_control(FoldMetaEffect::ForkPinned { child: child.into_bytes(), pin })?;
                }
                self.generation
            }
            Record::ForkReleased { child } => {
                if !self.rooted(lsn)? {
                    self.transactions.fold_control(FoldMetaEffect::ForkReleased { child: child.into_bytes() })?;
                }
                self.generation
            }
            Record::Forked { parent, at, root, cap } => {
                let expected = Lineage {
                    predecessor: Cut {
                        incarnation: crate::head::incarnation(*parent),
                        through: Pos(*at),
                    },
                    evidence: *root,
                };
                if lsn != Lsn(1) || self.transactions.head().meta.lineage() != Some(expected) {
                    return Err(invalid("A fork child's basis is its first record"));
                }
                self.forked = Some((*parent, ForkPin { at: *at, root: *root, cap: cap.map(Timestamp) }));
                self.generation
            }
            Record::ForkMaterialized { at } => {
                if !self.rooted(lsn)? {
                    self.transactions.fold_control(FoldMetaEffect::ForkMaterialized { at: *at })?;
                }
                self.generation
            }
            // Never skipped: a node below the floor stops here and redirects to a newer one.
            Record::FormatFloor { version } => {
                crate::FormatFloor::require(*version)?;
                let mut head = self.transactions.head().clone();
                head.meta = Arc::new(head.meta.raise_format_floor(*version as u32));
                self.transactions.rebase(head)?;
                self.generation
            }
            // An anchor at or below the opened root is already in its folded state.
            Record::GrantAnchor(anchor) => {
                if !self.rooted(lsn)? {
                    self.transactions.fold_control(anchor.into())?;
                }
                self.generation
            }
            Record::HistoryPin { name, time, expires, after } => {
                if !self.rooted(lsn)? {
                    let effect = FoldMetaEffect::Pin {
                        name: name.clone(), time: Timestamp(*time), expires: Timestamp(*expires), at: Some(self.coordinates.position(lsn)?),
                        after: *after,
                    };
                    self.transactions.fold_control(effect)?;
                }
                self.generation
            }
            Record::Restored { cap, position, at, root, kept } => {
                if !self.rooted(lsn)? {
                    let restore = Restore {
                        position: *position, cap: Timestamp(*cap), at: self.coordinates.position(lsn)?, through: *at, root: *root,
                        kept: kept.as_ref().map(|kept| KeptFork { child: kept.child.into_bytes(), name: kept.name.clone() }),
                    };
                    let restored = self.transactions.head().restored(restore)?;
                    self.transactions.rebase(restored)?;
                }
                self.generation
            }
            Record::HistoryPinReleased { name } => {
                if !self.rooted(lsn)? {
                    self.transactions.fold_control(FoldMetaEffect::ReleasePin { name: name.clone() })?;
                }
                self.generation
            }
            // Its header's witness is all it carries, folded above.
            Record::Beacon => self.generation,
            Record::HistoryWindow { micros } => {
                if !self.rooted(lsn)? {
                    self.transactions.fold_control(FoldMetaEffect::SetHistoryWindow { micros: *micros })?;
                }
                self.generation
            }
            Record::NoticeApplied { ancestor, position, erase_by } => {
                if !self.rooted(lsn)? {
                    self.transactions.fold_control(FoldMetaEffect::NoticeApplied {
                        ancestor: ancestor.into_bytes(), position: *position, erase_by: Timestamp(*erase_by),
                    })?;
                }
                self.generation
            }
            Record::Commissioned | Record::Lease { .. } | Record::WriterRelease { .. } | Record::HoldingRelease { .. }
            | Record::DeploymentRetirement { .. } => {
                return Err(invalid("The journal holds a record of a retired writer protocol"));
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
                    let original = Lsn(*tx_lsn);
                    let tx_lsn = self.coordinates.position(original)?;
                    // A before-T write settles only on its own append's folded witness, the first whose `through` reaches
                    // it, with a `hi` before T; without one, or with a later `hi`, its effect is void however the record
                    // reads, as the writer that ordered it decided.
                    let witnessed_in_time = |before: Timestamp| self.witnesses.range(original..).next()
                        .is_some_and(|(_, witness)| witness.hi < before.0);
                    let record = match &entry.record {
                        Record::Settle { .. } if self.transactions.pending_before(tx_lsn).is_none_or(witnessed_in_time) =>
                            TransactionRecord::Settle { tx_lsn },
                        _ => TransactionRecord::Refuse { tx_lsn },
                    };
                    receipt = self.transactions.apply(self.coordinates.position(lsn)?, record)?;
                }
                self.generation
            }
            Record::Publish(publication) => {
                if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(lsn, &CatalogEvent::Publish(publication.clone()))? {
                    if publication.publication().horizon.is_some_and(|horizon| horizon > self.compaction_horizon()) {
                        return Err(invalid("A publication drops versions a hold or the history floor still keeps"));
                    }
                    self.step_catalog(lsn, CatalogEvent::Publish(publication.clone()))?;
                }
                self.generation
            }
            Record::Removed { names } => {
                if !self.rooted_catalog(lsn) && !self.folded_into_opened_root(lsn, &CatalogEvent::Removed(names.clone()))? {
                    self.step_catalog(lsn, CatalogEvent::Removed(names.clone()))?;
                }
                self.generation
            }
            Record::FlushCut { tx_lsn } => {
                self.opened_before_announce = false;
                if !self.rooted(lsn)? {
                    let hi = self.transactions.head().live().latest_completed_tx()
                        .filter(|hi| u64::try_from(hi.tx_id.0).ok() == self.coordinates.position(Lsn(*tx_lsn)).ok())
                        .ok_or_else(|| invalid("A flush cut must freeze the live head"))?;
                    if self.cut.is_some() || self.transactions.recover_pending().is_some() {
                        return Err(invalid("A flush cut begins while another is unannounced or a write is undecided"));
                    }
                    let head = self.transactions.head().seal_live();
                    self.cut = Some(PendingCut { at: self.coordinates.position(lsn)?, hi, meta: Arc::clone(&head.meta) });
                    self.transactions.rebase(head)?;
                }
                self.generation
            }
            Record::Announce(announce) => {
                // The opened flush root's own `Announce` is folded into the state it opened.
                let own = std::mem::take(&mut self.opened_before_announce)
                    && self.root.as_ref().is_some_and(|root| root.names_root_of(announce));
                if !self.rooted_catalog(lsn) && !own {
                    // A re-announcement names the newest root again, whose own announcement the head has since folded.
                    let reannounced = self.announces.as_ref().is_some_and(|(_, newest)| newest.names_root_of(announce));
                    // A data root is the state at its `FlushCut`: the catalog with the cut's publications, and the fold
                    // metadata frozen there. A catalog-only root is the state after the record before its announcement.
                    let cut = self.cut.as_ref().filter(|cut| !reannounced && announce.through.0 == cut.at).cloned();
                    if !reannounced && cut.is_none() && announce.through.0 != self.coordinates.position(lsn)? - 1 {
                        return Err(invalid("The announcement names a position other than the one its root covers"));
                    }
                    // The floor trails the root by the window its own image folded, which is what a replica opening
                    // from it reads.
                    let (image, window) = match (self.root_catalog.as_ref().filter(|_| reannounced), &cut) {
                        (Some(root), _) if self.names_newest_root()? => {
                            let meta = root.fold_meta()?.ok_or_else(|| invalid("The re-announced root records no fold metadata"))?;
                            ((**root).clone(), meta.readable_window())
                        }
                        (Some(_), _) => return Err(invalid("The re-announced root is not the applied catalog")),
                        (None, Some(cut)) => (self.transactions.head().catalog.with_fold_meta(&cut.meta)?, cut.meta.readable_window()),
                        (None, None) => (self.transactions.head().image()?, self.transactions.head().meta.readable_window()),
                    };
                    if image.top_digest() != announce.root || image.fold_digest() != announce.fold {
                        return Err(invalid("The announcement names a catalog root other than the applied one"));
                    }
                    if let Some((_, newest)) = self.announces.as_ref().filter(|_| reannounced)
                        && newest.announce.t_through != announce.t_through
                    {
                        return Err(invalid("The re-announcement names its root at another system time"));
                    }
                    if !self.transactions.head().live().tables_through(rtdb_types::TxId(i64::try_from(announce.through.0)
                        .map_err(|_| invalid("An announced position exceeds the transaction id range"))?)).is_empty()
                    {
                        return Err(invalid("The announced root covers live rows no file it names holds"));
                    }
                    if cut.is_some() {
                        self.cut = None;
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
                    let newest = Announced {
                        at: lsn,
                        announce: announce.clone(),
                        root: ObjectRef { name: rtdb_index::catalog::root_name(image.incarnation(), announce.through), digest: announce.root },
                    };
                    // The head goes on from the announced image, so the pages it names next follow the ones this root wrote,
                    // with the root's own announcement folded into it.
                    // The floor goes on from the head's, which a re-announced root's own image may trail.
                    let image = Arc::new(image.written());
                    let head = self.transactions.head().clone();
                    let floor = FoldImage { readable_from: head.catalog.fold().readable_from, ..image.fold().clone() };
                    let catalog = image.with_fold(floor).with_announced(announce.t_through, window, head.meta.oldest_pin());
                    self.transactions.rebase(HeadState { catalog: Arc::new(catalog), ..head })?;
                    self.root_catalog = Some(image);
                    self.announces = Some(match self.announces.take() {
                        Some((_, current)) => (Some(current), newest),
                        None => (None, newest),
                    });
                }
                entry.generation
            }
            Record::StorePurgeFloor { since, keep_from } | Record::StorePurgeReclaim { since, keep_from, .. } => {
                if let Record::StorePurgeReclaim { clock, .. } = &entry.record
                    && !clock.covers_census()
                {
                    return Err(invalid("The Store purge census is ahead of its clock"));
                }
                let reclaim = matches!(&entry.record, Record::StorePurgeReclaim { .. });
                let meta = &self.transactions.head().meta;
                let advances = *keep_from > self.store_purge_floor || reclaim && *keep_from > meta.store_history_floor();
                if !advances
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
                self.store_holds().check_floor(*keep_from, lower)?;
                self.transactions.fold_control(FoldMetaEffect::ExpireStoreHolds { lower })?;
                if reclaim {
                    self.transactions.reclaim_store_history(*keep_from)?;
                }
                self.store_purge_floor = self.store_purge_floor.max(*keep_from);
                self.generation
            }
            Record::StoreHold { change, lower_bound_micros } => {
                // The root's fold metadata already holds the holds admitted at or before it.
                if !self.rooted(lsn)? {
                    self.fold_store_hold(*change, *lower_bound_micros, entry.generation)?;
                }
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
        self.records.push(entry.record);
        self.record_charges.push_back(charge);
        self.retained_bytes += charge;
        Ok(receipt)
    }
}

/// A log that reached no root and is no fork child records its format only in the `FormatFloor` its first writer
/// appends before any write, so a write ahead of one is a log of format 1, which no build reads.
fn require_floor_before_writes<'a>(records: impl IntoIterator<Item = &'a Record>) -> Result<()> {
    for record in records {
        match record {
            Record::FormatFloor { .. } => return Ok(()),
            Record::Tx { .. } | Record::Publish(_) | Record::Removed { .. } | Record::FlushCut { .. } | Record::Announce(_) =>
                return rtdb_format::require_format(0),
            _ => {}
        }
    }
    Ok(())
}

fn store_delivery_expired() -> Anomaly {
    Anomaly::new(rtdb_types::AnomalyCategory::NotFound, "rtdb/cursor-expired",
        "The requested basis precedes the retained store history")
}

fn invalid(message: &str) -> Anomaly {
    Anomaly::fault("rtdb/multi-replay", message)
}


#[cfg(test)]
mod format_floor_tests {
    use super::*;

    #[test]
    fn an_unrooted_log_whose_first_write_precedes_any_format_floor_is_refused_below_the_floor() {
        let floor = Record::FormatFloor { version: rtdb_format::FORMAT_VERSION.into() };
        let write = Record::FlushCut { tx_lsn: 2 };
        assert_eq!(require_floor_before_writes([&Record::Commissioned, &write]).unwrap_err().code,
            rtdb_format::FORMAT_BELOW_FLOOR);
        require_floor_before_writes([&Record::Commissioned, &floor, &write]).unwrap();
        require_floor_before_writes([&Record::Commissioned]).unwrap();
    }
}
