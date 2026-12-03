//! Park on the head register (SPEC r4 §3.3, §9 Q3): stop, flush, fence, fold the recovered tail, cut a root exact at
//! the recovered end, then `seal(Cold { root, through })`.

use std::sync::Arc;

use rtdb_format::db_log::Record;
use rtdb_index::{catalog::CatalogEvent, head::CatalogApplyOutcome};
use rtdb_stream_log::{
    Lsn,
    log::{Digest32, FenceCertificate, Log, LogError, SegmentRef, Versioned},
};
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Pos};

use super::{
    MultiDatabase, Tenure,
    due::Due,
    flush::{CutUpload, Trigger},
    no_writer,
    roots::{ColdImage, RootRef, put_cold},
    seat::{Seating, log_anomaly},
};

/// How many times a park folds a tail a second fencer recovered past its root before it gives up.
const SEAL_ATTEMPTS: usize = 3;

/// What `seal(Cold { root, through, chain })` installs, with `through` the recovered end of the writer's segment and
/// `chain` the log's chain digest there, which the fence certificate binds, and the timers the parked database owes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColdParked {
    /// The root the head parks on; its object is written once the seal gives it a basis.
    pub root: RootRef,
    pub chain: Digest32,
    pub due: Vec<Due>,
}

impl MultiDatabase {
    /// Stops admitting writes, flushes, fences this writer's own segment and cuts a root exact at the end the fence
    /// recovered, folding any record recovery adopted past the flush: an append that timed out may have been accepted by
    /// one keeper. The writer is withdrawn: its segment accepts no more appends. [`MultiDatabase::seal_parked`] then
    /// installs the root.
    pub async fn park_cold(&mut self) -> Result<ColdParked> {
        self.refresh().await?;
        let tenure = self.authority()?;
        let seat = self.stream.seat().cloned().ok_or_else(no_writer)?;
        let opened = self.seat.held().ok_or_else(no_writer)?.opened;
        self.parking = true;
        let parked = async {
            while self.flush_as(tenure, Trigger::Park).await?.is_some() {}
            let (end, chain) = fenced_end(seat.log.as_ref(), &seat.segment,
                seat.log.fence(&seat.segment).await.map_err(log_anomaly)?)?;
            self.tenure = None;
            self.withdraw_writer();
            let root = self.root_at(tenure, end).await?;
            Ok(ColdParked { due: self.due(root.through != opened).await?, root, chain })
        }.await;
        self.parking = false;
        parked
    }

    /// The old writer's half of a planned move: fences this writer's own segment and withdraws, returning the end the
    /// fence recovered. The head still names the segment; the new writer seals it with its own key at once (a fence of
    /// a fenced segment is admitted for anyone) and takes the segment as the tail above its root ([`super::Won::failover`]).
    pub async fn fence_for_move(&mut self) -> Result<Lsn> {
        self.refresh().await?;
        self.authority()?;
        let seat = self.stream.seat().cloned().ok_or_else(no_writer)?;
        let (end, _) = fenced_end(seat.log.as_ref(), &seat.segment, seat.log.fence(&seat.segment).await.map_err(log_anomaly)?)?;
        self.tenure = None;
        self.withdraw_writer();
        self.seat = Seating::Unseated;
        Ok(end)
    }

    /// Seals the head to `parked`. When the seal's own fence recovers an end past the root, which a keeper that accepted
    /// a record after this writer's fence can cause, it fences again for that end's certificate, folds up to it, cuts the
    /// root again and seals again. A seal the log refuses for a chain digest other than the recovered one is
    /// `rtdb/chain-mismatch`.
    pub async fn seal_parked(&mut self, parked: ColdParked) -> Result<Versioned> {
        let seat = self.stream.seat().cloned().ok_or_else(no_writer)?;
        let writer = self.seat.held().ok_or_else(no_writer)?;
        let tenure = Tenure { epoch: rtdb_stream_log::Epoch(writer.version.0) };
        let (mut root, mut chain) = (parked.root, parked.chain);
        for _ in 0..SEAL_ATTEMPTS {
            match seat.log.seal(writer.db, writer.version, root.next(chain, Vec::new())?).await {
                Ok(head) => {
                    self.seat = Seating::Unseated;
                    let image = ColdImage::of_cold_head(&head.head)
                        .ok_or_else(|| Anomaly::fault("rtdb/park-head", "A park's seal installed no Cold head"))?;
                    put_cold(self.store.as_ref(), self.options.database, tenure.epoch.0, &image).await?;
                    return Ok(head);
                }
                Err(LogError::TailBeyondRoot { .. }) => {
                    let (end, recovered) = fenced_end(seat.log.as_ref(), &seat.segment,
                        seat.log.fence(&seat.segment).await.map_err(log_anomaly)?)?;
                    (root, chain) = (self.root_at(tenure, end).await?, recovered);
                }
                Err(error) => return Err(log_anomaly(error)),
            }
        }
        Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/park-tail-moving",
            "The recovered end kept moving past the parked root"))
    }

    /// Folds the log up to `end` and cuts a root exact there, with no record appended: the segment is fenced. Rows the
    /// fold leaves live are written as files and published into the catalog first.
    async fn root_at(&mut self, tenure: Tenure, end: Lsn) -> Result<RootRef> {
        self.catch_up(end).await?;
        let state = self.state();
        if state.head != end {
            return Err(Anomaly::fault("rtdb/park-end", "The folded log does not end where the fence recovered it"));
        }
        if state.transactions.recover_pending().is_some() {
            // Only a writer can append the undecided write's terminal record: seal onto a new segment instead.
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/park-unsettled",
                "A timed write the fence recovered has no terminal record; fail over rather than park"));
        }
        let through = Pos(state.coordinates.position(end)?);
        // A cut whose `FlushCut` the fence recovered holds its rows through its own `hi`; rows above it take a second.
        for _ in 0..2 {
            if !self.flush_fenced(through).await? { break; }
        }
        let chain = self.chain_at(through).await?;
        let last_masking = self.last_masking().await?.min(end);
        self.cut_root(tenure, end, chain, last_masking).await
    }

    /// Cuts a root of the head exact at `end`, with nothing appended, and returns it; its object is written once the
    /// seal that installs it gives it a basis ([`super::roots::put_cold`]). `chain` is the log's frame chain at `end`, which the root's `RootPublish` names; the log's
    /// record chain there is the `Cold` head's, not the root's. Every row must already be in files.
    pub(super) async fn cut_root(
        &mut self, tenure: Tenure, end: Lsn, chain: rtdb_fold::digest::Digest, last_masking: Lsn,
    ) -> Result<RootRef> {
        // No `SketchesDropped` can precede a root cut with nothing appended, so the root clears the sketches the head
        // cannot encode itself. Nothing replays to this root and compares: a reader opens from it.
        let cleared = self.state().transactions.head().without_pending_sketches();
        self.committed.as_mut().ok_or_else(no_writer)?.transactions.rebase(cleared)?;
        let state = self.state();
        let through = Pos(state.coordinates.position(end)?);
        let head = state.transactions.head();
        if !head.live().last_writes().is_empty() || !head.live().batch_times().is_empty() {
            return Err(Anomaly::fault("rtdb/root-covers-unflushed", "A parked root would cover rows that no file it names holds"));
        }
        let meta = Arc::clone(&head.meta);
        let catalog = head.catalog.with_fold_meta(&meta)?;
        let since = match &state.root_catalog {
            Some(since) => Arc::clone(since),
            None => Arc::clone(&crate::head::empty(self.options.database, &self.catalogs).catalog),
        };
        let previous = state.root_publishes.as_ref().map(|(_, newest)| newest.root);
        let publication = self.publications().publication();
        let (root_publish, catalog) = self.flush_cut.root_publish(&catalog, &since, through, meta.head().system_time, chain, &publication).await?;
        self.record_retirement(&since, &catalog, previous, &root_publish).await?;
        self.register_roots(tenure, Some(&root_publish)).await?;
        Ok(RootRef { root_publish, through: end, last_masking, depth: meta.fork_depth() })
    }

    /// Writes the live rows at or below the newest completed batch as files and folds their publications into the head
    /// at `at`, without appending: what a flush cut does, for a fenced segment. Reports whether it wrote any.
    async fn flush_fenced(&mut self, at: Pos) -> Result<bool> {
        self.refresh_ledgers().await?;
        let erased = self.ledger_reads.current();
        self.masked_under(&self.ledger_reads.mark());
        let state = self.state();
        let head = state.transactions.head();
        let hi = match &state.cut {
            Some(cut) => cut.hi,
            None => match head.live().latest_completed_tx() {
                Some(hi) if !head.live().last_writes().is_empty() || !head.live().batch_times().is_empty() => hi,
                _ => return Ok(false),
            },
        };
        let upload = CutUpload::new(at.0, head.live().freeze(hi)?.masking_erased(&erased, &self.options.memory)?, Arc::new(head.with_staged_allocations()?), head.snapshot.stats_seed(), self.publications(),
            Arc::clone(&self.options.memory));
        let uploaded = upload.upload().await?;
        for keys in &uploaded.keys {
            keys.publish().await?;
        }
        let mut head = head.clone();
        for record in uploaded.publications {
            let Record::Publish(publish) = record else { continue };
            head = match head.apply_catalog_event(at, &CatalogEvent::Publish(publish)).await? {
                CatalogApplyOutcome::Applied(head) => head,
                CatalogApplyOutcome::Unchanged(refusal) => return Err(Anomaly::fault("rtdb/park-publish",
                    format!("The catalog refused a parked publication: {refusal:?}"))),
            };
        }
        let state = self.committed.as_mut().ok_or_else(no_writer)?;
        state.transactions.rebase(head)?;
        state.cut = None;
        Ok(true)
    }
}

/// The end and chain digest a fence recovered, once its certificate holds a quorum of replies signed by keeper
/// identities `log`'s verifier admits. Refuses `rtdb/fence-certificate` otherwise: a park or a move on an end no quorum
/// signed could drop a record.
pub(super) fn fenced_end(log: &dyn Log, segment: &SegmentRef, certificate: FenceCertificate) -> Result<(Lsn, Digest32)> {
    let refused = || Anomaly::fault("rtdb/fence-certificate", "The fence's certificate does not hold a quorum of signed replies");
    match certificate.check_for(segment.id, segment.genesis.predecessor_end(), &segment.genesis.members, log.verifier()) {
        Ok((end, chain, true)) => Ok((end, chain)),
        Ok((_, _, false)) | Err(_) => Err(refused()),
    }
}
