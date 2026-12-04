//! Park on the head register (SPEC r4 §3.3, §9 Q3): stop, flush, cut a root exact at the head, fence only to learn the
//! recovered end, then `seal(Cold { root, through })`. Nothing touches the log between the fence and the seal.

use std::sync::Arc;

use logkeeper_contract::{Digest32, FenceCertificate, Head, IdentityVerifier, Lsn, Refusal, SegmentRef, Versioned, WriteError};
use rtdb_types::{Anomaly, AnomalyCategory, Result, kernel::Pos};

use super::{
    MultiDatabase, Owing, WriterEpoch,
    flush::Trigger,
    no_writer,
    roots::{ColdImage, RootRef, put_cold},
    seat::{Seating, write_anomaly},
};

fn tail_moving() -> Anomaly {
    Anomaly::new(AnomalyCategory::Busy, "rtdb/park-tail-moving",
        "The fence recovered an end past the parked root, which a fenced writer cannot fold; fail the database over")
}

/// What `seal(Cold { root, through, chain })` installs, with `through` the recovered end of the writer's segment and
/// `chain` the log's chain digest there, which the fence certificate binds, and what the parked database owes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ColdParked {
    /// The root the head parks on; its object is written once the seal gives it a basis.
    pub root: RootRef,
    pub chain: Digest32,
    pub owing: Owing,
}

impl MultiDatabase {
    /// What a park makes of `error`. A round that finds records above the log's commit names no head, which any read
    /// answers `rtdb/log-unavailable`; to a park, before its fence, that is the tail moving, and it refuses as such.
    async fn tail_moving_or(&self, error: Anomaly) -> Anomaly {
        match self.db_log.fresh_head().await {
            Ok(rtdb_log::db_log::FreshHead::Uncommitted) if error.code == "rtdb/log-unavailable" => tail_moving(),
            _ => error,
        }
    }

    /// Stops admitting writes, flushes, and cuts a root exact at the head from what is flushed, while this writer still
    /// holds its segment; then fences the segment only to learn the end it recovered. The writer is withdrawn: its
    /// segment accepts no more appends. [`MultiDatabase::seal_parked`] then installs the root.
    /// An end past the root, which an append that timed out yet reached a keeper causes, refuses
    /// `rtdb/park-tail-moving`: the fenced writer cannot fold it, so the database fails over instead.
    pub async fn park_cold(&mut self) -> Result<ColdParked> {
        if let Err(error) = self.refresh().await {
            return Err(self.tail_moving_or(error).await);
        }
        let writer_epoch = self.authority()?;
        let seat = self.db_log.seat().cloned().ok_or_else(no_writer)?;
        let opened = self.begin_parking()?.opened;
        let parked = async {
            while self.flush_as(writer_epoch, Trigger::Park).await?.is_some() {}
            self.refresh().await?;
            if !self.settled_for_flush(writer_epoch)? {
                return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/park-unsettled",
                    "A write is still applying or a timed write is undecided; park again once it settles"));
            }
            self.drop_rolled_for_park(writer_epoch).await?;
            // An idle writer opened from the root at this position. Order a beacon so the
            // next park keeps the original root object and its checkpoint immutable.
            if self.state().head == opened {
                self.witness_beacon().await?;
            }
            let end = self.state().head;
            let through = Pos(self.state().coordinates.position(end)?);
            let chain = self.chain_at(through).await?;
            let last_masking = self.last_masking().await?.min(end);
            let root = self.cut_root(writer_epoch, end, chain, last_masking).await?;
            let owing = self.erasure().owing(root.through != opened).await?;
            let (fenced, recovered) = fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
                seat.log.maintenance.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
            self.writer_epoch = None;
            self.withdraw_writer();
            if fenced != end {
                return Err(tail_moving());
            }
            Ok(ColdParked { owing, root, chain: recovered })
        }.await;
        self.end_parking(parked.is_ok());
        match parked {
            Err(error) => Err(self.tail_moving_or(error).await),
            parked => parked,
        }
    }

    /// The old writer's half of a planned move: fences this writer's own segment and withdraws, returning the end the
    /// fence recovered. The head still names the segment; the new writer seals it with its own key at once (a fence of
    /// a fenced segment is admitted for anyone) and takes the segment as the tail above its root ([`super::Won::failover`]).
    pub async fn fence_for_move(&mut self) -> Result<Lsn> {
        self.refresh().await?;
        self.authority()?;
        let seat = self.db_log.seat().cloned().ok_or_else(no_writer)?;
        let (end, _) = fenced_end(seat.log.verifier.as_ref(), &seat.segment(),
            seat.log.maintenance.fence(&seat.segment()).await.map_err(write_anomaly)?)?;
        self.writer_epoch = None;
        self.withdraw_writer();
        self.seat = Seating::Unseated;
        Ok(end)
    }

    /// Seals the head to `parked` and writes its root object on the basis the seal gave it. A seal whose own fence
    /// recovers an end past the root, which a keeper that accepted a record after this writer's fence can cause, refuses
    /// `rtdb/park-tail-moving`, and one the log refuses for a chain digest other than the recovered one
    /// `rtdb/chain-mismatch`.
    pub async fn seal_parked(&mut self, parked: ColdParked) -> Result<Versioned<Head>> {
        let seat = self.db_log.seat().cloned().ok_or_else(no_writer)?;
        self.seat.held().ok_or_else(no_writer)?;
        let version = super::seat::seat_version(&seat).await?;
        let writer_epoch = WriterEpoch { epoch: rtdb_log::db_log::Epoch(version.0) };
        match seat.log.heads.seal(&seat.log.db, version, parked.root.park(parked.chain)?).await {
            Ok(sealed) => {
                self.seat = Seating::Unseated;
                let head = sealed.into_head();
                let image = ColdImage::of_cold_head(&head.value)
                    .ok_or_else(|| Anomaly::fault("rtdb/park-head", "A park's seal installed no Cold head"))?;
                put_cold(self.store.as_ref(), self.options.database, writer_epoch.epoch.0, &image).await?;
                Ok(head)
            }
            Err(WriteError::Definite(Refusal::TailBeyondRoot { .. })) => Err(tail_moving()),
            Err(error) => Err(write_anomaly(error)),
        }
    }

    /// Drops every rolled segment before the Cold seal, cutting a root first where no checkpoint covers them yet: the
    /// Cold head names no segment, so a segment left in the tail would keep its `K_S` with no writer to reach it.
    /// Refuses `rtdb/park-tail-retained` while one stays, as a drop the log answered `Needed` leaves it.
    async fn drop_rolled_for_park(&mut self, writer_epoch: WriterEpoch) -> Result<()> {
        let rolled_end = match self.db_log.seat() {
            Some(seat) if !seat.stand().tail.is_empty() => Lsn(seat.segment().genesis.base.0.saturating_sub(1)),
            Some(_) => return Ok(()),
            None => return Err(no_writer()),
        };
        let covered = super::roots::newest_checkpoint(self.store.as_ref(), self.options.database).await?
            .is_some_and(|coverage| coverage.through >= rolled_end);
        if !covered {
            self.publish_current_root(writer_epoch).await?;
        }
        self.drop_covered_segments(writer_epoch).await?;
        if self.db_log.seat().is_some_and(|seat| !seat.stand().tail.is_empty()) {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/park-tail-retained",
                "A rolled segment is still retained; park again once it drops"));
        }
        Ok(())
    }

    /// Cuts a root of the head exact at `end`, with nothing appended, and returns it; its object is written once the
    /// seal that installs it gives it a basis ([`super::roots::put_cold`]). `chain` is the log's frame chain at `end`, which the root's `RootPublish` names; the log's
    /// record chain there is the `Cold` head's, not the root's. Every row must already be in files.
    pub(super) async fn cut_root(
        &mut self, writer_epoch: WriterEpoch, end: Lsn, chain: rtdb_fold::digest::Digest, last_masking: Lsn,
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
        let publication = self.publications_under(writer_epoch).publication();
        let (root_publish, catalog) = self.flush_cut.root_publish(&catalog, &since, through, meta.head().system_time, chain, &publication).await?;
        self.record_retirement(&since, &catalog, previous, &root_publish).await?;
        self.register_roots(writer_epoch, Some(&root_publish)).await?;
        Ok(RootRef { root_publish, through: end, last_masking, depth: meta.lineage().fork_depth() })
    }
}

/// The end and chain digest a fence recovered, once its certificate holds a quorum of replies signed by keeper
/// identities `verifier` admits. Refuses `rtdb/fence-certificate` otherwise: a park or a move on an end no quorum signed
/// could drop a record.
pub(super) fn fenced_end(verifier: &dyn IdentityVerifier, segment: &SegmentRef, certificate: FenceCertificate) -> Result<(Lsn, Digest32)> {
    let refused = || Anomaly::fault("rtdb/fence-certificate", "The fence's certificate does not hold a quorum of signed replies");
    match certificate.check_for(segment.id, segment.genesis.predecessor_end(), &segment.genesis.members, verifier) {
        Ok((end, chain, true)) => Ok((end, chain)),
        Ok((_, _, false)) | Err(_) => Err(refused()),
    }
}
