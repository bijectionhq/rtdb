//! The writerless boundary root of an awake database whose hot segment lost its quorum (Logkeeper SPEC §4 WB1–WB4).
//!
//! A database's head is `Hot` on a segment `S` that continues the segment `P` a quorum sealed at `E`, and `S`'s
//! quorum is gone before any writer of `S` published its boundary root at `E`. A declared loss must rest on a durable
//! point through `E` (`DurablePoint::covers`, Lean `Ideal.Step.declareLoss` `hcov`), and only a writer of `S` cuts one.
//! This derives it from sealed evidence alone: a reader opened at the head's recorded cut, which replays the newest
//! root at or below `E` and `P`'s records above it from `P`'s live keepers, exactly to `E`; the state there projected,
//! every row and every version, into files and a catalog of the database's own, as a regional replacement's image is
//! (`import`); and the root over them certified by Logkeeper's `Checkpoint::boundary`, the quorum fence `S`'s genesis
//! carries over `P`'s end and chain. Nothing above `E` is read, and no record is appended to any segment.
//!
//! The files are new, so no erase job has seen them: an erase acknowledged past `E`, on `S` or by an ancestor, is in an
//! erase ledger and not in the state at `E`. The state is projected under every erase the lineage chain's ledgers
//! acknowledged. A family erase that this database has not resolved is the exception: the versions of its own that carry
//! the unit stay in the files, and every reader hides them by the family mask
//! ([`rtdb_fold_core::erasure::LineageErasures::before_resolution`]). A resolution names the versions it finds, and a
//! feed, a bound and the erase job learn of them only from there. The database's own writer resolves the erase if the
//! loss is refused, and the successor's writer if it is declared. Where the ledgers cannot show what to mask, nothing is
//! projected ([`WriterCore::require_boundary_masked`]).
//!
//! Two debts a stopped writer can leave are settled from the same sealed evidence. An erase committed at or below `E`
//! whose masking mark never rose is published first, as a writer's takeover publishes it: its record is quorum-sealed
//! and the replay to `E` folds the entry it owes ([`WriterCore::settle_sealed_erasure`]). A family erase this database
//! was born owing stays owed: resolving it appends a record, which only a writer does. The projection hides its units,
//! and the root carries the debt ([`RootRef::owed`]) to the successor, whose writer resolves it before it serves.
//!
//! The root is published under `S`'s own writer epoch, as `S`'s flush would publish it, so it fences no writer: if
//! the loss is refused because `S`'s quorum answers after all, a live writer of `S` goes on. It is registered pending
//! once its files and catalog are stored, so collection never takes them, and the ledgers are read again before its
//! object is written. An erase acknowledged before that read leaves the attempt pending with no object, and the state
//! is projected again; the job of one acknowledged after it finds the pending root in the register. Once the object
//! is written the chain's erase jobs run over this database, whose newest root is now at `E`, which reaches the files
//! of every attempt still pending, those of a stopped recovery included. Only then is the root published. No register
//! entry claims a published root with no object, which a declared loss refuses as `rtdb/basis-unretained`. After a
//! crash before that a retry derives the root again. Where another recovery published at `E` first, its root stays and
//! this one stays pending, already covered (`CollectionRecords::cover_boundary`).

#[path = "boundary_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod boundary_step;

use std::sync::Arc;

use boundary_step as step;
use logkeeper_contract::{Checkpoint, Head, Lsn, Predecessor, RootBasis, SegmentGenesis, SegmentId, SegmentRef, root_digest};
use rtdb_fold_persisted::{
    durable_roots::{ColdRoot, RootRef, publication::{CertifiedRoot, put_root}, retained::RegisteredRetainedRoot},
};
use rtdb_keys::family_head::recovery::image::AppliedClosure;
use rtdb_log::{DatabaseLog, scoped_head::HeadObservation, seat::Stand, segment_continuity::SegmentContinuation};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_unit_store::publication::UploadTag;
use rtdb_value::{
    coord::{Lsn as RootLsn, Version, WriterEpoch},
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use super::{Projection, Selection, WriterCore, sealed_step::{PublishedEnd, masked_through, published_end, scan_start}};
use crate::pipeline::{AppendAuthority, erasure::HotTenure, flush::DROP_ATTEMPTS};

impl WriterCore {
    /// The segment that the observed head is awake on, where this reader is seated on it and stands at exactly the end of the
    /// sealed one that it continues. A roll can replace the stand of a seat, so the one that was checked is given too.
    fn seated_segment<'a>(&self, head: &'a Head) -> Result<(&'a SegmentGenesis, Arc<Stand>)> {
        let Head::Hot { genesis: hot, .. } = head else {
            return Err(ambiguous("The database is not awake: a seal already fixed its durable point"));
        };
        let (_, end) = sealed_end(hot)?;
        if self.require_prefix()?.head != end {
            return Err(ambiguous("The reader did not reach exactly the sealed segment's end"));
        }
        let stand = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?.stand();
        if !step::is_seated(&stand.segment.genesis == hot, end.0, hot.base.0) {
            return Err(ambiguous("The reader is not seated on the supplied boundary"));
        }
        Ok((hot, stand))
    }

    /// The sealed segment that `hot` continues.
    async fn sealed_predecessor(log: &DatabaseLog, hot: &SegmentGenesis, stand: &Stand) -> Result<SegmentRef> {
        let (id, _) = sealed_end(hot)?;
        if let Some(segment) = stand.tail.iter().find(|segment| segment.id == id) {
            return Ok(segment.clone());
        }
        // A pending object at E can supply replay state without visiting P.
        // Its presence neither publishes it nor supplies P's signed genesis.
        let predecessor = log.segments().predecessor(&stand.segment).await.map_err(rtdb_log::log_anomaly)?
            .ok_or_else(|| ambiguous("The boundary has no readable predecessor"))?;
        hot.continuation_of(&predecessor.genesis, None, Some(log.verifier.as_ref()))
            .map_err(|_| ambiguous("The predecessor does not certify the reader's boundary"))?;
        Ok(predecessor)
    }

    /// The boundary checkpoint over `root`, and the root that it certifies.
    fn certified_boundary(
        &self, log: &DatabaseLog, hot: &SegmentGenesis, sealed: SegmentRef, root: RootRef, last_masking: Lsn,
    ) -> Result<(Checkpoint, CertifiedRoot)> {
        let digest = root_digest(&ColdRoot::Root(root.clone()).encode()?);
        let checkpoint = Checkpoint::boundary(hot, &sealed, digest, last_masking, log.verifier.as_ref())
            .map_err(|refused| ambiguous(format!("The carried fence does not certify the boundary root: {refused}")))?;
        let root = CertifiedRoot::of(root, checkpoint.clone(), self.require_prefix()?.consumed())?
            .ok_or_else(|| ambiguous("The carried fence names another history than the reader consumed"))?;
        Ok((checkpoint, root))
    }

    /// Derives, publishes and returns the writerless boundary checkpoint at the end `E` of the sealed segment the `Hot`
    /// `observed` head continues, under the writer epoch it was observed at. This database must be a
    /// reader opened at that head's recorded cut ([`crate::DatabaseOpener::writerless_boundary`]). Refuses [`crate::errors::LOSS_BOUNDARY_AMBIGUOUS`] when
    /// the head is not awake on a segment continuing a sealed one, the reader did not reach exactly `E`, or the carried
    /// fence does not certify the root at `E`; [`crate::errors::LOSS_BOUNDARY_PENDING`] when the sealed segment's
    /// records through `E` cannot be read now, or the head left that segment before an erase below `E` was marked;
    /// and [`crate::errors::ROOT_OVERTAKEN`] when erases kept landing while the root was derived. An owed erase whose
    /// entry, family fence or mark cannot be written refuses with that store's own code, and the next attempt resumes
    /// it. Return only the register winner, even after a competing recovery. If reading the winner fails
    /// after publication, a retry resumes from the register.
    pub(crate) async fn writerless_boundary(&mut self, log: &DatabaseLog, observed: &HeadObservation) -> Result<Checkpoint> {
        let (head, epoch) = (&observed.head, observed.authority());
        let (hot, stand) = self.seated_segment(&head.value)?;
        if let Some(winner) = self.published_boundary(log, hot).await? {
            return Ok(winner);
        }
        let sealed = Self::sealed_predecessor(log, hot, &stand).await?;
        let (_, end) = sealed_end(hot)?;
        let last_masking = Lsn(step::later(self.sealed_last_masking(log, &sealed, end).await?.0, hot.masking_base.0));
        self.settle_sealed_erasure(log, &head.value, epoch).await?;
        self.publish_boundary(log, hot, &sealed, last_masking, epoch).await
    }

    /// Derives the root until no erase lands beside it, and publishes it.
    async fn publish_boundary(
        &mut self, log: &DatabaseLog, hot: &SegmentGenesis, sealed: &SegmentRef, last_masking: Lsn, epoch: AppendAuthority,
    ) -> Result<Checkpoint> {
        let (_, end) = sealed_end(hot)?;
        let database = self.options.database;
        let store = Arc::clone(&self.store);
        let records = CollectionRecords::new(store.as_ref());
        for _ in 0..DROP_ATTEMPTS {
            let read = self.erasure_reader.reading().ok_or_else(|| pending("The lineage chain's erase ledgers have not been read"))?;
            self.require_boundary_masked(read.mark())?;
            let upload_expires = self.flush_read().upload_lease_expires().await?;
            let root = self.boundary_root(log, end, epoch.epoch.0, last_masking, upload_expires).await?;
            let (checkpoint, root) = self.certified_boundary(log, hot, sealed.clone(), root, last_masking)?;

            let registered = (end.0, root.root().root_publish.root);
            let staged = records.stage_boundary(database, epoch, registered).await?
                .ok_or_else(|| ambiguous("A later publication overtook the boundary before staging"))?;
            self.options.reclaim.admit_pending(database, registered.0, registered.1).await?;

            // The stage holds the files from here on. A claim that still has time shows that nothing took one before it.
            if !self.flush_read().has_upload_lease_margin(upload_expires).await?
                || !self.erasure_work().masking_current(read.mark()).await? { continue; }
            put_root(store.as_ref(), &staged, &root, 0).await?;
            self.cover_boundary(registered).await?;
            records.cover_boundary(database, epoch, registered, &checkpoint).await?
                .ok_or_else(|| ambiguous("The staged boundary was retired or overtaken before promotion"))?;
            return self.published_boundary(log, hot).await?
                .ok_or_else(|| ambiguous("The register no longer publishes a boundary checkpoint"));
        }
        Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN,
            "Erase ledger entries kept landing while the boundary root was derived; the recovery runs again later"))
    }

    /// A retry may have opened at E with an empty tail. Resolve the published
    /// catalog independently of the object used for replay, including after a lost race.
    async fn published_boundary(&self, log: &DatabaseLog, hot: &SegmentGenesis) -> Result<Option<Checkpoint>> {
        let (_, end) = sealed_end(hot)?;
        let Some(winner) = RegisteredRetainedRoot::newest_published(self.store.as_ref(), log.database()).await? else {
            return Ok(None);
        };
        let (through, _) = winner.identity();
        match published_end(through.0, end.0) {
            PublishedEnd::Older => return Ok(None),
            PublishedEnd::Newer => return Err(ambiguous("A newer root overtook the boundary")),
            PublishedEnd::Boundary => {}
        }
        let (image, _) = winner.image(self.store.as_ref()).await?;
        crate::recovery::check_boundary_image(log, hot, &image)?;
        let RootBasis::Checkpoint(checkpoint) = image.basis else {
            return Err(ambiguous("The published root has no owned checkpoint"));
        };
        let evident = checkpoint.verify_evidence(log.verifier.as_ref()).is_ok();
        let same_database = checkpoint.db.same_database(&hot.db);
        if !step::checkpoint_agrees(same_database, checkpoint.through.0, end.0, checkpoint.last_masking.0, hot.masking_base.0, evident) {
            return Err(ambiguous("The published checkpoint disagrees with the sealed boundary"));
        }
        Ok(Some(*checkpoint))
    }

    /// Publishes what an erase committed at or below the sealed end still owes: its writer stopped before the masking
    /// mark rose, so no receipt answered it and no erase job would ever learn its versions. An erase that never
    /// committed is in no sealed record and folds no notice, so nothing is published for it. The hold instance a
    /// writer below the observed tenure left is settled first, as that tenure's own writer would: the seal at the end
    /// fixed whether its erase committed.
    async fn settle_sealed_erasure(&mut self, log: &DatabaseLog, head: &Head, epoch: AppendAuthority) -> Result<()> {
        let segment = head.segment().ok_or_else(|| ambiguous("The database is not awake on a segment"))?;
        self.settle_fenced_family_hold(epoch).await?;
        self.erasure_work().finish_sealed_erasure(&HotTenure { log, segment, epoch }).await
    }

    /// The family erases this database was born owing and had not resolved at `through`. Each root cut there carries them.
    pub(in crate::pipeline) fn unresolved_birth_erases(&self, through: Version) -> Result<Vec<AppliedClosure>> {
        let read = self.erasure_reader.require_reading()?;
        let debt = &self.seat.opening_debt;
        let resolved: Vec<_> = debt.iter()
            .map(|owed| read.erasures().first_resolution(owed.issuer.into_bytes(), owed.position).map(|at| at.0)).collect();
        Ok(super::owed_step::outstanding(&resolved, through.0).into_iter().filter_map(|at| debt.get(at).cloned()).collect())
    }

    /// Refuses a projection of the state at the sealed end where the erases read at `masked_under` do not cover an erase
    /// committed at or below it: no ledger would ever name its versions to an erase job.
    pub(super) fn require_boundary_masked(&self, masked_under: &LedgerMark) -> Result<()> {
        if let Some(owed) = self.require_prefix()?.transactions.owed_notice()
            && !masked_through(owed.at().0, masked_under.newest(*self.options.database.as_bytes()))
        {
            return Err(pending(format!("The erase at {} below the sealed end has no published ledger entry", owed.at().0)));
        }
        Ok(())
    }

    /// Arms the lineage chain's erase jobs over this database, whose newest root is the boundary root just written, from
    /// the start of every ledger: an earlier attempt still registered pending holds versions masked under an older
    /// mark. A job that is not armed for certain runs here; the root is not published where neither lands.
    async fn cover_boundary(&mut self, root: (u64, [u8; 32])) -> Result<()> {
        self.erasure_work().masked_under(&LedgerMark::empty());
        self.erasure_work().cover_while_nobody_waits(root).await
    }

    /// Writes the state at the sealed `end` under the erases last read, every row and every version, into files and a
    /// catalog of this database's own, as the fork family's units seal them, under the hot segment's upload tag.
    async fn boundary_root(
        &self, log: &DatabaseLog, end: Lsn, epoch: u64, last_masking: Lsn, upload_expires: u64,
    ) -> Result<RootRef> {
        let state = self.require_prefix()?;
        let version = state.stream.version(end)?;
        let applied = self.erasure().masked(state.transactions.head())?;
        // No writer resolves a pending family erase before this root, so its files keep what the resolution must name.
        let masks = applied.snapshot().lineage_erasures().before_resolution(rtdb_typed::seek::is_units);
        let applied = applied.with_lineage_erasures(Arc::new(masks));
        let meta = Arc::clone(&applied.meta);
        // The segment can end in records that decide nothing, such as an idle Beacon, and the root covers those too.
        let cut = state.undecided_through_head()?
            .filter(|cut| step::cut_covers(cut.basis.version().0, version.0, meta.head().basis.version().0))
            .ok_or_else(|| ambiguous("A record between the last decision and the sealed segment's end is not shown to decide nothing"))?;

        let tag = UploadTag::writer_leased(Arc::clone(&self.store), self.options.database, WriterEpoch(epoch), upload_expires);
        let projection = Projection { buffers: &self.buffers, memory: &self.catalogs.memory, units: &self.options.units, tag: &tag };
        let rebuilt = projection.rebuild(&applied, Selection::Whole, version, cut).await?;
        let through = RootLsn(end.0);
        let frontier = rebuilt.frontier();
        // The sealed erase was finished before this root was derived.
        let told = self.erasure().told_through(version).await?;
        crate::pipeline::flush::require_told_root(told, rtdb_value::coord::DatabaseId::from_uuid(self.options.database), frontier.0)?;
        let (root, written) = rebuilt.write(self.catalogs(), &meta, through, self.options.database).await?;

        let previous = state.root_publishes.as_ref().map(|(_, newest)| newest.root_publish.reader_lease_floor.0);
        let reader_lease_floor = Timestamp(step::reader_floor(applied.catalog().fold().read_floor().0, previous));
        let root_publish = rtdb_catalog::publish::RootPublish {
            frontier,
            through,
            root: root.digest,
            chain: crate::pipeline::flush::root_chain(&self.flush_read().chain_at(version).await?, end)?,
            fold: written.fold_digest(through)?,
            t_through: cut.system_time,
            reader_lease_floor,
            writer_history_floor: crate::pipeline::flush::history_floor_in_force(log).await?,
        };
        Ok(RootRef { history: self.flush_read().root_checkpoint(end)?, root_publish, through: end, last_masking, depth: meta.fork_depth(), owed: self.unresolved_birth_erases(version)? })
    }

    /// Resume K4 from the very image replay opened. Listing again can select another
    /// attempt's marker or skip records that this reader actually replayed.
    async fn sealed_last_masking(&self, log: &DatabaseLog, sealed: &SegmentRef, end: Lsn) -> Result<Lsn> {
        let opened = self.seat.opening_root.as_ref().ok_or_else(|| ambiguous("The reader has no opening image"))?;
        let image = match opened.root.root() {
            ColdRoot::Root(root) => Some((root.through.0, opened.last_masking.0)),
            _ => None,
        };
        let (last, next) = scan_start(sealed.genesis.masking_base.0, sealed.genesis.base.0, image, end.0)
            .ok_or_else(|| ambiguous("The opening image is outside the sealed prefix"))?;
        let (mut last, mut next) = (Lsn(last), Lsn(next));
        while next <= end {
            let want = step::page_records(next.0, end.0, logkeeper_contract::MAX_APPEND_RECORDS);
            let page = log.segments().read(sealed, next, want).await
                .map_err(|refusal| pending(format!("The sealed segment's records are not readable now: {refusal:?}")))?;
            if page.records.is_empty() {
                return Err(pending("The sealed segment's keepers hold no record at the next position"));
            }
            (last, next) = (page.segment == sealed.id)
                .then(|| logkeeper_contract::masking_fold(last, next, end, &page.records)).flatten()
                .ok_or_else(|| ambiguous("A sealed segment page starts elsewhere or reaches past its end"))?;
        }
        Ok(last)
    }
}

/// The sealed segment that `hot` continues, and where it ends.
fn sealed_end(hot: &SegmentGenesis) -> Result<(SegmentId, Lsn)> {
    let Predecessor::Segment { id, end, .. } = &hot.predecessor else {
        return Err(ambiguous("The awake segment continues no sealed segment: its basis is its durable point"));
    };
    Ok((*id, *end))
}

fn pending(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::LOSS_BOUNDARY_PENDING, message)
}

fn ambiguous(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::LOSS_BOUNDARY_AMBIGUOUS, message)
}
