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
//! acknowledged, which redacts a closed unit's versions whether or not this database resolved the family erase that
//! closed it; the successor keeps the issuers in its chain and resolves them in its own history. Where the ledgers
//! cannot show what to mask, nothing is projected ([`WriterCore::require_boundary_masked`]).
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
//! this one stays pending, already covered (`CollectionRecords::add_root`).

use std::sync::Arc;

use logkeeper_contract::{Checkpoint, Head, Lsn, Predecessor, RootBasis, SegmentGenesis, Versioned, root_digest};
use rtdb_fold_persisted::{
    catalog::roots,
    durable_roots::{ColdRoot, RootRef, publication::put_root, retained::RegisteredRetainedRoot},
};
use rtdb_keys::family_head::recovery::image::AppliedClosure;
use rtdb_log::{DatabaseLog, segment_continuity::SegmentContinuation};
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_fold_core::erasure::LedgerMark;
use rtdb_unit_store::publication::{UploadTag, WriterEpoch};
use rtdb_value::{
    coord::Lsn as RootLsn,
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use super::{Projection, Selection, WriterCore};
use crate::pipeline::{AppendAuthority, erasure::HotTenure, flush::DROP_ATTEMPTS};

impl WriterCore {
    /// Derives, publishes and returns the writerless boundary checkpoint at the end `E` of the sealed segment the `Hot`
    /// `head` continues, under `epoch`, the writer epoch `head` was observed at. This database must be a
    /// reader opened at `head`'s recorded cut ([`crate::DatabaseOpener::writerless_boundary`]). Refuses [`crate::errors::LOSS_BOUNDARY_AMBIGUOUS`] when
    /// `head` is not awake on a segment continuing a sealed one, the reader did not reach exactly `E`, or the carried
    /// fence does not certify the root at `E`; [`crate::errors::LOSS_BOUNDARY_PENDING`] when the sealed segment's
    /// records through `E` cannot be read now, or the head left `head`'s segment before an erase below `E` was marked;
    /// and [`crate::errors::ROOT_OVERTAKEN`] when erases kept landing while the root was derived. An owed erase whose
    /// entry, family fence or mark cannot be written refuses with that store's own code, and the next attempt resumes
    /// it. Return only the register winner, even after a competing recovery. If reading the winner fails
    /// after publication, a retry resumes from the register.
    pub(crate) async fn writerless_boundary(&mut self, log: &DatabaseLog, head: &Versioned<Head>, epoch: u64) -> Result<Checkpoint> {
        let Head::Hot { genesis: hot, .. } = &head.value else {
            return Err(ambiguous("The database is not awake: a seal already fixed its durable point"));
        };
        let Predecessor::Segment { id, end, .. } = &hot.predecessor else {
            return Err(ambiguous("The awake segment continues no sealed segment: its basis is its durable point"));
        };
        let (id, end) = (*id, *end);
        if self.state().head != end {
            return Err(ambiguous("The reader did not reach exactly the sealed segment's end"));
        }
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let stand = seat.stand();
        if &stand.segment.genesis != hot || end.0.checked_add(1) != Some(hot.base.0) {
            return Err(ambiguous("The reader is not seated on the supplied boundary"));
        }
        if let Some(winner) = self.published_boundary(log, hot).await? {
            return Ok(winner);
        }
        let sealed = match stand.tail.iter().find(|segment| segment.id == id) {
            Some(segment) => segment.clone(),
            None => {
                // A pending object at E can supply replay state without visiting P.
                // Its presence neither publishes it nor supplies P's signed genesis.
                let predecessor = log.segments.predecessor(&stand.segment).await.map_err(rtdb_log::log_anomaly)?
                    .ok_or_else(|| ambiguous("The boundary has no readable predecessor"))?;
                hot.continuation_of(&predecessor.genesis, None, Some(log.verifier.as_ref()))
                    .map_err(|_| ambiguous("The predecessor does not certify the reader's boundary"))?;
                predecessor
            }
        };
        let last_masking = self.sealed_last_masking(log, &sealed, end).await?.max(hot.masking_base);
        self.settle_sealed_erasure(log, &head.value, epoch).await?;

        let database = self.options.database;
        let store = Arc::clone(&self.store);
        let records = CollectionRecords::new(store.as_ref());
        for _ in 0..DROP_ATTEMPTS {
            let masked_under = self.erasure_reader.read_mark().ok_or_else(|| {
                Anomaly::from_code(crate::errors::LOSS_BOUNDARY_PENDING, "The lineage chain's erase ledgers have not been read")
            })?;
            self.require_boundary_masked(&masked_under)?;
            let root = self.boundary_root(log, end, epoch, last_masking).await?;
            let digest = root_digest(&ColdRoot::Root(root.clone()).encode()?);
            let checkpoint = Checkpoint::boundary(hot, &sealed, digest, last_masking, log.verifier.as_ref())
                .map_err(|refused| ambiguous(format!("The carried fence does not certify the boundary root: {refused}")))?;

            let registered = (end.0, root.root_publish.root);
            records.add_root(database, epoch, registered, false).await?;
            if !self.erasure_work().masking_current(&masked_under).await? { continue; }
            put_root(store.as_ref(), database, epoch, &root, checkpoint).await?;
            self.cover_boundary().await?;
            records.add_root(database, epoch, registered, true).await?;
            return self.published_boundary(log, hot).await?
                .ok_or_else(|| ambiguous("The register no longer publishes a boundary checkpoint"));
        }
        Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN,
            "Erase ledger entries kept landing while the boundary root was derived; the recovery runs again later"))
    }

    /// A retry may have opened at E with an empty tail. Resolve the published
    /// catalog independently of the object used for replay, including after a lost race.
    async fn published_boundary(&self, log: &DatabaseLog, hot: &SegmentGenesis) -> Result<Option<Checkpoint>> {
        let Predecessor::Segment { id, base, end, chain, members, fence, .. } = &hot.predecessor else {
            return Err(ambiguous("The hot segment continues no sealed segment"));
        };
        let Some(winner) = RegisteredRetainedRoot::newest_published(self.store.as_ref(), log.database()).await? else {
            return Ok(None);
        };
        let (through, _) = winner.identity();
        if through.0 < end.0 { return Ok(None); }
        if through.0 > end.0 { return Err(ambiguous("A newer root overtook the boundary")); }
        let (image, _) = winner.image(self.store.as_ref()).await?;
        let RootBasis::Checkpoint(checkpoint) = image.basis else {
            return Err(ambiguous("The published root has no owned checkpoint"));
        };
        // An empty roll preserves E, but its fence names chain_base(id).
        // The register can still publish the earlier segment's checkpoint.
        let verifier = log.verifier.as_ref();
        if !hot.well_formed_with_replication(verifier.replication())
            || fence.admits_for(*id, Lsn(base.0 - 1), members, *end, chain, logkeeper_contract::Admit::Fenced, verifier).is_err()
        {
            return Err(ambiguous("The carried fence does not admit the published boundary"));
        }
        let same_segment = checkpoint.genesis().id() == *id;
        if !checkpoint.db.same_database(&hot.db) || checkpoint.through != *end
            || (same_segment && checkpoint.chain != *chain) || (!same_segment && base <= end)
            || checkpoint.last_masking < hot.masking_base || checkpoint.verify_evidence(verifier).is_err()
        {
            return Err(ambiguous("The published checkpoint disagrees with the sealed boundary"));
        }
        Ok(Some(*checkpoint))
    }

    /// Publishes what an erase committed at or below the sealed end still owes: its writer stopped before the masking
    /// mark rose, so no receipt answered it and no erase job would ever learn its versions. An erase that never
    /// committed is in no sealed record and folds no notice, so nothing is published for it. The hold instance a
    /// writer below the observed tenure left is settled first, as that tenure's own writer would: the seal at the end
    /// fixed whether its erase committed.
    async fn settle_sealed_erasure(&mut self, log: &DatabaseLog, head: &Head, epoch: u64) -> Result<()> {
        let segment = head.segment().ok_or_else(|| ambiguous("The database is not awake on a segment"))?.id;
        let epoch = AppendAuthority { epoch: rtdb_value::coord::WriterEpoch(epoch) };
        self.settle_fenced_family_hold(epoch).await?;
        self.erasure_work().finish_sealed_erasure(&HotTenure { log, segment, epoch }).await
    }

    /// The family erases this database was born owing and has not resolved at the state it holds, which a root recovered
    /// without its writer carries on.
    pub(super) fn unresolved_birth_erases(&self) -> Vec<AppliedClosure> {
        let Some(opening) = &self.seat.opening_root else { return Vec::new() };
        let unresolved = self.erasure_reader.current().unresolved();
        opening.root.owed().iter().filter(|owed| unresolved.iter()
            .any(|erase| erase.issuer == owed.issuer.into_bytes() && erase.position == owed.position)).cloned().collect()
    }

    /// Refuses a projection of the state at the sealed end where the erases read at `masked_under` do not cover an erase
    /// committed at or below it: no ledger would ever name its versions to an erase job.
    pub(super) fn require_boundary_masked(&self, masked_under: &LedgerMark) -> Result<()> {
        if let Some(owed) = self.state().transactions.owed_notice()
            && masked_under.newest(*self.options.database.as_bytes()).is_none_or(|marked| marked < owed.at().0)
        {
            return Err(Anomaly::from_code(crate::errors::LOSS_BOUNDARY_PENDING,
                format!("The erase at {} below the sealed end has no published ledger entry", owed.at().0)));
        }
        Ok(())
    }

    /// Runs the lineage chain's erase jobs over this database, whose newest root is the boundary root just written, from
    /// the start of every ledger: an earlier attempt still registered pending holds versions masked under an older
    /// mark. An issuer whose job fails is armed as a due item instead; the root is not published where neither lands.
    async fn cover_boundary(&mut self) -> Result<()> {
        self.erasure_work().masked_under(&LedgerMark::empty());
        let Err(error) = self.erasure_work().cover_unrooted().await else { return Ok(()) };
        if self.flush_cut.unrooted.is_some() { return Err(error); }
        tracing::error!(code = %error.code, database = %self.options.database,
            "An erase job failed over a recovered boundary root; it is due again");
        Ok(())
    }

    /// Writes the state at the sealed `end` under the erases last read, every row and every version, into files and a
    /// catalog of this database's own, as the fork family's units seal them, under the hot segment's upload tag.
    async fn boundary_root(&self, log: &DatabaseLog, end: Lsn, epoch: u64, last_masking: Lsn) -> Result<RootRef> {
        let state = self.state();
        let version = state.stream.version(end)?;
        let applied = self.erasure().masked(state.transactions.head());
        let meta = Arc::clone(&applied.meta);
        let cut = meta.head();
        if cut.basis.version() != version {
            return Err(ambiguous("The reader's fold is not at the sealed segment's end"));
        }

        let tag = UploadTag::writer(Arc::clone(&self.store), self.options.database, WriterEpoch::new(epoch));
        let projection = Projection { buffers: &self.buffers, memory: &self.catalogs.memory, units: &self.options.units, tag: &tag };
        let (empty, catalog) = projection.files(&applied, Selection::Whole, version, cut).await?;
        let catalog = self.catalogs().checkpoint(&catalog, &meta)?;
        let (keys, output) = self.options.units.publication(tag);
        let through = RootLsn(end.0);
        let (root, written) = roots::write_root(&catalog, &empty, through, &output).await?;
        keys.publish().await?;

        let previous = state.root_publishes.as_ref().map(|(_, newest)| newest.root_publish.reader_lease_floor);
        let reader_lease_floor = previous.into_iter().fold(applied.catalog().fold().read_floor(), Timestamp::min);
        let root_publish = rtdb_catalog::publish::RootPublish {
            frontier: version,
            through,
            root: root.digest,
            codec: crate::pipeline::flush::CATALOG_CODEC,
            chain: self.flush_read().chain_at(version).await?,
            fold: written.fold_digest(through)?,
            t_through: cut.system_time,
            reader_lease_floor,
            writer_history_floor: crate::pipeline::flush::history_floor_in_force(log).await?,
        };
        Ok(RootRef { root_publish, through: end, last_masking, depth: meta.fork_depth(), owed: self.unresolved_birth_erases() })
    }

    /// Resume K4 from the very image replay opened. Listing again can select another
    /// attempt's marker or skip records that this reader actually replayed.
    async fn sealed_last_masking(&self, log: &DatabaseLog, sealed: &logkeeper_contract::SegmentRef, end: Lsn) -> Result<Lsn> {
        let opened = self.seat.opening_root.as_ref().ok_or_else(|| ambiguous("The reader has no opening image"))?;
        let mut last = sealed.genesis.masking_base;
        let mut next = sealed.genesis.base;
        if let ColdRoot::Root(root) = &opened.root && root.through >= next {
            if root.through > end || opened.last_masking > root.through {
                return Err(ambiguous("The opening image is outside the sealed prefix"));
            }
            last = last.max(opened.last_masking);
            next = Lsn(root.through.0.checked_add(1).ok_or_else(|| ambiguous("The opening position has no successor"))?);
        }
        while next <= end {
            let want = usize::try_from(end.0 - next.0 + 1).unwrap_or(usize::MAX).min(logkeeper_contract::MAX_APPEND_RECORDS);
            let page = log.segments.read(sealed, next, want).await.map_err(|refusal| {
                Anomaly::from_code(crate::errors::LOSS_BOUNDARY_PENDING, format!("The sealed segment's records are not readable now: {refusal:?}"))
            })?;
            if page.records.is_empty() {
                return Err(Anomaly::from_code(crate::errors::LOSS_BOUNDARY_PENDING, "The sealed segment's keepers hold no record at the next position"));
            }
            (last, next) = logkeeper_contract::masking_fold(last, next, end, &page.records)
                .ok_or_else(|| ambiguous("A sealed segment page skips a position or reaches past its end"))?;
        }
        Ok(last)
    }
}

fn ambiguous(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::LOSS_BOUNDARY_AMBIGUOUS, message.into())
}
