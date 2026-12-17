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
//! The root is published under `S`'s own writer epoch, as `S`'s flush would publish it, so it fences no writer: if
//! the loss is refused because `S`'s quorum answers after all, a live writer of `S` goes on. It is registered pending
//! before its object is written and published after, so collection never takes its files and no register entry claims
//! a published root with no object, which a declared loss refuses as `rtdb/basis-unretained`. After a crash before
//! the object lands a retry derives the root again; after it lands, the durable point already reaches `E`.

use std::sync::Arc;

use logkeeper_contract::{Checkpoint, Head, Lsn, Predecessor, Versioned, root_digest};
use rtdb_fold_persisted::{
    catalog::roots,
    durable_roots::{ColdRoot, RootRef, newest_object_through, publication::put_root},
};
use rtdb_log::DatabaseLog;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_unit_store::publication::{UploadTag, WriterEpoch};
use rtdb_value::{
    coord::Lsn as RootLsn,
    error::{Anomaly, Result},
    timestamp::Timestamp,
};

use super::{Projection, Selection, WriterCore};

impl WriterCore {
    /// Derives, publishes and returns the writerless boundary checkpoint at the end `E` of the sealed segment the `Hot`
    /// `head` continues, under `epoch`, the writer epoch `head` was observed at. This database must be a
    /// reader opened at `head`'s recorded cut ([`crate::DatabaseOpener::writerless_boundary`]). Refuses [`crate::errors::LOSS_BOUNDARY_AMBIGUOUS`] when
    /// `head` is not awake on a segment continuing a sealed one, the reader did not reach exactly `E`, or the carried
    /// fence does not certify the root at `E`; [`crate::errors::LOSS_BOUNDARY_PENDING`] when the sealed segment's
    /// records through `E` cannot be read now. No root is registered and no root object is written on a refusal.
    pub(crate) async fn writerless_boundary(&self, log: &DatabaseLog, head: &Versioned<Head>, epoch: u64) -> Result<Checkpoint> {
        let Head::Hot { genesis: hot, .. } = &head.value else {
            return Err(ambiguous("The database is not awake: a seal already fixed its durable point"));
        };
        let Predecessor::Segment { id, end, .. } = &hot.predecessor else {
            return Err(ambiguous("The awake segment continues no sealed segment: its basis is its durable point"));
        };
        let (id, end) = (*id, *end);
        let state = self.state();
        if state.head != end {
            return Err(ambiguous("The reader did not reach exactly the sealed segment's end"));
        }
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let sealed = seat.stand().tail.iter().find(|segment| segment.id == id).cloned()
            .ok_or_else(|| ambiguous("The sealed segment is not in the reader's verified tail"))?;
        let last_masking = self.sealed_last_masking(log, &sealed, end).await?;

        let database = self.options.database;
        let version = state.stream.version(end)?;
        let applied = state.transactions.head().clone();
        let meta = Arc::clone(&applied.meta);
        let cut = meta.head();
        if cut.basis.version() != version {
            return Err(ambiguous("The reader's fold is not at the sealed segment's end"));
        }

        // Every row and every version at `E`, in files and a catalog of this database's own, as the fork family's units
        // seal them, under the hot segment's upload tag.
        let tag = UploadTag::writer(Arc::clone(&self.store), database, WriterEpoch::new(epoch));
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
        let root = RootRef { root_publish, through: end, last_masking, depth: meta.fork_depth() };
        let digest = root_digest(&ColdRoot::Root(root.clone()).encode()?);
        let checkpoint = Checkpoint::boundary(hot, &sealed, digest, last_masking, log.verifier.as_ref())
            .map_err(|refused| ambiguous(format!("The carried fence does not certify the boundary root: {refused}")))?;

        let records = CollectionRecords::new(self.store.as_ref());
        let registered = (end.0, root.root_publish.root);
        records.add_root(database, epoch, registered, false).await?;
        put_root(self.store.as_ref(), database, epoch, &root, checkpoint.clone()).await?;
        records.add_root(database, epoch, registered, true).await?;
        Ok(checkpoint)
    }

    /// The last masking position at `end`, from the sealed segment's records alone (Logkeeper `masking_fold`, K4): from
    /// the newest root object at or below `end` when it lies inside `sealed`, else from `sealed`'s masking base.
    async fn sealed_last_masking(&self, log: &DatabaseLog, sealed: &logkeeper_contract::SegmentRef, end: Lsn) -> Result<Lsn> {
        let opened = newest_object_through(self.store.as_ref(), log.database(), Some(end)).await?;
        let (mut last, mut next) = match opened {
            Some(image) if image.through.0.saturating_add(1) >= sealed.genesis.base.0 => (image.last_masking, Lsn(image.through.0 + 1)),
            _ => (sealed.genesis.masking_base, sealed.genesis.base),
        };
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
