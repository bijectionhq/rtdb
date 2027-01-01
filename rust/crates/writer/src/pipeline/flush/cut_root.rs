//! The root that a park puts the log at rest on.
//!
//! The field of [`CutRoot`] is private to this module, so nothing outside it parks the head on a root that
//! [`FlushWriter::cut_root`] did not cut.

use rtdb_fold_persisted::durable_roots::{ColdImage, publication::put_cold};

use super::*;

/// A root that this writer cut exact at the head, with every row at or below its end in files that it names. Only
/// [`FlushWriter::cut_root`] makes one, and a park rests on nothing else.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CutRoot(RootRef);

/// The root of a park, and the object that holds it.
pub(in crate::pipeline) struct StoredCut {
    pub(in crate::pipeline) image: ColdImage,
    pub(in crate::pipeline) object: ParkedObject,
}

impl std::ops::Deref for CutRoot {
    type Target = RootRef;

    fn deref(&self) -> &RootRef { &self.0 }
}

impl CutRoot {
    /// Stores the object of this root under `epoch` and reads it back. The log is told the digest of the answered image.
    pub(in crate::pipeline) async fn store(&self, store: &UnitStore, database: uuid::Uuid, epoch: AppendAuthority) -> Result<StoredCut> {
        let image = ColdImage::own(database, &self.0)?;
        let object = put_cold(store, database, epoch.epoch.0, &image).await?;
        Ok(StoredCut { image, object })
    }
}

impl FlushWriter<'_> {
    /// Cuts a root of the head exact at `end`, with nothing appended, and returns it. [`CutRoot::store`] writes its object
    /// before the park that installs it. `chain` is the log's frame chain, which must stand at `end` and which the root's
    /// `RootPublish` names. Every row must already be in files.
    /// `writer_history_floor` is the restorable floor in force, which the root records.
    /// `lane` is the lowest version whose history a park still holds ([`WriterCore::history_lane`]).
    /// `owed` is the family erases the root still owes ([`RootRef::owed`]): none under a writer, which resolved them before
    /// it served, and those of the root a parked restore opened, since it seats no writer to resolve them.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::pipeline) async fn cut_root(
        &mut self, writer_epoch: AppendAuthority, end: Lsn, chain: FrameChain, last_masking: Lsn,
        writer_history_floor: u64, lane: Option<rtdb_storage_encoding::coord::Version>,
        owed: Vec<rtdb_dr_recovery::family_head::recovery::image::AppliedClosure>,
    ) -> Result<CutRoot> {
        // No `SketchesDropped` can precede a root cut with nothing appended, so the root clears the sketches the head
        // cannot encode itself. Nothing replays to this root and compares: a reader opens from it.
        let cleared = self.database.require_prefix()?.transactions.head().without_pending_sketches()?;
        self.database.seat.phase.ready_mut().ok_or_else(no_writer)?.transactions.rebase(cleared)?;
        let state = self.database.require_prefix()?;
        let through = state.stream.version(end)?;
        let head = state.transactions.head();
        let covered = covered_through(head, through)?;
        let told = self.database.erasure().told_through(through).await?;
        let reader_lease_floor = self.database.flush_read().reader_lease_floor(&head.meta, lane).await?;
        let meta = Arc::clone(&head.meta);
        let catalog = self.database.catalogs().checkpoint(head.catalog(), meta.as_ref())?;
        let since = self.delta_catalog(state);
        let previous = RootBasis::predecessor(state).map(|(_, root)| root);
        let (now, upload_expires) = self.database.flush_read().upload_lease().await?;
        self.database.tell_time_ahead(now)?;
        let publication = self.database.flush_read().publications_under_leased(writer_epoch, upload_expires)?.publication();
        let image = RootImage::write(&catalog, &since, end, &publication, &root_size::RootSize::of(self.database)).await?;
        let root_publish = image.publish(covered, told, end, &meta, &chain, reader_lease_floor, writer_history_floor)?;
        if self.database.db_log.seat().is_some() {
            self.database.flush_read().advance_restorable_floor(
                writer_epoch, meta.head().system_time, meta.readable_window(),
            ).await?;
        }
        let retirement = image.retirement(&since, previous, root_publish.through.0, &self.database.store).await?;
        let prepared = retirement.prepare(self.database.options.database)?;
        self.database.flush_read().register_pending(writer_epoch, &root_publish, prepared).await?;
        // The register holds the pages from here on. Asked after it, a claim with time left shows that they were held before.
        self.require_claim_left(upload_expires).await?;
        Ok(CutRoot(RootRef { history: self.database.flush_read().root_checkpoint(end)?, root_publish, through: end, last_masking, depth: meta.fork_depth(), owed }))
    }
    /// The catalog that the root names its changes against: the one of the last root, or else an empty one.
    fn delta_catalog(&self, state: &rtdb_tx::replay::Committed) -> Arc<rtdb_fold_persisted::catalog::BoundedCatalog> {
        match state.delta_base() {
            Some(since) => Arc::clone(since),
            None => Arc::clone(rtdb_fold_persisted::catalog::roots::empty(self.database.options.database, &self.database.catalogs).catalog()),
        }
    }

    /// Refuses a root whose claim on its pages ended before the register held them.
    async fn require_claim_left(&self, expires: u64) -> Result<()> {
        if self.database.flush_read().has_upload_lease_margin(expires).await? { return Ok(()); }
        Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "The claim of a parked root's pages ended while they were written"))
    }
}

/// What a root of `head` covers at `through`. Refuses a head with a row that no file holds.
fn covered_through(
    head: &rtdb_fold_persisted::head::HeadState, through: rtdb_storage_encoding::coord::Version,
) -> Result<rtdb_fold_persisted::live::coverage::Covered> {
    if let Cover::Complete(covered) = head.coverage(through)?.root && head.live().last_writes().is_empty() { return Ok(covered); }
    Err(Anomaly::from_code(crate::errors::ROOT_COVERS_UNFLUSHED, "A parked root would cover rows that no file it names holds"))
}
