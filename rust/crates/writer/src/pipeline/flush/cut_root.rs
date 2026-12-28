//! The root that a park or a restore seals.
//!
//! The field of [`CutRoot`] is private to this module, so nothing outside it parks the head on a root that
//! [`FlushWriter::cut_root`] did not cut.

use rtdb_log::physical::root_digest;
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, StoredRoots, publication::put_cold};

use super::*;

/// A root that this writer cut exact at the head, with every row at or below its end in files that it names. Only
/// [`FlushWriter::cut_root`] makes one, and a park seals nothing else.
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
    /// This root on `fence`, a checkpoint of the fenced end that names no root yet. The evidence of a checkpoint proves the
    /// end and its chain, and says nothing of the root that it names.
    pub(in crate::pipeline) fn on(&self, fence: rtdb_log::physical::Checkpoint) -> Result<ColdImage> {
        let root = ColdRoot::Root(self.0.clone());
        let checkpoint = rtdb_log::physical::Checkpoint { opaque_root_digest: root_digest(&root.encode()?), ..fence };
        ColdImage::of(&root, rtdb_log::RootBasis::Checkpoint(Box::new(checkpoint)))
    }

    /// Stores the object of this root as `image` under `epoch` and reads it back. The answer holds the only seal that parks
    /// the head at `end` on this root: `end` was compared with the image that the root is cut from.
    pub(in crate::pipeline) async fn store(
        &self, store: &UnitStore, log: &rtdb_log::DatabaseLog, epoch: AppendAuthority, image: ColdImage, end: rtdb_log::ComparedEnd,
    ) -> Result<(rtdb_log::ParkedRoot, StoredCut)> {
        let object = put_cold(store, log.database(), epoch.epoch.0, &image).await?;
        let proven = ProvenRoot::read_back(&StoredRoots(store), &log.db, image.cut()).await.map_err(rtdb_log::log_error)?;
        let park = rtdb_log::ParkedRoot::cut(&proven, self.last_masking, end)
            .ok_or_else(|| Anomaly::from_code(crate::errors::PARK_HEAD, "The parked root ends at another position than the log's compared end"))?;
        Ok((park, StoredCut { image, object }))
    }
}

impl FlushWriter<'_> {
    /// Cuts a root of the head exact at `end`, with nothing appended, and returns it. Its object is written once the
    /// fence of its segment gives it a checkpoint ([`CutRoot::store`]), and before the seal that installs it. `chain` is
    /// the log's frame chain, which must stand at `end` and which the root's `RootPublish` names. The log's record chain
    /// there is the sealed head's, not the root's. Every row must already be in files.
    /// `writer_history_floor` is the restorable floor in force on the head the root is cut under, which the root records.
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
        let unflushed = || Anomaly::from_code(crate::errors::ROOT_COVERS_UNFLUSHED, "A parked root would cover rows that no file it names holds");
        let Cover::Complete(covered) = head.coverage(through)?.root else { return Err(unflushed()) };
        if !head.live().last_writes().is_empty() { return Err(unflushed()); }
        let told = self.database.erasure().told_through(through).await?;
        let reader_lease_floor = self.database.flush_read().reader_lease_floor(&head.meta, lane).await?;
        let meta = Arc::clone(&head.meta);
        let catalog = self.database.catalogs().checkpoint(head.catalog(), meta.as_ref())?;
        let since = match state.delta_base() {
            Some(since) => Arc::clone(since),
            None => Arc::clone(rtdb_fold_persisted::catalog::roots::empty(self.database.options.database, &self.database.catalogs).catalog()),
        };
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
        if !self.database.flush_read().has_upload_lease_margin(upload_expires).await? {
            return Err(Anomaly::from_code(crate::errors::ROOT_OVERTAKEN, "The claim of a parked root's pages ended while they were written"));
        }
        Ok(CutRoot(RootRef { history: self.database.flush_read().root_checkpoint(end)?, root_publish, through: end, last_masking, depth: meta.fork_depth(), owed }))
    }
}
