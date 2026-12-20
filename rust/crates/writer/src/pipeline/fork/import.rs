//! A regional replacement's birth image (RG-833): the source's certified history at the certified cut, projected into
//! files and a catalog the replacement owns.
//!
//! The image's base closure is the plaintext of the source's catalog pages and files at its base root, sealed in the
//! source Cell under publication keyrings this Cell never holds.
//! It is staged in memory under the inherited lineage, so its pages and files read back by name and digest without a
//! source object ever reaching this Cell's store.
//! The source's catalog opens from the base publication, the committed suffix applies above it at its own positions,
//! versions and times, and the state at the cut is projected, every row and every version, into new files sealed under
//! the replacement's own publication and upload tag.
//! Its catalog is written at position zero, named for the replacement, and published as the replacement's `Imported`
//! birth root on `RootBasis::Empty`, whose stream continues the source's versions from the cut.
//! The family erases the image applied above its base are not projected away: the root carries them as owed from birth,
//! so the replacement's reads admit them under the family mask and its writer resolves each in its own history, through
//! the same `FamilyResolution` every member of a fork family owes an erase by unit, before its first root of its own.
//! The base closure holds every page and file the suffix's catalog publications name as well as the base root's, so the
//! suffix fold reads them back from the staged copy.

use std::sync::Arc;

use rtdb_fold_persisted::{
    catalog::{PageCache, database_id, roots::{self, Catalogs, FollowedSuccessors}},
    durable_roots::{ColdImage, ColdRoot, ImportedRoot, birth_object},
};
use rtdb_keys::family_head::recovery::image::{CertifiedImage, ImageBinding};
use rtdb_log::segment_log::SegmentLog;
use rtdb_tx::{log_entry::RecordLog, replay::Committed};
use rtdb_unit_store::publication::{UploadTag, WriterEpoch};
use rtdb_value::{
    coord::{Lsn as RootLsn, Version},
    error::{Anomaly, IncorrectKind, Kind, Result},
    schema::Schema as _,
};
use logkeeper_contract::{Lsn, RootBasis};

use super::{Projection, Selection, WriterCore};

/// The bytes a staged image's buffer pool reads its pages and files through.
const IMAGE_READ_BUFFER_BYTES: usize = 16 << 20;

/// Recovery reads the authenticated unit contents the image shipped, without reaching another domain's keyrings.
struct ImageSuccessors;

impl FollowedSuccessors for ImageSuccessors {
    fn of(&self, _: &rtdb_fold_persisted::history::DbHead) -> Arc<dyn rtdb_catalog::Successors> {
        Arc::new(rtdb_catalog::NoSuccessors)
    }
}

impl WriterCore {
    /// Projects `image`, checked against `binding`, into this database's own files and catalog at position zero, and
    /// returns its `Imported` birth root on `RootBasis::Empty`.
    /// This database must already be a member of the image's fork family, so its units seal under the inherited lineage.
    /// The projection writes only new objects under this database's genesis upload tag. An exact retry after birth
    /// returns that birth, and collection retires any projected files the birth does not name.
    pub(crate) async fn import_image(&self, image: &CertifiedImage, binding: &ImageBinding) -> Result<ColdImage> {
        let replacement = self.options.database;
        let source = binding.source;
        if image.binding(binding.certificate_digest) != *binding || image.database() != source || replacement == source {
            return Err(mismatch("The certified image disagrees with the binding its replacement is born under"));
        }
        if self.options.units.lineage().0 != *binding.lineage.as_bytes() {
            return Err(mismatch("The replacement does not seal under the certified source lineage"));
        }
        let base = image.base();
        let publish = rtdb_fold_persisted::sections::RootPublish::try_decode(&base.root_publish)
            .map_err(|_| mismatch("The image base names no catalog publication"))?.0;
        if publish.root != base.catalog_root || publish.through.0 != base.position
            || base.cut.basis.database_id() != *source.as_bytes()
            || publish.frontier != base.cut.basis.version() || publish.t_through != base.cut.system_time
        {
            return Err(mismatch("The image base disagrees with its catalog publication"));
        }
        let cut = binding.cut;

        if let Some(birth) = birth_object(self.store.as_ref(), replacement).await? {
            return match birth.decode()? {
                ColdRoot::Imported(imported) if imported.owner == replacement && imported.lost.is_none()
                    && imported.binding == *binding && matches!(birth.basis, RootBasis::Empty) => Ok(birth),
                _ => Err(Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code(),
                    "The replacement database already has another birth")),
            };
        }

        // Stage the base closure under the inherited lineage, as the source's own pages and files.
        // Its own memory key home seals the staged copy, so no staging keyring reaches this Cell's key home.
        let staged = rtdb_unit_store::memory::stage_recovery_image(image, self.options.units.lineage()).await?;
        let catalogs = Catalogs {
            store: staged,
            successors: Arc::new(ImageSuccessors),
            cache: PageCache::new(Arc::clone(&self.catalogs.memory)),
            ..self.catalogs.clone()
        };

        // The source's state at its base root, and its committed suffix above it, on the source's own stream.
        let mut state = Committed::from_root_object(source, &catalogs, self.options.adapter_receipt_retention, publish).await?;
        let source_log = SegmentLog::new(source, self.db_log.replication(), self.db_log.facts(), self.db_log.record_facts());
        let mut reached = (base.cut.basis.version(), base.cut.system_time);
        for record in image.suffix() {
            let at = Lsn(record.position);
            let (entry, charge) = source_log.decode_charged(at, &record.batch)?;
            if entry.fork.is_some() {
                return Err(mismatch("An image suffix carries a genesis"));
            }
            state.apply_log(&source_log, at, entry, charge).await?;
            if state.version_at(at)? != Version(record.version) || record.system_time < reached.1 {
                return Err(mismatch("An image suffix record disagrees with the version or time it was exported at"));
            }
            reached = (Version(record.version), record.system_time);
        }
        if reached != (cut.basis.version(), cut.system_time) || Lsn(binding.position) != state.head {
            return Err(mismatch("The image does not reach exactly its certified cut"));
        }

        // The replacement's state at the cut: the same history, re-identified as the replacement's own.
        let head = state.transactions.head().clone();
        let mut meta = rtdb_fold_persisted::history::DbHead::clone(&head.meta);
        if meta.head().basis.version() > cut.basis.version() || meta.head().system_time > cut.system_time {
            return Err(mismatch("The image's fold runs past its certified cut"));
        }
        if meta.head() != cut {
            meta = meta.advance(cut)?;
        }
        let meta = meta.imported_birth(*replacement.as_bytes(), *source.as_bytes())?;
        let version = cut.basis.version();
        let catalog = Arc::new(head.catalog().reincarnate(database_id(replacement), version));
        let mut head = head.with_catalog(catalog);
        // The projection reads the source's files under the source's caps, so a row a restore undid stays undone. The files
        // it writes are the replacement's own, and the recorded fold caps none of them.
        head.meta = Arc::new(meta.clone());
        let meta = meta.materialized_through(version.0);

        // Every row and version at the cut, in the replacement's own files and catalog.
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&catalogs.store), IMAGE_READ_BUFFER_BYTES, Arc::clone(&catalogs.monotonic),
        ));
        let tag = UploadTag::writer(Arc::clone(&self.store), replacement, WriterEpoch::GENESIS);
        let projection = Projection { buffers: &buffers, memory: &self.catalogs.memory, units: &self.options.units, tag: &tag };
        let cut_in_replacement = rtdb_value::coord::TimedCut {
            basis: rtdb_value::coord::Cut::new(*replacement.as_bytes(), version.0), system_time: cut.system_time,
        };
        let (empty, catalog) = projection.files(&head, Selection::Whole, version, cut_in_replacement).await?;
        let catalog = self.catalogs().checkpoint(&catalog, &meta)?;
        let (keys, output) = self.options.units.publication(tag);
        let (root, written) = roots::write_root(&catalog, &empty, RootLsn(0), &output).await?;
        keys.publish().await?;
        let source_publish = &opened_publish(&state)?;
        let root_publish = rtdb_catalog::publish::RootPublish {
            frontier: version,
            through: RootLsn(0),
            root: root.digest,
            codec: crate::pipeline::flush::CATALOG_CODEC,
            chain: rtdb_fold_core::digest::chain_seed(database_id(replacement)),
            fold: written.fold_digest(RootLsn(0))?,
            t_through: cut.system_time,
            reader_lease_floor: source_publish.reader_lease_floor,
            writer_history_floor: source_publish.writer_history_floor,
        };
        let imported = ImportedRoot {
            owner: replacement, lost: None, binding: *binding, root_publish, owed: owed(image), custody_edep: None,
            witnessed_floor: state.transactions.head().meta.witnessed_lo(),
        };
        ColdImage::of(&ColdRoot::Imported(imported), RootBasis::Empty)
    }
}

/// The family erases the image applied above its base, ordered by issuer and position (the image applied each issuer's
/// in advancing position): the replacement's projected catalog does not reflect them, so it owes each a resolution of
/// its own history from its birth.
fn owed(image: &CertifiedImage) -> Vec<rtdb_keys::family_head::recovery::image::AppliedClosure> {
    let mut owed = image.closures().to_vec();
    owed.sort_by_key(|closure| (closure.issuer, closure.position));
    owed
}

/// The base publication the image's state opened from.
fn opened_publish(state: &Committed) -> Result<rtdb_catalog::publish::RootPublish> {
    state.root.as_ref().map(|root| root.root_publish.clone())
        .ok_or_else(|| mismatch("The image's state has no base publication"))
}

fn mismatch(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

#[cfg(test)]
mod tests;
