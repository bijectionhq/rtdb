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
//! The image brings every family erase through the certified head and claims that its files reflect none of them. The
//! projection reads under all of them, archived runs included, so no erased cell or sample reaches a new file. The root
//! also carries them as owed from birth, so the replacement's reads admit them under the family mask and its writer
//! resolves each in its own history, through the same `FamilyResolution` every member of a fork family owes an erase by
//! unit, before its first root of its own.
//! The base closure holds every page and file the suffix's catalog publications name as well as the base root's, so the
//! suffix fold reads them back from the staged copy.
//!
//! The masking mark of the source is lost with its storage domain, so a replacement of a descendant learns an erase of the
//! source from the family head alone. An image whose suffix holds an erase that the family head does not is refused before
//! anything is written ([`require_sealed_erase`]), and so is one that names such an open erase, wherever the base root
//! stands ([`answered_erases`]). An erase of whole rows is never in the family head, so it refuses the image until it has its
//! receipt. No check sees an erase above the certified cut, or one that was not acknowledged when the image was made. The section "What a region recovery promises" of `dev/architecture/storage.md` says what closes those.

#[path = "import_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod import_step;

use std::sync::Arc;

use rtdb_catalog::page_names::database_id;
use rtdb_fold_persisted::{
    catalog::{PageCache, roots::{Catalogs, FollowedSuccessors}},
    durable_roots::{ColdImage, ColdRoot, ImportedRoot, RootBasis, birth_object},
};
use rtdb_domain::names::CellName;
use rtdb_dr_recovery::family_head::recovery::image::{AppliedClosure, CertifiedImage, ImageBinding, ImageRecord};
use rtdb_tx::{log_entry::DecodedEntry, record_codec::RecordCodec, replay::Committed};
use rtdb_unit_store::publication::UploadTag;
use rtdb_storage_encoding::{coord::{Lsn, Version, WriterEpoch}, schema::Schema as _};
use rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, timestamp::Timestamp};

use crate::recovery::answered_erases;
use super::{Projection, WriterCore};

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
    fn image_publication(&self, image: &CertifiedImage, binding: &ImageBinding) -> Result<rtdb_catalog::publish::RootPublish> {
        let replacement = self.options.database;
        let source = binding.source;
        if !import_step::image_source(
            image.binding(binding.certificate_digest) == *binding, image.database().as_u128(), source.as_u128(), replacement.as_u128(),
        ) {
            return Err(mismatch("The certified image disagrees with the binding its replacement is born under"));
        }
        if self.options.units.lineage().0 != *binding.lineage.as_bytes() {
            return Err(mismatch("The replacement does not seal under the certified source lineage"));
        }
        base_publication(image, source)
    }

    async fn replay_image(
        image: &CertifiedImage, binding: &ImageBinding, source: &RecordCodec, state: &mut Committed,
    ) -> Result<()> {
        let base = image.base();
        let cut = binding.cut;
        let mut reached = (base.cut.basis.version(), base.cut.system_time);
        for record in image.suffix() {
            reached = Self::replay_record(image, record, source, state, reached.1).await?;
        }
        if !import_step::reaches_image(reached.0 == cut.basis.version(), reached.1 == cut.system_time, state.head.0, binding.position) {
            return Err(mismatch("The image does not reach exactly its certified cut"));
        }
        Ok(())
    }

    /// Applies one record of the suffix behind one of the time `previous`, and answers the version and the time that it reaches.
    async fn replay_record(
        image: &CertifiedImage, record: &ImageRecord, source: &RecordCodec, state: &mut Committed, previous: Timestamp,
    ) -> Result<(Version, Timestamp)> {
        let at = Lsn(record.position);
        let DecodedEntry { entry, charge, digest, .. } = rtdb_tx::log_entry::decode_image(source, at, &record.batch)?;
        if entry.fork.is_some() { return Err(mismatch("An image suffix carries a genesis")); }
        state.apply(at, entry, charge).await?;
        state.index_frame(at, digest)?;
        require_owed_sealed(image, state, Version(record.version))?;
        if !import_step::suffix_record(state.version_at(at)?.0, record.version, previous.0, record.system_time.0) {
            return Err(mismatch("An image suffix record disagrees with the version or time it was exported at"));
        }
        Ok((Version(record.version), record.system_time))
    }

    /// Projects `image`, checked against `binding`, into this database's own files and catalog at position zero, and
    /// returns its `Imported` birth root on `RootBasis::Empty`.
    /// This database must already be a member of the image's fork family, so its units seal under the inherited lineage.
    /// The projection writes only new objects under this database's genesis upload tag. An exact retry after birth
    /// returns that birth, and collection retires any projected files the birth does not name.
    /// `realm` is the Cell this database is born in, under which the birth signs the source's renamed audience.
    pub(crate) async fn import_image(&self, image: &CertifiedImage, binding: &ImageBinding, realm: &CellName) -> Result<ColdImage> {
        let replacement = self.options.database;
        let source = binding.source;
        let publish = self.image_publication(image, binding)?;
        if let Some(birth) = birth_object(self.store.as_ref(), replacement).await? { return standing_birth(birth, image, binding, replacement, realm); }

        // Before anything is written: the projection below hides only what the family head holds.
        answered_erases(image)?;

        // Stage the base closure under the inherited lineage, as the source's own pages and files.
        // Its own memory key home seals the staged copy, so no staging keyring reaches this Cell's key home.
        let recovery_units: Vec<_> = image.base().units.iter().map(|unit| rtdb_unit_store::memory::RecoveryUnit {
            name: unit.name.as_str(),
            sealed_digest: unit.sealed_digest,
            bytes: unit.bytes.as_slice(),
        }).collect();
        let staged = rtdb_unit_store::memory::stage_recovery_image(
            &self.catalogs.store, image.database(), self.options.units.lineage(), &recovery_units,
        ).await?;
        let cache = PageCache::new(Arc::clone(&self.catalogs.memory));
        drop(rtdb_effects::task::spawn(cache.ageing(Arc::clone(&self.catalogs.monotonic))));
        let catalogs = rtdb_tx::replay::ReplayCatalogs {
            reports: Arc::clone(&self.catalogs.reports),
            roots: Catalogs {
                store: staged,
                successors: Arc::new(ImageSuccessors),
                cache,
                ..self.catalogs.roots.clone()
            },
        };

        // The source's state at its base root, and its committed suffix above it, on the source's own stream.
        let mut state = Committed::from_root_object(source, &catalogs, self.options.adapter_receipt_retention, publish).await?;
        let source_codec = RecordCodec::new(source, self.db_log.codec().facts(), self.db_log.codec().record_facts());
        Self::replay_image(image, binding, &source_codec, &mut state).await?;

        self.project_image(image, binding, realm, &catalogs, state).await
    }

    async fn project_image(
        &self, image: &CertifiedImage, binding: &ImageBinding, realm: &CellName, catalogs: &Catalogs, state: Committed,
    ) -> Result<ColdImage> {
        let replacement = self.options.database;
        let source = binding.source;
        let cut = binding.cut;
        // The replacement's state at the cut: the same history, re-identified as the replacement's own.
        let head = state.transactions.head().clone();
        let meta = history_at(&head.meta, cut)?.imported_birth(*replacement.as_bytes(), *source.as_bytes())?;
        let version = cut.basis.version();
        let catalog = Arc::new(head.catalog().reincarnate(database_id(replacement), version)?);
        // The projection reads the source's files under the source's caps, so a row a restore undid stays undone. The files
        // it writes are the replacement's own, and the recorded fold caps none of them.
        let owed = image.birth_closures();
        let masks = Arc::new(rtdb_erase_ledger::erase_ledger::birth_masks(&owed)?);
        let head = head.with_catalog(catalog).with_meta(Arc::new(meta.clone())).admit_lineage_erasures(&masks);
        let closed = masks.closed_units().map(rtdb_storage_encoding::key_id::KeyId).collect();
        let series = meta.instant_series().rewrite_excluding(&closed)?;
        let meta = meta.with_instant_series(series).materialized_through(version.0);

        // Every row and version at the cut, in the replacement's own files and catalog.
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            Arc::clone(&catalogs.store), IMAGE_READ_BUFFER_BYTES, Arc::clone(&catalogs.monotonic),
        ));
        let tag = UploadTag::writer(Arc::clone(&self.store), replacement, WriterEpoch::GENESIS);
        let projection = Projection { buffers: &buffers, memory: &self.catalogs.memory, units: &self.options.units, tag: &tag };
        let cut_in_replacement = rtdb_storage_encoding::coord::TimedCut {
            basis: rtdb_storage_encoding::coord::Cut::new(*replacement.as_bytes(), version.0), system_time: cut.system_time,
        };
        let rebuilt = projection.rebuild(&head, version, cut_in_replacement).await?;
        let frontier = rebuilt.frontier();
        let (root, written) = rebuilt.write(self.catalogs(), &meta, Lsn(0), replacement).await?;
        let source_publish = &opened_publish(&state)?;
        let root_publish = rtdb_catalog::publish::RootPublish {
            frontier,
            through: Lsn(0),
            root: root.digest,
            chain: rtdb_fold_core::digest::chain_seed(database_id(replacement)),
            fold: written.fold_digest(Lsn(0))?,
            t_through: cut.system_time,
            reader_lease_floor: source_publish.reader_lease_floor,
            writer_history_floor: source_publish.writer_history_floor,
        };
        let imported = ImportedRoot {
            owner: replacement, terms: image.birth().replacement_terms(realm)?, lost: None, binding: *binding, root_publish, owed,
            witnessed_floor: state.transactions.head().meta.witnessed_lo(),
        };
        ColdImage::of(&ColdRoot::Imported(imported), RootBasis::Empty)
    }
}

/// The base publication the image's state opened from.
fn opened_publish(state: &Committed) -> Result<rtdb_catalog::publish::RootPublish> {
    import_step::publication(state.root.as_ref())
        .map(|root| root.root_publish.clone())
        .map_err(|()| mismatch("The image's state has no base publication"))
}

/// Refuses an erase that the source issued and the family head of `image` does not hold with every unit it closed.
/// An erase of whole rows closes no unit, so no family head can hold it and it is always refused.
/// An entry that resolves or continues another erase passes: its rows are owed under that erase.
fn require_sealed_erase(image: &CertifiedImage, erase: &rtdb_catalog::OwedNotice) -> Result<()> {
    let need = import_step::obligation(erase.resolves().len(), erase.part_of().is_some());
    let found = import_step::search(need, erase.units().len()) && image.closures().iter().any(|closure| seals_erase(image, closure, erase));
    if import_step::accept(need, found) { return Ok(()); }
    Err(Anomaly::from_code(rtdb_dr_recovery::family_head::recovery::image::RECOVERY_ERASE_UNSEALED, format!(
        "The image holds an erase at version {} that its family head does not, so the other databases of the family would show its rows",
        erase.at().0,
    )))
}

/// Whether `closure` is the source's own one of `erase` and closes every unit of it.
fn seals_erase(image: &CertifiedImage, closure: &AppliedClosure, erase: &rtdb_catalog::OwedNotice) -> bool {
    let source = import_step::issuer(image.database().as_u128(), closure.issuer.as_u128());
    let position = import_step::at_erase(erase.at().0, closure.position);
    import_step::candidate(source, position)
        && import_step::complete(erase.units().iter().position(|unit| !closure.erase.units.contains(unit)))
}

/// Refuses the erase that `state` owes, where the record of `version` issued it and the family head does not hold it.
fn require_owed_sealed(image: &CertifiedImage, state: &Committed, version: Version) -> Result<()> {
    match state.transactions.owed_notice() {
        Some(erase) if erase.at() == version => require_sealed_erase(image, erase),
        Some(_) | None => Ok(()),
    }
}

/// The publication that the base of `image` opens from. Refuses one that disagrees with the base.
fn base_publication(image: &CertifiedImage, source: uuid::Uuid) -> Result<rtdb_catalog::publish::RootPublish> {
    let base = image.base();
    let publish = rtdb_fold_persisted::sections::RootPublish::try_decode(&base.root_publish)
        .map_err(|_| mismatch("The image base names no catalog publication"))?.0;
    if !import_step::image_base(
        publish.root == base.catalog_root, publish.through.0, base.position, base.cut.basis.database_id() == *source.as_bytes(),
        publish.frontier == base.cut.basis.version(), publish.t_through == base.cut.system_time,
    ) {
        return Err(mismatch("The image base disagrees with its catalog publication"));
    }
    Ok(publish)
}

/// The birth that the replacement has already, where a repeat of this import made it. Refuses any other one.
fn standing_birth(
    birth: ColdImage, image: &CertifiedImage, binding: &ImageBinding, replacement: uuid::Uuid, realm: &CellName,
) -> Result<ColdImage> {
    match birth.decode()? {
        ColdRoot::Imported(imported) if import_step::retry_birth(
            imported.matches_birth(replacement, binding, image, realm), matches!(birth.basis, RootBasis::Empty),
        ) => Ok(birth),
        _ => Err(Anomaly::from_code(Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code(),
            "The replacement database already has another birth")),
    }
}

/// The history of `meta`, advanced to the certified `cut`. Refuses one that runs past it.
fn history_at(meta: &rtdb_fold_persisted::history::DbHead, cut: rtdb_storage_encoding::coord::TimedCut) -> Result<rtdb_fold_persisted::history::DbHead> {
    let meta = meta.clone();
    if !import_step::fold_within(
        meta.head().basis.version().0, meta.head().system_time.0, cut.basis.version().0, cut.system_time.0,
    ) {
        return Err(mismatch("The image's fold runs past its certified cut"));
    }
    if meta.head() == cut { Ok(meta) } else { meta.advance(cut) }
}

fn mismatch(message: &'static str) -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), message)
}

#[cfg(test)]
mod tests;
