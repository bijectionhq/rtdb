//! The exact plaintext history of one database at a committed cut, for its certified recovery image.
//!
//! The export reads only durable state: the newest root object at or below the cut, the catalog closure that root
//! names, and the committed log records above it, read back from the log through a reader of its own.
//! A record above the root can publish files into the catalog, a pending flush's or a compaction's whose root object is
//! not the newest at or below the cut; the closure holds those files too, read from the store their publication
//! committed them to, so the suffix folds over the closure alone wherever the cut falls.
//! It never touches the serving writer's in-memory head, so it neither stalls nor races the writer.
//! A cut the log has not committed, or whose records above the root are no longer retained, is refused.
//! The record at the cut must carry the writer epoch the cut names, so a cut is never certified under another tenure.

use std::collections::{BTreeMap, BTreeSet};

use futures::StreamExt;
use rtdb_catalog::page_names::{database_id, root_name};
use rtdb_fold_persisted::{
    catalog::{BoundedCatalog, reachable_pages},
    durable_roots::{ColdRoot, newest_replay_base},
};
use rtdb_recovery_proof::HeldRows;
use rtdb_dr_recovery::family_head::recovery::image::{ImageRecord, ImageSuffix, ImageUnit};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_erase_ledger::carried::WholeRows;
use rtdb_frame_evidence::stored_frame::StoredFrame;
use rtdb_log::{Frame, Frames, RtdbLog, StorageRefusal};
use rtdb_unit_contract::unit_name::UnitName;
use rtdb_storage_encoding::{coord::{Cut, Lsn, TimedCut, Version, WriterEpoch}, object::ObjectRef, schema::Schema};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;
use zeroize::Zeroizing;

use rtdb_fold_persisted::replay_source::{OpenedRecord, ReplaySource, ReplayStorage};
use cut_step::{Verdict, certify, contribution};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod export_step;

/// The most committed batches one suffix object holds.
pub const SUFFIX_RECORDS: usize = 1024;

/// The committed cut an export reaches: the log position, the system time recorded there and the writer epoch whose
/// tenure wrote the record at that position.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ExportCut {
    pub position: Lsn,
    pub recorded_time: Timestamp,
    pub writer_epoch: WriterEpoch,
}

/// The catalog closure of the newest root at or below the cut, archived runs included, with every file and every cold
/// manifest a catalog publication of the suffix names.
pub struct ExportedBase {
    pub position: u64,
    pub cut: TimedCut,
    pub catalog_root: [u8; 32],
    pub root_publish: Vec<u8>,
    pub units: Vec<ImageUnit>,
}

/// The base closure and the committed batches above it, through exactly the cut.
pub struct ExportedHistory {
    pub base: ExportedBase,
    pub suffix: Vec<ImageSuffix>,
    /// The erases that the source committed or resolved at or below the cut and that have no receipt yet, as [`rtdb_erase_ledger::carried`] encodes them.
    pub open_erases: Zeroizing<Vec<u8>>,
    /// The version of the newest erase of whole rows among them ([`rtdb_recovery_proof::CertificateBody::open_erase`]).
    pub open_erase: Option<u64>,
    /// What the image says of retention holds. The export reads no hold yet, so it is always [`HeldRows::NotKnown`]. A reader of the
    /// hold table at the cut is a condition of `RecoveryActivation` (`dev/architecture/storage.md`).
    pub held_rows: HeldRows,
}

impl ExportedHistory {
    fn certified(self, at: ExportCut, cut_epoch: Option<WriterEpoch>) -> Result<Self> {
        let (position, time) = self.through();
        match certify(position, time.0, cut_epoch.map(|epoch| epoch.0), at.position.0, at.recorded_time.0, at.writer_epoch.0) {
            Verdict::Exact => Ok(self),
            Verdict::WrongEpoch => Err(Anomaly::from_code(
                crate::errors::RECOVERY_WRITER_EPOCH, "The record at the recovery cut was written under another writer tenure",
            )),
            Verdict::Gap => Err(unreached_cut()),
        }
    }

    /// The log position and system time the export reaches.
    pub fn through(&self) -> (u64, Timestamp) {
        let last = self.suffix.iter().flat_map(|extent| extent.records.last()).last()
            .map(|record| (record.position, record.system_time));
        export_step::reaches((self.base.position, self.base.cut.system_time), last)
    }
}

/// Borrows the storage of a single source. Each scan opens a fresh reader.
pub struct Exporter<'a, S: ReplaySource> {
    source: &'a S,
    storage: ReplayStorage<'a>,
    incidents: &'a dyn rtdb_observe::IncidentSink,
}

impl<'a, S: ReplaySource> Exporter<'a, S> {
    pub fn new(source: &'a S, incidents: &'a dyn rtdb_observe::IncidentSink) -> Self {
        Self { source, storage: source.storage(), incidents }
    }

    async fn replay_root(
        &self, log: &dyn RtdbLog, database: Uuid, at: Lsn, absent: &'static str, below: &'static str,
    ) -> Result<rtdb_fold_persisted::durable_roots::RootRef> {
        let (image, damaged) = newest_replay_base(self.storage.store, database, Some(at)).await?.or_older();
        let image = export_step::replay_base_step(image, damaged)
            .map_err(|damage| damage.unwrap_or_else(|| unrooted(absent)))?;
        // A log that has trimmed nothing has no installed root to compare with.
        if let Some(installed) = log.durable_root(database.into()).await.map_err(StorageRefusal::anomaly)? {
            self.source.check_replay_base(&installed, &image)?;
        }
        let ColdRoot::Root(root) = image.decode()? else { return Err(unrooted(below)); };
        Ok(root)
    }

    async fn committed_root(
        &self, log: &dyn RtdbLog, database: Uuid, position: Lsn,
    ) -> Result<rtdb_fold_persisted::durable_roots::RootRef> {
        // The reader below serves the records above an older root, or refuses.
        let root = self.replay_root(
            log, database, position, "The database has no root at or below the recovery cut",
            "The recovery cut lies below the database's first root of its own",
        ).await?;
        let committed = log.tip(database.into()).await.map_err(StorageRefusal::anomaly)?;
        if !export_step::is_committed(committed.0, position.0) {
            return Err(uncommitted());
        }
        Ok(root)
    }

    /// Exports `database` at exactly `at` from durable state. The records come through a reader of the export's own.
    pub async fn export_image(&self, log: &dyn RtdbLog, database: Uuid, at: ExportCut) -> Result<ExportedHistory> {
        let root = self.committed_root(log, database, at.position).await?;
        let publish = &root.root_publish;
        // The scan always reaches the record at the cut, even when the root covers it, to read its writer epoch.
        let mut records = Vec::new();
        let mut published = Published::default();
        let mut roots = BTreeSet::from([(publish.through, publish.root)]);
        let mut cut_epoch = None;
        let mut time = publish.t_through;
        let mut version = publish.frontier;
        let mut scan = self.scan(database, publish.through, at.position).await?;
        while let Some((lsn, frame)) = scan.next().await? {
            let part = contribution(publish.through.0, lsn.0, at.position.0);
            let (epoch, suffix) = export_step::frame_step(cut_epoch, part.epoch, frame.epoch, part.suffix, frame);
            cut_epoch = epoch;
            let Some(frame) = suffix else { continue; };
            let OpenedRecord { sections, system_time, image } = self.source.open_record(lsn, &frame).await?;
            collect_publications(&sections, &mut published, &mut roots)?;
            // An untimed frame (a beacon) keeps the time the cut already reached.
            time = export_step::time_after(time, system_time);
            version = frame.cut.version();
            records.push(ImageRecord { position: lsn.0, version: version.0, system_time: time, batch: image });
        }

        let base = self.export_base(database, &root, published, roots).await?;
        let (open_erases, open_erase) = self.export_open_erases(database, version).await?;
        let history = ExportedHistory { base, suffix: split(database, records), open_erases, open_erase, held_rows: HeldRows::NotKnown };
        history.certified(at, cut_epoch)
    }

    /// The exact Park root is already cut while the writer still owns its tenure and has stopped admitting appends.
    /// Its durable catalog closes the entire image at that cut, so there is no suffix.
    pub async fn export_park_image(
        &self, database: Uuid, root: &rtdb_fold_persisted::durable_roots::RootRef,
    ) -> Result<ExportedHistory> {
        let publish = &root.root_publish;
        let roots = BTreeSet::from([(publish.through, publish.root)]);
        let base = self.export_base(database, root, Published::default(), roots).await?;
        let (open_erases, open_erase) = self.export_open_erases(database, publish.frontier).await?;
        Ok(ExportedHistory { base, suffix: Vec::new(), open_erases, open_erase, held_rows: HeldRows::NotKnown })
    }

    /// The database's open erases through `at`. No list is longer than the memory that the database's own ledger may take, and
    /// an image that cannot name them all is refused here, while the source still has them. An image that no import will accept
    /// is made all the same, since the one before it lacks the erase and would show its rows. An operator is told of it, and
    /// the certificate says it with the version of the newest such erase.
    async fn export_open_erases(&self, database: Uuid, at: Version) -> Result<(Zeroizing<Vec<u8>>, Option<u64>)> {
        let open = rtdb_erase_ledger::carried::open_erases(
            self.storage.store, self.storage.domain, self.storage.masking_marks, database, at, self.storage.erase_ledger_bytes,
        ).await?;
        if let Some(incident) = not_covered(database, at, &open.whole_rows) { self.incidents.record(incident); }
        Ok((Zeroizing::new(open.encoded), open.whole_rows.last().map(|erase| erase.position)))
    }

    /// Whether the erase that `database` committed at `position` has its receipt, so that a new image names it no more.
    pub async fn erase_has_receipt(&self, database: Uuid, position: u64) -> Result<bool> {
        let receipt = match self.storage.masking_marks {
            Some(marks) => marks.purge_archive(self.storage.store).read(database, position).await,
            None => Ok(None),
        };
        export_step::receipt_status(receipt)
    }


    async fn export_base(
        &self, database: Uuid, root: &rtdb_fold_persisted::durable_roots::RootRef,
        published: Published, roots: BTreeSet<(Lsn, [u8; 32])>,
    ) -> Result<ExportedBase> {
        let publish = &root.root_publish;
        let catalog = rtdb_fold_persisted::catalog::roots::root(database, publish);
        Ok(ExportedBase {
            position: publish.through.0,
            cut: TimedCut { basis: Cut::new(database.into_bytes(), publish.frontier.0), system_time: publish.t_through },
            catalog_root: publish.root,
            root_publish: rtdb_fold_persisted::sections::RootPublish(publish.clone()).encode()?,
            units: self.closure(database, catalog, published, roots).await?,
        })
    }

    /// The committed cut of `database`, for a recovery barrier's census: the committed position, the system time recorded there
    /// and the writer epoch of the record at that position, read from durable state through a reader of its own. An export at
    /// this cut then reaches it exactly.
    pub async fn committed_cut(&self, log: &dyn RtdbLog, database: Uuid) -> Result<ExportCut> {
        let committed = log.tip(database.into()).await.map_err(StorageRefusal::anomaly)?;
        // The cut is the committed position whichever root answers, and the export reads the records above that root.
        let root = self.replay_root(
            log, database, committed, "The database has no root at or below its committed position",
            "The committed position lies below the database's first root of its own",
        ).await?;
        let publish = &root.root_publish;
        let (mut recorded_time, mut writer_epoch) = (publish.t_through, None);
        let mut scan = self.scan(database, publish.through, committed).await?;
        while let Some((lsn, frame)) = scan.next().await? {
            let part = contribution(publish.through.0, lsn.0, committed.0);
            if part.suffix {
                let header = StoredFrame::decode(&frame.body)?.opening.header;
                recorded_time = export_step::time_after(recorded_time, header.system_time()?);
            }
            writer_epoch = export_step::tenure_of(writer_epoch, part.epoch, frame.epoch);
        }
        let writer_epoch = writer_epoch.ok_or_else(unreached_cut)?;
        Ok(ExportCut { position: committed, recorded_time, writer_epoch })
    }

    /// The records above `root` through `cut`. The one at the cut is always among them.
    async fn scan(&self, database: Uuid, root: Lsn, cut: Lsn) -> Result<Scan<S::Reader>> {
        let first = Lsn(export_step::scan_from(root.0, cut.0));
        let reader = self.source.open_reader(database, cut).await?;
        let frames = reader.as_ref().read(database.into(), first, cut).map_err(unreadable_cut)?;
        Ok(Scan { _reader: reader, frames, next: Some(first), through: cut })
    }

    /// Ships every page from the base and suffix roots, the files the base and suffix publications name, and each cold
    /// manifest a root or a publication names with every object of its runs. The replay opens nothing else.
    /// An object an erase has punctured does not open here, so the export is refused rather than short.
    async fn closure(
        &self, database: Uuid, base: ObjectRef, published: Published, roots: BTreeSet<(Lsn, [u8; 32])>,
    ) -> Result<Vec<ImageUnit>> {
        let names = self.source.object_names(database).await?;
        let store = std::sync::Arc::clone(self.storage.store);
        let cache = std::sync::Arc::clone(self.storage.page_cache);
        let Published { files: mut keys, mut manifests } = published;
        for (through, digest) in roots {
            let root = ObjectRef { name: root_name(database_id(database), through), digest };
            let pages = reachable_pages(root, std::sync::Arc::clone(&store), names.clone(), std::sync::Arc::clone(&cache), self.storage.head_codec);
            include_pages(pages, &mut keys).await?;
            let catalog = BoundedCatalog::install(
                root, std::sync::Arc::clone(&store), names.clone(), std::sync::Arc::clone(&cache), self.storage.head_codec,
            ).await?;
            if let Some(head) = catalog.head_image_with(self.storage.head_codec, &self.storage.head_codec.inventory()?)? {
                manifests.extend(head.archived_manifests().map(|summary| (summary.manifest_key.clone(), summary.clone())));
            }
        }
        self.include_manifests(manifests, &mut keys).await?;
        let files = BoundedCatalog::reachable_files(base, std::sync::Arc::clone(&store), names, cache, self.storage.head_codec);
        include_files(files, &mut keys).await?;
        self.read_units(keys).await
    }

    async fn include_manifests(
        &self, manifests: BTreeMap<ObjectKey, rtdb_catalog::ColdManifestSummary>, keys: &mut BTreeSet<ObjectKey>,
    ) -> Result<()> {
        for (key, summary) in manifests {
            keys.extend(summary.open(self.storage.store, self.storage.memory).await?.referenced_objects()?);
            keys.insert(key);
        }
        Ok(())
    }

    async fn read_units(&self, keys: BTreeSet<ObjectKey>) -> Result<Vec<ImageUnit>> {
        let store = self.storage.store;
        let mut units = Vec::with_capacity(keys.len());
        for key in keys {
            let name = key.as_str().to_owned();
            let (bytes, sealed_digest) = store.read_for_recovery(&UnitName::new(key)?).await?;
            units.push(ImageUnit { name, sealed_digest, bytes: Zeroizing::new(bytes.to_vec()) });
        }
        Ok(units)
    }
}

async fn include_pages(
    pages: impl futures::Stream<Item = Result<ObjectKey>>, keys: &mut BTreeSet<ObjectKey>,
) -> Result<()> {
    futures::pin_mut!(pages);
    while let Some(key) = export_step::next_object(pages.next().await)? {
        keys.insert(key);
    }
    Ok(())
}

async fn include_files(
    files: impl futures::Stream<Item = Result<std::sync::Arc<rtdb_catalog::proto::publication::File>>>,
    keys: &mut BTreeSet<ObjectKey>,
) -> Result<()> {
    futures::pin_mut!(files);
    while let Some(descriptor) = export_step::next_object(files.next().await)? {
        include_names(descriptor.object_names(), keys)?;
    }
    Ok(())
}

fn include_names(
    names: impl Iterator<Item = rtdb_storage_encoding::object::ObjectName>, keys: &mut BTreeSet<ObjectKey>,
) -> Result<()> {
    for name in names {
        keys.insert(ObjectKey::new(rtdb_storage_encoding::object::published_object_key(name)?)?);
    }
    Ok(())
}

/// What the catalog publications of a suffix name: the objects of their files, and the cold manifests they install.
#[derive(Default)]
struct Published {
    files: BTreeSet<ObjectKey>,
    manifests: BTreeMap<ObjectKey, rtdb_catalog::ColdManifestSummary>,
}

impl Published {
    fn include_record(&mut self, record: rtdb_catalog::PublishRecord) -> Result<()> {
        include_names(record.object_names(), &mut self.files)?;
        if let Some(summary) = record.installed_manifest() {
            self.manifests.insert(summary.manifest_key.clone(), summary.clone());
        }
        Ok(())
    }
}

/// The files, cold manifests and catalog roots that replay may open from one record.
fn collect_publications(
    sections: &rtdb_history::Entry, published: &mut Published, roots: &mut BTreeSet<(Lsn, [u8; 32])>,
) -> Result<()> {
    use rtdb_fold_persisted::sections::{CatalogPublish, RootPublish};

    if let Some(RootPublish(root)) = sections.decode_section()? {
        roots.insert((root.through, root.root));
    }
    for section in sections.sections() {
        if export_step::catalog_section(section.family(), <CatalogPublish as Schema>::NAME) {
            published.include_record(section.decode::<CatalogPublish>()?.0)?;
        }
    }
    Ok(())
}

/// What an operator is told of an image at `at` that names the open erases of whole rows at `whole_rows`.
fn not_covered(database: Uuid, at: Version, whole_rows: &[WholeRows]) -> Option<rtdb_observe::Incident> {
    let newest = whole_rows.last()?.position;
    let ends = whole_rows.iter().map(|erase| erase.erase_by).max()?;
    tracing::error!(metric = rtdb_dr_recovery::family_head::recovery::image::RECOVERY_IMAGE_NOT_COVERED_TOTAL, %database, at = at.0, open = whole_rows.len(), newest, erase_by = ends.0,
        "No import accepts the recovery image of this database, because an erase of whole rows is open");
    Some(rtdb_observe::Incident::new(
        rtdb_dr_recovery::family_head::recovery::image::RECOVERY_IMAGE_NOT_COVERED_TOTAL, rtdb_dr_recovery::family_head::recovery::image::RECOVERY_ERASE_UNSEALED.name,
        format!("The data is copied through version {}, but a loss of the region now can't be recovered until {} erases of whole rows \
            have ended, the newest at version {newest}. The last of them has to end by {} (microseconds since 1970), unless a hold \
            keeps it. The first image after their receipts covers this database again", at.0, whole_rows.len(), ends.0),
    ).with_database(database.to_string()))
}

fn split(database: Uuid, records: Vec<ImageRecord>) -> Vec<ImageSuffix> {
    let mut suffix = Vec::new();
    let mut records = records.into_iter().peekable();
    while records.peek().is_some() {
        suffix.push(ImageSuffix { database, records: records.by_ref().take(SUFFIX_RECORDS).collect() });
    }
    suffix
}

fn unrooted(message: &'static str) -> Anomaly {
    Anomaly::from_code(crate::errors::RECOVERY_UNROOTED, message)
}

fn uncommitted() -> Anomaly {
    Anomaly::from_code(crate::errors::RECOVERY_UNCOMMITTED, "The recovery cut is above the database's committed log position")
}

/// The records of a scan, each at the position after the last. Its reader stays open until the scan ends.
struct Scan<R> {
    _reader: R,
    frames: Frames,
    /// `None` past the last position that there is.
    next: Option<Lsn>,
    through: Lsn,
}

impl<R> Scan<R> {
    async fn next(&mut self) -> Result<Option<(Lsn, Frame)>> {
        let Some(expected) = export_step::expected_position(self.next.map(|lsn| lsn.0), self.through.0) else {
            return Ok(None);
        };
        let observed = self.frames.next().await.transpose().map_err(unreadable_cut)?
            .map(|(at, frame)| (at.0, frame));
        let (frame, next) = export_step::accept_frame(expected, observed).ok_or_else(unreached_cut)?;
        self.next = next.map(Lsn);
        Ok(Some((Lsn(expected), frame)))
    }
}

/// The records between the root and the cut are not all there, or the cut's recorded time is not the one read.
fn unreached_cut() -> Anomaly {
    Anomaly::from_code(crate::errors::RECOVERY_CUT_UNREACHABLE, "The committed log does not reach exactly the recovery cut")
}

fn unreadable_cut(refusal: StorageRefusal) -> Anomaly {
    match refusal {
        StorageRefusal::Gone => Anomaly::from_code(
            crate::errors::RECOVERY_CUT_UNREACHABLE, "The recovery cut's records above its root are no longer retained",
        ),
        refusal => refusal.anomaly(),
    }
}

#[cfg(test)]
mod tests;
