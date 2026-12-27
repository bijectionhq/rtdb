//! The exact plaintext history of one database at a committed cut, for its certified recovery image.
//!
//! The export reads only durable state: the newest root object at or below the cut, the catalog closure that root
//! names, and the committed log records above it, read back from the keepers through a reader seat of its own.
//! A record above the root can publish files into the catalog, a pending flush's or a compaction's whose root object is
//! not the newest at or below the cut; the closure holds those files too, read from the store their publication
//! committed them to, so the suffix folds over the closure alone wherever the cut falls.
//! It never touches the serving writer's in-memory head, so it neither stalls nor races the writer.
//! A cut the keepers have not committed, or whose records above the root are no longer retained, is refused.
//! The record at the cut must carry the writer epoch the cut names, so a cut is never certified under another tenure.

use std::collections::{BTreeMap, BTreeSet};

use futures::StreamExt;
use logkeeper_contract::{Head, Lsn, Versioned};
use rtdb_catalog::page_names::{database_id, root_name};
use rtdb_fold_persisted::{
    catalog::{BoundedCatalog, reachable_pages},
    durable_roots::{ColdRoot, newest_replay_base},
};
use rtdb_recovery_proof::HeldRows;
use rtdb_dr_recovery::family_head::recovery::image::{CertifiedImage, ImageRecord, ImageSuffix, ImageUnit};
use rtdb_blob::key::ObjectKey;
use rtdb_erase_ledger::carried::{CarriedErase, ImageErases, Unmasked, WholeRows};
use rtdb_log::{DatabaseLog, segment_log::{ScanError, SegmentLog}};
use rtdb_unit_store::unit_name::UnitName;
use rtdb_value::{
    coord::{Cut, Lsn as RootLsn, TimedCut, Version, WriterEpoch},
    error::{Anomaly, Result},
    object::ObjectRef,
    schema::Schema,
    timestamp::Timestamp,
};
use uuid::Uuid;
use zeroize::Zeroizing;

use crate::DatabaseOpener;
use cut_step::{Verdict, certify, contribution};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod export_step;
use export_step::Deadlines;

/// The most committed batches one suffix object holds.
pub const SUFFIX_RECORDS: usize = 1024;

/// The committed cut an export reaches: the keeper position, the system time recorded there and the writer epoch whose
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

/// The open erases that the certified `image` names, for which its replacement will answer. Refused where the closures that the
/// replacement is born under do not hold one of them: its own files would then hold the erased rows and serve them.
pub fn answered_erases(image: &CertifiedImage) -> Result<Vec<CarriedErase>> {
    ImageErases::decode(&image.base().open_erases)?.answered(image.database(), image.closures()).map_err(|Unmasked { issuer, position }| {
        Anomaly::from_code(crate::errors::RECOVERY_ERASE_UNSEALED, format!(
            "The image names an open erase of {issuer} at version {position} that its family head does not hold, so a replacement would show the erased rows",
        ))
    })
}

/// The base closure and the committed batches above it, through exactly the cut.
pub struct ExportedHistory {
    pub base: ExportedBase,
    pub suffix: Vec<ImageSuffix>,
    /// The source's deadline slots at exactly the cut, encoded for [`rtdb_dr_recovery::family_head::recovery::image::ImageBase`].
    pub deadlines: Zeroizing<Vec<u8>>,
    /// The erases that the source committed or resolved at or below the cut and that have no receipt yet, as [`rtdb_erase_ledger::carried`] encodes them.
    pub open_erases: Zeroizing<Vec<u8>>,
    /// The version of the newest erase of whole rows among them ([`rtdb_recovery_proof::CertificateBody::open_erase`]).
    pub open_erase: Option<u64>,
    /// What the image says of retention holds. The export reads no hold yet, so it is always [`HeldRows::NotKnown`]. A reader of the
    /// hold table at the cut is a condition of `RecoveryActivation` (`dev/architecture/storage.md`).
    pub held_rows: HeldRows,
}

impl ExportedHistory {
    /// The keeper position and system time the export reaches.
    pub fn through(&self) -> (u64, Timestamp) {
        let last = self.suffix.iter().flat_map(|extent| extent.records.last()).last()
            .map(|record| (record.position, record.system_time));
        export_step::reaches((self.base.position, self.base.cut.system_time), last)
    }
}

impl DatabaseOpener {
    /// Exports `log`'s database at exactly `at` from durable state, opening a reader seat at the checked `head`.
    pub async fn export_image(&self, log: DatabaseLog, head: Versioned<Head>, at: ExportCut) -> Result<ExportedHistory> {
        let database = log.database();
        // The reader below serves the records above an older root, or refuses.
        let (image, damaged) = newest_replay_base(self.store(), database, Some(at.position)).await?.or_older();
        let image = image.ok_or_else(|| damaged.unwrap_or_else(|| unrooted("The database has no root at or below the recovery cut")))?;
        crate::recovery::check_replay_base(&log, &image)?;
        let ColdRoot::Root(root) = image.decode()? else {
            return Err(unrooted("The recovery cut lies below the database's first root of its own"));
        };
        let publish = &root.root_publish;
        let reader = self.reader_state_at_head(log.clone(), head.clone(), self.store().as_ref()).await?;
        let db_log = reader.segment_log();
        let committed = db_log.head().await.map_err(rtdb_log::segment_log::segment_log_error)?;
        if !export_step::is_committed(committed.0, at.position.0) {
            return Err(uncommitted());
        }

        // The scan always reaches the record at the cut, even when the root covers it, to read its writer epoch.
        let mut records = Vec::new();
        let mut published = Published::default();
        let mut roots = BTreeSet::from([(publish.through, publish.root)]);
        let mut cut_epoch = None;
        let mut time = publish.t_through;
        let mut version = publish.frontier;
        let mut scan = db_log.records_for_replay(Lsn(export_step::scan_from(publish.through.0, at.position.0))..=at.position);
        while let Some(record) = scan.next().await {
            let (lsn, bytes) = record.map_err(unreachable_cut)?;
            let (header, coordinates, framed, _) = db_log.decode_record_frame(&bytes)?;
            let part = contribution(publish.through.0, lsn.0, at.position.0);
            cut_epoch = export_step::tenure_of(cut_epoch, part.epoch, framed.epoch);
            if !part.suffix {
                continue;
            }
            collect_publications(db_log, lsn, &bytes, &mut published, &mut roots)?;
            // An untimed frame (a beacon) keeps the time the cut already reached.
            time = export_step::time_after(time, header.system_time()?);
            version = coordinates.version(lsn)?;
            records.push(ImageRecord {
                position: lsn.0, version: version.0, system_time: time,
                batch: Zeroizing::new(bytes.to_vec()),
            });
        }

        let base = self.export_base(database, &root, published, roots).await?;
        let deadlines = self.export_deadlines(&log, &head, version).await?;
        let (open_erases, open_erase) = self.export_open_erases(database, version).await?;
        let history = ExportedHistory { base, suffix: split(database, records), deadlines, open_erases, open_erase, held_rows: HeldRows::NotKnown };
        let (position, time) = history.through();
        match certify(position, time.0, cut_epoch.map(|epoch| epoch.0), at.position.0, at.recorded_time.0, at.writer_epoch.0) {
            Verdict::Exact => Ok(history),
            Verdict::WrongEpoch => Err(Anomaly::from_code(
                crate::errors::RECOVERY_WRITER_EPOCH, "The record at the recovery cut was written under another writer tenure",
            )),
            Verdict::Gap => Err(unreachable_cut(ScanError::Gap)),
        }
    }

    /// The exact Park root is already cut while the writer still owns its tenure and has stopped admitting appends.
    /// Its durable catalog closes the entire image at that cut, so there is no suffix.
    pub async fn export_park_image(
        &self, log: &DatabaseLog, root: &rtdb_fold_persisted::durable_roots::RootRef,
    ) -> Result<ExportedHistory> {
        let database = log.database();
        let publish = &root.root_publish;
        let roots = BTreeSet::from([(publish.through, publish.root)]);
        let base = self.export_base(database, root, Published::default(), roots).await?;
        let head = log.head().await.map_err(rtdb_log::log_error)?;
        let deadlines = self.export_deadlines(log, &head, publish.frontier).await?;
        let (open_erases, open_erase) = self.export_open_erases(database, publish.frontier).await?;
        Ok(ExportedHistory { base, suffix: Vec::new(), deadlines, open_erases, open_erase, held_rows: HeldRows::NotKnown })
    }

    /// The database's open erases through `at`. No list is longer than the memory that the database's own ledger may take, and
    /// an image that cannot name them all is refused here, while the source still has them. An image that no import will accept
    /// is made all the same, since the one before it lacks the erase and would show its rows. An operator is told of it, and
    /// the certificate says it with the version of the newest such erase.
    async fn export_open_erases(&self, database: Uuid, at: Version) -> Result<(Zeroizing<Vec<u8>>, Option<u64>)> {
        let open = rtdb_erase_ledger::carried::open_erases(
            self.store(), self.domain_name(), self.masking_marks(), database, at, self.settings().erase_ledger_bytes,
        ).await?;
        if let Some(incident) = not_covered(database, at, &open.whole_rows) { self.incidents().record(incident); }
        Ok((Zeroizing::new(open.encoded), open.whole_rows.last().map(|erase| erase.position)))
    }

    /// Whether the erase that `database` committed at `position` has its receipt, so that a new image names it no more.
    pub async fn erase_has_receipt(&self, database: Uuid, position: u64) -> Result<bool> {
        let receipt = match self.masking_marks() {
            Some(marks) => marks.purge_archive(self.store()).read(database, position).await,
            None => Ok(None),
        };
        export_step::receipt_status(receipt)
    }

    /// What `log`'s slots at the observed `head` hold for a replacement born at `at`. The head was observed at or after
    /// the cut, and its slots keep the interest checkpoint of every version a restore can select. A cut below the floor of
    /// that head is refused, and the next export takes a newer one.
    async fn export_deadlines(&self, log: &DatabaseLog, head: &Versioned<Head>, at: Version) -> Result<Zeroizing<Vec<u8>>> {
        use rtdb_row_deadline_store::{InheritedDeadlines, RowDeadlineIndex};
        use rtdb_store::register::Db;

        let slots = log.retained_deadline_slots(head).await.map_err(rtdb_log::log_error)?;
        let kept_from = Version(rtdb_log::restorable_floor::RestorableFloor::from_head(head).map_err(rtdb_log::log_error)?.position);
        let inherited = match export_step::deadlines_from(self.row_deadline_store(), slots.is_some(), at.0, kept_from.0) {
            Deadlines::Retired => return Err(Anomaly::from_code(
                rtdb_row_deadline_store::errors::CUT_RETIRED, "The recovery cut is below the retained interest checkpoints",
            )),
            Deadlines::Read(objects) => {
                RowDeadlineIndex::new(objects, &self.settings().memory, log.db.cell.as_str(), Db(log.database()))
                    .inherited(rtdb_history::row_deadline::RowDeadlineRoots { slots, fired: None }, at, kept_from).await?
            }
            Deadlines::Empty => InheritedDeadlines::none(at),
            Deadlines::Unreadable => return Err(Anomaly::from_code(
                crate::errors::RECOVERY_UNROOTED, "The database has deadline slots that this node has no store to read",
            )),
        };
        Ok(Zeroizing::new(inherited.encode()?))
    }

    async fn export_base(
        &self, database: Uuid, root: &rtdb_fold_persisted::durable_roots::RootRef,
        published: Published, roots: BTreeSet<(RootLsn, [u8; 32])>,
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

    /// The committed cut of `log`'s database at the checked `head`, for a recovery barrier's census: the committed keeper
    /// position, the system time recorded there and the writer epoch of the record at that position, read through a
    /// reader seat of its own from durable state. An export at this cut then reaches it exactly.
    pub async fn committed_cut(&self, log: DatabaseLog, head: Versioned<Head>) -> Result<ExportCut> {
        let database = log.database();
        let reader = self.reader_state_at_head(log.clone(), head, self.store().as_ref()).await?;
        let db_log = reader.segment_log();
        let committed = db_log.head().await.map_err(rtdb_log::segment_log::segment_log_error)?;
        // The cut is the committed position whichever root answers, and the export reads the records above that root.
        let (image, damaged) = newest_replay_base(self.store(), database, Some(committed)).await?.or_older();
        let image = image.ok_or_else(|| damaged.unwrap_or_else(|| unrooted("The database has no root at or below its committed position")))?;
        crate::recovery::check_replay_base(&log, &image)?;
        let ColdRoot::Root(root) = image.decode()? else {
            return Err(unrooted("The committed position lies below the database's first root of its own"));
        };
        let publish = &root.root_publish;
        let (mut recorded_time, mut writer_epoch) = (publish.t_through, None);
        let mut scan = db_log.records_for_replay(Lsn(export_step::scan_from(publish.through.0, committed.0))..=committed);
        while let Some(record) = scan.next().await {
            let (lsn, bytes) = record.map_err(unreachable_cut)?;
            let (header, _, framed, _) = db_log.decode_record_frame(&bytes)?;
            let part = contribution(publish.through.0, lsn.0, committed.0);
            if part.suffix {
                recorded_time = export_step::time_after(recorded_time, header.system_time()?);
            }
            writer_epoch = export_step::tenure_of(writer_epoch, part.epoch, framed.epoch);
        }
        let writer_epoch = writer_epoch.ok_or_else(|| unreachable_cut(ScanError::Gap))?;
        Ok(ExportCut { position: committed, recorded_time, writer_epoch })
    }

    /// Ships every page from the base and suffix roots, the files the base and suffix publications name, and each cold
    /// manifest a root or a publication names with every object of its runs. The replay opens nothing else.
    /// An object an erase has punctured does not open here, so the export is refused rather than short.
    async fn closure(
        &self, database: Uuid, base: ObjectRef, published: Published, roots: BTreeSet<(RootLsn, [u8; 32])>,
    ) -> Result<Vec<ImageUnit>> {
        let names = self.object_names(database).await?;
        let store = std::sync::Arc::clone(self.store());
        let cache = std::sync::Arc::clone(self.page_cache());
        let Published { files: mut keys, mut manifests } = published;
        for (through, digest) in roots {
            let root = ObjectRef { name: root_name(database_id(database), through), digest };
            let pages = reachable_pages(root, std::sync::Arc::clone(&store), names.clone(), std::sync::Arc::clone(&cache), self.head_codec());
            futures::pin_mut!(pages);
            while let Some(key) = pages.next().await {
                keys.insert(key?);
            }
            let catalog = BoundedCatalog::install(
                root, std::sync::Arc::clone(&store), names.clone(), std::sync::Arc::clone(&cache), self.head_codec(),
            ).await?;
            if let Some(head) = catalog.head_image_with(self.head_codec(), &self.head_codec().inventory()?)? {
                manifests.extend(head.archived_manifests().map(|summary| (summary.manifest_key.clone(), summary.clone())));
            }
        }
        for (key, summary) in manifests {
            keys.extend(summary.open(&store, &self.settings().memory).await?.referenced_objects()?);
            keys.insert(key);
        }
        let files = BoundedCatalog::reachable_files(base, std::sync::Arc::clone(&store), names, cache, self.head_codec());
        futures::pin_mut!(files);
        while let Some(descriptor) = files.next().await {
            for name in descriptor?.object_names() {
                keys.insert(ObjectKey::new(rtdb_value::object::published_object_key(name)?)?);
            }
        }
        let mut units = Vec::with_capacity(keys.len());
        for key in keys {
            let name = key.as_str().to_owned();
            let (bytes, sealed_digest) = store.read_for_recovery(&UnitName::new(key)?).await?;
            units.push(ImageUnit { name, sealed_digest, bytes: Zeroizing::new(bytes.to_vec()) });
        }
        Ok(units)
    }
}

/// What the catalog publications of a suffix name: the objects of their files, and the cold manifests they install.
#[derive(Default)]
struct Published {
    files: BTreeSet<ObjectKey>,
    manifests: BTreeMap<ObjectKey, rtdb_catalog::ColdManifestSummary>,
}

/// The files, cold manifests and catalog roots that replay may open from the record at `lsn`.
fn collect_publications(
    log: &SegmentLog, lsn: Lsn, bytes: &[u8], published: &mut Published, roots: &mut BTreeSet<(RootLsn, [u8; 32])>,
) -> Result<()> {
    use rtdb_fold_persisted::sections::{CatalogPublish, RootPublish};
    use rtdb_tx::log_entry::RecordLog as _;

    let entry = log.decode(lsn, bytes)?;
    if let Some(RootPublish(root)) = entry.sections.decode_section()? {
        roots.insert((root.through, root.root));
    }
    for section in entry.sections.sections() {
        if section.family() != <CatalogPublish as Schema>::NAME {
            continue;
        }
        let record = section.decode::<CatalogPublish>()?.0;
        for name in record.object_names() {
            published.files.insert(ObjectKey::new(rtdb_value::object::published_object_key(name)?)?);
        }
        if let Some(summary) = record.installed_manifest() {
            published.manifests.insert(summary.manifest_key.clone(), summary.clone());
        }
    }
    Ok(())
}

/// What an operator is told of an image at `at` that names the open erases of whole rows at `whole_rows`.
fn not_covered(database: Uuid, at: Version, whole_rows: &[WholeRows]) -> Option<rtdb_observe::Incident> {
    let newest = whole_rows.last()?.position;
    let ends = whole_rows.iter().map(|erase| erase.erase_by).max()?;
    tracing::error!(metric = crate::incidents::RECOVERY_IMAGE_NOT_COVERED_TOTAL, %database, at = at.0, open = whole_rows.len(), newest, erase_by = ends.0,
        "No import accepts the recovery image of this database, because an erase of whole rows is open");
    Some(rtdb_observe::Incident::new(
        crate::incidents::RECOVERY_IMAGE_NOT_COVERED_TOTAL, crate::errors::RECOVERY_ERASE_UNSEALED.name,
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

/// The records between the root and the cut are not all retained, or the cut's recorded time is not the one read.
fn unreachable_cut(error: ScanError) -> Anomaly {
    let message = match error {
        ScanError::Trimmed { .. } => "The recovery cut's records above its root are no longer retained",
        ScanError::Gap | ScanError::Regressed => "The committed log does not reach exactly the recovery cut",
        ScanError::Read(error) => return rtdb_log::segment_log::segment_log_error(error),
    };
    Anomaly::from_code(crate::errors::RECOVERY_CUT_UNREACHABLE, message)
}

#[cfg(test)]
mod tests;
