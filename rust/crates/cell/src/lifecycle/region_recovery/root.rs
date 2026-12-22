//! The replacement Cell's production [`ReplacementRoot`] (RG-833).
//!
//! A replacement inherits its source's lineage, so the checked image is re-sealed under that lineage and this Cell's
//! units without a logical re-ingest: the writer projects the base closure and the committed suffix into files and a
//! catalog the replacement owns ([`rtdb_writer::DatabaseOpener::import_image`]).
//! Its birth root is the `Imported` kind on `RootBasis::Empty` at position zero, naming the image binding in place of a
//! source keeper checkpoint, which this Cell never holds.
//! The root object goes first, then the parked `Cold` head is created on it; its first writer appends the genesis
//! `SucceedsLoss { lost: source, start: At(point) }` at position one, on the stream aligned at the certified cut.
//! The committed birth digest is the digest of the birth root's bytes, which the head names.

use std::{future::Future, sync::Arc};

use async_trait::async_trait;
use logkeeper_contract::{Refusal, RootBasis, WriteError};
use rtdb_domain::names::CellName;
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, birth_object, put_birth_root};
use rtdb_keys::family_head::recovery::{image::{CertifiedImage, ImageBinding}, replaced::ReplacedRegions};
use rtdb_lineage::lineage_secrets::inherit_birth;
use rtdb_reclaim_ledger::collection::CollectionRecords;
use rtdb_store::register::{Cell, Db};
use rtdb_cell_due::{due_queue::{DueKind, DueMarker}, due_store::DueStore};
use rtdb_cell_records::records::Pool;
use rtdb_row_deadlines::InheritedDeadlines;
use uuid::Uuid;
use rtdb_log::{PoolLog, log_error, write_error};
use rtdb_value::error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result};

use super::history::ReplacementRoot;
use super::installer::ReplacementBirth;
use crate::{databases::WriterDatabases, lifecycle::{birth_deadlines, seats::{BIRTH_BOUND, BIRTH_IN_FLIGHT, fork_time}}};

/// Passive Object over this Cell's writer storage domain and its pool's log.
///
/// An import arms no birth timer. That timer ends a database that no name binds, and a lost source can be imported into
/// one replacement only, so ending an unfinished one would lose the source for good. The import record in Control stays
/// claimed until a retry of the same import installs it, however late.
/// What an attempt writes for a replacement that another one bore, and that was disposed since, is taken back by a timer of
/// its own ([`Self::recording`]).
pub struct ImportedRoots {
    cell: Cell,
    databases: Arc<dyn WriterDatabases>,
    log: PoolLog,
    registers: DueStore,
    /// The name this node arms timers under.
    node: String,
}

impl ImportedRoots {
    /// The replacements are born in `cell`, `databases` is the storage domain the replacement's writers open in, `log` the
    /// pool log its head is created in, and `registers` the pool's timers, which `node` arms.
    pub fn new(cell: Cell, databases: Arc<dyn WriterDatabases>, log: PoolLog, registers: DueStore, node: String) -> Self {
        Self { cell, databases, log, registers, node }
    }

    fn realm(&self) -> Result<CellName> {
        CellName::try_from(self.cell.as_str().to_owned())
    }

    /// Runs `write`, which records `replacement` in its family or publishes its birth root. The attempt can crash after it,
    /// or stall until the replacement is disposed, and nobody else would remove what it wrote. So a timer is armed first
    /// ([`DueKind::LateBirth`]) that takes both records of a disposed database back. The write ends before the timer fires,
    /// by more than a request it sent last can still take to land.
    async fn recording<T>(&self, replacement: Uuid, write: impl Future<Output = Result<T>> + Send) -> Result<T> {
        let opener = self.databases.opener();
        let armed = async {
            let now = fork_time(&self.log, rtdb_cell_records::timing::ValidatedClockBounds::DEFAULT).await?;
            let expires_at = now.hi_micros().saturating_add(i64::try_from(BIRTH_BOUND.as_micros()).unwrap_or(i64::MAX));
            let attempt = crate::fresh_uuid(opener.store().keys().entropy().as_ref())?;
            let wall = opener.settings().wall.now().as_millis().max(0);
            let mut marker = DueMarker::of_db(
                Pool::new(self.log.database(replacement).db.pool.name.as_str()),
                wall.saturating_add(rtdb_cell_records::timing::millis(BIRTH_BOUND)), DueKind::LateBirth, Db(replacement),
            );
            marker.id = format!("{}.{}", Db(replacement), attempt.simple());
            self.registers.timers().arm_named(&marker, &self.node, Some(&format!("{attempt}:{expires_at}"))).await?;
            write.await
        };
        // Polled first, so an attempt that slept past its bound issues no further write. The arm spends the same bound.
        tokio::select! {
            biased;
            () = opener.settings().monotonic.sleep(BIRTH_BOUND.saturating_sub(BIRTH_IN_FLIGHT)) => Err(Anomaly::from_code(
                rtdb_cell_records::errors::ACT_OUTCOME, "The import attempt outlived its bound; retry",
            )),
            written = armed => written,
        }
    }

    /// The replacement's published birth root, if any: the same import's on a retry, refused otherwise.
    async fn published(&self, replacement: Uuid, binding: &ImageBinding, image: &CertifiedImage) -> Result<Option<ColdImage>> {
        let storage = self.databases.opener();
        let Some(published) = birth_object(storage.store().as_ref(), replacement).await? else { return Ok(None) };
        let realm = self.realm()?;
        match published.decode()? {
            ColdRoot::Imported(imported)
                if imported.matches_birth(replacement, binding, image, &realm)
                    && matches!(published.basis, RootBasis::Empty) => Ok(Some(published)),
            _ => Err(another_birth()),
        }
    }
}

#[async_trait]
impl ReplacementRoot for ImportedRoots {
    async fn reopen(&self, replacement: Uuid, binding: &ImageBinding, image: &CertifiedImage) -> Result<[u8; 32]> {
        let cold = self.published(replacement, binding, image).await?.ok_or_else(another_birth)?;
        Ok(logkeeper_contract::root_digest(&cold.root))
    }

    async fn inherit(&self, replacement: Uuid, founder: Uuid, replaced: &ReplacedRegions) -> Result<()> {
        let storage = self.databases.opener();
        self.recording(replacement, async {
            if storage.disposal_admitted(replacement).await? { return Err(disposed(replacement)); }
            inherit_birth(storage.store().as_ref(), replacement, founder, replaced).await
        }).await
    }

    async fn bear(&self, birth: &ReplacementBirth<'_>) -> Result<[u8; 32]> {
        let ReplacementBirth { source, replacement, point, binding, image, .. } = birth;
        if image.database() != *source || *binding != image.binding(binding.certificate_digest)
            || point.cut != binding.cut || point.filter.is_some()
        {
            return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(), "A replacement root disagrees with its checked image",
            ));
        }
        let storage = self.databases.opener();
        let cold = match self.published(*replacement, binding, image).await? {
            Some(published) => published,
            None => {
                if storage.disposal_admitted(*replacement).await? {
                    // This attempt outlived the replacement that another one bore. Its timer takes the birth record back too.
                    CollectionRecords::new(storage.store().as_ref()).withdraw_late_birth(*replacement).await?;
                    return Err(disposed(*replacement));
                }
                let cold = storage.import_image(*replacement, image, binding, &self.realm()?).await?;
                // The import has no bound in time, so the root is published by an attempt of its own.
                let published = self.recording(*replacement, async {
                    if storage.disposal_admitted(*replacement).await? { return Err(disposed(*replacement)); }
                    put_birth_root(storage.store().as_ref(), *replacement, &cold, None).await
                }).await;
                match published {
                    Ok(()) => cold,
                    // A concurrent attempt published first: its root is the birth.
                    Err(error) => self.published(*replacement, binding, image).await?.ok_or(error)?,
                }
            }
        };
        let ColdRoot::Imported(imported) = cold.decode()? else { return Err(another_birth()) };
        let log = self.log.database(*replacement);
        let inherited = InheritedDeadlines::decode(&image.base().deadlines)?;
        let deadlines = birth_deadlines::stage_imported(storage, log.db.cell.as_str(), Db(*replacement), &imported, &cold.root, &inherited).await?;
        let head = match log.create_with_deadlines(cold.root.clone(), deadlines).await {
            Ok(head) => head,
            Err(WriteError::Definite(Refusal::Exists)) => {
                let observed = log.observe_head().await.map_err(log_error)?;
                if ColdImage::of_cold_head(&observed.head.value).as_ref() != Some(&cold) {
                    return Err(another_birth());
                }
                observed.head
            }
            Err(error) => return Err(write_error(error)),
        };
        // The source is fenced before any birth, so no deadline fires on both sides.
        birth_deadlines::arm(&self.registers, &log, &head, &self.node, &storage.settings().memory).await?;
        Ok(logkeeper_contract::root_digest(&cold.root))
    }
}

fn disposed(replacement: Uuid) -> Anomaly {
    Anomaly::from_code(rtdb_cell_records::errors::PLANNED_ENDED, format!("{replacement} is disposed"))
}

fn another_birth() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "The replacement database was born for another regional import")
}

#[cfg(test)]
pub(in crate::lifecycle) mod tests {
    use logkeeper_contract::Head;
    use std::num::NonZeroU64;

    use rtdb_domain::names::CellName;
    use rtdb_history::lineage::ForkPoint;
    use rtdb_keys::family_head::recovery::{
        Bucket, Generation, Object, RecoveryImage, RecoveryImageBuilder, RegionalKey,
        image::{CertifiedImage, CertifiedImageBuilder, FounderBound, ImageAccess, ImageBase, ImageBirth, ImageClass},
    };
    use rtdb_keys::family_head::recovery::replaced::ReplacedRegion;
    use rtdb_keys::keyrings::LineageKey;
    use rtdb_reclaim_ledger::collection::DisposalEnd;
    use rtdb_value::timestamp::Timestamp;
    use rtdb_writer::{DatabaseOpener, WriterHandle};
    use rtdb_tx::transact::{Cell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_value::{coord::DatabaseId, id::{EntityId, TableRef}, value::Value};
    use sha2::{Digest as _, Sha256};
    use uuid::Uuid;

    use super::*;
    use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

    pub(in crate::lifecycle) const SOURCE: Uuid = Uuid::from_u128(41);
    const REPLACEMENT: Uuid = Uuid::from_u128(42);
    const OTHER: Uuid = Uuid::from_u128(43);

    /// The writer storage domain of the hosted test Cell.
    struct Databases {
        opener: DatabaseOpener,
        collection: Arc<crate::erasure_bridge::DomainCollection>,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    }

    #[async_trait]
    impl WriterDatabases for Databases {
        async fn writer_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.writer_database(db.uuid()).await }
        async fn reader_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db.uuid()).await }
        fn opener(&self) -> &DatabaseOpener { &self.opener }
        fn collection(&self) -> &crate::erasure_bridge::DomainCollection { &self.collection }
        fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
    }

    /// The source's certified image at its committed head, as a replacement Cell opens it from the shipped objects.
    pub(in crate::lifecycle) async fn certified(logs: &CellLogs) -> CertifiedImage {
        let storage = logs.storage();
        let head = logs.observer(SOURCE).head().await.unwrap();
        let at = storage.committed_cut(logs.observer(SOURCE), head.clone()).await.unwrap();
        let exported = storage.export_image(logs.observer(SOURCE), head, at).await.unwrap();
        let base = ImageBase {
            database: SOURCE,
            position: exported.base.position,
            cut: exported.base.cut,
            retired_effects: Vec::new(),
            catalog_root: exported.base.catalog_root,
            root_publish: exported.base.root_publish.clone(),
            units: exported.base.units.clone(),
            deadlines: exported.deadlines.clone(),
            birth: ImageBirth { realm: CellName::try_from("source".to_owned()).unwrap(), class: ImageClass::Data, access: ImageAccess::Open,
                statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap() },
            founder: FounderBound::Declared(0),
            replaced: Default::default(),
            destroyed: Vec::new(),
        }.encode(&rtdb_keys::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
        let entry = |locator: String, first: u64, last: u64, plain: &[u8]| Object {
            locator, sha256: Sha256::digest(plain).into(), size: NonZeroU64::new(plain.len() as u64).unwrap(), first, last,
        };
        let base_entry = entry("recovery/base".into(), exported.base.position, exported.base.position, base.as_slice());
        let mut objects = vec![base];
        let mut entries = Vec::new();
        for extent in &exported.suffix {
            let bytes = extent.encode(&rtdb_keys::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
            entries.push(entry(format!("recovery/suffix-{}", extent.first().unwrap()), extent.first().unwrap(), extent.last().unwrap(), bytes.as_slice()));
            objects.push(bytes);
        }
        let bucket = Bucket {
            domain: "test".into(),
            database: SOURCE,
            founder: SOURCE,
            class: "small".into(),
            epoch: NonZeroU64::MIN,
            start: Timestamp(0),
            expires_at: Timestamp(i64::MAX),
            regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
                region: region.into(),
                generation: Generation { database: SOURCE, number },
            }),
            escrow: Generation { database: SOURCE, number: 3 },
        };
        CertifiedImageBuilder.build(&bucket, &base_entry, &entries, objects).await.unwrap()
    }

    #[tokio::test]
    async fn an_exact_retry_returns_the_first_birth_and_a_head_on_another_root_is_fenced() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        cell.create(SOURCE).await;
        let writer = cell.writer(SOURCE, 1).await;
        let receipt = writer.transact(GuardedWrite {
            key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), require: vec![], window: Window::default(), requires: vec![], guards: vec![],
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(1), valid: None,
                    cells: [("note".into(), Cell::Value(Value::Utf8("certified".into())))].into(),
                }],
                if_absent: false,
            }]),
            otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None,
            client_admission_tag: None, write_admission: None, anchor: Default::default(),
        }.into()).await.unwrap();
        assert!(matches!(receipt.outcome, rtdb_tx::transaction_api::settlement::Outcome::Then));
        writer.retained_root(None).await.unwrap();
        let mut image = certified(cell.logs()).await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let lineage = LineageKey::new(SOURCE, rtdb_keys::keyrings::Key32::new([6; 32]));
        cell.storage().units().keys().lineages().adopt_recovered(&lineage).await.unwrap();
        let lost = ReplacedRegion::new("source", Uuid::from_u128(0xe1), "east", image.cut().1.system_time).unwrap();
        let regions = ReplacedRegions::default().followed_by(lost.clone()).unwrap();
        let registers = DueStore::in_memory();
        let roots = ImportedRoots::new(Cell::new("cell"), Arc::new(Databases {
            opener: cell.storage().clone(), collection: Arc::clone(cell.collection()), jobs: Arc::clone(cell.logs().jobs()),
        }), cell.logs().observer_pool(), registers.clone(), "node-1".into());
        roots.inherit(REPLACEMENT, SOURCE, &regions).await.unwrap();
        let pool = Pool::new(cell.logs().observer(REPLACEMENT).db.pool.name.as_str());
        let armed = async |database: Uuid| registers.timers().markers_of(&pool, &Db(database).to_string()).await.unwrap()
            .into_iter().filter(|marker| marker.kind == DueKind::LateBirth).count();
        assert_eq!(armed(REPLACEMENT).await, 1, "the birth record has an owner before it is written");
        let binding = image.binding([9; 32]);
        let birth = |replacement| ReplacementBirth {
            source: SOURCE, lost: &lost, replacement, point: ForkPoint { cut: image.cut().1, filter: None }, binding,
            image: &image, lineage: &lineage,
        };

        assert!(roots.reopen(REPLACEMENT, &binding, &image).await.is_err());
        let cold = cell.storage().import_image(REPLACEMENT, &image, &binding, &CellName::try_from("cell".to_owned()).unwrap()).await.unwrap();
        put_birth_root(cell.store().as_ref(), REPLACEMENT, &cold, None).await.unwrap();
        let first = roots.bear(&birth(REPLACEMENT)).await.unwrap();
        assert_eq!(first, logkeeper_contract::root_digest(&cold.root));
        assert_eq!(roots.reopen(REPLACEMENT, &binding, &image).await.unwrap(), first);
        assert!(roots.reopen(REPLACEMENT, &image.binding([8; 32]), &image).await.is_err());
        assert_eq!(roots.bear(&birth(REPLACEMENT)).await.unwrap(), first, "an exact retry names the published birth root");
        let head = cell.logs().observer(REPLACEMENT).head().await.unwrap();
        assert!(matches!(head.value, Head::Cold(_)), "the replacement is born parked on its imported root");

        // A database whose head already stands on another root is never adopted as this import's birth.
        cell.create(OTHER).await;
        let refused = roots.bear(&birth(OTHER)).await.unwrap_err();
        assert_eq!(refused.code, Kind::Conflict(ConflictKind::Fenced).code());

        // An attempt that outlived the replacement another attempt bore leaves no birth record in the family.
        let spent = Uuid::from_u128(44);
        let records = CollectionRecords::new(cell.store().as_ref());
        records.write_tombstone(spent, None, DisposalEnd::Unborn).await.unwrap();
        let tombstones = records.tombstones(spent).await.unwrap();
        assert!(records.prepare_disposal_completion(&tombstones[0]).await.unwrap());
        records.forget_tombstones(tombstones).await.unwrap();
        assert_eq!(roots.inherit(spent, SOURCE, &regions).await.unwrap_err().code, rtdb_cell_records::errors::PLANNED_ENDED);
        assert!(!rtdb_lineage::lineage_secrets::has_birth(cell.store().as_ref(), spent).await.unwrap());
        assert_eq!(armed(spent).await, 1, "the check and the write are two steps, so the timer stands beside a refusal too");
        rtdb_lineage::lineage_secrets::inherit_birth(cell.store().as_ref(), spent, SOURCE, &regions).await.unwrap();
        assert_eq!(roots.bear(&birth(spent)).await.unwrap_err().code, rtdb_cell_records::errors::PLANNED_ENDED);
        assert!(!rtdb_lineage::lineage_secrets::has_birth(cell.store().as_ref(), spent).await.unwrap());
        assert!(rtdb_lineage::lineage_secrets::has_birth(cell.store().as_ref(), REPLACEMENT).await.unwrap());

        // A birth off its binding's cut is refused before the storage plane.
        let mut later = birth(REPLACEMENT);
        later.point.cut.system_time = Timestamp(later.point.cut.system_time.0 + 1);
        assert!(roots.bear(&later).await.is_err());

        let erase = rtdb_keys::family_head::recovery::family_state::FamilyEraseEffect {
            t_e: Timestamp(20), erase_by: Timestamp(30), inflight_micros: 5, units: [[6; 32]].into(),
        };
        image.apply_closure(SOURCE, 1, &erase.encode().unwrap()).unwrap();
        assert_eq!(binding, image.binding([9; 32]));
        assert!(roots.reopen(REPLACEMENT, &binding, &image).await.is_err());
    }
}
