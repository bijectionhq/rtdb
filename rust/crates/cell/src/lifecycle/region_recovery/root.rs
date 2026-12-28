//! The replacement Cell's production [`ReplacementRoot`] (RG-833).
//!
//! A replacement inherits its source's lineage, so the checked image is re-sealed under that lineage and this Cell's
//! units without a logical re-ingest: the writer projects the base closure and the committed suffix into files and a
//! catalog the replacement owns ([`rtdb_writer::DatabaseOpener::import_image`]).
//! Its birth root is the `Imported` kind on `RootBasis::Empty` at position zero, naming the image binding in place of a
//! source keeper checkpoint, which this Cell never holds.
//! The root object goes first, then the parked `Sealed` head is created on it; its first writer appends the genesis
//! `SucceedsLoss { lost: source, start: At(point) }` at position one, on the stream aligned at the certified cut.
//! The committed birth digest is the digest of the birth root's bytes, which the head names.

#[path = "root_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod root_step;

use std::{convert::Infallible, future::Future, sync::Arc};

use async_trait::async_trait;
#[cfg(test)]
use logkeeper_proto::Head;
use rtdb_domain::names::CellName;
use rtdb_effects::plan::drive;
use rtdb_fold_persisted::durable_roots::{ColdImage, ColdRoot, birth_object, put_birth_root};
use rtdb_dr_recovery::family_head::recovery::image::{CertifiedImage, ImageBinding};
use rtdb_recovery_proof::replaced::ReplacedRegions;
use rtdb_history::succession::Succession;
use rtdb_unit_store::birth_records::inherit_birth;
use rtdb_store::register::{Cell, Db};
use crate::maintenance::due_store::DueStore;
use rtdb_cell_registers::records::Pool;
use uuid::Uuid;
use rtdb_cell_registers::pool_logs::ScopedLog;
use rtdb_log::{RootBasis, State, MutationError, StorageRefusal};
use rtdb_value::error::{Anomaly, ConflictKind, IncorrectKind, Kind, Result};

use super::types::{ReplacementBirth, ReplacementRoot};
use super::replacement_run::{self, Act, Told, Unfinished};
use crate::{databases::WriterDatabases, lifecycle::{birth_head, birth_maintenance, seats::{BIRTH_BOUND, BIRTH_IN_FLIGHT, arm_late_birth}}};

/// Passive Object over this Cell's writer storage domain and its pool's log.
///
/// An import arms no birth timer. That timer ends a database that no name binds, and a lost source can be imported into
/// one replacement only, so ending an unfinished one would lose the source for good. The import record in Control stays
/// claimed until a retry of the same import installs it. Once the images of the family have ended no retry can, and the timer
/// of its last attempt ends one that has no head ([`crate::lifecycle::acts::LifecycleActs::end_unborn_import`]).
/// What an attempt writes for a replacement that another one bore, and that was disposed since, is taken back by a timer of
/// its own ([`Self::recording`]).
pub struct ImportedRoots {
    cell: Cell,
    databases: Arc<dyn WriterDatabases>,
    log: ScopedLog,
    registers: DueStore,
    /// The name this node arms timers under.
    node: String,
}

impl ImportedRoots {
    /// The replacements are born in `cell`, `databases` is the storage domain the replacement's writers open in, `log` the
    /// pool log its head is created in, and `registers` the pool's timers, which `node` arms.
    pub fn new(cell: Cell, databases: Arc<dyn WriterDatabases>, log: ScopedLog, registers: DueStore, node: String) -> Self {
        Self { cell, databases, log, registers, node }
    }
}

impl crate::lifecycle::seats::Seats {
    /// The replacement storage plane over this pool's storage domain and log, which a host wires as
    /// [`crate::lifecycle::region_recovery::history::ImportedHistory`]'s root (RG-833).
    pub fn replacement_root(&self) -> Arc<dyn ReplacementRoot> {
        Arc::new(ImportedRoots::new(
            self.cell().clone(), Arc::clone(self.databases()), self.pool_log().clone(), self.registers().clone(), self.node().to_owned(),
        ))
    }
}

impl ImportedRoots {

    fn realm(&self) -> Result<CellName> {
        CellName::try_from(self.cell.as_str().to_owned())
    }

    /// Runs `write`, which records `replacement` in its family or publishes its birth root. The attempt can crash after it,
    /// or stall until the replacement is disposed, and nobody else would remove what it wrote. So a timer is armed first
    /// ([`arm_late_birth`]) that takes both records of a disposed database back. The write ends before the timer fires,
    /// by more than a request it sent last can still take to land.
    async fn recording<T>(&self, replacement: Uuid, write: impl Future<Output = Result<T>> + Send) -> Result<T> {
        let opener = self.databases.opener();
        let armed = async {
            let pool = Pool::new(self.log.scope.pool.name.as_str());
            arm_late_birth(&self.registers, &self.log, opener, &pool, &self.node, Db(replacement)).await?;
            write.await
        };
        // Polled first, so an attempt that slept past its bound issues no further write. The arm spends the same bound.
        tokio::select! {
            biased;
            () = opener.settings().monotonic.sleep(BIRTH_BOUND.saturating_sub(BIRTH_IN_FLIGHT)) => Err(Anomaly::from_code(
                rtdb_cell_registers::errors::ACT_OUTCOME, "The import attempt outlived its bound; retry",
            )),
            written = armed => written,
        }
    }

    /// Records the erases of `source` that had no receipt when its image was made, so that the replacement can answer for them.
    /// The import refused the image if one of them is not masked in the replacement.
    async fn keep_open_erases(&self, source: Uuid, image: &CertifiedImage) -> Result<()> {
        let open = rtdb_writer::recovery::answered_erases(image)?;
        if !root_step::needs_marks(open.len()) { return Ok(()); }
        let marks = self.databases.opener().masking_marks()
            .ok_or_else(|| rtdb_erase_ledger::erase_ledger::unmarked_domain(source))?;
        for erase in open { marks.carried().record(source, &erase).await?; }
        Ok(())
    }

    /// The replacement's published birth root, if any: the same import's on a retry, refused otherwise.
    async fn published(&self, replacement: Uuid, binding: &ImageBinding, image: &CertifiedImage) -> Result<Option<ColdImage>> {
        let storage = self.databases.opener();
        let Some(published) = birth_object(storage.store().as_ref(), replacement).await? else { return Ok(None) };
        let realm = self.realm()?;
        match published.decode()? {
            ColdRoot::Imported(imported)
                if root_step::same_birth(
                    imported.matches_birth(replacement, binding, image, &realm),
                    matches!(published.basis, RootBasis::Empty),
                ) => Ok(Some(published)),
            _ => Err(another_birth()),
        }
    }
}

#[async_trait]
impl ReplacementRoot for ImportedRoots {
    async fn reopen(&self, replacement: Uuid, binding: &ImageBinding, image: &CertifiedImage) -> Result<[u8; 32]> {
        let cold = self.published(replacement, binding, image).await?.ok_or_else(another_birth)?;
        Ok(rtdb_log::root_digest(&cold.root))
    }

    async fn inherit(&self, replacement: Uuid, founder: Uuid, replaced: &ReplacedRegions) -> Result<()> {
        let storage = self.databases.opener();
        self.recording(replacement, async {
            if !root_step::may_inherit(storage.disposal_admitted(replacement).await?) { return Err(disposed(replacement)); }
            inherit_birth(storage.store().as_ref(), replacement, founder, replaced).await
        }).await
    }

    async fn bear(&self, birth: &ReplacementBirth<'_>) -> Result<[u8; 32]> {
        let ReplacementBirth { source, replacement, point, binding, image, .. } = birth;
        let basis = root_step::same_basis(
            point.cut.basis.database == binding.cut.basis.database,
            point.cut.basis.version.0, binding.cut.basis.version.0,
        );
        let cut = root_step::same_cut(basis, point.cut.system_time.0, binding.cut.system_time.0);
        if !root_step::accept_image(
            root_step::source_matches(image.database().as_u128(), source.as_u128()),
            *binding == image.binding(binding.certificate_digest),
            root_step::whole_image(cut, false),
        ) {
            return Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(), "A replacement root disagrees with its checked image",
            ));
        }
        let port = |act| async move { Ok::<_, Infallible>(self.birth_act(birth, act).await.unwrap_or_else(Told::Failed)) };
        let Ok(end) = drive(replacement_run::begin(), port).await;
        end.map(|(cold, _)| rtdb_log::root_digest(&cold.root)).map_err(|why| birth_error(*replacement, why))
    }
}

fn birth_error(replacement: Uuid, unfinished: Unfinished<Anomaly>) -> Anomaly {
    match unfinished {
        Unfinished::Disposed => disposed(replacement),
        Unfinished::Another => another_birth(),
        Unfinished::Failed(why) => why,
        Unfinished::Unsettled => Anomaly::from_code(
            rtdb_cell_registers::errors::ACT_OUTCOME, "An act of the import got the answer to another one; retry",
        ).with_prior_use_unknown(),
    }
}

/// The replacement's root with the head that stands on it.
type Born = (ColdImage, State);

impl ImportedRoots {
    /// The parked head on `cold`, created now or by an earlier attempt. `None` if the head is another one.
    async fn stand_head(&self, replacement: Uuid, image: &CertifiedImage, cold: ColdImage) -> Result<Option<Born>> {
        let ColdRoot::Imported(imported) = cold.decode()? else { return Ok(None) };
        if imported.predecessor() != image.database() { return Ok(None); }
        let Some(head) = self.newborn_head(replacement, rtdb_log::root_digest(&cold.root)).await? else { return Ok(None) };
        if !self.stands_at_birth(Db(replacement)).await? { return Ok(None); }
        Ok(Some((cold, head)))
    }

    /// The parked head on the root `digest`, created now or by an earlier attempt.
    async fn newborn_head(&self, replacement: Uuid, digest: [u8; 32]) -> Result<Option<State>> {
        let id = rtdb_storage_encoding::coord::DatabaseId::from(replacement);
        let log = self.log.log.as_ref();
        match log.birth(id, digest).await {
            Ok(()) | Err(MutationError::Refused(StorageRefusal::AlreadyExists)) => {}
            Err(error) => return Err(error.anomaly()),
        }
        Ok(log.state(id).await.map_err(StorageRefusal::anomaly)?.filter(|head| birth_head::is_newborn(head, &digest)))
    }

    /// Whether the standing of `db` is that of its birth, written now or by an earlier attempt.
    async fn stands_at_birth(&self, db: Db) -> Result<bool> {
        let records = self.registers.control_records();
        let standing = rtdb_cell_registers::standing::Standing::at_birth();
        if records.create_standing(&self.cell, db, None, &standing).await?.applied().is_some() { return Ok(true); }
        records.read_standing(&self.cell, db).await?.map_or(Ok(false), |row| birth_head::is_untouched(&row.value))
    }

    /// Carries out one act of `birth`. An error says nothing of whether a write landed.
    async fn birth_act(&self, birth: &ReplacementBirth<'_>, act: Act<ColdImage, Born>) -> Result<Told<ColdImage, Born, Anomaly>> {
        let ReplacementBirth { replacement, binding, image, .. } = birth;
        Ok(match act {
            Act::Look | Act::Confirm => self.read_birth(birth).await?,
            Act::Ask => self.check_birth(*replacement).await?,
            Act::Withdraw => self.withdraw_birth(*replacement).await?,
            Act::Import => Told::Imported(self.databases.opener().import_image(*replacement, image, binding, &self.realm()?).await?),
            Act::Owe(cold) => self.record_erases(birth, cold).await?,
            Act::Publish(cold) => self.publish_birth(replacement, cold).await?,
            Act::Head(cold) => self.create_head(birth, cold).await?,
            Act::Arm(born) => self.arm_birth_maintenance(*replacement, born).await?,
        })
    }

    async fn read_birth(&self, birth: &ReplacementBirth<'_>) -> Result<Told<ColdImage, Born, Anomaly>> {
        Ok(self.published(birth.replacement, &birth.binding, birth.image).await?.map_or(Told::NoRoot, Told::Root))
    }

    async fn check_birth(&self, replacement: Uuid) -> Result<Told<ColdImage, Born, Anomaly>> {
        let disposed = self.databases.opener().disposal_admitted(replacement).await?;
        Ok(if root_step::may_inherit(disposed) { Told::Lives } else { Told::Disposed })
    }

    /// This attempt outlived the replacement that another one bore. Its timer takes the birth record back too.
    async fn withdraw_birth(&self, replacement: Uuid) -> Result<Told<ColdImage, Born, Anomaly>> {
        self.databases.collection().withdraw_late_birth(replacement).await?;
        Ok(Told::Withdrawn)
    }

    async fn record_erases(&self, birth: &ReplacementBirth<'_>, cold: ColdImage) -> Result<Told<ColdImage, Born, Anomaly>> {
        let ReplacementBirth { source, image, .. } = birth;
        self.keep_open_erases(*source, image).await?;
        Ok(Told::Owed(cold))
    }

    /// The import has no bound in time, so the root is published by an attempt of its own.
    async fn publish_birth(&self, replacement: &Uuid, cold: ColdImage) -> Result<Told<ColdImage, Born, Anomaly>> {
        let storage = self.databases.opener();
        self.recording(*replacement, async {
            if !root_step::may_inherit(storage.disposal_admitted(*replacement).await?) { return Err(disposed(*replacement)); }
            put_birth_root(storage.store().as_ref(), *replacement, &cold, None).await
        }).await?;
        Ok(Told::Published(cold))
    }

    async fn create_head(&self, birth: &ReplacementBirth<'_>, cold: ColdImage) -> Result<Told<ColdImage, Born, Anomaly>> {
        Ok(self.stand_head(birth.replacement, birth.image, cold).await?.map_or(Told::Another, Told::Headed))
    }

    async fn arm_birth_maintenance(&self, replacement: Uuid, (cold, head): Born) -> Result<Told<ColdImage, Born, Anomaly>> {
        let log = self.log.scope.db(replacement);
        birth_maintenance::arm(&self.registers, self.databases.as_ref(), &log, &head, Succession::Region, &self.node).await?;
        Ok(Told::Armed((cold, head)))
    }
}

fn disposed(replacement: Uuid) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::PLANNED_ENDED, format!("{replacement} is disposed"))
}

fn another_birth() -> Anomaly {
    Anomaly::from_code(Kind::Conflict(ConflictKind::Fenced).code(), "The replacement database was born for another regional import")
}

#[cfg(test)]
pub(in crate::lifecycle) mod tests {
    use std::num::NonZeroU64;

    use rtdb_domain::names::CellName;
    use rtdb_history::lineage::ForkPoint;
    use rtdb_recovery_proof::{Bucket, Generation, Object, RegionalKey};
    use rtdb_dr_recovery::family_head::recovery::{
        RecoveryImage, RecoveryImageBuilder,
        image::{CertifiedImage, CertifiedImageBuilder, FounderBound, ImageAccess, ImageBase, ImageBirth},
    };
    use rtdb_recovery_proof::replaced::ReplacedRegion;
    use rtdb_keys::keyrings::LineageKey;
    use rtdb_reclaim_ledger::collection::{CollectionRecords, DisposalEnd};
    use rtdb_value::timestamp::Timestamp;
    use rtdb_writer::{DatabaseOpener, WriterHandle};
    use rtdb_tx::transact::{Cell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_storage_encoding::coord::DatabaseId;
    use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};
    use sha2::{Digest as _, Sha256};
    use uuid::Uuid;

    use super::*;
    use crate::maintenance::due_queue::DueKind;
    use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};

    pub(in crate::lifecycle) const SOURCE: Uuid = Uuid::from_u128(41);
    const REPLACEMENT: Uuid = Uuid::from_u128(42);
    const OTHER: Uuid = Uuid::from_u128(43);

    /// The writer storage domain of the hosted test Cell.
    pub(in crate::lifecycle) struct Databases {
        opener: DatabaseOpener,
        collection: Arc<rtdb_erasure::DomainCollection>,
        jobs: Arc<rtdb_maintenance::jobs::DomainJobs>,
    }

    impl Databases {
        pub(in crate::lifecycle) fn of(cell: &HostedCell) -> Arc<dyn WriterDatabases> {
            Arc::new(Self {
                opener: cell.storage().clone(), collection: Arc::clone(cell.collection()), jobs: Arc::clone(cell.logs().jobs()),
            })
        }
    }

    #[async_trait]
    impl WriterDatabases for Databases {
        async fn writer_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.writer_database(db.uuid()).await }
        async fn reader_database(&self, db: DatabaseId) -> Result<WriterHandle> { self.opener.reader_database(db.uuid()).await }
        fn opener(&self) -> &DatabaseOpener { &self.opener }
        fn collection(&self) -> &rtdb_erasure::DomainCollection { &self.collection }
        fn jobs(&self) -> &Arc<rtdb_maintenance::jobs::DomainJobs> { &self.jobs }
        fn membership(&self) -> Option<Arc<rtdb_cell_membership::membership::Membership>> { None }
    }

    /// The source's certified image at its committed head, as a replacement Cell opens it from the shipped objects.
    pub(in crate::lifecycle) async fn certified(logs: &CellLogs) -> CertifiedImage { certified_with(logs, None).await }

    /// The same with `open` in place of the open erases that the source has.
    async fn certified_with(logs: &CellLogs, open: Option<Vec<u8>>) -> CertifiedImage {
        let storage = logs.storage();
        let head = logs.observer(SOURCE).head().await.unwrap();
        let at = crate::lifecycle::region_recovery::exporter(&storage).committed_cut(logs.observer(SOURCE), head.clone()).await.unwrap();
        let exported = crate::lifecycle::region_recovery::exporter(&storage).export_image(logs.observer(SOURCE), head, at).await.unwrap();
        let base = ImageBase {
            database: SOURCE,
            position: exported.base.position,
            cut: exported.base.cut,
            retired_effects: Vec::new(),
            catalog_root: exported.base.catalog_root,
            root_publish: exported.base.root_publish.clone(),
            units: exported.base.units.clone(),
            open_erases: open.map_or_else(|| exported.open_erases.clone(), Into::into),
            birth: ImageBirth { realm: CellName::try_from("source".to_owned()).unwrap(), access: ImageAccess::Open,
                statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            audience_seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]) },
            founder: FounderBound::Declared(0),
            replaced: Default::default(),
            destroyed: Vec::new(),
        }.encode(&rtdb_dr_recovery::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
        let entry = |locator: String, first: u64, last: u64, plain: &[u8]| Object {
            locator, sha256: Sha256::digest(plain).into(), size: NonZeroU64::new(plain.len() as u64).unwrap(), first, last,
        };
        let base_entry = entry("recovery/base".into(), exported.base.position, exported.base.position, base.as_slice());
        let mut objects = vec![base];
        let mut entries = Vec::new();
        for extent in &exported.suffix {
            let bytes = extent.encode(&rtdb_dr_recovery::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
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
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), require: vec![], window: Window::default(), requires: vec![], guards: vec![],
            then: Effects::rows(vec![RowEffect::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(1), valid: None,
                    cells: [("note".into(), Cell::Value(Value::Utf8("certified".into())))].into(),
                }],
                if_absent: false,
            }]),
            otherwise: Effects::default(), adapter: None, request_digest: None, request_memory: None,
            anchor: Default::default(),
        }.into()).await.unwrap();
        assert!(matches!(receipt.outcome, rtdb_tx_contract::transaction_api::settlement::Outcome::Then));
        writer.retained_root(None).await.unwrap();
        let mut image = certified(cell.logs()).await;
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let lineage = LineageKey::new(SOURCE, rtdb_keys::keyrings::Key32::new([6; 32]));
        cell.storage().units().keys().lineages().unwrap().adopt_recovered(&lineage).await.unwrap();
        let lost = ReplacedRegion::new("source", Uuid::from_u128(0xe1), "east", image.cut().1.system_time, image.cut().1.system_time).unwrap();
        let regions = ReplacedRegions::default().followed_by(lost.clone()).unwrap();
        let registers = DueStore::in_memory();
        let roots = ImportedRoots::new(rtdb_store::register::Cell::new("cell"), Databases::of(&cell), cell.logs().observer_pool(), registers.clone(), "node-1".into());
        roots.inherit(REPLACEMENT, SOURCE, &regions).await.unwrap();
        let pool = Pool::new(cell.logs().observer(REPLACEMENT).db.pool.name.as_str());
        let armed = async |database: Uuid| registers.timers().markers_of(&pool, &Db(database).to_string()).await.unwrap()
            .into_iter().filter(|marker| marker.kind == DueKind::LateBirth).count();
        assert_eq!(armed(REPLACEMENT).await, 1, "the birth record has an owner before it is written");
        let binding = image.binding([9; 32]);
        let birth = |replacement| ReplacementBirth {
            source: SOURCE, lost: &lost, replacement, point: ForkPoint { cut: image.cut().1 }, binding,
            image: &image, lineage: &lineage,
        };

        assert!(roots.reopen(REPLACEMENT, &binding, &image).await.is_err());
        let cold = cell.storage().import_image(REPLACEMENT, &image, &binding, &CellName::try_from("cell".to_owned()).unwrap()).await.unwrap();
        put_birth_root(cell.store().as_ref(), REPLACEMENT, &cold, None).await.unwrap();
        let first = roots.bear(&birth(REPLACEMENT)).await.unwrap();
        assert_eq!(first, rtdb_log::root_digest(&cold.root));
        assert_eq!(roots.reopen(REPLACEMENT, &binding, &image).await.unwrap(), first);
        assert!(roots.reopen(REPLACEMENT, &image.binding([8; 32]), &image).await.is_err());
        assert_eq!(roots.bear(&birth(REPLACEMENT)).await.unwrap(), first, "an exact retry names the published birth root");
        let head = cell.logs().observer(REPLACEMENT).head().await.unwrap();
        assert!(matches!(head.value, Head::Sealed { .. }), "the replacement is born parked on its imported root");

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
        assert_eq!(roots.inherit(spent, SOURCE, &regions).await.unwrap_err().code, rtdb_cell_registers::errors::PLANNED_ENDED);
        assert!(!rtdb_unit_store::birth_records::has_birth(cell.store().as_ref(), spent).await.unwrap());
        assert_eq!(armed(spent).await, 1, "the check and the write are two steps, so the timer stands beside a refusal too");
        rtdb_unit_store::birth_records::inherit_birth(cell.store().as_ref(), spent, SOURCE, &regions).await.unwrap();
        assert_eq!(roots.bear(&birth(spent)).await.unwrap_err().code, rtdb_cell_registers::errors::PLANNED_ENDED);
        assert!(!rtdb_unit_store::birth_records::has_birth(cell.store().as_ref(), spent).await.unwrap());
        assert!(rtdb_unit_store::birth_records::has_birth(cell.store().as_ref(), REPLACEMENT).await.unwrap());

        // A birth off its binding's cut is refused before the storage plane.
        let mut later = birth(REPLACEMENT);
        later.point.cut.system_time = Timestamp(later.point.cut.system_time.0 + 1);
        assert!(roots.bear(&later).await.is_err());

        let erase = rtdb_dr_recovery::family_head::recovery::family_state::FamilyEraseEffect {
            t_e: Timestamp(20), erase_by: Timestamp(30), inflight_micros: 5, units: [[6; 32]].into(),
        };
        image.apply_closure(SOURCE, 1, &erase.encode().unwrap()).unwrap();
        assert_eq!(binding, image.binding([9; 32]));
        assert!(roots.reopen(REPLACEMENT, &binding, &image).await.is_err());
    }

    /// Unrun.
    #[tokio::test]
    async fn a_replacement_keeps_the_open_erases_of_its_source_and_none_is_born_that_lacks_the_mask_of_one() {
        use rtdb_erase_ledger::carried::{CarriedErase, ImageErases, ImagedErase, units_digest};

        let source = HostedCell::new(Arc::new(|| Timestamp(10)));
        source.create(SOURCE).await;
        source.writer(SOURCE, 1).await.retained_root(None).await.unwrap();
        let erase = |position| CarriedErase {
            position, t_e: Timestamp(20), erase_by: Timestamp(30), erase_ordinals: [0].into(),
        };
        let open = |position| ImagedErase { erase: erase(position), removal_due: Timestamp(40), units: units_digest(&[[6; 32]].into()) };
        let image = async |positions: &[u64]| {
            let open = ImageErases { own: positions.iter().map(|position| open(*position)).collect(), resolved: Default::default() };
            let mut image = certified_with(source.logs(), Some(open.encode().unwrap())).await;
            let closure = rtdb_dr_recovery::family_head::recovery::family_state::FamilyEraseEffect {
                t_e: Timestamp(20), erase_by: Timestamp(40), inflight_micros: 5, units: [[6; 32]].into(),
            };
            image.apply_closure(SOURCE, 1, &closure.encode().unwrap()).unwrap();
            image
        };

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let roots = ImportedRoots::new(rtdb_store::register::Cell::new("cell"), Databases::of(&cell), cell.logs().observer_pool(), DueStore::in_memory(), "node-1".into());
        let kept = cell.storage().masking_marks().unwrap().carried();
        let refused = roots.keep_open_erases(SOURCE, &image(&[1, 2]).await).await.unwrap_err();
        assert_eq!(refused.code, rtdb_dr_recovery::family_head::recovery::image::RECOVERY_ERASE_UNSEALED);
        assert_eq!(kept.read(SOURCE, 1).await.unwrap(), None, "nothing is written of a refused image");
        for _ in 0..2 { roots.keep_open_erases(SOURCE, &image(&[1]).await).await.unwrap(); }
        assert_eq!(kept.read(SOURCE, 1).await.unwrap(), Some(erase(1)));
    }
}
