//! The source Cell's plaintext history at exactly its serving or parking cut.
//!
//! The durable export supplies the catalog closure and the committed suffix (`rtdb_dr_export::image_export`),
//! refusing a cut whose record another writer tenure wrote than the barrier names, and
//! this Cell's Control birth record supplies the database's immutable birth facts, and this Cell's signed founder
//! entry for the family supplies the stale-work bound a partner Cell re-establishes for the inherited family.
//! The witness supplies the family revision, live bucket and retirement effects. The capture claims no issuer mark: the
//! export reads its files under no mask, so every closure of the family ships as owed.

#[path = "source_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod source_step;
use rtdb_domain::time::TimeOracle;
use rtdb_value::error::public;
use source_step as step;

use std::{num::NonZeroU64, sync::Arc};

use async_trait::async_trait;
use {logkeeper_contract::{Checkpoint, EvidenceVerifier, Generation, Lsn}, logkeeper_proto::SegmentRef};
use rtdb_cell_registers::records::ControlRecords;
use rtdb_crypto::Signer;
use rtdb_history::attachment::access::AttachmentAccess;
use rtdb_domain::names::CellName;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_dr_recovery::family_head::{
    FamilyAddress, FamilyHead,
    recovery::{family_state::FamilyHeads, image::{FounderBound, ImageAccess, ImageBase, ImageBirth, ImageCapture}, witness::{RecoveryWitness, tenure::{PoolTenures, TenureStatement}}},
};
use rtdb_recovery_proof::{HeadIdentity, Bucket, cell::{BarrierDatabase, LiveBucket}};
use rtdb_unit_store::birth_records::{region_destruction, replaced_regions};
use rtdb_cell_registers::pool_logs::ScopedLog;
use rtdb_store::register::{Cell, Db};
use rtdb_domain::stale_work::StaleWorkBound;
use rtdb_crypto::evidence::PoolSigner;
use rtdb_trust::policy::unavailable;
use rtdb_auth::policy_cache::PolicyCache;
use rtdb_storage_encoding::coord::WriterEpoch;
use rtdb_value::{error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp};
use rtdb_writer::ParkImage;
use rtdb_dr_export::image_export::{ExportCut, ExportedHistory};
use uuid::Uuid;

use crate::{databases::WriterDatabases, residency::Residency};

pub(super) struct SourceCapture {
    pub family: Arc<FamilyHead>,
    pub writer: Arc<dyn Signer>,
    pub image: ImageCapture,
}

struct CaptureAuthority {
    family: Arc<FamilyHead>,
    bucket: Bucket,
    bucket_time: Timestamp,
    certified: HeadIdentity,
    retired_effects: Vec<[u8; 32]>,
}

/// Passive Object over durable serving history and the exact durable root prepared by a park.
pub struct WriterImageSource {
    cell: Cell,
    logs: ScopedLog,
    databases: Arc<dyn WriterDatabases>,
    records: ControlRecords,
    binding: WitnessCaptureBinding,
}

impl WriterImageSource {
    pub fn new(
        cell: Cell, logs: ScopedLog, databases: Arc<dyn WriterDatabases>, records: ControlRecords,
        binding: WitnessCaptureBinding,
    ) -> Self {
        Self { cell, logs, databases, records, binding }
    }

    /// The source database's immutable birth facts, as this Cell's Control birth record holds them.
    async fn birth(&self, database: Uuid) -> Result<ImageBirth> {
        let binding = self.records.binding(&self.cell, Db(database)).await?
            .ok_or_else(|| fault("A barrier database has no birth record in its Cell"))?;
        let realm = CellName::try_from(self.cell.as_str().to_owned())?;
        let (access, local) = match binding.access {
            AttachmentAccess::Open => (ImageAccess::Open, true),
            AttachmentAccess::Closed => (ImageAccess::Closed, true),
            AttachmentAccess::Restricted { realm: named, identities, ceilings } => {
                (ImageAccess::Restricted { identities, ceilings }, named == realm)
            }
        };
        let statement = step::birth_statement(local, binding.birth.statement).map_err(|why| match why {
            step::BirthFault::ForeignRealm => fault("A birth record names another Cell's realm"),
            step::BirthFault::MissingStatement => fault("A barrier database's birth record names no birth statement"),
        })?;
        let audience_seed = binding.birth.seed(Db(database))?;
        Ok(ImageBirth { realm, access, statement, audience_seed })
    }

    /// The family founder's stale-work bound under this Cell's verified founder entry, by the witness-certified founder.
    async fn founder(&self, founder: Uuid) -> Result<FounderBound> {
        match self.records.founder_authority(&self.cell, Db(founder)).await {
            Ok(authority) => Ok(match authority.stale_work_bound() {
                StaleWorkBound::Undeclared => FounderBound::Undeclared,
                StaleWorkBound::Declared(micros) => FounderBound::Declared(micros),
            }),
            Err(error) if error.has_detail(public::FOUNDER_UNDECLARED) => Ok(FounderBound::Unregistered),
            Err(error) => Err(error),
        }
    }

    pub(super) async fn capture(
        &self, cell: &str, at: &BarrierDatabase, bucket_time: Timestamp,
    ) -> Result<(SourceCapture, SegmentRef)> {
        if cell != self.cell.as_str() {
            return Err(fault("The image source captures only its own Cell's databases"));
        }
        let log = self.logs.database(at.database);
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let segment = observed.head.value.segment().ok_or_else(superseded)?;
        if !step::serving_cut(
            segment.genesis.log_ref == log.log_ref(),
            observed.matches_recorded_tenure(&segment, WriterEpoch(at.writer_epoch.get()), log.scoped_heads().is_some()),
        ) {
            return Err(superseded());
        }
        let head = observed.into_head();
        let cut = ExportCut {
            position: Lsn(at.position), recorded_time: at.recorded_time, writer_epoch: WriterEpoch(at.writer_epoch.get()),
        };
        let history = super::exporter(self.databases.opener()).export_image(log, head, cut).await?;
        let authority = self.binding.bind(cell, at.database, Some(bucket_time)).await?;
        let LentTenure { generation, signer } = self.binding.tenures.lend(at.database, at.writer_epoch, at.position).await?;
        if !generation.is_of(segment.id) {
            return Err(superseded());
        }
        let capture = self.assemble(at.writer_epoch, history, authority, signer).await?;
        self.confirm_capture(at, &segment).await?;
        Ok((capture, segment))
    }

    pub(super) async fn confirm_capture(&self, at: &BarrierDatabase, segment: &SegmentRef) -> Result<()> {
        confirm_segment(&self.logs.database(at.database), at.writer_epoch, segment).await
    }

    pub(super) async fn capture_park(&self, park: ParkImage<'_>, stated: &StatedTenures) -> Result<SourceCapture> {
        let ParkImage { database, epoch, root, segment, generation, checkpoint } = park;
        let epoch = NonZeroU64::new(epoch.0).ok_or_else(|| fault("A parking writer has epoch zero"))?;
        if !generation.is_of(segment) {
            return Err(superseded());
        }
        let authority = self.binding.bind(self.cell.as_str(), database, None).await?;
        let log = self.logs.database(database);
        let writer = stated.state(&checkpoint, &generation, epoch, root.through.0, log.verifier.as_ref()).await?;
        let history = super::exporter(self.databases.opener()).export_park_image(&log, root).await?;
        if !step::park_matches(history.through().0, root.through.0) {
            return Err(fault("A park image disagrees with the final position of its tenure"));
        }
        self.assemble(epoch, history, authority, writer).await
    }

    async fn assemble(
        &self, writer_epoch: NonZeroU64, history: ExportedHistory, authority: CaptureAuthority, writer: Arc<dyn Signer>,
    ) -> Result<SourceCapture> {
        let ExportedHistory { base, suffix, open_erases, open_erase, held_rows } = history;
        let CaptureAuthority { family, bucket, bucket_time, certified, retired_effects } = authority;
        let birth = self.birth(bucket.database).await?;
        let founder = self.founder(bucket.founder).await?;
        let store = self.databases.opener().store();
        let replaced = replaced_regions(store, bucket.database).await?;
        let mut destroyed = Vec::new();
        for lost in replaced.iter() {
            destroyed.extend(region_destruction(store, lost).await?.map(|stated| stated.statement().destroyed().clone()));
        }
        let base = ImageBase {
            database: bucket.database,
            position: base.position,
            cut: base.cut,
            retired_effects,
            catalog_root: base.catalog_root,
            root_publish: base.root_publish,
            units: base.units,
            open_erases,
            birth,
            founder,
            replaced,
            destroyed,
        };
        let image = ImageCapture { bucket, bucket_time, writer_epoch, certified, base, suffix, open_erase, held_rows };
        Ok(SourceCapture { family, writer, image })
    }
}

/// Binds the founder's family head, live bucket and retirement effects to a capture.
/// A serving capture uses the time of its barrier ([`CellBarrier::bucket_time`](rtdb_recovery_proof::cell::CellBarrier::bucket_time)).
/// A park uses the floor of a keeper round, since its final position can be new while its last logical write time predates that
/// bucket. No other node then reads that time as one to come.
pub struct WitnessCaptureBinding {
    witness: Arc<RecoveryWitness>,
    heads: Arc<FamilyHeads>,
    tenures: Arc<dyn LendTenure>,
    databases: Arc<dyn WriterDatabases>,
    domain: StorageDomain,
    class: String,
    clock: Arc<dyn TimeOracle>,
}

impl WitnessCaptureBinding {
    pub fn new(
        witness: Arc<RecoveryWitness>, heads: Arc<FamilyHeads>, tenures: Arc<dyn LendTenure>,
        databases: Arc<dyn WriterDatabases>, domain: StorageDomain, class: String, clock: Arc<dyn TimeOracle>,
    ) -> Result<Self> {
        if !step::has_class(class.len()) {
            return Err(fault("A capture binding needs its certified bucket class"));
        }
        Ok(Self { witness, heads, tenures, databases, domain, class, clock })
    }

    async fn bind(&self, cell: &str, database: Uuid, barrier_time: Option<Timestamp>) -> Result<CaptureAuthority> {
        let founder = self.databases.opener().founder(database).await?;
        let family = FamilyAddress { domain: self.domain.clone(), founder };
        let (head, header) = self.heads.founded(&family).await?;
        let state = self.heads.committed_state(&header).await?;
        let view = self.witness.view(cell, &[database]).await?;
        let bucket_time = match barrier_time {
            Some(time) => time,
            None => self.clock.time_window().await?.lower().timestamp(),
        };
        let bucket = covering(&view.live_buckets, database, bucket_time, &self.class, founder)?.clone();
        Ok(CaptureAuthority {
            family: head,
            bucket,
            bucket_time,
            certified: header.identity(),
            retired_effects: state.retired_effects().to_vec(),
        })
    }
}

/// This node's own key of its pool's signer, as the pool's current roots admit it.
pub trait HeldPoolSigner: Send + Sync {
    /// Unavailable, to retry, while the roots are not fresh or the key is not open here.
    fn held(&self) -> Result<Arc<PoolSigner>>;
}

impl HeldPoolSigner for PolicyCache {
    fn held(&self) -> Result<Arc<PoolSigner>> { self.signer().ok_or_else(unavailable) }
}

/// Passive Object: states a hold of this node's own under the pool signer, and records the statement before the signer is
/// given out. Every reader, the partner region's included, then checks the certificate against that record alone.
pub struct StatedTenures {
    tenures: Arc<PoolTenures>,
    signer: Arc<dyn HeldPoolSigner>,
}

impl StatedTenures {
    pub fn new(tenures: Arc<PoolTenures>, signer: Arc<dyn HeldPoolSigner>) -> Self {
        Self { tenures, signer }
    }

    /// The signer for a certificate of cut `through`, once the statement that `checkpoint` proves of `generation` is in the
    /// witness. The statement and the certificate have the same key, also when the pool takes a new one meanwhile.
    pub(super) async fn state(
        &self, checkpoint: &Checkpoint, generation: &Generation, epoch: NonZeroU64, through: u64,
        verifier: &dyn EvidenceVerifier,
    ) -> Result<Arc<dyn Signer>> {
        let signer = self.signer.held()?;
        let statement = TenureStatement::verified(checkpoint, generation, epoch, verifier)?;
        self.tenures.record(&statement, through, signer.as_ref()).await?;
        Ok(signer)
    }
}

/// A hold that this process has on a database's log, stated and recorded for the certified cut.
pub struct LentTenure {
    pub generation: Generation,
    pub signer: Arc<dyn Signer>,
}

/// Lends the signer of a certificate to the process that holds the certified database's seat.
#[async_trait]
pub trait LendTenure: Send + Sync {
    /// Refuses an epoch that this process does not hold, and a cut `through` that its present hold does not have.
    async fn lend(&self, database: Uuid, epoch: NonZeroU64, through: u64) -> Result<LentTenure>;
}

/// The serving node's [`LendTenure`], over the seats that it holds.
///
/// - Only the seat of the certified database whose seal won writer epoch `epoch` here is stated, never an erase-only seat.
/// - Its writer names its hold and proves the certified cut with a committed checkpoint of it
///   (`WriterHandle::committed_tenure`), which this node verifies before it signs ([`StatedTenures`]).
/// - A cut that its writer already rolled past is of an earlier hold: no signer is lent, and the next barrier certifies a
///   cut of the current one.
pub struct ResidentTenures {
    stated: Arc<StatedTenures>,
    logs: ScopedLog,
    residency: Arc<Residency>,
}

impl ResidentTenures {
    pub fn new(stated: Arc<StatedTenures>, logs: ScopedLog, residency: Arc<Residency>) -> Self {
        Self { stated, logs, residency }
    }
}

#[async_trait]
impl LendTenure for ResidentTenures {
    async fn lend(&self, database: Uuid, epoch: NonZeroU64, through: u64) -> Result<LentTenure> {
        let not_held = || Anomaly::from_code(
            Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code(),
            "This node holds no writer tenure of the certified database at the certified epoch",
        );
        let seated = self.residency.get(Db(database)).and_then(|tenancy| tenancy.held()).ok_or_else(not_held)?;
        if !step::seat_can_lend(seated.writer_epoch(), epoch.get(), seated.transient_erase()) {
            return Err(not_held());
        }
        let (generation, checkpoint) = seated.seat.writer().committed_tenure(WriterEpoch(epoch.get()), Lsn(through)).await?;
        let log = self.logs.database(database);
        let signer = self.stated.state(&checkpoint, &generation, epoch, through, log.verifier.as_ref()).await?;
        let current = self.residency.get(Db(database)).and_then(|tenancy| tenancy.held()).ok_or_else(not_held)?;
        if !step::still_seated(Arc::ptr_eq(&current.seat, &seated.seat), current.writer_epoch(), epoch.get(), current.transient_erase())
            || !current.seat.writer().status().occupancy.holds(epoch.get())
        {
            return Err(not_held());
        }
        Ok(LentTenure { generation, signer })
    }
}

/// The live bucket of `class` for the cut's database and family whose width covers `time`.
fn covering<'a>(
    live: &'a [LiveBucket], database: Uuid, time: Timestamp, class: &str, founder: Uuid,
) -> Result<&'a Bucket> {
    live.iter()
        .map(|live| (&live.bucket, live.window.width_micros.get()))
        .find(|(bucket, width)| {
            let end = step::bucket_end(bucket.start.0, *width);
            step::bucket_identity(bucket.database.as_u128(), database.as_u128(), bucket.founder.as_u128(), founder.as_u128(), bucket.class == class)
                && step::in_bucket(bucket.start.0, end, time.0)
        })
        .map(|(bucket, _)| bucket)
        .ok_or_else(|| Anomaly::from_code(
            rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::KeyExpired).code(),
            "No live recovery bucket covers the time of the cut",
        ))
}

async fn confirm_segment(log: &rtdb_log::DatabaseLog, epoch: NonZeroU64, segment: &SegmentRef) -> Result<()> {
    let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
    if !observed.matches_recorded_tenure(segment, WriterEpoch(epoch.get()), log.scoped_heads().is_some()) {
        return Err(superseded());
    }
    Ok(())
}

fn superseded() -> Anomaly {
    Anomaly::from_code(
        Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code(),
        "The barrier database's writer segment has been superseded",
    )
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use rtdb_recovery_proof::Window;
    use rtdb_dr_recovery::family_head::recovery::{buckets::BucketSchedule, witness::authority::WriterTenures};
    use rtdb_storage_encoding::coord::Version;
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn only_a_local_birth_with_a_statement_can_be_exported() {
        use step::BirthFault::{ForeignRealm, MissingStatement};

        assert!(matches!(step::birth_statement(true, Some(17)), Ok(17)));
        assert!(matches!(step::birth_statement::<u64>(true, None), Err(MissingStatement)));
        assert!(matches!(step::birth_statement(false, Some(17)), Err(ForeignRealm)));
        assert!(matches!(step::birth_statement::<u64>(false, None), Err(ForeignRealm)));
    }

    #[test]
    fn a_capture_needs_its_own_segment_and_the_same_serving_seat_after_recording() {
        assert!(step::serving_cut(true, true));
        assert!(!step::serving_cut(false, true));
        assert!(!step::serving_cut(true, false));
        assert!(step::still_seated(true, 5, 5, false));
        assert!(!step::still_seated(false, 5, 5, false));
        assert!(!step::still_seated(true, 6, 5, false));
        assert!(!step::still_seated(true, 5, 5, true));
    }

    #[tokio::test]
    async fn a_shipment_cannot_return_the_old_cut_after_a_takeover() {
        use logkeeper_proto::{Next, SealEnvelope};
        let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(19);
        cell.create(db).await;
        let _writer = cell.writer(db, 1).await;
        let log = cell.logs().observer(db);
        let observed = log.observe_head().await.unwrap();
        let segment = observed.head.value.segment().unwrap();
        let epoch = NonZeroU64::new(observed.head.version.0).unwrap();
        confirm_segment(&log, epoch, &segment).await.unwrap();
        let next = cell.logs().database_log(Arc::new(cell.logs().handle(2)), db);
        next.heads().seal(SealEnvelope::new(
            &next.log_ref(), observed.head.version, Next::Open { checkpoint: None, last_allowed: None },
        )).await.unwrap();
        let refused = confirm_segment(&log, epoch, &segment).await.unwrap_err();
        assert!(refused.is(&Kind::Conflict(rtdb_value::error::ConflictKind::Fenced)));
    }

    #[tokio::test]
    async fn a_node_lends_no_tenure_signer_for_a_database_it_does_not_hold() {
        let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
        let (stated, tenures) = stated(PoolSigner::new(1, &[7; 32]));
        let resident = ResidentTenures::new(stated, cell.logs().observer_pool(), Arc::new(Residency::new(1, 1)));
        let refused = resident.lend(Uuid::from_u128(1), NonZeroU64::new(4).unwrap(), 10).await.err().expect("no seat is held");
        assert!(refused.is(&Kind::Conflict(rtdb_value::error::ConflictKind::Fenced)));
        assert!(tenures.tenure(&bucket(Uuid::from_u128(1)), NonZeroU64::new(4).unwrap(), 10).await.is_err(), "no tenure is recorded");
    }

    #[tokio::test]
    async fn a_statement_is_recorded_only_for_the_hold_that_committed_its_checkpoint_and_only_with_a_held_signer() {
        let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
        let (one, other) = (Uuid::from_u128(19), Uuid::from_u128(20));
        let mut held = Vec::new();
        for db in [one, other] {
            cell.create(db).await;
            let writer = cell.writer(db, 1).await;
            let epoch = NonZeroU64::new(cell.logs().observer(db).observe_head().await.unwrap().head.version.0).unwrap();
            writer.transact(crate::lifecycle::region_recovery::whole_way::put(1)).await.unwrap();
            let through = cell.logs().committed(db).await.unwrap();
            held.push((writer.committed_tenure(WriterEpoch(epoch.get()), through).await.unwrap(), epoch, through.0));
        }
        let ((generation, checkpoint), epoch, through) = &held[0];
        let ((foreign, _), ..) = &held[1];
        let verifier = cell.logs().verifier();

        let (stated, tenures) = stated(PoolSigner::new(1, &[7; 32]));
        assert!(stated.state(checkpoint, foreign, *epoch, *through, verifier.as_ref()).await.is_err());
        assert!(stated.state(checkpoint, generation, *epoch, *through + 1, verifier.as_ref()).await.is_err());
        let closed = StatedTenures::new(tenures.clone(), Arc::new(NoSigner));
        assert!(closed.state(checkpoint, generation, *epoch, *through, verifier.as_ref()).await.is_err());
        assert!(tenures.tenure(&bucket(one), *epoch, *through).await.is_err(), "nothing was recorded");

        let signer = stated.state(checkpoint, generation, *epoch, *through, verifier.as_ref()).await.unwrap();
        assert_eq!(tenures.tenure(&bucket(one), *epoch, *through).await.unwrap().signers, [signer.public_key().clone()]);
    }

    struct Held(Arc<PoolSigner>);
    impl HeldPoolSigner for Held {
        fn held(&self) -> Result<Arc<PoolSigner>> { Ok(self.0.clone()) }
    }

    struct NoSigner;
    impl HeldPoolSigner for NoSigner {
        fn held(&self) -> Result<Arc<PoolSigner>> { Err(unavailable()) }
    }

    fn stated(signer: PoolSigner) -> (Arc<StatedTenures>, Arc<PoolTenures>) {
        use rtdb_dr_recovery::family_head::recovery::witness::{WitnessTime, memory::MemoryWitnessTable, tenure::PoolSignerKeys};
        let table = MemoryWitnessTable::new(["eu-west-1", "eu-west-2", "eu-central-1"]);
        let wall = rtdb_effects::manual::SharedWall::over(Arc::new(std::sync::atomic::AtomicI64::new(150)));
        let witness = Arc::new(RecoveryWitness::new(table.replica("eu-west-1"), WitnessTime::new(wall, std::time::Duration::ZERO)));
        let tenures = Arc::new(PoolTenures::new(witness, PoolSignerKeys::new(signer.slot().key().clone(), [])));
        (Arc::new(StatedTenures::new(tenures.clone(), Arc::new(Held(Arc::new(signer))))), tenures)
    }

    fn bucket(database: Uuid) -> Bucket {
        BucketSchedule::new(
            StorageDomain::new("domain").unwrap(), "standard".into(),
            Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(40).unwrap() },
            ["eu-west-1".into(), "eu-west-2".into()],
        ).unwrap().covering(database, Uuid::from_u128(2), Timestamp(0)).unwrap()
    }

    #[test]
    fn a_capture_binds_the_one_live_bucket_of_its_class_and_family_whose_width_covers_its_cut() {
        let schedule = BucketSchedule::new(
            StorageDomain::new("domain").unwrap(), "standard".into(),
            Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(40).unwrap() },
            ["a".into(), "b".into()],
        ).unwrap();
        let (database, founder) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let live = |at: i64| LiveBucket {
            bucket: schedule.covering(database, founder, Timestamp(at)).unwrap(), window: schedule.window(), restorable_floor: Version(0),
        };
        let buckets = [live(0), live(10), live(20)];
        assert_eq!(covering(&buckets, database, Timestamp(10), "standard", founder).unwrap().epoch.get(), 2);
        assert_eq!(covering(&buckets, database, Timestamp(19), "standard", founder).unwrap().epoch.get(), 2);
        assert_eq!(covering(&buckets, database, Timestamp(20), "standard", founder).unwrap().epoch.get(), 3);
        assert!(covering(&buckets, database, Timestamp(30), "standard", founder).is_err(), "no live bucket covers the cut yet");
        assert!(covering(&buckets, database, Timestamp(10), "other", founder).is_err());
        assert!(covering(&buckets, database, Timestamp(10), "standard", Uuid::from_u128(3)).is_err());
    }
}
