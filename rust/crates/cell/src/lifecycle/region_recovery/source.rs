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
use rtdb_log::{CommittedPacket, Generation};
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
use rtdb_storage_encoding::coord::{Lsn, WriterEpoch};
use rtdb_value::{error::{Anomaly, Kind, NotFoundKind, Result}, timestamp::Timestamp};
use rtdb_dr_export::image_export::{ExportCut, ExportedHistory};
use uuid::Uuid;

use crate::{databases::WriterDatabases, lifecycle::seats::ParkImage, observed::{LogPlace, Observed}, residency::Residency};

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
    ) -> Result<(SourceCapture, Generation)> {
        if cell != self.cell.as_str() {
            return Err(fault("The image source captures only its own Cell's databases"));
        }
        let serving = serving(&self.records, &self.cell, &self.logs, at).await?;
        let cut = ExportCut {
            position: Lsn(at.position), recorded_time: at.recorded_time, writer_epoch: WriterEpoch(at.writer_epoch.get()),
        };
        let history = super::exporter(self.databases.opener()).export_image(self.logs.log.as_ref(), at.database, cut).await?;
        let authority = self.binding.bind(cell, at.database, Some(bucket_time)).await?;
        let LentTenure { generation, signer } = self.binding.tenures.lend(at.database, at.writer_epoch, at.position).await?;
        if generation != serving {
            return Err(superseded());
        }
        let capture = self.assemble(at.writer_epoch, history, authority, signer).await?;
        self.confirm_capture(at, &serving).await?;
        Ok((capture, serving))
    }

    /// Refuses once another writer, or a later generation of the same one, has the log.
    pub(super) async fn confirm_capture(&self, at: &BarrierDatabase, captured: &Generation) -> Result<()> {
        if serving(&self.records, &self.cell, &self.logs, at).await? != *captured { return Err(superseded()); }
        Ok(())
    }

    /// The image of the parked `park`, under the tenure of the writer that committed the end of its log. That writer need not be
    /// the one that parked it.
    pub(super) async fn capture_park(&self, park: ParkImage<'_>, stated: &StatedTenures) -> Result<SourceCapture> {
        let ParkImage { database, root, packet, .. } = park;
        let authority = self.binding.bind(self.cell.as_str(), database, None).await?;
        let (epoch, writer) = stated.state(packet, root.through.0).await?;
        let history = super::exporter(self.databases.opener()).export_park_image(database, root).await?;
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
    logs: ScopedLog,
}

impl StatedTenures {
    /// `logs` are those of this node's own pool, which verify what it states.
    pub fn new(tenures: Arc<PoolTenures>, signer: Arc<dyn HeldPoolSigner>, logs: ScopedLog) -> Self {
        Self { tenures, signer, logs }
    }

    /// The signer for a certificate of cut `through`, once the statement that the committed `packet` proves is in the witness,
    /// and the epoch that it states. The statement and the certificate have the same key, also when the pool takes a new one
    /// meanwhile.
    pub(super) async fn state(&self, packet: &CommittedPacket, through: u64) -> Result<(NonZeroU64, Arc<dyn Signer>)> {
        let signer = self.signer.held()?;
        let statement = TenureStatement::committed(self.logs.scope.pool.domain.as_str(), packet, self.logs.log.as_ref())?;
        self.tenures.record(&statement, through, signer.as_ref()).await?;
        Ok((statement.epoch(), signer))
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
/// - Its writer names its hold and gives the packet that it committed the certified cut in
///   (`WriterHandle::committed_tenure`), which this node verifies before it signs ([`StatedTenures`]).
/// - A cut that its writer already rolled past is of an earlier hold: no signer is lent, and the next barrier certifies a
///   cut of the current one.
pub struct ResidentTenures {
    stated: Arc<StatedTenures>,
    residency: Arc<Residency>,
}

impl ResidentTenures {
    pub fn new(stated: Arc<StatedTenures>, residency: Arc<Residency>) -> Self {
        Self { stated, residency }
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
        let (generation, packet) = seated.seat.writer().committed_tenure(WriterEpoch(epoch.get()), Lsn(through)).await?;
        let (stated, signer) = self.stated.state(&packet, through).await?;
        if stated != epoch { return Err(not_held()); }
        let current = self.residency.get(Db(database)).and_then(|tenancy| tenancy.held()).ok_or_else(not_held)?;
        if !step::still_lends(
            Arc::ptr_eq(&current.seat, &seated.seat), current.writer_epoch(), epoch.get(), current.transient_erase(),
            current.seat.writer().status().occupancy.holds(epoch.get()),
        ) {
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

/// The generation that appends to the live database of `at`, while it is the one whose epoch the cut names. A cut that the
/// writer has rolled past is of an earlier generation, and the next barrier certifies one of the current.
async fn serving(records: &ControlRecords, cell: &Cell, logs: &ScopedLog, at: &BarrierDatabase) -> Result<Generation> {
    let observed = Observed::read(records, cell, logs, Db(at.database)).await?.ok_or_else(superseded)?;
    let LogPlace::Writing(generation) = observed.log else { return Err(superseded()) };
    let live = !observed.standing.is_ended();
    if !step::serving_cut(live, observed.db == Db(at.database), generation.epoch().0 == at.writer_epoch.get()) {
        return Err(superseded());
    }
    Ok(generation)
}

fn superseded() -> Anomaly {
    Anomaly::from_code(
        Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code(),
        "The writer generation of the barrier's cut has been superseded",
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
    fn a_capture_needs_its_own_database_and_the_same_serving_seat_after_recording() {
        assert!(step::serving_cut(true, true, true));
        assert!(!step::serving_cut(false, true, true));
        assert!(!step::serving_cut(true, false, true));
        assert!(!step::serving_cut(true, true, false));
        assert!(step::still_seated(true, 5, 5, false));
        assert!(!step::still_seated(false, 5, 5, false));
        assert!(!step::still_seated(true, 6, 5, false));
        assert!(!step::still_seated(true, 5, 5, true));
    }

    #[tokio::test]
    async fn a_shipment_cannot_return_the_old_cut_after_a_takeover() {
        use crate::{dues::due_store::DueStore, test_support::cell_logs::CellLogs};
        let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(19);
        cell.create(db).await;
        let _writer = cell.writer(db, 1).await;
        let (records, own) = (DueStore::in_memory().control_records(), Cell::new("cell"));
        let logs = ScopedLog { scope: CellLogs::scope(), log: cell.observer_log() };
        records.create_standing(&own, Db(db), &rtdb_cell_registers::standing::Standing::at_birth()).await.unwrap();
        let Some(rtdb_log::State::Writing(captured)) = logs.log.state(db.into()).await.unwrap() else { panic!("a writer has the log") };
        let at = BarrierDatabase {
            database: db, writer_epoch: NonZeroU64::new(captured.epoch().0).unwrap(), position: 0, recorded_time: Timestamp(10),
        };
        assert_eq!(serving(&records, &own, &logs, &at).await.unwrap(), captured);
        logs.log.open_writer(db.into()).await.unwrap();
        let refused = serving(&records, &own, &logs, &at).await.unwrap_err();
        assert!(refused.is(&Kind::Conflict(rtdb_value::error::ConflictKind::Fenced)));
    }

    #[tokio::test]
    async fn a_node_lends_no_tenure_signer_for_a_database_it_does_not_hold() {
        let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
        let (stated, tenures) = stated(PoolSigner::new(1, &[7; 32]), cell.logs().observer_pool());
        let resident = ResidentTenures::new(stated, Arc::new(Residency::new(1, 1)));
        let refused = resident.lend(Uuid::from_u128(1), NonZeroU64::new(4).unwrap(), 10).await.err().expect("no seat is held");
        assert!(refused.is(&Kind::Conflict(rtdb_value::error::ConflictKind::Fenced)));
        assert!(tenures.tenure(&bucket(Uuid::from_u128(1)), NonZeroU64::new(4).unwrap(), 10).await.is_err(), "no tenure is recorded");
    }

    #[tokio::test]
    async fn a_statement_is_recorded_only_from_a_packet_that_the_log_committed_and_only_with_a_held_signer() {
        let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
        let db = Uuid::from_u128(19);
        cell.create(db).await;
        let writer = cell.writer(db, 1).await;
        let Some(rtdb_log::State::Writing(held)) = cell.observer_log().state(db.into()).await.unwrap() else { panic!("a writer has the log") };
        writer.transact(crate::lifecycle::region_recovery::whole_way::put(1)).await.unwrap();
        let through = cell.logs().committed(db).await.unwrap();
        let (generation, packet) = writer.committed_tenure(held.epoch(), through).await.unwrap();
        assert_eq!(generation, held);
        let epoch = NonZeroU64::new(held.epoch().0).unwrap();

        let logs = cell.logs().observer_pool();
        let (stated, tenures) = stated(PoolSigner::new(1, &[7; 32]), logs.clone());
        let mut frames = packet.frames().to_vec();
        frames[0].body = bytes::Bytes::from_static(b"another record");
        let forged = CommittedPacket::new(packet.first(), frames, packet.proof().clone()).unwrap();
        assert!(stated.state(&forged, through.0).await.is_err());
        assert!(stated.state(&packet, through.0 + 1).await.is_err(), "the packet does not hold the cut");
        let closed = StatedTenures::new(tenures.clone(), Arc::new(NoSigner), logs);
        assert!(closed.state(&packet, through.0).await.is_err());
        assert!(tenures.tenure(&bucket(db), epoch, through.0).await.is_err(), "nothing was recorded");

        let (stated, signer) = stated.state(&packet, through.0).await.unwrap();
        assert_eq!(stated, epoch);
        assert_eq!(tenures.tenure(&bucket(db), epoch, through.0).await.unwrap().signers, [signer.public_key().clone()]);
    }

    struct Held(Arc<PoolSigner>);
    impl HeldPoolSigner for Held {
        fn held(&self) -> Result<Arc<PoolSigner>> { Ok(self.0.clone()) }
    }

    struct NoSigner;
    impl HeldPoolSigner for NoSigner {
        fn held(&self) -> Result<Arc<PoolSigner>> { Err(unavailable()) }
    }

    fn stated(signer: PoolSigner, logs: ScopedLog) -> (Arc<StatedTenures>, Arc<PoolTenures>) {
        use rtdb_dr_recovery::family_head::recovery::witness::{WitnessTime, memory::MemoryWitnessTable, tenure::PoolSignerKeys};
        let table = MemoryWitnessTable::new(["eu-west-1", "eu-west-2", "eu-central-1"]);
        let wall = rtdb_effects::manual::SharedWall::over(Arc::new(std::sync::atomic::AtomicI64::new(150)));
        let witness = Arc::new(RecoveryWitness::new(table.replica("eu-west-1"), WitnessTime::new(wall, std::time::Duration::ZERO)));
        let tenures = Arc::new(PoolTenures::new(witness, PoolSignerKeys::new(signer.slot().key().clone(), [])));
        (Arc::new(StatedTenures::new(tenures.clone(), Arc::new(Held(Arc::new(signer))), logs)), tenures)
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
