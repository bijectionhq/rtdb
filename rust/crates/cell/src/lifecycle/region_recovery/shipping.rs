//! The source Cell's recovery image shipping, split by who may sign each certificate.
//!
//! A database's recovery certificate is signed by the writer tenure holding its cut, so only the node holding that
//! database's writer seat captures, seals and publishes it ([`HeldImages`], on every serving node of the Cell).
//! The Cell's designated recovery node coordinates ([`ImageShipper`]): every pass reserves a witness barrier, asks the
//! node holding each serving database's writer seat to ship it at exactly its barrier cut ([`ImageHolders`]), confirms
//! every serving and park-time certificate from both regions under its recorded tenure, and publishes the Cell manifest over
//! the confirmed cuts, then records each database's newest certificate publication for its family and writer generation.
//! A database without a commit since its newest certificate keeps its image and gets no other one, until the next bucket begins or
//! its family head moves. The pass certifies that cut again.
//! A database without a confirmed cut keeps the one it had, and the manifest names it (`CellManifest::behind`). So one whose
//! seat moved during the pass is refused by every other node (no node signs for a seat it does not hold), and the next barrier
//! certifies it under its new writer.
//! The cadence law keeps coverage live: a pass starts every `period` and is abandoned after `period`, so the newest
//! published cut is never older than two periods, and each certified bucket must outlive that by its own width.

use rtdb_value::error::public;
use std::{collections::BTreeSet, future::Future, num::NonZeroU64, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_identity::{Certified, PoolRole};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_dr_recovery::family_head::{
    FamilyAddress, FamilyWitnessRead,
    recovery::{RecoveryActivation, RecoveryAuthority, RecoveryCustody, confirm_shipped_cut, confirm_unchanged_cut, cell::{CoverageJournal, ShippedDatabaseCut, publish_cell_cut}, image::{ImageCapture, prepare_image_shipment}, witness::{ParkBinding, RecoveryWitness, tenure::KeeperTenures}},
};
use rtdb_recovery_proof::cell::{BarrierDatabase, CellBarrier, CellCertificate, CellManifest, DatabaseCut};
use rtdb_store::register::{Db, Pool};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};
use logkeeper_contract::root_digest;
use rtdb_fold_persisted::durable_roots::ColdRoot;
use rtdb_writer::{CertifyPark, ParkImage};
use serde::{Deserialize, Serialize};

use super::{
    pass_step::{Image, Tell, image_outlives, period_micros, tell},
    source::{SourceCapture, WriterImageSource},
};
use rtdb_cell_registers::passes::run_job;
use crate::passes::Ticked;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ship_step;

/// Reserves the next consistent-cut barrier of the Cell witness.
#[async_trait]
pub trait BarrierReservation: Send + Sync {
    /// The witness freezes the complete database census and its dependency-closed cut vector at the returned barrier.
    async fn reserve(&self, cell: &str) -> Result<NonZeroU64>;

    /// The databases whose image in `cuts` an import would accept now, by what the witness says of their buckets.
    async fn accepted(&self, cell: &str, cuts: &[DatabaseCut]) -> Result<BTreeSet<Uuid>>;

    /// The databases of the Cell by their birth records that `known` does not name. One stays out only if it is proved that it
    /// ended or that nothing was born under its id.
    async fn unlisted(&self, cell: &str, known: &BTreeSet<Uuid>) -> Result<BTreeSet<Uuid>>;
}

/// Records a database's newest certificate publication, which the surviving-certificate read selects.
#[async_trait]
pub trait PublicationJournal: Send + Sync {
    async fn record(&self, family: &FamilyAddress, cut: &DatabaseCut) -> Result<NonZeroU64>;
}

#[async_trait]
impl PublicationJournal for RecoveryWitness {
    async fn record(&self, family: &FamilyAddress, cut: &DatabaseCut) -> Result<NonZeroU64> {
        self.record_publication(family, cut).await
    }
}

/// One database cut of a reserved barrier, which the node holding the database's writer seat ships.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HeldShipment {
    pub cell: String,
    pub barrier: NonZeroU64,
    pub database: Uuid,
    pub writer_epoch: NonZeroU64,
    pub position: u64,
    pub recorded_time: Timestamp,
}

impl HeldShipment {
    pub fn new(cell: &str, barrier: NonZeroU64, at: &BarrierDatabase) -> Self {
        Self {
            cell: cell.to_owned(),
            barrier,
            database: at.database,
            writer_epoch: at.writer_epoch,
            position: at.position,
            recorded_time: at.recorded_time,
        }
    }

    pub fn at(&self) -> BarrierDatabase {
        BarrierDatabase {
            database: self.database,
            writer_epoch: self.writer_epoch,
            position: self.position,
            recorded_time: self.recorded_time,
        }
    }
}

/// The coordinator's port to the node holding each barrier database's writer seat.
#[async_trait]
pub trait ImageHolders: Send + Sync {
    /// Ship `shipment` on the node holding its database's writer seat, which captures the database at exactly the
    /// barrier cut, seals and publishes its certificate under its own writer tenure, and answers the published cut.
    /// No other node ships it: a seat that moved refuses, and the next barrier certifies the new writer's cut.
    async fn ship(&self, shipment: &HeldShipment) -> Result<DatabaseCut>;
    /// Seat the exact Sealed head of a routed database and certify its normal park on the new writer.
    async fn refresh_park(&self, db: Db, expected_version: u64) -> Result<()>;
}

/// What every serving node of a source Cell ships its held databases through.
pub struct HeldImagePorts {
    pub entropy: Arc<dyn logkeeper_effects::Entropy>,
    /// The witness barriers each shipment must name.
    pub journal: Arc<RecoveryWitness>,
    pub source: WriterImageSource,
    pub keeper: Arc<KeeperTenures>,
    pub custody: Arc<dyn RecoveryCustody>,
    pub authority: Arc<dyn RecoveryAuthority>,
}

/// Passive Object on every serving node of a source Cell. Ships its own writers' serving cuts on request and
/// certifies their exact park roots before the writer fences.
pub struct HeldImages {
    active: Arc<RecoveryActivation>,
    cell: String,
    /// The designated recovery node's pool, the only pool that asks for a shipment.
    coordinator: Pool,
    park_prefix: String,
    period: Duration,
    ports: HeldImagePorts,
}

impl HeldImages {
    pub fn new(
        active: Arc<RecoveryActivation>, cell: String, coordinator: Pool, park_prefix: String, period: Duration,
        ports: HeldImagePorts,
    ) -> Result<Self> {
        if !ship_step::holder_configured(cell.is_empty(), coordinator.as_str().is_empty(), period.is_zero()) {
            return Err(fault("Held recovery images need a Cell, its designated pool and a positive period"));
        }
        Ok(Self { active, cell, coordinator, park_prefix, period, ports })
    }

    /// Whether `peer` is the Cell's designated recovery node, the only process that asks for a shipment.
    pub fn admits(&self, peer: &Certified) -> bool {
        admits_coordinator(&self.cell, &self.coordinator, peer)
    }

    /// Capture, seal and publish one database of a witnessed barrier at exactly its barrier cut. The capture's writer
    /// tenure must survive capture and publication. A displaced shipment may have written regional
    /// material, but the coordinator receives no cut from that attempt.
    pub async fn ship(&self, shipment: &HeldShipment) -> Result<DatabaseCut> {
        let barrier = self.ports.journal.barrier(&self.cell, shipment.barrier).await?;
        let at = held_cut(&self.cell, shipment, &barrier)?;
        let (capture, segment) = self.ports.source.capture(&self.cell, &at, barrier.bucket_time(&at)).await?;
        check_capture(&at, &capture.image)?;
        let published = self.publish(capture, &barrier.shipment_prefix()).await?;
        self.ports.source.confirm_capture(&at, &segment).await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(published.into_cut())
    }

    async fn publish(
        &self, capture: SourceCapture, prefix: &str,
    ) -> Result<ShippedDatabaseCut> {
        let HeldImagePorts { custody, authority, .. } = &self.ports;
        let SourceCapture { family, writer, image } = capture;
        check_cadence(self.period, authority.as_ref(), &image).await?;
        let shipment = prepare_image_shipment(
            &self.active, &family, image, prefix, crate::fresh_uuid(self.ports.entropy.as_ref())?, self.ports.entropy.as_ref(),
            writer.as_ref(), custody.as_ref(), authority.as_ref(),
        ).await?;
        shipment.publish(&self.active, authority.as_ref()).await
    }
}

#[async_trait]
impl CertifyPark for HeldImages {
    async fn certify(&self, image: ParkImage<'_>) -> Result<()> {
        let root = root_digest(&ColdRoot::Root(image.root.clone()).encode()?);
        let segment = image.segment.0;
        let capture = self.ports.source.capture_park(image, &self.ports.keeper).await?;
        let park = ParkBinding {
            database: capture.image.bucket.database,
            segment,
            through: capture.image.through().0,
            root,
        };
        let cut = self.publish(capture, &self.park_prefix).await?;
        self.ports.journal.record_parked(&self.cell, &park, cut).await
    }
}

pub struct ShipperPorts {
    pub monotonic: Arc<dyn logkeeper_effects::Monotonic>,
    pub barriers: Arc<dyn BarrierReservation>,
    pub journal: Arc<dyn CoverageJournal>,
    pub publications: Arc<dyn PublicationJournal>,
    pub holders: Arc<dyn ImageHolders>,
    /// The committed head of each family, which an image that is kept still has to name.
    pub families: Arc<dyn FamilyWitnessRead>,
    /// Reads each returned certificate back from both regions.
    pub custody: Arc<dyn RecoveryCustody>,
    pub authority: Arc<dyn RecoveryAuthority>,
}

/// Active Object on the Cell's designated recovery node: owns the shipping cadence of one source Cell.
pub struct ImageShipper {
    active: Arc<RecoveryActivation>,
    cell: String,
    period: Duration,
    ports: ShipperPorts,
    /// The databases that the newest point does not name, as the last pass that published nothing found them.
    unlisted: parking_lot::Mutex<BTreeSet<Uuid>>,
}

impl ImageShipper {
    pub fn new(active: Arc<RecoveryActivation>, cell: String, period: Duration, ports: ShipperPorts) -> Result<Self> {
        if !ship_step::shipper_configured(cell.is_empty(), period.is_zero()) {
            return Err(fault("The recovery image shipper needs a Cell and a positive period"));
        }
        Ok(Self { active, cell, period, ports, unlisted: Default::default() })
    }

    /// A shipping pass and its fallback coverage report each have one period on the shipper's clock.
    async fn timeout<T: Send>(&self, work: impl Future<Output = T> + Send) -> Option<T> {
        logkeeper_effects::within(self.ports.monotonic.as_ref(), self.period, work).await
    }

    pub async fn run(self, cancel: CancellationToken) {
        let this = &self;
        run_job(Ticked::new(this.period, || async move {
            // The rest of the period confirms and publishes what arrived.
            let pass = this.ship_once(this.period * 3 / 4);
            match this.timeout(pass).await {
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    tracing::warn!(
                        cell = %this.cell, code = %error.code.name,
                        "recovery image pass did not publish, so the newest certified cut of every database of the cell stays as it is"
                    );
                    this.tell_unpublished().await;
                }
                None => {
                    tracing::warn!(cell = %this.cell, "recovery image pass exceeded its period");
                    this.tell_unpublished().await;
                }
            }
        }), cancel.cancelled()).await;
    }

    /// One pass over the Cell. A database without a commit since its newest certificate keeps its image. Each other barrier database ships on the node holding its writer seat, all at once. One that refuses,
    /// or gives no confirmed cut `within` the start of the pass, keeps the cut it had, and the log names it. A pass that
    /// certified no database publishes nothing.
    pub async fn ship_once(&self, within: Duration) -> Result<CellCertificate> {
        let clock = self.ports.monotonic.as_ref();
        let until = clock.now().saturating_add(within);
        let ShipperPorts { barriers, journal, publications, .. } = &self.ports;
        let barrier_id = barriers.reserve(&self.cell).await?;
        let barrier = self.reserved_barrier(barrier_id).await?;
        let barrier = &barrier;
        let newest = journal.newest(&self.cell).await?;
        let newest = newest.as_ref();
        let answers = futures::future::join_all(barrier.databases.iter().map(|at| async move {
            let confirmed = tokio::select! {
                biased;
                _ = clock.sleep_until(until) => Err(unanswered()),
                answer = self.certify(barrier, at, newest) => answer,
            };
            if let Err(error) = &confirmed {
                tracing::warn!(
                    cell = %self.cell, database = %at.database, code = %error.code.name,
                    "a database gets no new recovery image in this pass and keeps the one it had"
                );
            }
            confirmed
        })).await;
        let shipped = certified(answers)?;
        let certificate = publish_cell_cut(&self.active, &self.cell, barrier_id, shipped, journal.as_ref()).await?;
        let recorded = record_publications(publications.as_ref(), &certificate).await;
        self.tell_uncovered(&certificate.manifest, newest).await;
        recorded?;
        Ok(certificate)
    }

    async fn reserved_barrier(&self, barrier_id: NonZeroU64) -> Result<CellBarrier> {
        let barrier = self.ports.journal.barrier(&self.cell, barrier_id).await?;
        if !ship_step::is_reserved(barrier.cell == self.cell, barrier.barrier.get(), barrier_id.get()) {
            return Err(fault("The witness returned another Cell barrier"));
        }
        Ok(barrier)
    }

    /// Tells of every database that a loss of the region would not bring back, after a pass that published `point` over
    /// `before`. A node shows the coverage of the databases it writes, so this is the only word on one that is parked or has no
    /// route.
    async fn tell_uncovered(&self, point: &CellManifest, before: Option<&CellManifest>) {
        for cut in point.certified_here() {
            self.tell(cut.bucket.database, Image::Certified { open_erase: cut.open_erase.is_some() });
        }
        let kept: Vec<_> = point.databases.iter().filter(|cut| point.behind.contains_key(&cut.bucket.database)).cloned().collect();
        self.tell_kept(&kept).await;
        let unlisted = std::mem::take(&mut *self.unlisted.lock());
        for (database, _) in point.behind.iter().filter(|(_, kept)| kept.is_none()) {
            let again = ship_step::missed_again(
                unlisted.contains(database), before.is_some_and(|before| before.names(*database)),
                before.and_then(|before| before.census_of(*database)).is_some(),
            );
            self.tell(*database, Image::Missing { again });
        }
    }

    /// The same after a pass that published nothing: every database has the image it had at the newest point, or none again. A
    /// database that was born after that point is in no manifest, so the birth records say which ones there are.
    async fn tell_unpublished(&self) {
        let told = self.timeout(self.report_unpublished()).await;
        if !matches!(told, Some(Ok(()))) {
            tracing::warn!(cell = %self.cell, "it is not known which databases of the cell a loss of the region would bring back");
        }
    }

    async fn report_unpublished(&self) -> Result<()> {
        let Some(point) = self.ports.journal.newest(&self.cell).await? else {
            tracing::error!(
                target: "rtdb::incident", cell = %self.cell,
                "The cell has no recovery point, so a loss of the region brings back none of its databases"
            );
            return Ok(());
        };
        self.tell_kept(&point.databases).await;
        for (database, _) in point.behind.iter().filter(|(_, kept)| kept.is_none()) {
            self.tell(*database, Image::Missing { again: true });
        }
        let known = point.databases.iter().map(|cut| cut.bucket.database).chain(point.behind.keys().copied()).collect();
        let unlisted = self.ports.barriers.unlisted(&self.cell, &known).await?;
        let before = std::mem::replace(&mut *self.unlisted.lock(), unlisted.clone());
        for database in unlisted {
            self.tell(database, Image::Missing { again: before.contains(&database) });
        }
        Ok(())
    }

    async fn tell_kept(&self, cuts: &[DatabaseCut]) {
        if cuts.is_empty() { return; }
        let accepted = match self.ports.barriers.accepted(&self.cell, cuts).await {
            Ok(accepted) => Some(accepted),
            Err(error) => {
                tracing::warn!(cell = %self.cell, code = %error.code.name, "it is not known which kept recovery images an import would accept");
                None
            }
        };
        for cut in cuts {
            let database = cut.bucket.database;
            self.tell(database, Image::Kept { accepted: accepted.as_ref().map(|accepted| accepted.contains(&database)) });
        }
    }

    fn tell(&self, database: Uuid, image: Image) {
        match tell(image) {
            Tell::Nothing => {}
            Tell::Late => tracing::warn!(
                cell = %self.cell, %database, ?image, "the newest recovery pass did not make a database importable at a new cut"
            ),
            Tell::Incident => tracing::error!(
                target: "rtdb::incident", cell = %self.cell, %database, ?image,
                "No import accepts a recovery image of this database, so a loss of the region brings nothing of it back"
            ),
        }
    }

    /// The cut of `at` that this pass certifies: the one of the `newest` point if it still serves, else one from the holder.
    async fn certify(
        &self, barrier: &CellBarrier, at: &BarrierDatabase, newest: Option<&CellManifest>,
    ) -> Result<ShippedDatabaseCut> {
        let ShipperPorts { holders, families, custody, authority, .. } = &self.ports;
        let standing = newest.and_then(|point| point.holding(at)).filter(|_| !barrier.parked.contains_key(&at.database));
        if let Some(cut) = standing {
            match confirm_unchanged_cut(
                &self.active, cut.clone(), barrier.bucket_time(at), families.as_ref(), custody.as_ref(), authority.as_ref(),
            ).await {
                Ok(Some(cut)) => return Ok(cut),
                Ok(None) => {}
                Err(error) => tracing::warn!(
                    cell = %self.cell, database = %at.database, code = %error.code.name,
                    "the newest recovery image of a database does not confirm, so this pass makes another one"
                ),
            }
        }
        let cut = select_shipment(holders.as_ref(), barrier, at).await?;
        confirm_shipped_cut(&self.active, cut, custody.as_ref(), authority.as_ref()).await
    }
}

/// The cuts that a pass can publish. A pass whose every database refused fails with the first refusal.
fn certified<T>(answers: Vec<Result<T>>) -> Result<Vec<T>> {
    let mut refused = None;
    let mut confirmed = Vec::with_capacity(answers.len());
    for answer in answers {
        match answer {
            Ok(cut) => confirmed.push(cut),
            Err(error) => { refused.get_or_insert(error); }
        }
    }
    match refused.filter(|_| ship_step::pass_failed(confirmed.len(), true)) {
        Some(refused) => Err(refused),
        None => Ok(confirmed),
    }
}

fn unanswered() -> Anomaly {
    Anomaly::from_code(
        public::UNCERTIFIED_COVERAGE.code(), "No confirmed recovery image came in the time of this pass",
    )
}

/// Only a member of the designated recovery node's pool asks a node to ship.
fn admits_coordinator(cell: &str, coordinator: &Pool, peer: &Certified) -> bool {
    ship_step::may_ask(peer.role == PoolRole::Member, peer.scope.cell.as_str() == cell, peer.scope.pool() == coordinator.as_str())
}

/// The shipment's database cut, exactly as its witnessed barrier of this Cell froze it.
fn held_cut(cell: &str, shipment: &HeldShipment, barrier: &CellBarrier) -> Result<BarrierDatabase> {
    let at = shipment.at();
    if !ship_step::is_frozen(
        shipment.cell == cell, barrier.cell == cell, barrier.barrier.get(), shipment.barrier.get(),
        barrier.databases.contains(&at), barrier.parked.contains_key(&at.database),
    ) {
        return Err(fault("A held shipment names no database cut of its witnessed barrier"));
    }
    Ok(at)
}

async fn select_shipment(holders: &dyn ImageHolders, barrier: &CellBarrier, at: &BarrierDatabase) -> Result<DatabaseCut> {
    let cut = match barrier.parked.get(&at.database) {
        Some(cut) => cut.clone(),
        None => holders.ship(&HeldShipment::new(&barrier.cell, barrier.barrier, at)).await?,
    };
    check_returned(barrier, at, &cut)?;
    Ok(cut)
}

/// A holder's answer is its barrier database's exact cut, under the barrier's prefix.
fn check_returned(barrier: &CellBarrier, at: &BarrierDatabase, cut: &DatabaseCut) -> Result<()> {
    if !barrier.admits_database(at, cut) {
        return Err(fault("A holder shipped another cut than its barrier database"));
    }
    Ok(())
}

/// A cut published within two periods of its capture must still lie in a live bucket: `2 · period < window − width`.
async fn check_cadence(period: Duration, authority: &dyn RecoveryAuthority, image: &ImageCapture) -> Result<()> {
    let live = authority.eligible_bucket(&image.bucket).await?;
    let (width, lives) = (live.window().width_micros.get(), live.window().window_micros.get());
    drop(live);
    if !image_outlives(period_micros(period.as_nanos()), width, lives) {
        return Err(fault("The recovery image period cannot keep this bucket class covered"));
    }
    Ok(())
}

/// After the Cell manifest commits, each cut that this pass certified becomes its family's newest publication for its writer
/// generation. An exact retry of a pass re-records the same cut; a failed record leaves the manifest published and the
/// next pass records a newer cut. One failed record does not keep the others from being made.
async fn record_publications(publications: &dyn PublicationJournal, certificate: &CellCertificate) -> Result<()> {
    let mut outcome = Ok(());
    for cut in certificate.manifest.certified_here() {
        let recorded = async {
            let family = FamilyAddress { domain: StorageDomain::new(cut.bucket.domain.as_str())?, founder: cut.bucket.founder };
            publications.record(&family, cut).await
        }.await;
        outcome = outcome.and(recorded.map(drop));
    }
    outcome
}

/// The capture must reach exactly the barrier's database, writer and cut.
fn check_capture(at: &BarrierDatabase, image: &ImageCapture) -> Result<()> {
    let (through, through_time) = image.through();
    let reached = ship_step::reaches_cut(
        (image.writer_epoch.get(), through, through_time.0), (at.writer_epoch.get(), at.position, at.recorded_time.0),
    );
    let whole = ship_step::is_of_database(
        image.bucket.database == at.database, image.base.database == at.database,
        image.suffix.iter().any(|extent| extent.database != at.database),
    );
    if !reached || !whole {
        return Err(fault("The captured recovery image disagrees with its barrier cut"));
    }
    Ok(())
}

fn fault(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_keys::errors::KEY_HOME_FAULT, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use rtdb_recovery_proof::{Bucket, Generation, IssuerMark, RegionalKey};
    use rtdb_value::timestamp::Timestamp;

    #[derive(Default)]
    struct Recorded(Mutex<Vec<(FamilyAddress, Uuid, u64)>>);

    #[async_trait]
    impl PublicationJournal for Recorded {
        async fn record(&self, family: &FamilyAddress, cut: &DatabaseCut) -> Result<NonZeroU64> {
            self.0.lock().push((family.clone(), cut.bucket.database, cut.covered_position));
            Ok(NonZeroU64::MIN)
        }
    }

    fn cut(database: u128, founder: u128) -> DatabaseCut {
        let database = Uuid::from_u128(database);
        let generation = |number| Generation { database, number };
        DatabaseCut {
            open_erase: None,
            held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
            bucket: Bucket {
                domain: "domain".into(),
                database,
                founder: Uuid::from_u128(founder),
                class: "standard".into(),
                epoch: NonZeroU64::MIN,
                start: Timestamp(1),
                expires_at: Timestamp(100),
                regional_keys: [
                    RegionalKey { region: "a".into(), generation: generation(1) },
                    RegionalKey { region: "b".into(), generation: generation(2) },
                ],
                escrow: generation(3),
            },
            writer_epoch: NonZeroU64::MIN,
            covered_position: 7,
            covered_version: 7,
            covered_time: Timestamp(5),
            bucket_time: Timestamp(5),
            certificate_locator: format!("recovery/source/{:020}/{database}/certificate", 1),
            certificate_digest: [1; 32],
        }
    }

    #[tokio::test]
    async fn every_manifest_database_including_the_cell_pool_catalog_root_is_recorded_under_its_own_family() {
        let installation = cut(1, 11);
        let catalog_root = cut(2, 2);
        let certificate = CellCertificate {
            manifest: CellManifest {
                cell: "source".into(),
                source_region: "a".into(),
                partner_region: "b".into(),
                prefix: "recovery/source".into(),
                barrier: NonZeroU64::MIN,
                census: Timestamp(5),
                databases: vec![installation.clone(), catalog_root.clone()],
                behind: Default::default(),
            },
            before: IssuerMark { issuer: Uuid::from_u128(9), position: 0, chain: [0; 32] },
            successors: Vec::new(),
        };
        let recorded = Recorded::default();
        record_publications(&recorded, &certificate).await.unwrap();
        let domain = StorageDomain::new("domain").unwrap();
        assert_eq!(*recorded.0.lock(), vec![
            (FamilyAddress { domain: domain.clone(), founder: Uuid::from_u128(11) }, installation.bucket.database, 7),
            (FamilyAddress { domain, founder: Uuid::from_u128(2) }, catalog_root.bucket.database, 7),
        ]);
    }

    fn barrier(databases: Vec<BarrierDatabase>) -> CellBarrier {
        CellBarrier {
            cell: "source".into(), source_region: "a".into(), partner_region: "b".into(),
            prefix: "recovery/source".into(), barrier: NonZeroU64::MIN, census: Timestamp(5), databases, parked: Default::default(), unread: Default::default(),
        }
    }

    fn member(pool: &str, role: PoolRole) -> Certified {
        Certified {
            placement: None,
            node: rtdb_domain::names::NodeId::new(Uuid::from_u128(1)).unwrap(),
            scope: rtdb_identity::PoolAddress::new("source", pool).unwrap(),
            role,
            not_after: std::time::SystemTime::UNIX_EPOCH,
            key: [0; 32],
        }
    }

    #[test]
    fn a_pass_publishes_what_it_certified_and_fails_only_when_that_is_nothing() {
        assert_eq!(certified(vec![Ok(1), Err(unanswered()), Ok(3)]).unwrap(), [1, 3]);
        assert!(certified::<u8>(Vec::new()).unwrap().is_empty(), "a Cell without a database");
        assert!(certified::<u8>(vec![Err(fault("first")), Err(unanswered())]).unwrap_err().to_string().contains("first"));
    }

    #[test]
    fn only_the_designated_pools_member_asks_a_node_to_ship() {
        let coordinator = Pool::new("recovery");
        assert!(admits_coordinator("source", &coordinator, &member("recovery", PoolRole::Member)));
        assert!(!admits_coordinator("source", &coordinator, &member("app", PoolRole::Member)));
        assert!(!admits_coordinator("other", &coordinator, &member("recovery", PoolRole::Member)));
        assert!(!admits_coordinator("source", &coordinator, &member("recovery", PoolRole::Follower)));
    }

    #[test]
    fn a_held_shipment_names_exactly_one_cut_of_its_witnessed_barrier() {
        let shipped = BarrierDatabase::from(&cut(1, 11));
        let frozen = barrier(vec![shipped.clone()]);
        let request = HeldShipment::new("source", NonZeroU64::MIN, &shipped);
        assert_eq!(held_cut("source", &request, &frozen).unwrap(), shipped);
        for refused in [
            HeldShipment { cell: "other".into(), ..request.clone() },
            HeldShipment { barrier: NonZeroU64::new(2).unwrap(), ..request.clone() },
            HeldShipment { position: 8, ..request.clone() },
            HeldShipment { writer_epoch: NonZeroU64::new(2).unwrap(), ..request.clone() },
            HeldShipment { recorded_time: Timestamp(6), ..request.clone() },
            HeldShipment { database: Uuid::from_u128(5), ..request.clone() },
        ] {
            assert!(held_cut("source", &refused, &frozen).is_err(), "{refused:?}");
        }
        assert!(held_cut("other", &HeldShipment { cell: "other".into(), ..request }, &frozen).is_err());
    }

    #[test]
    fn the_coordinator_admits_only_its_barrier_databases_exact_cut_under_the_barrier_prefix() {
        let expected = cut(1, 11);
        let at = BarrierDatabase::from(&expected);
        let barrier = barrier(vec![at.clone()]);
        assert!(check_returned(&barrier, &at, &expected).is_ok());
        for answer in [
            DatabaseCut { covered_position: 8, ..expected.clone() },
            DatabaseCut { covered_time: Timestamp(6), ..expected.clone() },
            DatabaseCut { writer_epoch: NonZeroU64::new(2).unwrap(), ..expected.clone() },
            DatabaseCut { certificate_locator: "recovery/source/10/certificate".into(), ..expected.clone() },
            cut(2, 11),
        ] {
            assert!(check_returned(&barrier, &at, &answer).is_err());
        }
    }
    #[tokio::test]
    async fn a_parked_database_supplies_its_witnessed_certificate_without_a_holder() {
        struct NoHolder;

        #[async_trait]
        impl ImageHolders for NoHolder {
            async fn ship(&self, _: &HeldShipment) -> Result<DatabaseCut> { panic!("parked database has no holder") }
            async fn refresh_park(&self, _: Db, _: u64) -> Result<()> { panic!("the census already chose the park") }
        }

        let mut parked = cut(1, 11);
        parked.certificate_locator = "recovery/source/park/one/certificate".into();
        let at = BarrierDatabase::from(&parked);
        let mut frozen = barrier(vec![at.clone()]);
        frozen.parked.insert(at.database, parked.clone());
        assert_eq!(select_shipment(&NoHolder, &frozen, &at).await.unwrap(), parked);
        assert!(held_cut("source", &HeldShipment::new("source", frozen.barrier, &at), &frozen).is_err());
        assert!(check_returned(&frozen, &at, &DatabaseCut { certificate_digest: [9; 32], ..parked }).is_err());
    }

}
