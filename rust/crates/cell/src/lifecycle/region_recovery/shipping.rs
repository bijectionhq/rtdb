//! The source Cell's recovery image shipper: the production caller of `prepare_shipment`.
//!
//! Every pass reserves a witness barrier, captures each database at exactly its barrier cut, seals the certified image
//! into the recovery region's bucket, signs its certificate once every object reads back from both regions, and
//! publishes the whole-Cell manifest only when every database of the barrier shipped, then records each database's
//! newest certificate publication for its family and writer generation.
//! The cadence law keeps coverage live: a pass starts every `period` and is abandoned after `period`, so the newest
//! published cut is never older than two periods, and each certified bucket must outlive that by its own width.

use std::{num::NonZeroU64, sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_crypto::Signer;
use rtdb_keys::{
    StorageDomain,
    family_head::{
        FamilyAddress, FamilyHead,
        recovery::{
            RecoveryActivation, RecoveryAuthority, RecoveryCustody,
            cell::{BarrierDatabase, CellCertificate, CoverageJournal, DatabaseCut, publish_cell_cut},
            image::{ImageCapture, prepare_image_shipment},
            witness::RecoveryWitness,
        },
    },
};
use rtdb_value::error::{Anomaly, Result};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Reserves the next consistent-cut barrier of the Cell witness.
#[async_trait]
pub trait BarrierReservation: Send + Sync {
    /// The witness freezes the complete database census and its dependency-closed cut vector at the returned barrier.
    async fn reserve(&self, cell: &str) -> Result<NonZeroU64>;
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

/// The serving writer's plaintext capture of one database.
#[async_trait]
pub trait ImageSource: Send + Sync {
    /// Capture the catalog closure and committed suffix through exactly the barrier's position, under the writer
    /// tenure that holds it, against the live bucket generation covering the barrier's recorded time.
    async fn capture(&self, cell: &str, at: &BarrierDatabase) -> Result<SourceCapture>;
}

pub struct SourceCapture {
    pub family: Arc<FamilyHead>,
    pub writer: Arc<dyn Signer>,
    pub image: ImageCapture,
}

pub struct ShipperPorts {
    pub barriers: Arc<dyn BarrierReservation>,
    pub journal: Arc<dyn CoverageJournal>,
    pub publications: Arc<dyn PublicationJournal>,
    pub source: Arc<dyn ImageSource>,
    pub custody: Arc<dyn RecoveryCustody>,
    pub authority: Arc<dyn RecoveryAuthority>,
}

/// Active Object: owns the shipping cadence of one source Cell.
pub struct ImageShipper {
    active: Arc<RecoveryActivation>,
    cell: String,
    period: Duration,
    ports: ShipperPorts,
}

impl ImageShipper {
    pub fn new(active: Arc<RecoveryActivation>, cell: String, period: Duration, ports: ShipperPorts) -> Result<Self> {
        if cell.is_empty() || period.is_zero() {
            return Err(fault("The recovery image shipper needs a Cell and a positive period"));
        }
        Ok(Self { active, cell, period, ports })
    }

    pub async fn run(self, cancel: CancellationToken) {
        let mut ticks = tokio::time::interval(self.period);
        ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                _ = ticks.tick() => {}
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                pass = tokio::time::timeout(self.period, self.ship_once()) => match pass {
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => tracing::warn!(cell = %self.cell, %error, "recovery image pass did not publish"),
                    Err(_) => tracing::warn!(cell = %self.cell, "recovery image pass exceeded its period"),
                },
            }
        }
    }

    /// One whole-Cell pass. Any refusal leaves the previous coverage selected.
    pub async fn ship_once(&self) -> Result<CellCertificate> {
        let ShipperPorts { barriers, journal, publications, source, custody, authority } = &self.ports;
        let barrier_id = barriers.reserve(&self.cell).await?;
        let barrier = journal.barrier(&self.cell, barrier_id).await?;
        if barrier.cell != self.cell || barrier.barrier != barrier_id {
            return Err(fault("The witness returned another Cell barrier"));
        }
        let mut shipped = Vec::with_capacity(barrier.databases.len());
        for at in &barrier.databases {
            let SourceCapture { family, writer, image } = source.capture(&self.cell, at).await?;
            check_capture(at, &image)?;
            self.check_cadence(authority.as_ref(), &image).await?;
            let shipment = prepare_image_shipment(
                &self.active, &family, image, &barrier.prefix, Uuid::new_v4(), writer.as_ref(), custody.as_ref(),
                authority.as_ref(),
            ).await?;
            shipped.push(shipment.publish(&self.active, custody.as_ref(), authority.as_ref()).await?);
        }
        let certificate = publish_cell_cut(&self.active, &self.cell, barrier_id, shipped, journal.as_ref()).await?;
        record_publications(publications.as_ref(), &certificate).await?;
        Ok(certificate)
    }

    /// A cut published within two periods of its capture must still lie in a live bucket: `2 · period < window − width`.
    async fn check_cadence(&self, authority: &dyn RecoveryAuthority, image: &ImageCapture) -> Result<()> {
        let live = authority.eligible_bucket(&image.bucket).await?;
        let lifetime = live.window.window_micros.get().saturating_sub(live.window.width_micros.get());
        drop(live);
        let horizon = u64::try_from(self.period.as_micros().saturating_mul(2)).unwrap_or(u64::MAX);
        if horizon >= lifetime {
            return Err(fault("The recovery image period cannot keep this bucket class covered"));
        }
        Ok(())
    }
}

/// After the Cell manifest commits, each database's cut becomes its family's newest publication for its writer
/// generation. An exact retry of a pass re-records the same cut; a failed record leaves the manifest published and the
/// next pass records a newer cut.
async fn record_publications(publications: &dyn PublicationJournal, certificate: &CellCertificate) -> Result<()> {
    for cut in &certificate.manifest.databases {
        let family = FamilyAddress { domain: StorageDomain::new(cut.bucket.domain.as_str())?, founder: cut.bucket.founder };
        publications.record(&family, cut).await?;
    }
    Ok(())
}

/// The capture must reach exactly the barrier's database, writer and cut.
fn check_capture(at: &BarrierDatabase, image: &ImageCapture) -> Result<()> {
    let (through, through_time) = image.through();
    if image.bucket.database != at.database
        || image.base.database != at.database
        || image.writer_epoch != at.writer_epoch
        || through != at.position
        || through_time != at.recorded_time
        || image.suffix.iter().any(|extent| extent.database != at.database)
    {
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
    use rtdb_keys::family_head::recovery::{Bucket, Generation, IssuerMark, RegionalKey, cell::CellManifest};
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
            certificate_locator: format!("recovery/source/1/{database}/certificate"),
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
                prefix: "recovery/source/1".into(),
                barrier: NonZeroU64::MIN,
                databases: vec![installation.clone(), catalog_root.clone()],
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
}
