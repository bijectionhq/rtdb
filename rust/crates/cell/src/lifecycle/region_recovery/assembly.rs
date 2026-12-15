//! The designated recovery node's assembly, constructed only behind an open `RecoveryActivation`: as a source Cell,
//! the image shipper and the bucket lifecycle over one witness, one authority and one regional custody; as a partner
//! Cell, the import plane its Control dials ([`super::partner`]).
//! Deploy selects exactly one node per Cell (the one whose cloud document names `recoveryShipping`), so one process
//! ships the Cell's images, owns its recovery buckets and bears its replacements.

use std::{sync::Arc, time::Duration};

use rtdb_cell_records::records::ControlRecords;
use rtdb_domain::names::CellName;
use rtdb_effects::WallClock;
use rtdb_lineage::lineage_secrets::KeyHomeLineageSecrets;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_keys::{
    StorageDomain,
    family_head::recovery::{
        RecoveryActivation, RecoveryAuthority, RecoveryCustody,
        cell::CellRecoveryRead,
        buckets::{BucketGenerations, BucketSchedule},
        family_state::FamilyHeads,
        witness::{RecoveryWitness, authority::WriterTenures, tenure::KeeperTenures},
    },
};
use rtdb_log::database_scope::PoolLog;
use rtdb_store::register::Cell;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{
    RegionalSource,
    barrier::{BarrierPlacement, WitnessBarriers},
    history::ReplacementRoot,
    partner::{PartnerRecovery, PartnerRecoveryPorts, ReplacementPlane},
    buckets::RecoveryBuckets,
    shipping::{ImageShipper, ShipperPorts},
    source::{WitnessCaptureBinding, WriterImageSource},
};
use crate::databases::WriterDatabases;

/// What deploy opens on a Cell's one designated recovery node.
pub struct DesignatedRecoveryPorts {
    pub source: SourceRecoveryPorts,
    /// Present when this Cell is the partner of a source Cell.
    pub partner: Option<PartnerOpeningPorts>,
}

/// What deploy opens for the partner side: the declared-loss source opening over the source Cell's surviving witness
/// replica. The host adds the replacement storage plane, its pool's [`super::root::ImportedRoots`].
pub struct PartnerOpeningPorts {
    pub active: Arc<RecoveryActivation>,
    /// This Cell's region, the partner region of the source Cell.
    pub region: String,
    pub clock: Arc<dyn WallClock>,
    /// The source Cell's recovery witness replica in this region.
    pub view: Arc<dyn CellRecoveryRead>,
    pub source: Arc<dyn RegionalSource>,
}

impl PartnerOpeningPorts {
    /// Assemble over the node's own Cell, unit store, fork families' key home and replacement storage plane.
    pub fn assemble(
        self, cell: CellName, units: Arc<UnitStore>, families: KeyHomeLineageSecrets, root: Arc<dyn ReplacementRoot>,
    ) -> PartnerRecovery {
        let Self { active, region, clock, view, source } = self;
        PartnerRecovery::new(PartnerRecoveryPorts {
            active,
            cell: cell.clone(),
            region,
            clock,
            view,
            source,
            plane: ReplacementPlane::new(cell, units, families, root),
        })
    }
}

/// What the deployment opens for a source Cell's recovery.
pub struct SourceRecoveryPorts {
    pub active: Arc<RecoveryActivation>,
    pub witness: Arc<RecoveryWitness>,
    pub authority: Arc<dyn RecoveryAuthority>,
    pub custody: Arc<dyn RecoveryCustody>,
    pub heads: Arc<FamilyHeads>,
    pub generations: Arc<BucketGenerations>,
    /// The reading half of the Cell's writer tenures; the host lends this node's own seats' signers over it.
    pub keeper: Arc<KeeperTenures>,
    pub domain: StorageDomain,
    pub schedule: BucketSchedule,
    pub class: String,
    pub placement: BarrierPlacement,
    pub shipper_period: Duration,
    pub bucket_period: Duration,
}

/// The two Active Objects of a source Cell's recovery.
pub struct SourceRecovery {
    shipper: ImageShipper,
    buckets: RecoveryBuckets,
}

impl SourceRecovery {
    /// Assemble over the node's own writer tenures, Cell, pool log, databases and Control records.
    pub fn assemble(
        ports: SourceRecoveryPorts, tenures: Arc<dyn WriterTenures>, cell: Cell, logs: PoolLog,
        databases: Arc<dyn WriterDatabases>, records: ControlRecords,
    ) -> Result<Self> {
        let SourceRecoveryPorts {
            active, witness, authority, custody, heads, generations, keeper: _, domain, schedule, class, placement,
            shipper_period, bucket_period,
        } = ports;
        let buckets = RecoveryBuckets::new(
            witness.clone(), cell.clone(), schedule, generations, bucket_period, shipper_period, logs.clone(),
            databases.clone(), records.clone(),
        )?;
        let barriers = WitnessBarriers::new(witness.clone(), cell.clone(), placement, logs.clone(), databases.clone(), records.clone())?;
        let binding = WitnessCaptureBinding::new(witness.clone(), heads, tenures, databases.clone(), domain, class)?;
        let source = WriterImageSource::new(cell.clone(), logs, databases, records, Arc::new(binding));
        let shipper = ImageShipper::new(active, cell.as_str().to_owned(), shipper_period, ShipperPorts {
            barriers: Arc::new(barriers),
            journal: witness.clone(),
            publications: witness,
            source: Arc::new(source),
            custody,
            authority,
        })?;
        Ok(Self { shipper, buckets })
    }

    pub async fn run(self, cancel: CancellationToken) {
        tokio::join!(self.buckets.run(cancel.clone()), self.shipper.run(cancel));
    }
}
