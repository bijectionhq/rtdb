//! The recovery assemblies of a source Cell's nodes, constructed only behind an open `RecoveryActivation`.
//!
//! Every serving node ships the databases whose writer seat it holds ([`HeldImages`]), since only that seat's writer
//! tenure may sign their certificates.
//! The Cell's one designated recovery node (the one node of the pool `recoveryShipping.pool` names) coordinates the
//! passes and owns the recovery buckets ([`SourceRecovery`]), and, in a partner Cell, is the import plane its Control
//! dials ([`super::partner`]).

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "assembly_step.rs"]
mod assembly_step;

use rtdb_domain::time::TimeOracle;
use std::{sync::Arc, time::Duration};

use rtdb_cell_registers::records::ControlRecords;
use rtdb_domain::{names::CellName, write_fence::CellWriteFence};
use rtdb_unit_store::birth_records::StorageKeys;
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_dr_recovery::family_head::recovery::{
    RecoveryActivation, RecoveryAuthority, RecoveryCustody,
    buckets::{BucketGenerations, BucketSchedule}, family_state::FamilyHeads,
    witness::{RecoveryWitness, tenure::PoolTenures},
};
use rtdb_recovery_proof::cell::CellRecoveryRead;
use rtdb_cell_registers::pool_logs::ScopedLog;
use rtdb_store::register::{Cell, Pool};
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{
    RegionalSource,
    barrier::{BarrierPlacement, CellDatabaseLogs, WitnessBarriers},
    history::ReplacementRoot,
    partner::{PartnerRecovery, PartnerRecoveryPorts, ReplacementPlane},
    buckets::RecoveryBuckets,
    shipping::{HeldImagePorts, HeldImages, ImageHolders, ImageShipper, ShipperPorts},
    source::{HeldPoolSigner, ResidentTenures, StatedTenures, WitnessCaptureBinding, WriterImageSource},
};
use crate::{databases::WriterDatabases, residency::Residency};

/// What deploy opens on every node of a Cell that ships recovery images.
pub struct ShippingRecoveryPorts {
    pub source: SourceRecoveryPorts,
    pub role: ShippingRole,
}

/// Whether this node is the Cell's designated recovery node.
pub enum ShippingRole {
    /// Ships only the databases whose writer seat it holds, when the designated node asks.
    Holder,
    /// Also coordinates the passes and owns the recovery buckets; in a partner Cell, also the import plane.
    Designated { partner: Option<PartnerOpeningPorts> },
}

/// What deploy opens for the partner side: the declared-loss source opening over the source Cell's surviving witness
/// replica. The host adds the replacement storage plane, its pool's [`super::root::ImportedRoots`].
pub struct PartnerOpeningPorts {
    pub active: Arc<RecoveryActivation>,
    /// This Cell's region, the partner region of the source Cell.
    pub region: String,
    /// The source Cell's recovery witness replica in this region.
    pub view: Arc<dyn CellRecoveryRead>,
    pub source: Arc<dyn RegionalSource>,
}

impl PartnerOpeningPorts {
    /// Assemble over the node's own Cell, unit store, fork families' key home and replacement storage plane, with the
    /// node's own pool log as the keepers' clock every reader admission is judged on ([`TimeOracle`]). `fence` is the one that
    /// the writers of the node ask.
    pub fn assemble(
        self, cell: CellName, units: Arc<UnitStore>, families: StorageKeys, root: Arc<dyn ReplacementRoot>,
        logs: ScopedLog, fence: Arc<dyn CellWriteFence>,
    ) -> PartnerRecovery {
        let Self { active, region, view, source } = self;
        let clock: Arc<dyn TimeOracle> = logs.log;
        PartnerRecovery::new(PartnerRecoveryPorts {
            active,
            cell: cell.clone(),
            region,
            clock: Arc::clone(&clock),
            view,
            source,
            plane: ReplacementPlane::new(cell, units, families, root, clock),
            fence,
        })
    }
}

/// What the deployment opens for a source Cell's recovery, on each of its serving nodes.
pub struct SourceRecoveryPorts {
    pub active: Arc<RecoveryActivation>,
    pub witness: Arc<RecoveryWitness>,
    pub authority: Arc<dyn RecoveryAuthority>,
    pub custody: Arc<dyn RecoveryCustody>,
    pub heads: Arc<FamilyHeads>,
    pub generations: Arc<BucketGenerations>,
    /// The writer tenures that the Cell's nodes stated, under the keys of its pool signer. They hold no private key.
    pub tenures: Arc<PoolTenures>,
    pub domain: StorageDomain,
    pub schedule: BucketSchedule,
    pub class: String,
    pub placement: BarrierPlacement,
    /// The designated recovery node's pool, the only pool that asks a holder to ship.
    pub designated: Pool,
    pub shipper_period: Duration,
    pub bucket_period: Duration,
}

impl SourceRecoveryPorts {
    /// This node's [`HeldImages`] over its own seats, pool signer, pool log, databases and Control records: it captures
    /// from its own seats' durable state and signs only for the holds of those seats.
    pub fn held_images(
        &self, entropy: Arc<dyn bijection_effects::Entropy>,
        residency: Arc<Residency>, signer: Arc<dyn HeldPoolSigner>, cell: Cell, logs: ScopedLog, databases: Arc<dyn WriterDatabases>,
        records: ControlRecords,
    ) -> Result<HeldImages> {
        let stated = Arc::new(StatedTenures::new(self.tenures.clone(), signer, logs.clone()));
        let resident = Arc::new(ResidentTenures::new(stated.clone(), residency));
        let binding = WitnessCaptureBinding::new(
            self.witness.clone(), self.heads.clone(), resident, databases.clone(), self.domain.clone(), self.class.clone(),
            logs.log.clone(),
        )?;
        let source = WriterImageSource::new(cell.clone(), logs, databases, records, binding);
        let park_prefix = rtdb_recovery_proof::cell::park_prefix(&self.placement.cell_prefix(&cell));
        let periods = assembly_step::periods(self.shipper_period, self.bucket_period);
        let period = assembly_step::holder_period(&periods);
        HeldImages::new(self.active.clone(), cell.as_str().to_owned(), self.designated.clone(), park_prefix, period, HeldImagePorts {
            entropy,
            journal: self.witness.clone(),
            source,
            stated,
            custody: self.custody.clone(),
            authority: self.authority.clone(),
        })
    }
}

/// The two Active Objects of a source Cell's recovery, on its designated recovery node.
pub struct SourceRecovery {
    shipper: ImageShipper,
    buckets: RecoveryBuckets,
}

impl SourceRecovery {
    /// Assemble over the node holders it asks to ship, the Cell's database logs in their routed pools, and the node's
    /// databases and Control records. `own` is the node's own pool log, the keepers' clock of its buckets and barriers
    /// ([`TimeOracle`]).
    pub fn assemble(
        ports: SourceRecoveryPorts, holders: Arc<dyn ImageHolders>, cell: Cell, logs: CellDatabaseLogs,
        databases: Arc<dyn WriterDatabases>, records: ControlRecords, own: ScopedLog,
        monotonic: Arc<dyn bijection_effects::Monotonic>,
    ) -> Result<Self> {
        let SourceRecoveryPorts {
            active, witness, authority, custody, heads: _, generations, tenures: _, domain: _, schedule, class: _,
            placement, designated: _, shipper_period, bucket_period,
        } = ports;
        let clock: Arc<dyn TimeOracle> = own.log;
        let ((lifecycle, coverage), shipping) = assembly_step::source_periods(shipper_period, bucket_period);
        let buckets = RecoveryBuckets::new(
            witness.clone(), cell.clone(), schedule, generations, lifecycle, coverage,
            databases.clone(), records.clone(), clock.clone(), Arc::clone(&monotonic),
        )?;
        let barriers = WitnessBarriers::new(
            witness.clone(), cell.clone(), placement, logs, databases, records, holders.clone(), clock,
        )?;
        let shipper = ImageShipper::new(active, cell.as_str().to_owned(), shipping, ShipperPorts {
            monotonic,
            barriers: Arc::new(barriers),
            journal: witness.clone(),
            publications: witness.clone(),
            holders,
            families: witness,
            custody,
            authority,
        })?;
        Ok(Self { shipper, buckets })
    }

    pub async fn run(self, cancel: CancellationToken) {
        futures::join!(self.buckets.run(cancel.clone()), self.shipper.run(cancel));
    }
}
