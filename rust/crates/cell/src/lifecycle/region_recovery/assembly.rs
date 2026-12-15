//! The source Cell's whole recovery assembly: the image shipper and the bucket lifecycle over one witness, one
//! authority and one regional custody, constructed only behind an open `RecoveryActivation`.

use std::{sync::Arc, time::Duration};

use rtdb_cell_records::records::ControlRecords;
use rtdb_keys::{
    StorageDomain,
    family_head::recovery::{
        RecoveryActivation, RecoveryAuthority, RecoveryCustody,
        buckets::{BucketGenerations, BucketSchedule},
        family_state::FamilyHeads,
        witness::{RecoveryWitness, authority::WriterTenures},
    },
};
use rtdb_log::database_scope::PoolLog;
use rtdb_store::register::Cell;
use rtdb_value::error::Result;
use tokio_util::sync::CancellationToken;

use super::{
    barrier::{BarrierPlacement, WitnessBarriers},
    buckets::RecoveryBuckets,
    shipping::{ImageShipper, ShipperPorts},
    source::{WitnessCaptureBinding, WriterImageSource},
};
use crate::databases::WriterDatabases;

/// What the deployment opens for a source Cell's recovery.
pub struct SourceRecoveryPorts {
    pub active: Arc<RecoveryActivation>,
    pub witness: Arc<RecoveryWitness>,
    pub authority: Arc<dyn RecoveryAuthority>,
    pub custody: Arc<dyn RecoveryCustody>,
    pub heads: Arc<FamilyHeads>,
    pub generations: Arc<BucketGenerations>,
    pub tenures: Arc<dyn WriterTenures>,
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
    /// Assemble over the node's own Cell, pool log, databases and Control records.
    pub fn assemble(
        ports: SourceRecoveryPorts, cell: Cell, logs: PoolLog, databases: Arc<dyn WriterDatabases>, records: ControlRecords,
    ) -> Result<Self> {
        let SourceRecoveryPorts {
            active, witness, authority, custody, heads, generations, tenures, domain, schedule, class, placement,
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
