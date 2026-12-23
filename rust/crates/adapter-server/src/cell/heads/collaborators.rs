use rtdb_cell::head_access::{FootprintInventory, ForkFilterReader, SealedChangesReader};
use rtdb_cell_membership::pool_envelope::PoolEnvelopeSource;
use rtdb_cell_records::seal_history::SealHistory;

use super::route::PoolWatch;

/// The serving ports installed before the node publishes its heads route.
/// A listener supplies the ports supported by its node role.
#[derive(Default)]
pub struct CellHeadsCollaborators {
    pub pool_watch: Option<PoolWatch>,
    pub seal_history: Option<SealHistory>,
    pub fork_filter_reader: Option<ForkFilterReader>,
    pub sealed_changes_reader: Option<SealedChangesReader>,
    pub footprint_inventory: Option<FootprintInventory>,
    pub pool_envelope: Option<PoolEnvelopeSource>,
    /// Where a head that contradicts the record of an end is reported. A node without it signs no end.
    pub incidents: Option<std::sync::Arc<dyn rtdb_observe::IncidentSink>>,
    /// The operator roots that this process's configuration names as census clients. A chain under one of them reads the
    /// footprint, the census and the floors of a database that does not name the caller in its audience.
    pub census_client_roots: std::collections::BTreeSet<rtdb_domain::names::RootId>,
}
