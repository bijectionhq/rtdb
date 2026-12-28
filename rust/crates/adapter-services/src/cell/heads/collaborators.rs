use rtdb_cell::head_access::SealedChangesReader;
use rtdb_writer::DatabaseOpener;
use rtdb_cell::seal_history::StoredSealHistory;

use super::route::PoolWatch;

/// The serving ports installed before the node publishes its heads route.
/// A listener supplies the ports supported by its node role.
#[derive(Default)]
pub struct CellHeadsCollaborators {
    pub pool_watch: Option<PoolWatch>,
    pub seal_history: Option<StoredSealHistory>,
    pub sealed_changes_reader: Option<SealedChangesReader>,
    pub database_opener: Option<DatabaseOpener>,
    /// Where a head that contradicts the record of an end is reported. A node without it signs no end.
    pub incidents: Option<std::sync::Arc<dyn rtdb_observe::IncidentSink>>,
}
