//! The series that this process reports of the crates that it assembles, over the registry of `rtdb-telemetry`.

use rtdb_identity::NodeIdentity;
use rtdb_telemetry::metric_export::{Process, Role};

mod awaited_births;
pub(crate) use awaited_births::register_awaited_births;
mod due_failures;
pub(crate) use due_failures::register_due_failures;
mod keeper_premises;
pub(crate) use keeper_premises::{register_destroyed_store_answers, register_wall_gap};
mod key_home;
pub(crate) use key_home::register_key_homes;
mod pending_retirements;
pub(crate) use pending_retirements::register_pending_retirements;
mod root_sizes;
pub(crate) use root_sizes::register_root_sizes;
mod row_dues;
pub(crate) use row_dues::register_row_dues;
mod unexplained;
pub(crate) use unexplained::unexplained_changes;
mod untaken_jobs;
pub(crate) use untaken_jobs::register_untaken_jobs;
mod writer_key;
pub(crate) use writer_key::register_writer_key;

/// The names under which the process of `identity` exports.
pub(crate) fn process(role: Role, identity: &NodeIdentity) -> Process {
    let scope = identity.scope();
    Process { instance: identity.node().to_string(), role, cell: scope.cell.to_string(), pool: scope.pool().to_owned() }
}
