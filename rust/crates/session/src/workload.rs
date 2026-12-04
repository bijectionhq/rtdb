use async_trait::async_trait;
use rtdb_tx::transact::{Receipt, workload};
use rtdb_types::{Result, Timestamp};
use tokio_util::sync::CancellationToken;

use crate::{QueryView, WorkloadFeed, WorkloadReadCut, cut::QuerySource};

/// A managed workload's verbs: its writer's requests, its read root's queries and changes, and funded appointments.
#[async_trait]
pub trait Workload: WorkloadFeed {
    async fn managed_workload(&self, request: workload::Request, cancellation: &CancellationToken) -> Result<workload::Reply>;

    async fn query_workload_root(
        &self, source: QuerySource, cut: WorkloadReadCut, now: Timestamp, cancellation: &CancellationToken,
    ) -> Result<QueryView>;

    async fn managed_appointment_ready(&self, appointment: &workload::ManagedAppointment) -> Result<bool>;

    async fn managed_appointment_status(
        &self, appointment: &workload::ManagedAppointment, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<Receipt>;
}
