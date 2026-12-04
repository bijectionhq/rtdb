use rtdb_tx::transact::workload;
use rtdb_types::Result;

use super::DatabaseHandle;
use crate::managed_workload::{ManagedAppointment, Reply, Request};
use crate::transaction::{OrderedReceipt, native_receipt};

impl DatabaseHandle {
    pub async fn workload(&self, request: Request) -> Result<Reply> {
        request.require_live_family()?;
        Ok(match self.writes.workload(request.0).await? {
            workload::Reply::Receipt(receipt) => Reply::Receipt(native_receipt(receipt.into())),
            workload::Reply::Placement(placement) => Reply::Placement(placement),
            workload::Reply::Predecessor(predecessor) => Reply::Predecessor(predecessor),
            workload::Reply::ReadCut(cut) => Reply::ReadCut(cut),
        })
    }

    pub async fn managed_appointment_ready(&self, appointment: &ManagedAppointment) -> Result<bool> {
        self.database.lock().await.writes().managed_appointment_ready(&appointment.0).await
    }

    pub async fn managed_appointment_status(&self, appointment: &ManagedAppointment, key: &[u8]) -> Result<OrderedReceipt> {
        self.database.lock().await.writes().managed_appointment_status(&appointment.0, key).await.map(Into::into)
    }
}
