use std::sync::Arc;

use async_trait::async_trait;
use rtdb_cell::transaction::OrderedReceipt;
use rtdb_cell::transaction::{native_appointment_status, native_receipt, native_transaction};
use rtdb_tx::transact::workload;
use rtdb_types::{Anomaly, MemoryReservation, Result, Timestamp};
use rtdb_types::transaction_api::{
    NativeReceipt, NativeTxStatus, request,
    workload::{Authority, Evidence, Point, PredecessorEvidence, denied},
};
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
    ) -> Result<OrderedReceipt>;
}

pub struct WorkloadRequest(workload::Request);

pub enum WorkloadReply {
    Receipt(NativeReceipt),
    Placement(Evidence),
    Predecessor(Box<PredecessorEvidence>),
    ReadCut,
}

/// The request authority after comparison with the verified workload grant.
pub struct WorkloadAction(Authority);

impl WorkloadAction {
    pub fn authorize(authority: Authority, granted: &Authority) -> Result<Self> {
        if &authority != granted {
            return Err(denied());
        }
        Ok(Self(authority))
    }

    pub fn request(
        self, point: &Point, namespace: [u8; 32], expires_at: Timestamp, key: Vec<u8>,
        transaction: Option<request::Transact>, digest: [u8; 32], memory: Arc<MemoryReservation>,
    ) -> Result<WorkloadRequest> {
        use workload::Operation;
        let (operation, namespace) = match self.0 {
            Authority::ObservePlacement { fence } if key.is_empty() => (Operation::Observe(fence), namespace),
            Authority::PredecessorEvidence { predecessor } if key.is_empty() => (Operation::Predecessor(predecessor), namespace),
            Authority::AttemptSettlement { original_namespace, family, request_digest, .. } => {
                check_key(&key)?;
                (Operation::Settle { key, family, digest: request_digest }, original_namespace)
            }
            authority if authority.family().is_some() => {
                check_key(&key)?;
                if transaction.as_ref().is_some_and(|request| request.key != key) {
                    return Err(denied());
                }
                let transaction = transaction.map(|request| native_transaction(request, memory));
                (Operation::Submit { key, authority, transaction, digest }, namespace)
            }
            _ => return Err(denied()),
        };
        Ok(WorkloadRequest(workload::Request { point: point.clone(), namespace, expires_at, operation }))
    }
}

fn check_key(key: &[u8]) -> Result<()> {
    if (16..=64).contains(&key.len()) {
        Ok(())
    } else {
        Err(Anomaly::incorrect("rtdb/invalid-request", "Key must contain 16 to 64 bytes"))
    }
}

impl WorkloadRequest {
    pub fn namespace(&self) -> [u8; 32] {
        self.0.namespace
    }

    pub fn receipt_status(
        point: &Point, expires_at: Timestamp, granted: &Authority, key: Vec<u8>,
    ) -> Result<Self> {
        let Authority::ReceiptRecovery { original_namespace, family } = granted else {
            return Err(denied());
        };
        Ok(Self(workload::Request {
            point: point.clone(), namespace: *original_namespace, expires_at,
            operation: workload::Operation::Status { key, family: *family },
        }))
    }
}

/// A funded appointment admitted under the verified assignment and receipt namespace.
pub struct AppointmentAccess(pub(crate) workload::ManagedAppointment);

impl AppointmentAccess {
    pub fn expires_at(&self) -> Timestamp {
        self.0.expires_at()
    }
}

impl dyn Workload + '_ {
    pub async fn execute(&self, request: WorkloadRequest, cancellation: &CancellationToken) -> Result<WorkloadReply> {
        Ok(match self.managed_workload(request.0, cancellation).await? {
            workload::Reply::Receipt(receipt) => WorkloadReply::Receipt(native_receipt(receipt.into())),
            workload::Reply::Placement(placement) => WorkloadReply::Placement(placement),
            workload::Reply::Predecessor(predecessor) => WorkloadReply::Predecessor(predecessor),
            workload::Reply::ReadCut(_) => WorkloadReply::ReadCut,
        })
    }

    pub async fn read_workload_cut(
        &self, point: &Point, namespace: [u8; 32], expires_at: Timestamp, granted: &Authority, cancellation: &CancellationToken,
    ) -> Result<WorkloadReadCut> {
        use workload::Operation;
        let (operation, custody_groups) = match granted {
            Authority::ReadRoot { fence, writer } => (
                Operation::ReadRoot { fence: fence.clone(), writer: writer.clone() }, None,
            ),
            Authority::ReadCustody { fence, writer, groups } => (
                Operation::ReadCustody { fence: fence.clone(), writer: writer.clone(), groups: groups.clone() },
                Some(groups.iter().copied().collect()),
            ),
            _ => return Err(denied()),
        };
        let request = workload::Request { point: point.clone(), namespace, expires_at, operation };
        let workload::Reply::ReadCut(cut) = self.managed_workload(request, cancellation).await? else {
            return Err(denied());
        };
        Ok(WorkloadReadCut { basis: cut.basis, custody_groups })
    }

    pub async fn appointment_ready(&self, appointment: &AppointmentAccess) -> Result<bool> {
        self.managed_appointment_ready(&appointment.0).await
    }

    pub async fn appointment_status(
        &self, appointment: &AppointmentAccess, key: &[u8], cancellation: &CancellationToken,
    ) -> Result<NativeTxStatus> {
        let receipt = self.managed_appointment_status(&appointment.0, key, cancellation).await?;
        Ok(native_appointment_status(receipt, Some(appointment.0.namespace())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_types::transaction_api::workload::Family;

    #[test]
    fn workload_settlement_uses_the_granted_original_namespace() {
        let key = vec![2; 16];
        let grant = Authority::AttemptSettlement {
            original_namespace: [3; 32], family: Family::Write, key: key.clone(), request_digest: [4; 32],
        };
        let other = Authority::ReceiptRecovery { original_namespace: [3; 32], family: Family::Write };
        assert!(WorkloadAction::authorize(grant.clone(), &other).is_err());
        let action = WorkloadAction::authorize(grant.clone(), &grant).unwrap();
        let point = Point::new("public.writer", "assignment".into(), Timestamp(1)).unwrap();
        let memory = rtdb_types::MemoryBudget::new(1024);
        let request = action.request(&point, [5; 32], Timestamp(2), key.clone(), None, [6; 32], memory.reserve(64).unwrap()).unwrap();

        assert_eq!(request.namespace(), [3; 32]);
        let workload::Operation::Settle { key: submitted, family, digest } = request.0.operation else {
            panic!("ordered workload settlement");
        };
        assert_eq!(submitted, key);
        assert_eq!(family, Family::Write);
        assert_eq!(digest, [4; 32]);
    }
}
