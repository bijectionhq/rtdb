use std::sync::Arc;

use rtdb_tx::transact::workload;
use {rtdb_budget::memory::MemoryReservation, rtdb_value::coord::TimedCut as Cut, rtdb_value::{error::Result, timestamp::Timestamp}};
use rtdb_tx::transaction_api::{NativeReceipt, request, workload::{Applied, Authority, Evidence, Family, Fence, FundedAppointmentScope, Point, Predecessor, PredecessorEvidence, denied}};

use super::{DatabaseHandle, transaction::{OrderedReceipt, native_receipt, native_transaction}};

/// The operation admitted by the caller's workload grant.
pub enum Operation {
    Submit {
        key: Vec<u8>,
        authority: Authority,
        transaction: Option<request::Transact>,
        memory: Arc<MemoryReservation>,
        digest: [u8; 32],
    },
    Settle { key: Vec<u8>, family: Family, digest: [u8; 32] },
    Status { key: Vec<u8>, family: Family },
    Observe(Fence),
    ReadRoot { fence: Fence, writer: Applied },
    ReadCustody { fence: Fence, writer: Applied, groups: Vec<[u8; 16]> },
    Predecessor(Predecessor),
}

/// An authorized workload operation bound to a placed assignment.
#[derive(Clone)]
pub struct Request(pub(crate) workload::Request);

impl Request {
    pub fn new(point: Point, namespace: [u8; 32], expires_at: Timestamp, operation: Operation) -> Self {
        let operation = match operation {
            Operation::Submit { key, authority, transaction, memory, digest } => workload::Operation::Submit {
                key, authority, transaction: transaction.map(|request| native_transaction(request, memory)), digest,
            },
            Operation::Settle { key, family, digest } => workload::Operation::Settle { key, family, digest },
            Operation::Status { key, family } => workload::Operation::Status { key, family },
            Operation::Observe(fence) => workload::Operation::Observe(fence),
            Operation::ReadRoot { fence, writer } => workload::Operation::ReadRoot { fence, writer },
            Operation::ReadCustody { fence, writer, groups } => workload::Operation::ReadCustody { fence, writer, groups },
            Operation::Predecessor(predecessor) => workload::Operation::Predecessor(predecessor),
        };
        Self(workload::Request { point, namespace, expires_at, operation })
    }

    pub fn namespace(&self) -> [u8; 32] { self.0.namespace }

    pub(crate) fn require_live_family(&self) -> Result<()> {
        if matches!(&self.0.operation, workload::Operation::Submit {
            authority: Authority::OriginalFamilyWrite { .. } | Authority::ProvisionBranch { .. }, ..
        } | workload::Operation::Status { family: Family::OriginalFamilyWrite, .. }
            | workload::Operation::Settle { family: Family::OriginalFamilyWrite, .. }) {
            return Err(denied());
        }
        Ok(())
    }
}

pub enum Reply {
    Receipt(NativeReceipt),
    Placement(Evidence),
    Predecessor(Box<PredecessorEvidence>),
    ReadCut(Cut),
}

/// An authorized funded appointment at a placed assignment's receipt namespace.
pub struct ManagedAppointment(pub(crate) workload::ManagedAppointment);

impl ManagedAppointment {
    pub fn new(point: Point, scope: FundedAppointmentScope, namespace: [u8; 32], expires_at: Timestamp) -> Result<Self> {
        workload::ManagedAppointment::new(point, scope, namespace, expires_at).map(Self)
    }

    pub fn expires_at(&self) -> Timestamp { self.0.expires_at() }
    pub fn namespace(&self) -> [u8; 32] { self.0.namespace() }
}

#[cfg(test)]
#[test]
fn a_workload_settlement_keeps_its_family_and_digest() {
    let point = Point::new("public.writer", "assignment".into(), Timestamp(1)).unwrap();
    let request = Request::new(point, [3; 32], Timestamp(2), Operation::Settle { key: vec![2; 16], family: Family::Write, digest: [4; 32] });
    let workload::Operation::Settle { key, family, digest } = request.0.operation else { panic!("ordered settlement") };
    assert_eq!((key, family, digest), (vec![2; 16], Family::Write, [4; 32]));
}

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
        self.writes.managed_appointment_ready(&appointment.0).await
    }

    pub async fn managed_appointment_status(&self, appointment: &ManagedAppointment, key: &[u8]) -> Result<OrderedReceipt> {
        self.writes.managed_appointment_status(&appointment.0, key).await.map(Into::into)
    }
}
