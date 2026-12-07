use std::sync::Arc;

use super::transaction::{OrderedReceipt, OrderedTransaction};
use rtdb_tx::transact::{Receipt, Transact};
use rtdb_tx::transaction_api::settlement::Outcome;
use {
    rtdb_value::{error::Anomaly, timestamp::Timestamp},
    rtdb_budget::memory::MemoryReservation,
    rtdb_value::coord::TimedCut as Cut,
    rtdb_store::writer::{StoreWriterClaim, StoreWriterFence, StoreWriterHandoff},
};

pub enum StoreWriterCommand {
    Close(StoreWriterFence),
    Handoff(StoreWriterHandoff),
    Claim { fence: StoreWriterFence, attempt: [u8; 16], not_before: Option<Timestamp> },
}

impl StoreWriterCommand {
    pub fn transaction(self, database: [u8; 16], memory: Arc<MemoryReservation>) -> OrderedTransaction {
        let mut transaction = match self {
            Self::Close(fence) => Transact::set_store_writer(database, fence),
            Self::Handoff(handoff) => Transact::handoff_store_writer(database, handoff),
            Self::Claim { fence, attempt, not_before } => {
                let mut transaction = Transact::claim_store_writer(database, fence, attempt);
                transaction.window.not_before = not_before;
                transaction
            }
        };
        transaction.request_memory = Some(memory);
        transaction.into()
    }
}

pub struct StoreWriterSettlement {
    pub cut: Cut,
    pub outcome: StoreWriterOutcome,
}

pub enum StoreWriterOutcome {
    Claimed,
    Closed { epoch: u64, final_cut: Cut, previous: Option<StoreWriterClaim> },
    Refused(Anomaly),
    Other,
}

impl From<OrderedReceipt> for StoreWriterSettlement {
    fn from(receipt: OrderedReceipt) -> Self {
        receipt.into_kernel_receipt().into()
    }
}

impl From<Receipt> for StoreWriterSettlement {
    fn from(receipt: Receipt) -> Self {
        let outcome = match receipt.outcome {
            Outcome::Then => StoreWriterOutcome::Claimed,
            Outcome::StoreWriterClosed { epoch, final_cut, previous } =>
                StoreWriterOutcome::Closed { epoch, final_cut, previous },
            Outcome::Refused { error } => StoreWriterOutcome::Refused(error),
            Outcome::Otherwise { .. } | Outcome::StoreDenied => StoreWriterOutcome::Other,
        };
        Self { cut: Cut { basis: receipt.basis, system_time: receipt.system_time }, outcome }
    }
}

#[cfg(test)]
#[test]
fn store_writer_claim_keeps_the_cutoff_and_request_memory() {
    let budget = rtdb_budget::memory::MemoryBudget::new(1024);
    let memory = budget.reserve(200).unwrap();
    let command = StoreWriterCommand::Claim {
        fence: StoreWriterFence { epoch: 5, writer: Some([7; 16]) },
        attempt: [9; 16],
        not_before: Some(Timestamp(41)),
    };
    let request = command.transaction([1; 16], Arc::clone(&memory)).into_kernel_request();
    assert_eq!(request.store_writer_reading_floor(), Some(Timestamp(41)));
    assert!(Arc::ptr_eq(request.request_memory.as_ref().unwrap(), &memory));
}
