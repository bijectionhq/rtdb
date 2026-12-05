pub mod clock;

use std::{future::Future, pin::Pin};

use rtdb_tx::transact::Transact;
use rtdb_types::store::append::AppendReceipt;
use rtdb_value::{error::Result, time::TimedLogCutoff, timestamp::Timestamp};

/// A proposed timed append and the companion authorization it must record.
pub struct TimedStoreRequest {
    pub preview: Transact,
    pub effect: Transact,
    pub application_log: u128,
    pub decision_before: Timestamp,
    pub log_cutoff: TimedLogCutoff,
    pub authorize: TimedStoreAuthorizer,
}

pub type TimedStoreAuthorizer =
    Box<dyn FnOnce(TimedStoreCommitment) -> Pin<Box<dyn Future<Output = Result<Transact>> + Send>> + Send>;

impl TimedStoreRequest {
    pub async fn append(self, writer: &rtdb_writer::WritePipeline) -> Result<TimedStoreReceipt> {
        writer.append_timed_store(self.into_writer()).await.map(TimedStoreReceipt::from)
    }

    fn into_writer(self) -> rtdb_writer::TimedStoreAppend {
        let Self { preview, effect, application_log, decision_before, log_cutoff, authorize } = self;
        rtdb_writer::TimedStoreAppend {
            preview,
            effect,
            application_log: rtdb_log::LogId(application_log),
            decision_before,
            log_cutoff,
            authorize: Box::new(move |commitment| authorize(TimedStoreCommitment(commitment))),
        }
    }
}

/// The precise record and log position the companion authorization covers.
#[derive(Clone, Copy)]
pub struct TimedStoreCommitment(rtdb_writer::TimedStoreCommitment);

impl TimedStoreCommitment {
    pub fn log(self) -> u128 { self.0.db_log.0 }
    pub fn database(self) -> [u8; 16] { *self.0.database_id.as_bytes() }
    pub fn position(self) -> u64 { self.0.position }
    pub fn effect(self) -> [u8; 32] { self.0.effect }

    pub fn require_binding(self, database: [u8; 16], application_log: u128) -> Result<()> {
        self.0.require_binding(database, rtdb_log::LogId(application_log))
    }
}

pub struct TimedStoreReceipt {
    pub receipt: AppendReceipt,
    pub admitted: WitnessedInterval,
    pub durable_by: WitnessedInterval,
}

pub struct WitnessedInterval {
    pub lower: Timestamp,
    pub upper: Timestamp,
}

impl From<rtdb_writer::TimedStoreReceipt> for TimedStoreReceipt {
    fn from(result: rtdb_writer::TimedStoreReceipt) -> Self {
        Self {
            receipt: super::store_append::append_receipt(result.receipt),
            admitted: WitnessedInterval { lower: result.admitted.lower, upper: result.admitted.upper },
            durable_by: WitnessedInterval { lower: result.durable_by.lower, upper: result.durable_by.upper },
        }
    }
}
