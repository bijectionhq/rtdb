//! Requests, replies, and refusals for the RTDB adapter protocol served by `rtdb.data.v1.Data` and `rtdb.cell.v1.Cell`.

pub mod proto {
    pub use rtdb_adapter_api::cell::v1::*;
    pub use rtdb_adapter_api::data::v1::*;
}

pub mod change_feed;
mod charge;
pub(crate) mod continuation;
pub(crate) use charge::charge;
pub mod database;
pub mod decode;
pub mod epochs;
pub mod fences;
pub mod fields;
pub mod errors;
pub mod interests;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod lapse_step;
pub mod lifecycle;
pub mod pages;
pub mod principal;
mod native;
pub use native::decode_client_admission_tag;
pub(crate) use native::decode_generation_lease;
mod ports;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod read_step;
mod verb;
pub mod read_cursors;
pub mod release;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod renewal_step;
pub(crate) mod renewed;
pub(crate) mod requirement;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod requirement_step;
pub mod seal_evidence;
pub mod status;
pub mod watch;

use rtdb_typed::submit::SUBMIT_BATCH;

/// What one Submit may hold, whatever a transport or the log makes of it.
pub const APPEND_ENVELOPE: proto::AppendEnvelope = proto::AppendEnvelope {
    max_guards: SUBMIT_BATCH.max_guards,
    max_mutations: SUBMIT_BATCH.max_mutations,
    max_bytes: SUBMIT_BATCH.max_bytes,
    max_bytes_per_operation: SUBMIT_BATCH.max_bytes_per_operation,
    max_answer_recipe_bytes: rtdb_index::read_token::READ_ENVELOPE_BYTES as u32,
};

// One message carries every batch that is admitted, its recipes included, so no caller divides one.
const _: () = assert!(
    SUBMIT_BATCH.max_bytes as usize + rtdb_index::read_token::READ_ENVELOPE_BYTES < change_feed::MAX_GRPC_MESSAGE_BYTES
);

pub use rtdb_adapter_api::status::anomaly_refusal;
pub use database::gone;
pub use change_feed::{ChangeFeedPort, FeedPage, FeedRead};
pub use watch::{watch_bytes_refusal, watch_memory, watch_subscription_refusal};
pub use ports::{
    EraseAnswer, EraseStatus, Outcome, PendingRowDuesResponse, PoolFeedSubscription, ReadStream, RowChangeResponse,
    SubmitResult, Subscription, SuspensionRead, WriteOutcome, WriterBinding,
};

pub enum SealedChangeResponse {
    Rows(RowChangeResponse),
    Indexed(proto::IndexedSealedChangesPage),
    RegistryChanged(proto::SealedChangesRegistryChanged),
}
pub use verb::Verb;
pub(crate) use verb::ingress_step;
pub use native::{
    DataSubmitError, complete_submit, lower_data_submit, receipt_submit,
};
pub use native::{DecodedSubmit, SubmitOrder, dedicated_turn, lower_publication_part};
pub use ports::SubmitAnswer;
#[cfg(test)]
pub(crate) use native::{lower_submit_branches, submit};
pub use status::{
    RefusalEffect, decode_status_refusal, effect_for, status_code, status_from_anomaly,
    status_from_external, status_from_refusal, status_with_metadata,
};
#[cfg(test)]
pub(crate) struct TestClock;

#[cfg(test)]
impl bijection_effects::Monotonic for TestClock {
    fn now(&self) -> bijection_effects::Tick { bijection_effects::Tick::from_std((tokio::time::Instant::now()).into_std()) }
    fn sleep_until(&self, deadline: bijection_effects::Tick) -> bijection_effects::Pause<'_> {
        Box::pin(tokio::time::sleep_until(tokio::time::Instant::from_std(deadline.into_std())))
    }
    fn yield_now(&self) -> bijection_effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
    fn cooperate(&self) -> bijection_effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
}

#[cfg(test)]
impl bijection_effects::WallClock for TestClock {
    fn now(&self) -> bijection_effects::WallTime { bijection_effects::WallTime::from_system_time(std::time::SystemTime::now()) }
}
