//! Requests, replies, and refusals for the RTDB adapter protocol served by `rtdb.data.v1.Data` and `rtdb.cell.v1.Cell`.

pub mod proto {
    pub use rtdb_adapter_api::cell::v1::*;
    pub use rtdb_adapter_api::data::v1::*;
}

pub mod change_feed;
pub mod database;
pub mod decode;
pub mod epochs;
pub mod fences;
pub mod fields;
pub mod errors;
pub mod interests;
pub mod lifecycle;
pub mod pages;
pub mod principal;
mod native;
pub use native::decode_client_admission_tag;
pub(crate) use native::decode_generation_lease;
mod ports;
mod retention;
mod verb;
pub mod read_cursors;
pub mod release;
pub mod seal_evidence;
pub mod status;
pub mod watch;

use rtdb_typed::submit::SUBMIT_ENVELOPE;

pub const APPEND_ENVELOPE: proto::AppendEnvelope = proto::AppendEnvelope {
    max_guards: SUBMIT_ENVELOPE.max_guards,
    max_mutations: SUBMIT_ENVELOPE.max_mutations,
    max_bytes: SUBMIT_ENVELOPE.max_bytes,
    max_bytes_per_operation: SUBMIT_ENVELOPE.max_bytes_per_operation,
    max_answer_recipe_bytes: rtdb_index::read_token::READ_ENVELOPE_BYTES as u32,
};

pub use rtdb_adapter_api::status::anomaly_refusal;
pub use database::gone;
pub use change_feed::{ChangeFeedPort, FeedPage, FeedRead};
pub use watch::{watch_bytes_refusal, watch_memory, watch_subscription_refusal};
pub use ports::{
    EraseStatus, Outcome, PendingRowDuesResponse, PoolFeedSubscription, ReadStream, RowChangeResponse,
    SubmitResult, Subscription, SuspensionRead, WriterBinding,
};

pub enum SealedChangeResponse {
    Rows(RowChangeResponse),
    Indexed(proto::IndexedSealedChangesPage),
    RegistryChanged(proto::SealedChangesRegistryChanged),
}
pub use verb::Verb;
pub use native::{
    DataSubmitError, complete_submit, lower_data_submit, lower_submit_branches, receipt_submit,
};
pub use native::{DecodedSubmit, SubmitOrder, dedicated_turn, lower_publication_part};
pub use ports::SubmitAnswer;
#[cfg(test)]
pub(crate) use native::submit;
pub use retention::admit_read_floor;
pub use status::{
    RefusalEffect, decode_status_refusal, effect_for, status_code, status_from_anomaly,
    status_from_external, status_from_refusal, status_with_metadata,
};
#[cfg(test)]
pub(crate) struct TestClock;

#[cfg(test)]
impl rtdb_effects::Monotonic for TestClock {
    fn now(&self) -> rtdb_effects::Tick { rtdb_effects::Tick::from_tokio(tokio::time::Instant::now()) }
    fn sleep_until(&self, deadline: rtdb_effects::Tick) -> rtdb_effects::Pause<'_> {
        Box::pin(tokio::time::sleep_until(deadline.into_tokio()))
    }
    fn yield_now(&self) -> rtdb_effects::Pause<'_> { Box::pin(tokio::task::yield_now()) }
    fn cooperate(&self) -> rtdb_effects::Pause<'_> { Box::pin(tokio::task::consume_budget()) }
}

#[cfg(test)]
impl rtdb_effects::WallClock for TestClock {
    fn now(&self) -> rtdb_effects::WallTime { rtdb_effects::WallTime::from_system_time(std::time::SystemTime::now()) }
}
