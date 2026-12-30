#![feature(proc_macro_hygiene)]

extern crate self as rtdb_tx;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/scalar/src/lawful_keys.rs"]
mod lawful_keys;
#[path = "../../../rust/crates/scalar/src/timestamp_order.rs"]
mod timestamp_order;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::{DatabaseId, Version}};
}
#[path = "../../../rust/crates/storage-encoding/src/position/key.rs"]
mod key;
pub mod position { pub use crate::key::{TransactionKey, TxId}; }
#[path = "../../../rust/crates/storage-encoding/src/instant_text/instant.rs"]
mod instant;
pub mod instant_text { pub use crate::instant::Instant; }
#[path = "../../../rust/crates/lang/src/context/statement_instant.rs"]
mod statement_instant;

/// What the shipped values carry and no checked function inspects.
mod carried {
    use std::sync::Arc;
    use vstd::prelude::*;

    verus! {
    pub struct ClientKey(pub Vec<u8>);
    pub struct HeldReadFloor(pub Vec<u8>);
    pub struct ReadOptions { pub await_floor: Option<Arc<HeldReadFloor>> }
    pub struct RetainedBasis(pub Vec<u8>);
    pub struct Scope(pub std::sync::Arc<Vec<u8>>);
    pub struct RetainedAnomaly(pub Vec<u8>);
    pub struct WriteBuffer(pub Vec<u8>);
    pub struct WriteOptions(pub Vec<u8>);
    /// The confirmation bit read by OpenWrite::is_confirmed from its staged write.
    pub struct OpenWrite { pub confirmed: bool }
    pub struct ClaimReads(pub Vec<u8>);
    pub struct LogQueryCapture<A>(pub Option<A>);
    pub struct TransactionCapture<A> { pub attachment: Option<A>, pub claim_reads: Arc<ClaimReads> }

    /// Nanoseconds.
    #[derive(Clone, Copy)]
    pub struct Duration(pub u64);

    /// Nanoseconds of a clock that never goes back. The real tick is opaque: that it adds and compares as this one
    /// does is assumed.
    #[derive(Clone, Copy)]
    pub struct Tick(pub u64);

    impl Duration {
        pub fn is_zero(self) -> (out: bool) ensures out == (self.0 == 0) { self.0 == 0 }
    }

    impl Tick {
        pub open spec fn after(self, passed: Duration) -> Option<Tick> {
            if self.0 + passed.0 <= u64::MAX { Some(Tick((self.0 + passed.0) as u64)) } else { None }
        }
        pub fn checked_add(self, passed: Duration) -> (out: Option<Tick>) ensures out == self.after(passed) {
            if passed.0 <= u64::MAX - self.0 { Some(Tick(self.0 + passed.0)) } else { None }
        }
        pub fn saturating_duration_since(self, earlier: Tick) -> (out: Duration)
            ensures out.0 == if earlier.0 <= self.0 { self.0 - earlier.0 } else { 0 },
        {
            if earlier.0 <= self.0 { Duration(self.0 - earlier.0) } else { Duration(0) }
        }
    }

    impl Clone for Scope {
        fn clone(&self) -> (out: Self) ensures out == *self { Scope(self.0.clone()) }
    }

    impl OpenWrite {
        pub fn is_confirmed(&self) -> (out: bool) ensures out == self.confirmed { self.confirmed }
    }

    /// The phases that `status` answers. Its exhaustive use compiles against this declaration and the crate's.
    pub enum TransactionStatus { Idle, Pending, Reading, Writing, Failed }
    }
}
use carried::{ClaimReads, ClientKey, Duration, HeldReadFloor, LogQueryCapture, ReadOptions, RetainedBasis, Scope, Tick, TransactionCapture, WriteBuffer, WriteOptions};
mod session_write { pub use crate::carried::OpenWrite; }
pub mod diagnostic { pub use crate::carried::RetainedAnomaly; }
#[path = "../../../rust/crates/tx-contract/src/transaction_result/outcome.rs"]
mod outcome;
pub mod transaction_result { pub use crate::outcome::{SubmittedTx, TransactionResult}; }
mod session { pub use crate::carried::TransactionStatus; }
mod txn {
    pub use crate::carried::ClientKey;
    pub(crate) mod basis { pub(crate) use crate::stands::{FailedBy, Stands}; }
}

#[path = "../../../rust/crates/session/src/txn/basis.rs"]
mod stands;
#[path = "../../../rust/crates/session/src/txn/submission_key.rs"]
mod submission_key;
#[path = "../../../rust/crates/session/src/txn/characteristics.rs"]
mod characteristics;
#[path = "../../../rust/crates/session/src/settings/clock.rs"]
mod clock;
#[path = "../../../rust/crates/session/src/settings/timeout_step.rs"]
mod timeout_step;
#[path = "../../../rust/crates/session/src/session/option_update.rs"]
mod option_update;
#[path = "../../../rust/crates/session/src/session/commit_result.rs"]
mod commit_result;
#[path = "../../../rust/crates/session/src/session/state/phase.rs"]
mod phase;
#[path = "../../../rust/crates/session/src/query_basis/applied.rs"]
mod applied;
#[path = "../../../rust/crates/session/src/snapshot_token/named.rs"]
mod named;
#[path = "../../../rust/crates/session/src/statement_time/limit.rs"]
mod limit;
#[path = "../../../rust/crates/session/src/statement_time/timeout.rs"]
mod timeout;
#[path = "../../../rust/crates/session/src/statement_time/settlement.rs"]
mod settlement;
#[path = "../../../rust/crates/session/src/statement_time/poll_step.rs"]
mod poll_step;
#[path = "../../../rust/crates/session/src/admission/release_step.rs"]
mod release_step;
#[path = "../../../rust/crates/session/src/capture/kind.rs"]
mod capture_kind;

mod laws;

fn main() {}
