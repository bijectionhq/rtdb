#![feature(proc_macro_hygiene)]

extern crate self as logkeeper;
extern crate self as rtdb_log;
extern crate self as rtdb_scalar;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

// The log supplies arbitrary cursor identities and positions.
// RTDB's cursor and durable root accessors below read these two projections.
mod position {
    use crate::line::Lsn;
    use vstd::prelude::*;

    verus! {
    pub struct LogId(pub u128);
    pub struct LogCursor {
        id: LogId,
        position: Lsn,
    }

    impl LogCursor {
        pub closed spec fn identity(&self) -> LogId { self.id }
        pub closed spec fn position(&self) -> Lsn { self.position }

        pub fn log_id(&self) -> (out: LogId)
            ensures out == self.identity()
        { LogId(self.id.0) }

        pub fn through(&self) -> (out: Lsn)
            ensures out == self.position()
        { self.position }
    }
    }
}
pub use position::LogCursor;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
mod byte_order_keys;
#[path = "../../../rust/crates/value/src/database/order.rs"]
mod database_order;
#[path = "../../../rust/crates/value/src/record_field.rs"]
mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
mod database;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
mod coord {
    pub use crate::{database::DatabaseId, line::Lsn};
}
#[path = "../../../rust/crates/log/src/proof/cursor.rs"]
mod cursor;
pub use cursor::DurableRoot;
#[path = "../../../rust/crates/storage-encoding/src/counter.rs"]
mod counter;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod word;

#[path = "../../../rust/crates/reclaim-ledger/src/root_history/coverage.rs"]
mod coverage;
#[path = "../../../rust/crates/reclaim-ledger/src/root_history/publication.rs"]
mod publication;
#[path = "../../../rust/crates/reclaim-ledger/src/root_history/search.rs"]
mod search;
#[path = "../../../rust/crates/reclaim-ledger/src/root_history/projection.rs"]
mod projection;
mod root_history {
    pub(crate) use crate::{coverage, coverage::{RootCheckpoint, RootHistory}, projection, search};
}

#[path = "../../../rust/crates/reclaim-ledger/src/collection/register.rs"]
mod register;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/codec.rs"]
mod codec;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/validation.rs"]
mod validation;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/boundary.rs"]
mod boundary;
#[path = "../../../rust/crates/reclaim-ledger/src/collection/winners.rs"]
mod winners;
use coverage::RegisteredRoot;

#[path = "../../../rust/crates/reclaim-ledger/src/collection/opening.rs"]
mod opening;

// The staging shell formats an error. None of the four opening contracts observes it.
mod error {
    pub type Result<T> = core::result::Result<T, Anomaly>;
    pub struct Anomaly(pub String);
    impl Anomaly {
        pub fn from_code(_: (), message: String) -> Self { Self(message) }
    }
}
mod errors {
    pub const ROOT_REGISTRY: () = ();
}

fn main() {}
