#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/value/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/value/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, DatabaseId, TimedCut}, line::Version};
}
#[path = "../../../rust/crates/value/src/position/key.rs"]
mod key;
pub mod position { pub use crate::key::TransactionKey; }
#[path = "../../../rust/crates/value/src/instant_text/instant.rs"]
mod instant;
pub mod instant_text { pub use crate::instant::Instant; }

/// What the shipped values carry and no checked function inspects.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct ClientKey(pub Vec<u8>);
    pub struct HeldReadFloor(pub Vec<u8>);
    pub struct ReadOptions(pub Vec<u8>);
    pub struct RetainedBasis(pub Vec<u8>);
    pub struct Scope(pub Vec<u8>);
    pub struct WriteBuffer(pub Vec<u8>);
    pub struct WriteOptions(pub Vec<u8>);
    pub struct OpenWrite(pub bool);

    impl OpenWrite {
        pub fn is_confirmed(&self) -> (out: bool) { self.0 }
    }

    /// The phases that `status` answers. Its exhaustive use compiles against this declaration and the crate's.
    pub enum TransactionStatus { Idle, Pending, Reading, Writing, Failed }
    }
}
use carried::{ClientKey, HeldReadFloor, ReadOptions, RetainedBasis, Scope, WriteBuffer, WriteOptions};
mod connection { pub use crate::carried::OpenWrite; }
mod session { pub use crate::carried::TransactionStatus; }
mod txn {
    pub use crate::carried::ClientKey;
    pub(crate) mod basis { pub(crate) use crate::stands::Stands; }
}

#[path = "../../../rust/crates/session/src/txn/basis.rs"]
mod stands;
#[path = "../../../rust/crates/session/src/txn/submission_key.rs"]
mod submission_key;
#[path = "../../../rust/crates/session/src/txn/characteristics.rs"]
mod characteristics;
#[path = "../../../rust/crates/session/src/settings/clock.rs"]
mod clock;
#[path = "../../../rust/crates/session/src/session/option_update.rs"]
mod option_update;
#[path = "../../../rust/crates/session/src/session/state/phase.rs"]
mod phase;
#[path = "../../../rust/crates/session/src/session/state/applied.rs"]
mod applied;
#[path = "../../../rust/crates/session/src/snapshot_token/named.rs"]
mod named;

mod laws;

fn main() {}
