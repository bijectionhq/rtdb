#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/storage-encoding/src/coord/line.rs"]
mod line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
pub mod coord {
    pub use crate::{cut::{Cut, TimedCut}, database::{DatabaseId, Version}};
}

/// What a source of heads carries and no checked function inspects.
mod carried {
    use vstd::prelude::*;

    verus! {
    pub struct Followed(pub Vec<u8>);
    pub struct UnopenedHead(pub Vec<u8>);
    }
}
use carried::{Followed, UnopenedHead};

#[path = "../../../rust/crates/history/src/attachment/read_selector.rs"]
mod read_selector;
#[path = "../../../rust/crates/database/src/head_source.rs"]
mod head_source;
#[path = "../../../rust/crates/database/src/attached/open_limit.rs"]
mod open_limit;
#[path = "../../../rust/crates/history/src/attachment/placement.rs"]
mod placement;
#[path = "../../../rust/crates/database/src/replica/quorum_proof.rs"]
mod quorum_proof;
#[path = "../../../rust/crates/history/src/attachment/read_bound.rs"]
mod bound;
#[path = "../../../rust/crates/adapter-feeds/src/ordered_reads/erase_line.rs"]
mod erase_line;

mod laws;

fn main() {}
