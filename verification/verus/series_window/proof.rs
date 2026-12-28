#![feature(proc_macro_hygiene)]

extern crate self as rtdb_schema;

extern crate self as rtdb_index;
extern crate self as rtdb_value;
extern crate self as rtdb_series;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

/// The slice `valid.rs` builds. Its struct literals compile against this declaration and the crate's.
pub mod section {
    use vstd::prelude::*;

    verus! {
    pub struct ValidSlice { pub from: i64, pub to: i64 }
    }
}

#[path = "../../../rust/crates/typed-model/src/filter/instants.rs"]
pub mod instants;

pub mod filter { pub use crate::{instants, valid, valid::ValidSelect}; }

#[path = "../../../rust/crates/value/src/valid_time.rs"]
pub mod valid_time;

pub mod model {
    pub use crate::valid_time;
    pub use crate::valid_time::ValidTime;
}

#[path = "../../../rust/crates/typed-model/src/filter/valid.rs"]
pub mod valid;

#[path = "../../../rust/crates/series/src/instant/displaced.rs"]
pub mod instant;

#[path = "../../../rust/crates/typed-model/src/read/series/window.rs"]
pub mod window;

mod laws;

fn main() {}
