#![feature(proc_macro_hygiene)]

extern crate self as rtdb_index;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;

/// The slice `valid.rs` builds. Its struct literals compile against this declaration and the crate's.
pub mod section {
    use vstd::prelude::*;

    verus! {
    pub struct ValidSlice { pub from: i64, pub to: i64 }
    }
}

#[path = "../../../rust/crates/typed/src/filter/instants.rs"]
pub mod instants;

pub mod filter { pub use crate::instants; }

#[path = "../../../rust/crates/typed/src/model/valid_time.rs"]
pub mod valid_time;

pub mod model {
    pub use crate::valid_time;
    pub use crate::valid_time::ValidTime;
}

#[path = "../../../rust/crates/typed/src/filter/valid.rs"]
pub mod valid;

#[path = "../../../rust/crates/typed/src/submit/instant.rs"]
pub mod instant;

#[path = "../../../rust/crates/typed/src/submit/edit_time.rs"]
mod edit_time;

#[path = "../../../rust/crates/typed/src/judge/replaced.rs"]
mod replaced;

mod laws;

fn main() {}
