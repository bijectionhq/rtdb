#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/columnar/src/builders/bit_run.rs"]
pub mod bit_run;

#[path = "../../../rust/crates/columnar/src/builders/row_ends.rs"]
mod row_ends;

pub mod builders {
    pub use crate::bit_run;
}

#[path = "../../../rust/crates/columnar/src/page.rs"]
mod page;

mod laws;

fn main() {}
