#![feature(proc_macro_hygiene)]

extern crate self as rtdb_format_keys;

/// The format `magic.rs` returns. Its match arms compile against this declaration and the crate's
/// (`rust/crates/format-keys/src/table_keys.rs` `DataFormat`).
mod table_keys {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    // lean-link: data_format
    pub enum DataFormat { ArrowIpc, Parquet }
    }
}

#[path = "../../../rust/crates/format/src/magic.rs"]
mod magic;

#[path = "../../../rust/crates/maintenance/src/compact/cold_target.rs"]
mod cold_target;

mod laws;

fn main() {}
