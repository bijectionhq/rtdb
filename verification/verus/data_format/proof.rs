#![feature(proc_macro_hygiene)]

/// The format `magic.rs` returns. Its match arms compile against this declaration and the crate's
/// (`rust/crates/format/src/table_keys.rs` `DataFormat`).
mod table_keys {
    use vstd::prelude::*;

    verus! {
    #[derive(Clone, Copy)]
    // lean-link: data_format
    pub enum DataFormat { ArrowIpc, Parquet }
    }
}

#[path = "../../../rust/crates/format/src/magic.rs"]
mod magic;

mod laws;

fn main() {}
