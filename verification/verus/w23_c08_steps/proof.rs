#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/storage-encoding/src/decimal_arrow_step.rs"]
mod decimal_arrow_step;
#[path = "../../../rust/crates/read-tiers/src/peer_cache_step.rs"]
mod peer_cache_step;
#[path = "../../../rust/crates/fold-persisted/src/sections/text_writes_step.rs"]
mod text_writes_step;

mod laws;

fn main() {}
