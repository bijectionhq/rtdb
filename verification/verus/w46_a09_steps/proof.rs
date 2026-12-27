#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec)]
pub const ROW_PAGE_UNBOUNDED: &str = "rtdb.read/row-page-unbounded";

#[path = "../../../rust/crates/value/src/error_w46_step.rs"]
mod error_w46_step;
#[path = "../../../rust/crates/value/src/error/class.rs"]
mod class;
#[path = "../../../rust/crates/value/src/error/reason.rs"]
mod reason;
#[path = "../../../rust/crates/typed-memory/src/durable_w46_step.rs"]
mod durable_w46_step;
#[path = "../../../rust/crates/writer-retention/src/retention_w46_step.rs"]
mod retention_w46_step;

mod laws;

fn main() {}
