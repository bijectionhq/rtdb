#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx-derive/src/model/effect_use.rs"]
mod effect_use;
mod laws;
#[path = "../../../rust/crates/trust/src/rights/set.rs"]
mod set;
use set::{Right, RightSet, WritePath, WriteUse};
#[path = "../../../rust/crates/adapter-services/src/protocol/native/typed_rights.rs"]
mod typed_rights;

fn main() {}
