#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/text/src/score/counts.rs"]
mod counts;
#[path = "../../../rust/crates/value/src/order/node_step.rs"]
mod node_step;
#[path = "../../../rust/crates/effects/src/actor/tla_step.rs"]
mod tla_step;
#[path = "../../../rust/crates/fold-persisted/src/live/transaction/pending_step.rs"]
mod pending_step;
#[path = "../../../rust/crates/tx/src/transact/decide/author_step.rs"]
mod author_step;
#[path = "../../../rust/crates/value/src/place/selector_step.rs"]
mod selector_step;

mod laws;

fn main() {}
