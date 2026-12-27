#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/hedge_step.rs"]
mod hedge_step;
#[path = "../../../rust/crates/client/src/hedge/hedge_w38_step.rs"]
mod hedge_w38_step;
#[path = "../../../rust/crates/client/src/session/session_step.rs"]
mod session_step;
#[path = "../../../rust/crates/row-deadline-store/src/lost_page/lost_page_step.rs"]
mod lost_page_step;
#[path = "../../../rust/crates/text-epochs/src/corpus_step.rs"]
mod corpus_step;

mod laws;

fn main() {}
