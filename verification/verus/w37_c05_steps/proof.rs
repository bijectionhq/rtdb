#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/history/src/archive/publication/publication_step.rs"]
mod publication_step;
#[path = "../../../rust/crates/client-api/src/decision/decision_step.rs"]
mod decision_step;
#[path = "../../../rust/crates/client/src/credentials/credentials_step.rs"]
mod credentials_step;
#[path = "../../../rust/crates/log/src/served/journal/replay/replay_step.rs"]
mod replay_step;

mod laws;

fn main() {}
