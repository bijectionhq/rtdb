#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/evidence/verifier/verifier_w40_step.rs"]
mod verifier_w40_step;
#[path = "../../../rust/crates/client/src/evidence/evidence_w40_step.rs"]
mod evidence_w40_step;
#[path = "../../../rust/crates/typed-model/src/series_query/numeric/numeric_w40_step.rs"]
mod numeric_w40_step;
#[path = "../../../rust/crates/typed-memory/src/memory/deadlines/deadlines_w40_step.rs"]
mod deadlines_w40_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/failover/failover_w40_step.rs"]
mod failover_w40_step;
#[path = "../../../rust/crates/typed-memory/src/durable/local/family/journal/journal_w40_step.rs"]
mod journal_w40_step;
#[path = "../../../rust/crates/recovery-proof/src/failover/failover_w40_step.rs"]
mod takeover_w40_step;
#[path = "../../../rust/crates/typed-memory/src/memory/stats/stats_w40_step.rs"]
mod stats_w40_step;
#[path = "../../../rust/crates/row-deadline-store/src/interests/interests_w40_step.rs"]
mod interests_w40_step;
#[path = "../../../rust/crates/typed-memory/src/memory/memory_w40_step.rs"]
mod memory_w40_step;

mod laws;

fn main() {}
