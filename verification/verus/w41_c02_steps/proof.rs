#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/deploy/src/operator/operator_w41_step.rs"]
mod operator_w41_step;
#[path = "../../../rust/crates/client/src/feed/feed_w41_step.rs"]
mod feed_w41_step;
#[path = "../../../rust/crates/iam/src/iam_w41_step.rs"]
mod iam_w41_step;
#[path = "../../../rust/crates/adapter-api/src/typed/submit/submit_w41_step.rs"]
mod submit_w41_step;
#[path = "../../../rust/crates/gc/src/root_objects_w41_step.rs"]
mod root_objects_w41_step;
#[path = "../../../rust/crates/format/src/keyed_page/keyed_page_w41_step.rs"]
mod keyed_page_w41_step;
#[path = "../../../rust/crates/trust/src/trust_roots/trust_roots_w41_step.rs"]
mod trust_roots_w41_step;
#[path = "../../../rust/crates/adapter-services/src/protocol/seal_evidence/seal_evidence_step.rs"]
mod seal_evidence_step;
#[path = "../../../rust/crates/fold-persisted/src/obligations/derive_step.rs"]
mod derive_step;
#[path = "../../../rust/crates/fold-persisted/src/obligations/disposal_step.rs"]
mod disposal_step;

mod laws;

fn main() {}
