#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/answers/answers_step.rs"]
mod answers_step;
#[path = "../../../rust/crates/served/src/served/journal/rule/rule_step.rs"]
mod rule_step;
#[path = "../../../rust/crates/served/src/served/ledger/codec/codec_step.rs"]
mod codec_step;
#[path = "../../../rust/crates/domain/src/retry_identity/idempotency/idempotency_step.rs"]
mod idempotency_step;

mod laws;

fn main() {}
