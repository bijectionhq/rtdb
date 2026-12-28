#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/embedded/src/session/session_step.rs"]
mod session_step;
#[path = "../../../rust/crates/adapter-api/src/evidence/recovery_envelope_step.rs"]
mod recovery_envelope_step;
#[path = "../../../rust/crates/client/src/retry/retry_step.rs"]
mod retry_step;
#[path = "../../../rust/crates/index/src/guard_token_step.rs"]
mod guard_token_step;
#[path = "../../../rust/crates/log/src/segment_log/sealed_w37_step.rs"]
mod sealed_w37_step;
#[path = "../../../rust/crates/identity-aws/src/registers_step.rs"]
mod registers_step;

#[path = "../../../rust/crates/embedded/src/submission.rs"]
mod submission;

mod laws;

fn main() {}
