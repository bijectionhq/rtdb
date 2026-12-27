#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-services/src/idle_owner/mark_codec_step.rs"]
mod mark_codec_step;
#[path = "../../../rust/crates/crypto/src/keyed_message_step.rs"]
mod keyed_message_step;
#[path = "../../../rust/crates/host/src/health/checks_step.rs"]
mod checks_step;
#[path = "../../../rust/crates/host/src/meters/row_dues_step.rs"]
mod row_dues_step;
#[path = "../../../rust/crates/tx/src/typed/cells/common_step.rs"]
mod common_step;
#[path = "../../../rust/crates/typed-model/src/judge/held_account.rs"]
mod held_account;

mod laws;

fn main() {}
