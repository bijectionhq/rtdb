#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim/src/decision.rs"]
mod production;

#[path = "../../../rust/crates/keys/src/storage/remote_version_step.rs"]
mod provider_version;

mod laws;
mod provider_laws;

#[path = "../../../rust/crates/format/src/reset_retirement_step.rs"]
mod reset_retirement;
mod reset_retirement_laws;

#[path = "../../../rust/crates/format/src/trie_retirement_step.rs"]
mod trie_retirement_intent;
mod trie_retirement_intent_laws;

#[path = "../../../rust/crates/tx/src/resolver/footprint_grant.rs"]
pub mod footprint_grant;
pub mod footprint_grant_laws;

fn main() {}
