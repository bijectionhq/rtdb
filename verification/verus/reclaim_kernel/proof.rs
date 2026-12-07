#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/reclaim/src/decision.rs"]
mod production;

#[path = "../../../rust/crates/s3/src/version_step.rs"]
mod provider_version;

mod laws;
mod provider_laws;

#[path = "../../../rust/crates/tx/src/resolver/footprint_grant.rs"]
pub mod footprint_grant;
pub mod footprint_grant_laws;

fn main() {}
