#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod carried;
pub mod closed_units;
pub mod coverage;
pub mod erase_ledger;
pub mod errors;
pub mod failed_read;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod finished;
pub mod looked_up;
pub mod masking_mark;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_age;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mark_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod operations;
pub mod purge;
pub mod purge_archive;
pub mod retirement;
pub mod settled;
pub mod unproven;

#[cfg(test)]
fn run<F: std::future::Future>(test: F) -> F::Output {
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    DeterministicEffects::new(Seed(1), FaultPlan::empty()).unwrap().block_on(test)
}
