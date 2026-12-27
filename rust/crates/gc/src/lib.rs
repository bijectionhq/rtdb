//! What garbage collection decides: which objects of a database are reachable, which of them may go, and in which order.
//!
//! - Coverage: [`coverage`] says which generations of an ended or lost log are certified, and [`loss`] refuses a release that is
//!   not.
//! - Reach: [`reach`] walks a family over its births for the readers of a file, and [`root_names`] holds what a catalog names.
//!   [`catalog_candidates`] protects what a kept catalog names.
//! - Order: [`disposal_plan`], [`end_run`] and [`pass_step`] say what a disposal and a pass do next, and [`claims_after`] keeps
//!   the judgement of an upload lease behind the reading that judges it.
//! - Every `*_step` module is one decision over facts that a pass read.
//!
//! The kernel in `rtdb-reclaim` judges one object, and this crate decides for one database. The collector in `rtdb-erasure`
//! gathers the facts, deletes the objects and retires the keys.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod announcement;
#[allow(clippy::unwrap_used, reason = "Verus proves that nothing here panics.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod catalog_candidates;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod checkpoint_step;
pub mod claims_after;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod collection_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod collection_w32_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod collector_step;
pub mod coverage;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod disposal_evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod disposal_evidence_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod disposal_plan;
pub mod disposed_log;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod end_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod family_points_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod history_floor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod last_word;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod last_word_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod late_erase_step;
pub mod loss;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod owed_erase_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod owed_erase_w34_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod pass_step;
pub mod reach;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod retirement_members;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod retirement_review_step;
pub mod retirement_seals;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ring_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod root_custody;
pub mod root_names;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod root_objects_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod root_objects_w41_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod unrooted_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod withdrawal;
