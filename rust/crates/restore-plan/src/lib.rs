//! What a restore of a database in place decides, and in which order it acts, without the calls (SPEC §5.9).
//!
//! Each `*_run` module is a plan ([`rtdb_effects::plan`]): it asks for one act, takes the answer and says what comes next. The
//! writer that holds the seat carries the acts out, and it alone reaches the log, the registers and the store. Each `*_step`
//! module is one decision over facts that the writer read.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod admit_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod attempt_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod evidence_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod expose_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod floor_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod give_up_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod judge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod mark_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod order_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod parked_drop_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod path_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod plan_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod port_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod record_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod restore_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod rewind_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod show_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod stamp_run;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod word_run;
