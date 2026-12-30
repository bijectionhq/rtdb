//! Cell register declarations and portable records shared by storage and access policy.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gone_answer;
pub mod head_look;
pub mod outcome;
pub mod records;
pub mod routing;
pub mod restore_points;
pub mod seal_history;
