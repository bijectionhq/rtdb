//! Suspend-aware lease time and certificate bounds over the shared clock ports.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

pub mod certificate;
pub mod held;
