//! Register families and validated addresses, independent of the store that serves them.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

pub mod errors;
pub mod pool_kek;
pub mod register;
