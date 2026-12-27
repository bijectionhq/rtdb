//! In-process serving for typed databases.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

pub mod durable;
pub mod memory;
pub mod replication;

pub use memory::MaterializedSnapshot;
