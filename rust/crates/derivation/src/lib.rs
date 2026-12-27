//! Passive derivations over guarded RTDB observations. The owner chooses
//! the source, persistence, release authority and maintenance schedule.
//!
//! This is the custody of whoever holds a derived copy, and not of RTDB's storage. It moves to Bijection's `crates/custody`.
//! Until then `rtdb-client-api` and `rtdb-typed-memory` alone depend on it, and no server or storage crate links it:
//! `tools/crate-graph/ideal.py` refuses each such edge.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

pub mod archive;
pub mod checkpoint;
pub mod closure;
pub mod custody;
pub mod frame;
pub mod lifecycle;
mod decisions;
pub mod population;
pub mod publication;
