//! Passive derivations over guarded RTDB observations. The owner chooses
//! the source, persistence, release authority and maintenance schedule.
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
