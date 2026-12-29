//! What an RTDB process tells its operator: its log lines, its metrics and its spans, and their export.
//!
//! `rtdb-observe` declares the ports through which every crate reports. This crate implements them over one memory
//! budget, and the process root registers with it the totals that other crates keep.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![deny(unsafe_code)]
#![cfg_attr(not(any(unix, target_os = "linux", target_vendor = "apple")), forbid(unsafe_code))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[forbid(unsafe_code)]
pub mod errors;
#[forbid(unsafe_code)]
pub mod logging;
#[forbid(unsafe_code)]
pub mod metric_export;
pub mod metrics;
#[forbid(unsafe_code)]
mod otlp;
#[forbid(unsafe_code)]
pub mod settings;
#[forbid(unsafe_code)]
pub mod tracing;
