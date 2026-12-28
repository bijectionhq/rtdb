//! What the control plane reads through the write path and answers to it.
//!
//! `rtdb-cell-records` stores the registers and links no writer, unit store or database root. This crate stands above both. It
//! answers the read ports of the writer from the registers, and judges a call by the standing of its database.

#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod family_founder;
#[cfg(feature = "writer")]
pub mod standing_admission;
#[cfg(feature = "writer")]
pub mod writer_ports;
