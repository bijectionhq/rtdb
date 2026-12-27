//! The registers of a cell: their families, records and codecs, and the protocols that change one.
//!
//! This crate links no writer, unit store, database root or TLS stack. What the control plane reads through those is in
//! `rtdb-cell-bridge`.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(test)]
mod cyclic_inventory;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod departure;
pub mod byte_text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ended_name;
pub mod errors;
pub mod extension;
pub mod feed_keys;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod gone_answer;
pub mod founder_declaration;
pub mod grant_roots;
pub mod name;
pub mod pool_class;
pub mod pool_name;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_expiry_step;
pub mod receipt_watermark;
pub mod records;
pub mod registers;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod registers_step;
pub mod restore_points;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settlement;
pub mod standing;
pub mod timing;
