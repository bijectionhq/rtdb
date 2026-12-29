//! Cell register protocols that check live log evidence and certified identities.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(test)]
mod cyclic_inventory;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod departure;
pub mod admin;
pub mod byte_text;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod ended_name;
pub mod errors;
pub mod extension;
#[cfg(feature = "founder")]
pub mod founder_declaration;
pub mod grant_roots;
pub mod name;
pub mod pool_class;
pub mod pool_name;
pub use rtdb_register_schema::pool_kek;
pub mod pool_logs;
pub mod probe;
pub mod passes;
pub mod feed_standing;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt_expiry_step;
#[cfg(any(test, feature = "test-fixtures"))]
#[allow(clippy::unwrap_used, reason = "The test fixture requires the memory leaf and its watermark write to succeed.")]
pub mod receipt_watermark;
pub mod records;
pub mod registers;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod registers_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settlement;
pub mod standing;
pub mod timing;
