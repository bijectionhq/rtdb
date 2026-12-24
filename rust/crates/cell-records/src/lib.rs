//! Durable cell records, register protocols and head evidence.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg(test)]
mod cyclic_inventory;
mod departure;
pub mod ended_name;
pub mod errors;
pub mod extension;
pub mod fences;
pub mod feed_keys;
pub mod floor_evidence;
pub mod gone_answer;
pub mod grant_roots;
pub mod name;
pub mod pool_class;
pub mod pool_name;
#[cfg(any(test, feature = "test-fixtures"))]
mod receipt_expiry_step;
pub mod receipt_watermark;
pub mod records;
pub mod registers;
pub mod registers_step;
pub mod restore_points;
pub mod seal_history;
mod settlement;
pub mod standing;
pub mod timing;
