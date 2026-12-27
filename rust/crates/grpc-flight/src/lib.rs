#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

//! Funded Arrow Flight carriage shared by Flight SQL and the native service.

#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod arrow;
pub mod flight;

pub fn arrow_error(error: impl std::fmt::Display) -> tonic::Status { tonic::Status::invalid_argument(error.to_string()) }

pub fn unsupported() -> tonic::Status { tonic::Status::unimplemented("Flight operation is not supported") }
