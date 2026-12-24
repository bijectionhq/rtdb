//! Resolves submitted SQL, document operations and prepared writes within a transaction.
//!
//! Each operation sees the transaction's admitted read view and its earlier writes.
//! The resolver implements the writer's resolution port and hands back effects and read evidence for ordered admission.
//! SQL syntax and name binding belong to rtdb-sql and rtdb-plan.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![recursion_limit = "256"]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod lower;
pub mod errors;
mod resolver;

pub use resolver::{ResolveContext, SqlResolve};
