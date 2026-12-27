//! What a rewrite of a published file shares, whether a merge or an erase asks for it: the patch of its pages, the walk over its
//! row groups, the search for closed units, and the findings about a file whose own evidence is wrong.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

pub mod errors;
pub mod findings;
mod held_units;
pub mod page_values;
pub mod row_groups;
pub mod unit_search;

pub use held_units::HeldUnits;

use rtdb_unit_store::errors::{INVALID_STATE, MAINTENANCE_CLOSED};
use rtdb_value::error::Anomaly;

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(INVALID_STATE, message.to_string()) }

fn closed() -> Anomaly { Anomaly::from_code(MAINTENANCE_CLOSED, "Maintenance scope ended") }
