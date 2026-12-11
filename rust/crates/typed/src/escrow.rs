//! Public external tenure operations on a declared total bound.

use serde::Serialize;

use crate::submit::BoundGroup;

pub use rtdb_budget::escrow::tenure::{AccountId, Action, Receipt, Refusal, Request};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Movement {
    pub bound: BoundGroup,
    pub request: Request,
}
