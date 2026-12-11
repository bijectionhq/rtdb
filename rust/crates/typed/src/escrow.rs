//! Public external tenure operations on a declared total bound.

use serde::Serialize;

use crate::{model::TableName, submit::{BoundGroup, FitCondition, PutRow}};

pub use rtdb_budget::escrow::tenure::{AccountId, Action, Receipt, ReclaimSeal, Refusal, Request};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Movement {
    pub bound: BoundGroup,
    pub request: Request,
}

/// The application effects that are contingent on a single escrow movement.
pub enum Order<'a> {
    Standalone(&'a Movement),
    Reservation {
        movement: &'a Movement,
        table: &'a TableName,
        row: &'a PutRow,
        fit: &'a FitCondition,
    },
}

impl<'a> Order<'a> {
    pub fn movement(&self) -> &'a Movement {
        match self {
            Self::Standalone(movement) | Self::Reservation { movement, .. } => movement,
        }
    }
}
