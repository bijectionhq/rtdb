//! Public external tenure operations on a declared total bound.

use serde::Serialize;

use crate::{model::TableName, submit::{BoundGroup, FitCondition, PutRow}};

pub use rtdb_budget::escrow::tenure::{AccountId, Action, Receipt, ReclaimSeal, Refusal, Request, Reservation, ReservationEffect};
pub use rtdb_budget::escrow::bound::LEASE_MICROS;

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
    Release {
        movement: &'a Movement,
        table: &'a TableName,
        place: &'a [u8],
        id: &'a [u8],
    },
}

impl<'a> Order<'a> {
    pub fn movement(&self) -> &'a Movement {
        match self {
            Self::Standalone(movement) | Self::Reservation { movement, .. } | Self::Release { movement, .. } => movement,
        }
    }
}

pub fn reservation_address(table: &TableName, key: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new_with_prefix(b"rtdb.escrow/reservation/v1\0");
    let table = table.to_string();
    digest.update((table.len() as u64).to_be_bytes());
    digest.update(table.as_bytes());
    digest.update(key);
    digest.finalize().into()
}
