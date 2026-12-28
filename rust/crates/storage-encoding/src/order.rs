//! Cursor bounds in storage row order.

use crate::id::Iid;
use rtdb_value::order::{Direction, OrderKey, OwnedOrderKey};
use std::cmp::Ordering;
use serde::{Deserialize, Serialize};

/// An owned lower bound on remaining rows in a cursor's direction (cross-pass X4').
/// Owns its [`OwnedOrderKey`] because it outlives the batch from which it was read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderBound {
    pub key: OwnedOrderKey,
    pub iid: Option<Iid>,
    pub direction: Direction,
}

impl OrderBound {
    pub fn new(key: OwnedOrderKey, iid: Option<Iid>, direction: Direction) -> Self {
        Self { key, iid, direction }
    }

    pub fn key(&self) -> &OwnedOrderKey {
        &self.key
    }

    pub fn iid(&self) -> Option<Iid> {
        self.iid
    }

    pub fn direction(&self) -> Direction {
        self.direction
    }

    /// Compares a candidate `(key, iid)` against this bound in `self.direction`.
    /// When `self.iid` is `None`, ties on `key` return [`Ordering::Equal`] (any iid at that key).
    pub fn compare_row(&self, key: &OrderKey<'_>, iid: Iid) -> Ordering {
        match self.iid {
            Some(bound_iid) => self.direction.compare_row(key, iid, &self.key, bound_iid),
            None => self.direction.compare_key(key, &self.key),
        }
    }

    /// Returns `true` if `(key, iid)` falls strictly before this bound in `self.direction`.
    pub fn precedes(&self, key: &OrderKey<'_>, iid: Iid) -> bool {
        self.compare_row(key, iid) == Ordering::Less
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directions_and_order_bounds_break_ties_by_iid() {
        let iid_lo = Iid([0; 16]);
        let iid_hi = Iid([1; 16]);

        let asc = Direction::ASC_NULLS_LAST;
        assert_eq!(
            asc.compare_row(&OrderKey::Int(1), iid_lo, &OrderKey::Int(1), iid_hi),
            Ordering::Less
        );
        assert_eq!(
            asc.compare_key(&OrderKey::Null, &OrderKey::Int(1)),
            Ordering::Greater
        );

        let desc = Direction::DESC_NULLS_FIRST;
        assert_eq!(
            desc.compare_key(&OrderKey::Null, &OrderKey::Int(1)),
            Ordering::Less
        );
        assert_eq!(
            desc.compare_row(&OrderKey::Int(1), iid_lo, &OrderKey::Int(1), iid_hi),
            Ordering::Greater
        );

        let bound = OrderBound::new(OrderKey::Int(10), Some(iid_hi), Direction::ASC_NULLS_LAST);
        assert!(bound.precedes(&OrderKey::Int(10), iid_lo));
        assert!(!bound.precedes(&OrderKey::Int(10), iid_hi));
        assert!(!bound.precedes(&OrderKey::Int(11), iid_lo));
    }
}
