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
        let keys = self.direction.compare_key(key, &self.key);
        crate::iid_order::resolve_tie(keys, iid, self.iid, self.direction.descending)
    }

    /// Returns `true` if `(key, iid)` falls strictly before this bound in `self.direction`.
    pub fn precedes(&self, key: &OrderKey<'_>, iid: Iid) -> bool {
        crate::iid_order::strictly_before(self.compare_row(key, iid))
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

    #[test]
    fn a_cursor_breaks_only_equal_keys_with_a_present_iid() {
        let lo = Iid([0; 16]);
        let hi = Iid([1; 16]);
        for direction in [Direction::ASC_NULLS_LAST, Direction::DESC_NULLS_FIRST] {
            for limit in [None, Some(lo), Some(hi)] {
                let bound = OrderBound::new(OrderKey::Int(10), limit, direction);
                for key in [OrderKey::Null, OrderKey::Int(9), OrderKey::Int(10), OrderKey::Int(11)] {
                    for iid in [lo, hi] {
                        let expected = match limit {
                            Some(id) => direction.compare_row(&key, iid, bound.key(), id),
                            None => direction.compare_key(&key, bound.key()),
                        };
                        assert_eq!(bound.compare_row(&key, iid), expected);
                        assert_eq!(bound.precedes(&key, iid), expected == Ordering::Less);
                    }
                }
            }
        }
    }
}
