//! Cursor bounds in storage row order.

use crate::id::Iid;
use rtdb_value::order::{Direction, OrderKey, OwnedOrderKey};
use std::cmp::Ordering;
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor {
    use super::{Iid, Ordering};
    #[cfg(verus_keep_ghost)]
    use rtdb_value::byte_order_keys::byte_order;
    #[cfg(verus_keep_ghost)]
    use vstd::prelude::*;

    /// Key order already includes direction and null placement. Only a tied, bounded IID needs ordering.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match bound {
            Some(limit) if keys == Ordering::Equal => if descending {
                byte_order(limit.0@, iid.0@)
            } else {
                byte_order(iid.0@, limit.0@)
            },
            _ => keys,
        },
    ))]
    pub(super) fn resolve_tie(keys: Ordering, iid: Iid, bound: Option<Iid>, descending: bool) -> Ordering {
        if keys != Ordering::Equal { return keys; }
        let Some(limit) = bound else { return Ordering::Equal };
        if descending { limit.cmp(&iid) } else { iid.cmp(&limit) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (order == Ordering::Less)))]
    pub(super) fn strictly_before(order: Ordering) -> bool {
        matches!(order, Ordering::Less)
    }
}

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
        cursor::resolve_tie(keys, iid, self.iid, self.direction.descending)
    }

    /// Returns `true` if `(key, iid)` falls strictly before this bound in `self.direction`.
    pub fn precedes(&self, key: &OrderKey<'_>, iid: Iid) -> bool {
        cursor::strictly_before(self.compare_row(key, iid))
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
