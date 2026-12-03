use std::cmp::Ordering;

use rtdb_format::data::PieceKey;
use rtdb_types::EventHeader;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Head {
    pub(super) header: EventHeader,
    pub(super) active: usize,
    pub(super) priority: usize,
    pub(super) ordinal: usize,
}
impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .header
            .iid
            .cmp(&self.header.iid)
            .then_with(|| self.header.precedence().cmp(&other.header.precedence()))
            .then_with(|| other.priority.cmp(&self.priority))
            .then_with(|| other.ordinal.cmp(&self.ordinal))
            .then_with(|| other.active.cmp(&self.active))
    }
}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[allow(dead_code)]
#[derive(Clone, Copy, Debug)]
pub(super) struct OrderedHead {
    key: PieceKey,
    pub(super) active: usize,
    pub(super) ordinal: usize,
}

#[allow(dead_code)]
impl OrderedHead {
    pub(super) const fn new(key: PieceKey, active: usize, ordinal: usize) -> Self {
        Self {
            key,
            active,
            ordinal,
        }
    }

    pub(super) const fn key(self) -> PieceKey {
        self.key
    }
}

impl PartialEq for OrderedHead {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for OrderedHead {}

impl Ord for OrderedHead {
    fn cmp(&self, other: &Self) -> Ordering {
        other.key.cmp(&self.key)
    }
}

impl PartialOrd for OrderedHead {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BinaryHeap;

    use rtdb_types::{Iid, Timestamp, kernel::Coord};

    use super::*;

    #[test]
    fn committed_heap_orders_by_iid_precedence_and_valid_start() {
        let key = |iid, time, order, valid| {
            PieceKey::new(
                Iid([iid; 16]),
                Coord {
                    t: Timestamp(time),
                    ord: order,
                },
                Timestamp(valid),
            )
        };
        let expected = [
            key(1, 10, 4, 1),
            key(1, 10, 4, 7),
            key(1, 10, 3, 0),
            key(1, 9, 8, 0),
            key(2, 20, 1, 0),
        ];
        let mut heap = [1, 4, 3, 0, 2]
            .into_iter()
            .map(|index| OrderedHead::new(expected[index], 5 - index, index + 10))
            .collect::<BinaryHeap<_>>();

        for key in expected {
            let head = heap.pop().unwrap();
            assert_eq!(head.key(), key);
        }
        assert!(heap.is_empty());

        let first = OrderedHead::new(expected[0], 0, 4);
        let duplicate = OrderedHead::new(expected[0], 1, 0);
        assert_ne!(
            (first.active, first.ordinal),
            (duplicate.active, duplicate.ordinal)
        );
        assert_eq!(first, duplicate);
        assert_eq!(first.cmp(&duplicate), Ordering::Equal);
    }
}
