use std::cmp::Ordering;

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
