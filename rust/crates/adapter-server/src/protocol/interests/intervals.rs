//! The intervals of the interests that read a range under one keyset order.

use std::{cmp::Ordering, collections::BTreeSet, sync::Arc};

use rtdb_typed::filter::{Keyset, OrderKey};

use super::{InterestId, interval_tree::{Entry, Order, Tree, insert, probe, remove}};

#[derive(Default)]
pub(super) struct Intervals(Tree<Keyset>);

/// The start is exclusive and the end inclusive.
#[derive(Clone)]
pub(super) struct Bounds {
    pub(super) after: Option<Arc<Keyset>>,
    pub(super) through: Option<Arc<Keyset>>,
}

impl Bounds {
    fn entry(&self, id: InterestId) -> Entry<Keyset> { Entry { after: self.after.clone(), through: self.through.clone(), id } }
}

/// Positions under one order. `verification/verus/interval_tree` proves the premise of the tree for them.
struct Under<'a>(&'a [OrderKey]);

impl Order<Keyset> for Under<'_> {
    fn compare(&self, a: &Keyset, b: &Keyset) -> Ordering { Keyset::compare(self.0, a, b) }
}

impl Intervals {
    pub(super) fn insert(&mut self, order: &[OrderKey], bounds: &Bounds, id: InterestId) {
        self.0 = Some(insert(&Under(order), self.0.take(), bounds.entry(id)));
    }

    pub(super) fn remove(&mut self, order: &[OrderKey], bounds: &Bounds, id: InterestId) {
        self.0 = remove(&Under(order), self.0.take(), &bounds.entry(id));
    }

    pub(super) fn is_empty(&self) -> bool { self.0.is_none() }

    pub(super) fn probe(&self, order: &[OrderKey], key: &Keyset, ids: &mut BTreeSet<InterestId>) {
        let mut found = Vec::new();
        probe(&Under(order), &self.0, key, &mut found);
        ids.extend(found);
    }
}
