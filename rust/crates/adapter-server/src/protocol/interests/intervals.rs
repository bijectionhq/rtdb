//! An AVL interval index for the exclusive lower and inclusive upper bounds of one keyset order.

use std::{cmp::Ordering, collections::BTreeSet, sync::Arc};

use rtdb_typed::filter::{Keyset, OrderKey};

use super::InterestId;

#[derive(Default)]
pub(super) struct Intervals(Option<Box<Node>>);

#[derive(Clone)]
pub(super) struct Bounds {
    pub(super) after: Option<Arc<Keyset>>,
    pub(super) through: Option<Arc<Keyset>>,
}

struct Node {
    id: InterestId,
    bounds: Bounds,
    max_through: Option<Arc<Keyset>>,
    height: i32,
    left: Option<Box<Node>>,
    right: Option<Box<Node>>,
}

impl Intervals {
    pub(super) fn insert(&mut self, order: &[OrderKey], bounds: &Bounds, id: InterestId) {
        self.0 = Some(Node::insert(self.0.take(), order, bounds, id));
    }

    pub(super) fn remove(&mut self, order: &[OrderKey], bounds: &Bounds, id: InterestId) {
        self.0 = Node::remove(self.0.take(), order, bounds, id);
    }

    pub(super) fn is_empty(&self) -> bool { self.0.is_none() }

    pub(super) fn probe(&self, order: &[OrderKey], key: &Keyset, ids: &mut BTreeSet<InterestId>) {
        if let Some(node) = &self.0 { node.probe(order, key, ids); }
    }
}

fn height(node: &Option<Box<Node>>) -> i32 { node.as_ref().map_or(0, |node| node.height) }

fn start_cmp(order: &[OrderKey], left: Option<&Keyset>, right: Option<&Keyset>) -> Ordering {
    match (left, right) {
        (Some(left), Some(right)) => Keyset::compare(order, left, right),
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
    }
}

impl Node {
    fn cmp(&self, order: &[OrderKey], bounds: &Bounds, id: InterestId) -> Ordering {
        start_cmp(order, bounds.after.as_deref(), self.bounds.after.as_deref()).then(id.cmp(&self.id))
    }

    fn insert(node: Option<Box<Self>>, order: &[OrderKey], bounds: &Bounds, id: InterestId) -> Box<Self> {
        let Some(mut node) = node else {
            return Box::new(Self {
                id, bounds: bounds.clone(), max_through: bounds.through.clone(), height: 1, left: None, right: None,
            });
        };
        match node.cmp(order, bounds, id) {
            Ordering::Less => node.left = Some(Self::insert(node.left.take(), order, bounds, id)),
            Ordering::Greater => node.right = Some(Self::insert(node.right.take(), order, bounds, id)),
            Ordering::Equal => return node,
        }
        node.balance(order)
    }

    fn remove(node: Option<Box<Self>>, order: &[OrderKey], bounds: &Bounds, id: InterestId) -> Option<Box<Self>> {
        let mut node = node?;
        match node.cmp(order, bounds, id) {
            Ordering::Less => node.left = Self::remove(node.left.take(), order, bounds, id),
            Ordering::Greater => node.right = Self::remove(node.right.take(), order, bounds, id),
            Ordering::Equal => {
                match (node.left.take(), node.right.take()) {
                    (None, right) => return right,
                    (left, None) => return left,
                    (left, Some(right)) => {
                        let (mut successor, right) = right.take_min(order);
                        successor.left = left;
                        successor.right = right;
                        node = successor;
                    }
                }
            }
        }
        Some(node.balance(order))
    }

    fn take_min(mut self: Box<Self>, order: &[OrderKey]) -> (Box<Self>, Option<Box<Self>>) {
        let Some(left) = self.left.take() else {
            let right = self.right.take();
            return (self, right);
        };
        let (min, left) = left.take_min(order);
        self.left = left;
        (min, Some(self.balance(order)))
    }

    fn probe(&self, order: &[OrderKey], key: &Keyset, ids: &mut BTreeSet<InterestId>) {
        if self.max_through.as_ref().is_some_and(|end| Keyset::compare(order, key, end).is_gt()) {
            return;
        }
        if let Some(left) = &self.left { left.probe(order, key, ids); }
        if self.bounds.after.as_ref().is_none_or(|start| Keyset::compare(order, key, start).is_gt()) {
            if self.bounds.through.as_ref().is_none_or(|end| Keyset::compare(order, key, end).is_le()) {
                ids.insert(self.id);
            }
            if let Some(right) = &self.right { right.probe(order, key, ids); }
        }
    }

    fn update(&mut self, order: &[OrderKey]) {
        self.height = 1 + height(&self.left).max(height(&self.right));
        let mut end = self.bounds.through.as_ref();
        for child in [&self.left, &self.right].into_iter().flatten() {
            match (end, child.max_through.as_ref()) {
                (_, None) => end = None,
                (Some(held), Some(child)) if Keyset::compare(order, held, child).is_lt() => end = Some(child),
                _ => {}
            }
        }
        self.max_through = end.cloned();
    }

    fn balance(mut self: Box<Self>, order: &[OrderKey]) -> Box<Self> {
        let difference = height(&self.left) - height(&self.right);
        if difference > 1 {
            let left = self.left.take().expect("a left-heavy node has a left child");
            self.left = Some(if height(&left.right) > height(&left.left) { left.rotate_left(order) } else { left });
            return self.rotate_right(order);
        }
        if difference < -1 {
            let right = self.right.take().expect("a right-heavy node has a right child");
            self.right = Some(if height(&right.left) > height(&right.right) { right.rotate_right(order) } else { right });
            return self.rotate_left(order);
        }
        self.update(order);
        self
    }

    fn rotate_left(mut self: Box<Self>, order: &[OrderKey]) -> Box<Self> {
        let mut right = self.right.take().expect("rotation has a right child");
        self.right = right.left.take();
        self.update(order);
        right.left = Some(self);
        right.update(order);
        right
    }

    fn rotate_right(mut self: Box<Self>, order: &[OrderKey]) -> Box<Self> {
        let mut left = self.left.take().expect("rotation has a left child");
        self.left = left.right.take();
        self.update(order);
        left.right = Some(self);
        left.update(order);
        left
    }
}
