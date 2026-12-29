//! A direct list slice or one level of a decoded key.
//! The root identifies the reader and each leaf adds the absolute position to decode.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::tree::{Shape, TreeNode};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::tree::Tree;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum ListNode<'a, T> {
    List(&'a T, usize, usize),
    Cell(&'a T, usize),
}

#[cfg(not(verus_keep_ghost))]
impl<T> Shape for ListNode<'_, T> {}

#[cfg(verus_keep_ghost)]
verus! {

impl<'a, T> Shape for ListNode<'a, T> {
    type Head = (&'a T, Option<usize>);

    open spec fn tree(&self) -> Tree<(&'a T, Option<usize>)> {
        match *self {
            Self::List(reader, start, end) => Tree {
                head: (reader, None),
                members: Seq::new((if start < end { (end - start) as nat } else { 0nat }), |i: int| Tree {
                    head: (reader, Some((start + i) as usize)),
                    members: Seq::empty(),
                }),
            },
            Self::Cell(reader, row) => Tree { head: (reader, Some(row)), members: Seq::empty() },
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.tree().head == (reader, None::<usize>),
        out.tree().members.len() == (if start < end { (end - start) as nat } else { 0nat }),
        forall|i: int| 0 <= i < end - start ==>
            #[trigger] out.tree().members[i].head == (reader, Some((start + i) as usize)),
))]
pub fn list<'a, T>(reader: &'a T, start: usize, end: usize) -> ListNode<'a, T> {
    ListNode::List(reader, start, end)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a, T> ListNode<'a, T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.tree().members.len(),
        match *self {
            Self::List(_, start, end) => if start < end { out + start == end } else { out == 0 },
            Self::Cell(..) => out == 0,
        },
    ))]
    fn span_len(&self) -> usize {
        match self {
            Self::List(_, start, end) => if *start < *end { *end - *start } else { 0 },
            Self::Cell(..) => 0,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires at < self.tree().members.len(),
        ensures
            out.tree() == self.tree().members[at as int],
            out.tree().members.len() == 0,
            match *self {
                Self::List(reader, start, end) => start + at < end
                    && out == Self::Cell(reader, (start + at) as usize),
                Self::Cell(..) => false,
            },
    ))]
    #[allow(clippy::unreachable, reason = "The TreeNode contract excludes a child of a leaf.")]
    fn child_at(&self, at: usize) -> Self {
        match self {
            Self::List(reader, start, _) => Self::Cell(*reader, *start + at),
            Self::Cell(..) => unreachable!(),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> TreeNode for ListNode<'_, T> {
    fn count(&self) -> usize { self.span_len() }

    fn member(&self, at: usize) -> Self { self.child_at(at) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn list_members_keep_the_reader_and_the_slice_offset() {
        let reader = String::from("column");
        let node = list(&reader, 7, 10);
        assert_eq!(node.count(), 3);
        for at in 0..node.count() {
            let child = node.member(at);
            assert_eq!(child.count(), 0);
            assert!(matches!(child, ListNode::Cell(source, row)
                if std::ptr::eq(source, &reader) && row == 7 + at));
        }
        assert_eq!(list(&reader, usize::MAX, usize::MAX).count(), 0);
        assert_eq!(list(&reader, usize::MAX, 0).count(), 0);
        let last = list(&reader, usize::MAX - 2, usize::MAX);
        assert_eq!(last.count(), 2);
        assert!(matches!(last.member(1), ListNode::Cell(source, row)
            if std::ptr::eq(source, &reader) && row == usize::MAX - 1));
    }
}
