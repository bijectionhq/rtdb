//! One level of the hash walk.
//! Each child names its absolute position in the parent, including the offset of a sliced list.

#![allow(unexpected_cfgs)]

use rtdb_value::tree::Node;
#[cfg(verus_keep_ghost)]
use rtdb_value::tree::{Shape, Tree};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Family<'a, T> {
    Parent(&'a T, usize, usize),
    Child(&'a T, usize),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: column_cell = RTDB.Read.ValueColumns.childCount
pub open spec fn child_count_spec(first: nat, end: nat) -> nat {
    if first < end { (end - first) as nat } else { 0 }
}

// lean-link: column_cell = RTDB.Read.ValueColumns.childPosition
pub open spec fn child_position_spec(first: nat, index: nat) -> nat {
    index + first
}

impl<'a, T> Shape for Family<'a, T> {
    type Head = (&'a T, Option<usize>);

    open spec fn tree(&self) -> Tree<(&'a T, Option<usize>)> {
        match *self {
            Self::Parent(source, first, end) => Tree {
                head: (source, None),
                members: Seq::new(child_count_spec(first as nat, end as nat), |i: int| Tree {
                    head: (source, Some(child_position_spec(first as nat, i as nat) as usize)),
                    members: Seq::empty(),
                }),
            },
            Self::Child(source, index) => Tree {
                head: (source, Some(index)),
                members: Seq::empty(),
            },
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == child_count_spec(first as nat, end as nat),
))]
fn child_count(first: usize, end: usize) -> usize {
    if first < end { end - first } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first + index <= usize::MAX,
    ensures
        out == child_position_spec(first as nat, index as nat),
        first <= out,
))]
fn child_position(first: usize, index: usize) -> usize {
    first + index
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.tree().head == (source, None::<usize>),
        out.tree().members.len() == child_count_spec(first as nat, end as nat),
        forall|i: int| 0 <= i < end - first ==> {
            &&& #[trigger] out.tree().members[i].head == (source, Some((first + i) as usize))
            &&& out.tree().members[i].members.len() == 0
        },
))]
pub fn family<T>(source: &T, first: usize, end: usize) -> Family<'_, T> {
    Family::Parent(source, first, end)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Node for Family<'_, T> {
    fn count(&self) -> usize {
        match self {
            Self::Parent(_, first, end) => child_count(*first, *end),
            Self::Child(..) => 0,
        }
    }

    #[allow(clippy::unreachable, reason = "The Node contract excludes a child of a leaf.")]
    fn member(&self, at: usize) -> Self {
        match self {
            Self::Parent(source, first, _) => Self::Child(*source, child_position(*first, at)),
            Self::Child(..) => unreachable!(),
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn child_positions_retain_the_parent_at_both_ends() {
        let source = String::from("fields");
        assert_eq!(family(&source, 0, 0).count(), 0);
        let parent = family(&source, 0, usize::MAX);
        assert_eq!(parent.count(), usize::MAX);
        for at in [0, usize::MAX - 1] {
            let child = parent.member(at);
            assert_eq!(child.count(), 0);
            assert!(matches!(child, Family::Child(reader, i) if std::ptr::eq(reader, &source) && i == at));
        }
    }

    #[test]
    fn a_sliced_parent_names_absolute_positions_without_wrapping() {
        let source = ();
        let first = usize::MAX - 2;
        let slice = family(&source, first, usize::MAX);
        assert_eq!(slice.count(), 2);
        assert!(matches!(slice.member(0), Family::Child(_, i) if i == first));
        assert!(matches!(slice.member(1), Family::Child(_, i) if i == usize::MAX - 1));
        assert_eq!(family(&source, first, first).count(), 0);
        assert_eq!(family(&source, usize::MAX, 1).count(), 0);
    }
}
