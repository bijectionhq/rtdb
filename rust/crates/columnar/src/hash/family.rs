//! One level of the hash walk. Each child denotes a recursive hash request at
//! an exact position of the same parent, without materialising a tree.

#![allow(unexpected_cfgs)]

use rtdb_value::tree::Node;
#[cfg(verus_keep_ghost)]
use rtdb_value::tree::{Shape, Tree};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Family<'a, T> {
    Parent(&'a T, usize),
    Child(&'a T, usize),
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a, T> Shape for Family<'a, T> {
    type Head = (&'a T, Option<usize>);

    open spec fn tree(&self) -> Tree<(&'a T, Option<usize>)> {
        match *self {
            Self::Parent(source, size) => Tree {
                head: (source, None),
                members: Seq::new(size as nat, |i: int| Tree {
                    head: (source, Some(i as usize)),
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
    ensures
        out.tree().head == (source, None::<usize>),
        out.tree().members.len() == size,
        forall|i: int| 0 <= i < size ==>
            #[trigger] out.tree().members[i].head == (source, Some(i as usize)),
))]
pub fn family<T>(source: &T, size: usize) -> Family<'_, T> {
    Family::Parent(source, size)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Node for Family<'_, T> {
    fn count(&self) -> usize {
        match self {
            Self::Parent(_, size) => *size,
            Self::Child(..) => 0,
        }
    }

    #[allow(clippy::unreachable, reason = "The Node contract excludes a child of a leaf.")]
    fn member(&self, at: usize) -> Self {
        match self {
            Self::Parent(source, _) => Self::Child(*source, at),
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
        assert_eq!(family(&source, 0).count(), 0);
        let parent = family(&source, usize::MAX);
        assert_eq!(parent.count(), usize::MAX);
        for at in [0, usize::MAX - 1] {
            let child = parent.member(at);
            assert_eq!(child.count(), 0);
            assert!(matches!(child, Family::Child(reader, i) if std::ptr::eq(reader, &source) && i == at));
        }
    }
}
