//! Which successors of an ended database still need its log.
//!
//! The children of a split and the successor of a declared loss continue the log of the database that ended, so each may
//! still have to read its last records. One stops needing them once a root of its own covers its start, or once its disposal
//! was admitted. The segment keys of the ended log go only when every successor has reached one of the two. An ordinary fork
//! never holds them back: it begins on a stored root and reads its parent's patches, not its log.

use std::collections::{BTreeMap, BTreeSet};

use uuid::Uuid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settled_children_step;
use settled_children_step::standing;
pub use settled_children_step::{ChildShown, ChildStanding};

/// Every successor whose standing decides whether the log may go: those that the end of the log names, whether or not the
/// lineage manifest links them.
pub fn children_to_judge(successors: impl IntoIterator<Item = Uuid>) -> BTreeSet<Uuid> { successors.into_iter().collect() }

/// Judges each of `children` by what it shows. One without an entry in `shown` could not be read, so it is unsettled.
pub fn judge_children(children: &BTreeSet<Uuid>, shown: &BTreeMap<Uuid, ChildShown>) -> Vec<(Uuid, ChildStanding)> {
    children.iter().map(|child| (*child, standing(shown.get(child).copied()))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(value: u128) -> Uuid { Uuid::from_u128(value) }

    #[test]
    fn only_the_named_successors_are_judged_each_once() {
        assert_eq!(children_to_judge([id(3), id(2), id(3)]), BTreeSet::from([id(2), id(3)]));
        assert!(judge_children(&children_to_judge([]), &BTreeMap::from([(id(1), ChildShown::default())])).is_empty());
    }

    #[test]
    fn a_successor_is_settled_by_its_own_root_or_its_disposal_and_by_nothing_else() {
        let children = BTreeSet::from([id(1), id(2), id(3), id(4), id(5)]);
        let shown = BTreeMap::from([
            (id(1), ChildShown { own_root: Some(0), disposed: false }),
            (id(2), ChildShown { own_root: None, disposed: true }),
            (id(3), ChildShown { own_root: Some(9), disposed: true }),
            (id(4), ChildShown::default()),
            (id(6), ChildShown { own_root: Some(1), disposed: false }),
        ]);
        assert_eq!(judge_children(&children, &shown), [
            (id(1), ChildStanding::OwnRoot { through: 0 }),
            (id(2), ChildStanding::Disposed),
            (id(3), ChildStanding::Disposed),
            (id(4), ChildStanding::Unsettled),
            (id(5), ChildStanding::Unsettled),
        ]);
    }
}
