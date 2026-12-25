//! Which condition the parts of a staged publication give together.
//!
//! Each part may carry a share of the one condition that selects the arm. The shares of a guard list join, and so do the ones of
//! an add list. Any other condition is whole in one part. `verification/verus/condition_kind` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one part gives to the condition.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Share {
    Guards,
    Adds,
    /// The complete condition. No other part adds to it.
    Whole,
}

/// The condition of all parts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Joint {
    /// No part gives one.
    Absent,
    /// The guards of every part that gives a share.
    Guards,
    /// The adds of every part that gives a share.
    Adds,
    /// The one of the part `at`.
    Whole { at: usize },
    /// The part `at` gives a share that does not join an earlier one.
    Mixed { at: usize },
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether `joint` is the condition of the first `count` parts.
pub open spec fn is_joint(shares: Seq<Option<Share>>, count: int, joint: Joint) -> bool {
    match joint {
        Joint::Absent => forall|i: int| 0 <= i < count ==> (#[trigger] shares[i]) is None,
        Joint::Guards => is_all(shares, count, Share::Guards),
        Joint::Adds => is_all(shares, count, Share::Adds),
        Joint::Whole { at } => at < count && shares[at as int] == Some(Share::Whole)
            && forall|i: int| 0 <= i < count && i != at ==> (#[trigger] shares[i]) is None,
        Joint::Mixed { at } => at < count && shares[at as int] is Some
            && exists|i: int| 0 <= i < at && (#[trigger] shares[i]) is Some && (shares[i] != shares[at as int] || shares[i] == Some(Share::Whole)),
    }
}

/// Some part gives a share, and every share is of one kind.
pub open spec fn is_all(shares: Seq<Option<Share>>, count: int, kind: Share) -> bool {
    &&& exists|i: int| 0 <= i < count && (#[trigger] shares[i]) is Some
    &&& forall|i: int| 0 <= i < count ==> (#[trigger] shares[i]) is None || shares[i] == Some(kind)
}

}

/// The condition that the shares of all parts give, in manifest order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures is_joint(shares@, shares@.len() as int, out)))]
pub(super) fn joint(shares: &[Option<Share>]) -> Joint {
    let mut joint = Joint::Absent;
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= shares@.len(),
            !(joint is Mixed),
            is_joint(shares@, at as int, joint),
        decreases shares@.len() - at,
    ))]
    while at < shares.len() {
        if let Some(share) = shares[at] {
            joint = match (joint, share) {
                (Joint::Absent | Joint::Guards, Share::Guards) => Joint::Guards,
                (Joint::Absent | Joint::Adds, Share::Adds) => Joint::Adds,
                (Joint::Absent, Share::Whole) => Joint::Whole { at },
                _ => return Joint::Mixed { at },
            };
        }
        at += 1;
    }
    joint
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shares_of_one_list_join_and_nothing_joins_a_whole_condition() {
        let (guards, adds, whole) = (Some(Share::Guards), Some(Share::Adds), Some(Share::Whole));
        assert_eq!((joint(&[]), joint(&[None, None])), (Joint::Absent, Joint::Absent));
        assert_eq!((joint(&[None, guards, None, guards]), joint(&[adds, adds])), (Joint::Guards, Joint::Adds));
        assert_eq!(joint(&[None, whole, None]), Joint::Whole { at: 1 });
        assert_eq!(joint(&[guards, None, adds, whole]), Joint::Mixed { at: 2 });
        assert_eq!((joint(&[whole, whole]), joint(&[whole, guards]), joint(&[adds, whole])),
            (Joint::Mixed { at: 1 }, Joint::Mixed { at: 1 }, Joint::Mixed { at: 1 }));
    }
}
