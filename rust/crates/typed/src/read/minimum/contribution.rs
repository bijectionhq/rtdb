//! How an ordered prefix contributes to a live minimum and its witness.

#![allow(unexpected_cfgs)]

use rtdb_value::{extremum, truth::Order};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Evidence {
    Replace,
    Combine,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Visit {
    Stop,
    Skip,
    Count(Evidence),
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: live_minimum = RTDB.Read.WholeAggregate.needsCount
pub(super) open spec fn needs_count(order: Option<Order>, null: bool) -> bool {
    !null && order != Some(Order::Greater)
}

}

/// A greater value ends the range. Only a live tie may combine the new evidence with the old.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Count) == needs_count(order, null),
        match out {
            Visit::Stop => order == Some(Order::Greater),
            Visit::Skip => order != Some(Order::Greater) && null,
            Visit::Count(Evidence::Replace) => order is None || order == Some(Order::Less),
            Visit::Count(Evidence::Combine) => order == Some(Order::Equal),
        },
))]
pub(super) fn visit(order: Option<Order>, null: bool) -> Visit {
    if let Some(Order::Greater) = order { return Visit::Stop; }
    if null { return Visit::Skip; }
    if extremum::replaces(order, true) { Visit::Count(Evidence::Replace) }
    else { Visit::Count(Evidence::Combine) }
}

/// An invalid signed count refuses the read. A prefix with no live rows leaves the minimum open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        None => rows < 0 || rows > u64::MAX,
        Some((count, update)) => count == rows && update == (if rows > 0 { Some(evidence) } else { None }),
    },
))]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "The range check precedes narrowing.")]
pub(super) fn counted(rows: i128, evidence: Evidence) -> Option<(u64, Option<Evidence>)> {
    if rows < 0 || rows > u64::MAX as i128 { return None; }
    let update = if rows == 0 { None } else { Some(evidence) };
    Some((rows as u64, update))
}

/// The wire shape has one measure even if all prefixes were null or had no live rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@.len() == 1, out@[0] == match minimum { Some(value) => value, None => null },
))]
pub(super) fn measures<T>(minimum: Option<T>, null: T) -> Vec<T> {
    let mut out = Vec::with_capacity(1);
    match minimum {
        Some(value) => out.push(value),
        None => out.push(null),
    }
    out
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_live_tie_combines_contributors() {
        assert_eq!(visit(None, true), Visit::Skip);
        assert_eq!(visit(None, false), Visit::Count(Evidence::Replace));
        assert_eq!(visit(Some(Order::Less), false), Visit::Count(Evidence::Replace));
        assert_eq!(visit(Some(Order::Greater), false), Visit::Stop);
        assert_eq!(visit(Some(Order::Equal), false), Visit::Count(Evidence::Combine));
        for action in [Evidence::Replace, Evidence::Combine] {
            assert_eq!(counted(-1, action), None);
            assert_eq!(counted(0, action), Some((0, None)));
            assert_eq!(counted(1, action), Some((1, Some(action))));
            assert_eq!(counted(i128::from(u64::MAX), action), Some((u64::MAX, Some(action))));
            assert_eq!(counted(i128::from(u64::MAX) + 1, action), None);
        }
        assert_eq!(measures(None, None::<i32>), [None]);
        assert_eq!(measures(Some(Some(0)), None), [Some(0)]);
    }
}
