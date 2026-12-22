//! What a page's column summary says of one kind of the column's values, the rule every page skip reads it by.
//!
//! The writer records, for each kind a column holds on a page (numbers, date-times, times of day, durations, bytes),
//! that kind and, where it can, the kind's bounds. A reader asks the summary of one kind: an empty column holds
//! nothing; a recorded kind holds its bounds, or is unbounded without them; a kind the summary does not record holds
//! nothing when the summary records some other kind, because a summary that records any kind records every kind
//! present; a summary that records no kind at all bounds nothing. Lean `RTDB.Read.FileReach.kindHeld` states the rule
//! and `kindHeld_covers` proves that the answer covers every value of the kind, given only that the writer records
//! every present kind with bounds that hold (`Complete`); `incomplete_summary_misses` is its control.
//! `verification/verus/kind_summary` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::held::Held;

#[cfg(verus_keep_ghost)]
verus! {
    /// Lean `RTDB.Read.FileReach.kindHeld`, case for case.
    pub open spec fn kind_held_of<B>(empty: bool, recorded: bool, records_some: bool, bounds: Option<(B, B)>) -> Held<B> {
        if empty {
            Held::Absent
        } else if recorded {
            match bounds {
                Some((low, high)) => Held::Within(low, high),
                None => Held::Unbounded,
            }
        } else if records_some {
            Held::Absent
        } else {
            Held::Unbounded
        }
    }
}

/// What a column's summary on a page says of one kind: `empty` when the summary counts no value, `recorded` when it
/// records the kind, `records_some` when it records any kind, and `bounds`, the kind's recorded least and greatest.
#[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == kind_held_of(empty, recorded, records_some, bounds)))]
pub fn kind_held<B>(empty: bool, recorded: bool, records_some: bool, bounds: Option<(B, B)>) -> Held<B> {
    if empty {
        Held::Absent
    } else if recorded {
        match bounds {
            Some((low, high)) => Held::Within(low, high),
            None => Held::Unbounded,
        }
    } else if records_some {
        Held::Absent
    } else {
        Held::Unbounded
    }
}

#[test]
fn a_kind_is_absent_only_where_the_summary_proves_it() {
    assert_eq!(kind_held(true, true, true, Some((1, 2))), Held::Absent);
    assert_eq!(kind_held(false, true, true, Some((1, 2))), Held::Within(1, 2));
    assert_eq!(kind_held::<i32>(false, true, true, None), Held::Unbounded);
    assert_eq!(kind_held::<i32>(false, false, true, None), Held::Absent);
    assert_eq!(kind_held::<i32>(false, false, false, None), Held::Unbounded);
}
