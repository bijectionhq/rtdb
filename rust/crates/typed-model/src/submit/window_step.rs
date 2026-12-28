//! History windows and the basis a submission may retry.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The window's inclusive lower bound, if it has one.
// lean-link: adapter_window = RTDB.Writer.AdapterWindow.Window.lower
pub open spec fn window_lower(window: WindowBounds) -> Option<i64> {
    match window {
        WindowBounds::NotBefore(not_before) => Some(not_before),
        WindowBounds::Before(_) => None,
        WindowBounds::Between { not_before, before: _ } => Some(not_before),
    }
}

/// The window's exclusive upper bound, if it has one.
// lean-link: adapter_window = RTDB.Writer.AdapterWindow.Window.upper
pub open spec fn window_upper(window: WindowBounds) -> Option<i64> {
    match window {
        WindowBounds::NotBefore(_) => None,
        WindowBounds::Before(before) => Some(before),
        WindowBounds::Between { not_before: _, before } => Some(before),
    }
}

// lean-link: adapter_window
pub open spec fn below_window(window: WindowBounds, assigned: i64) -> bool {
    match window_lower(window) {
        Some(lower) => assigned < lower,
        None => false,
    }
}

// lean-link: adapter_window
pub open spec fn past_window(window: WindowBounds, assigned: i64) -> bool {
    match window_upper(window) {
        Some(upper) => upper <= assigned,
        None => false,
    }
}

/// `[not_before, before)`: below the lower bound is `Early`, otherwise at or past the upper bound is `Late`.
// lean-link: adapter_window = RTDB.Writer.AdapterWindow.judge
pub open spec fn window_verdict(window: WindowBounds, assigned: i64) -> Result<(), WindowSide> {
    if below_window(window, assigned) {
        Err(WindowSide::Early)
    } else if past_window(window, assigned) {
        Err(WindowSide::Late)
    } else {
        Ok(())
    }
}

/// No window admits every time; a window admits exactly the times its verdict admits.
// lean-link: adapter_window = RTDB.Writer.AdapterWindow.outside
pub open spec fn within_verdict(within: Option<WindowBounds>, assigned: i64) -> WindowDecision {
    match within {
        None => WindowDecision::Admitted,
        Some(window) => match window_verdict(window, assigned) {
            Ok(_) => WindowDecision::Admitted,
            Err(side) => WindowDecision::Outside(side),
        },
    }
}
}

/// Which side of a history window an assigned history time fell outside.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
// lean-link: adapter_window
pub enum WindowSide {
    Early,
    Late,
}

/// Bounds of a non-empty half-open history window `[not_before, before)`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: adapter_window
pub enum WindowBounds {
    NotBefore(i64),
    Before(i64),
    Between { not_before: i64, before: i64 },
}

/// Whether `(not_before, before)` defines a non-empty half-open window `[not_before, before)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (not_before < before),
))]
pub fn valid_between(not_before: i64, before: i64) -> bool {
    not_before < before
}

/// Judges an assigned history time `assigned` against `window`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == window_verdict(window, assigned),
))]
pub fn judge_window(window: WindowBounds, assigned: i64) -> Result<(), WindowSide> {
    match window {
        WindowBounds::NotBefore(not_before) => {
            if assigned < not_before {
                Err(WindowSide::Early)
            } else {
                Ok(())
            }
        }
        WindowBounds::Before(before) => {
            if assigned >= before {
                Err(WindowSide::Late)
            } else {
                Ok(())
            }
        }
        WindowBounds::Between { not_before, before } => {
            if assigned < not_before {
                Err(WindowSide::Early)
            } else if assigned >= before {
                Err(WindowSide::Late)
            } else {
                Ok(())
            }
        }
    }
}

/// Result of evaluating an optional history window on an assigned history time.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: adapter_window
pub enum WindowDecision {
    Admitted,
    Outside(WindowSide),
}

/// Evaluates `within` against `assigned` before guard evaluation and branch selection.
///
/// `WindowDecision::Outside(side)` short-circuits to a receipted refusal with no guard
/// evaluation and no alternative arm selected.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within_verdict(within, assigned),
))]
pub fn judge_within(within: Option<WindowBounds>, assigned: i64) -> WindowDecision {
    match within {
        Some(window) => match judge_window(window, assigned) {
            Ok(()) => WindowDecision::Admitted,
            Err(side) => WindowDecision::Outside(side),
        },
        None => WindowDecision::Admitted,
    }
}

/// The basis to read again from, where the history after `since` can no longer be told: the predecessor judged, `head`,
/// after which nothing changed. It is newer than the one the guard named, so a request that follows it makes progress and
/// the unchanged request is never told to try again. `None` where the guard already names the head: then no basis helps,
/// and the evidence itself is unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(basis) => since < basis && basis == head,
        None => head <= since,
    },
))]
pub fn newer_basis(since: u64, head: u64) -> Option<u64> {
    if since < head { Some(head) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_guard_whose_history_is_gone_is_told_a_newer_basis_or_none() {
        assert_eq!(newer_basis(3, 7), Some(7));
        assert_eq!(newer_basis(7, 7), None);
        assert_eq!(newer_basis(8, 7), None);
    }

    #[test]
    fn valid_between_requires_strictly_ordered_bounds() {
        assert!(!valid_between(10, 10));
        assert!(!valid_between(11, 10));
        assert!(valid_between(10, 11));
        assert!(valid_between(i64::MIN, i64::MAX));
        assert!(!valid_between(i64::MAX, i64::MIN));
    }

    #[test]
    fn judge_window_and_judge_within_enforce_half_open_bounds() {
        assert_eq!(judge_within(None, 0), WindowDecision::Admitted);
        assert_eq!(
            judge_window(WindowBounds::NotBefore(100), 99),
            Err(WindowSide::Early)
        );
        assert_eq!(judge_window(WindowBounds::NotBefore(100), 100), Ok(()));
        assert_eq!(judge_window(WindowBounds::Before(100), 99), Ok(()));
        assert_eq!(
            judge_window(WindowBounds::Before(100), 100),
            Err(WindowSide::Late)
        );
        let between = WindowBounds::Between {
            not_before: 100,
            before: 200,
        };
        assert_eq!(
            judge_within(Some(between), 99),
            WindowDecision::Outside(WindowSide::Early)
        );
        assert_eq!(judge_within(Some(between), 100), WindowDecision::Admitted);
        assert_eq!(judge_within(Some(between), 199), WindowDecision::Admitted);
        assert_eq!(
            judge_within(Some(between), 200),
            WindowDecision::Outside(WindowSide::Late)
        );
    }
}
