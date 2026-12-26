//! Whether the writer that serves now continues the one that a caller knew.
//!
//! A wake or a failover seats a later writer over the same commits, so what the caller decided under the earlier epoch still
//! holds. After a resume or an in-place restore it does not: the epoch is retired, or commits were undone. The Verus area
//! `writer_continuation` proves the rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The writer epoch of a head, the epochs that it retired, and the log position of the restore that opened its incarnation.
/// All three come from one observation. `None` is the birth.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct LiveWriter {
    pub epoch: u64,
    pub retired_through: u64,
    pub restored_at: Option<u64>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Break {
    /// The named restore still opened the live incarnation, and the asked epoch is retired: by a later resume, or by that
    /// restore itself where it ended a suspension.
    Retired,
    /// Another restore than the named one opened the live incarnation. A restore that ended a suspension also retired
    /// the epoch, and it is named rather than the retirement.
    Restored,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Continuation {
    /// The asked epoch still serves.
    Current,
    /// A later writer serves the same incarnation.
    Continued,
    Broken(Break),
    /// The head has not reached the asked epoch, so it says nothing of it.
    Ahead,
}

#[cfg(verus_keep_ghost)]
verus! {
/// Nothing that the caller knew under `asked` was retired or undone.
pub open spec fn unbroken(asked: u64, restored_at: Option<u64>, live: LiveWriter) -> bool {
    &&& asked <= live.epoch
    &&& asked > live.retired_through
    &&& restored_at == live.restored_at
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (a == b)))]
fn same_opening(a: Option<u64>, b: Option<u64>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

/// Epoch zero names no writer, so it is never continued.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Current || out is Continued) <==> unbroken(asked, restored_at, live),
        out is Current ==> asked == live.epoch,
        out is Continued ==> asked < live.epoch,
        out is Ahead <==> asked > live.epoch,
        (out matches Continuation::Broken(Break::Restored)) <==>
            asked <= live.epoch && restored_at != live.restored_at,
))]
pub fn continuation(asked: u64, restored_at: Option<u64>, live: LiveWriter) -> Continuation {
    if asked > live.epoch {
        Continuation::Ahead
    } else if !same_opening(restored_at, live.restored_at) {
        Continuation::Broken(Break::Restored)
    } else if asked <= live.retired_through {
        Continuation::Broken(Break::Retired)
    } else if asked == live.epoch {
        Continuation::Current
    } else {
        Continuation::Continued
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_later_writer_continues_an_earlier_one_until_a_resume_or_another_restore() {
        let live = LiveWriter { epoch: 9, retired_through: 4, restored_at: Some(50) };
        assert_eq!(continuation(9, Some(50), live), Continuation::Current);
        assert_eq!(continuation(5, Some(50), live), Continuation::Continued);
        assert_eq!(continuation(4, Some(50), live), Continuation::Broken(Break::Retired));
        assert_eq!(continuation(5, None, live), Continuation::Broken(Break::Restored));
        assert_eq!(continuation(4, Some(30), live), Continuation::Broken(Break::Restored), "a restore is named before a retired epoch");
        assert_eq!(continuation(9, Some(30), live), Continuation::Broken(Break::Restored), "the epoch survives an awake restore");
        assert_eq!(continuation(10, Some(50), live), Continuation::Ahead);
        let born = LiveWriter { epoch: 3, retired_through: 0, restored_at: None };
        assert_eq!(continuation(1, None, born), Continuation::Continued);
        assert_eq!(continuation(0, None, born), Continuation::Broken(Break::Retired));
    }
}
