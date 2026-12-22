//! What a database head owes the restore chain of its own log.
//!
//! A restore's record is durable before the head can name it. A writer
//! that stopped in between left the newest record without its evidence.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum RestoreDebt {
    /// The head names the newest restore of the log, or neither has one.
    Settled,
    /// Only the newest restore is missing, and it names the one the head holds.
    Newest,
    /// The head and the log disagree about more than the newest restore.
    Diverged,
}

/// Compare the marker the head holds with the newest folded restore and its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Settled <==> held == match folded { Some((_, at)) => Some(at), None => None },
        out is Newest <==> (folded matches Some((named, at)) && held == named && held != Some(at)),
))]
pub fn restore_debt(held: Option<u64>, folded: Option<(Option<u64>, u64)>) -> RestoreDebt {
    match (held, folded) {
        (None, None) => RestoreDebt::Settled,
        (Some(held), Some((_, at))) if held == at => RestoreDebt::Settled,
        (None, Some((None, _))) => RestoreDebt::Newest,
        (Some(held), Some((Some(named), _))) if held == named => RestoreDebt::Newest,
        _ => RestoreDebt::Diverged,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_missing_newest_restore_is_owed() {
        assert!(matches!(restore_debt(None, None), RestoreDebt::Settled));
        assert!(matches!(restore_debt(Some(9), Some((Some(5), 9))), RestoreDebt::Settled));
        assert!(matches!(restore_debt(None, Some((None, 5))), RestoreDebt::Newest));
        assert!(matches!(restore_debt(Some(5), Some((Some(5), 9))), RestoreDebt::Newest));
        for (held, folded) in [
            (Some(5), None), (None, Some((Some(5), 9))), (Some(5), Some((None, 9))), (Some(4), Some((Some(5), 9))),
        ] {
            assert!(matches!(restore_debt(held, folded), RestoreDebt::Diverged));
        }
    }
}
