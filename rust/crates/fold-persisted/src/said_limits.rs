//! The limits that a stored guard or constraint says, and the one that it says it does not have.
//!
//! A limit that a record lost is not one that nobody set: a count without its bounds counts another range than its writer
//! meant, and a guard without its valid time looks at another moment. So "none" is a message of its own. The readers answer
//! `Some(None)` for it, and `None` for a limit that the record lost, which its caller refuses by name.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, told_messages))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::contract as rtdb_tx_contract;
use rtdb_tx_contract::fold::{group_width::Width, key_bound::Bound, valid_at::At, EmptyType, GroupWidth, KeyBound, ValidAt};

/// What a count is limited to. A bound that is not there is `None`, and so is the time of the transaction.
pub struct Ends {
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub valid_at: Option<i64>,
}

/// The same as a record says it, each `None` where the record lost it.
pub struct EndsTold {
    pub lower: Option<Option<Vec<u8>>>,
    pub upper: Option<Option<Vec<u8>>>,
    pub valid_at: Option<Option<i64>>,
}

#[cfg(all(verus_keep_ghost, told_messages))]
verus! {

/// An explicit unbounded choice still needs both the envelope and its tag.
// lean-link: fold_presence = RTDB.Repr.FoldPresence.limitKnown
pub open spec fn limit_known(envelope: bool, tag: bool) -> bool {
    envelope && tag
}

pub open spec fn bound_says(wire: Option<KeyBound>) -> Option<Option<Vec<u8>>> {
    match wire {
        Some(KeyBound { bound: Some(Bound::Unbounded(_)) }) => Some(None),
        Some(KeyBound { bound: Some(Bound::Key(key)) }) => Some(Some(key)),
        _ => None,
    }
}

pub open spec fn time_says(wire: Option<ValidAt>) -> Option<Option<i64>> {
    match wire {
        Some(ValidAt { at: Some(At::TransactionTime(_)) }) => Some(None),
        Some(ValidAt { at: Some(At::Micros(at)) }) => Some(Some(at)),
        _ => None,
    }
}

pub open spec fn width_says(wire: Option<GroupWidth>) -> Option<Option<u32>> {
    match wire {
        Some(GroupWidth { width: Some(Width::WholeValue(_)) }) => Some(None),
        Some(GroupWidth { width: Some(Width::PrefixBytes(bytes)) }) => Some(Some(bytes)),
        _ => None,
    }
}

}

/// An end of a range of index keys.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out == bound_says(wire),
    (out is Some) == limit_known(wire is Some, match wire { Some(msg) => msg.bound is Some, None => false }),
))]
pub fn key_bound(wire: Option<KeyBound>) -> Option<Option<Vec<u8>>> {
    let Some(KeyBound { bound }) = wire else { return None };
    match bound {
        Some(Bound::Unbounded(_)) => Some(None),
        Some(Bound::Key(key)) => Some(Some(key)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures bound_says(Some(out)) == Some(limit)))]
pub fn key_bound_message(limit: Option<Vec<u8>>) -> KeyBound {
    KeyBound { bound: Some(match limit { None => Bound::Unbounded(EmptyType {}), Some(key) => Bound::Key(key) }) }
}

/// The valid time that a guard or a constraint looks at. `Some(None)` is that of the transaction.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out == time_says(wire),
    (out is Some) == limit_known(wire is Some, match wire { Some(msg) => msg.at is Some, None => false }),
))]
pub fn valid_at(wire: Option<ValidAt>) -> Option<Option<i64>> {
    let Some(ValidAt { at }) = wire else { return None };
    match at {
        Some(At::TransactionTime(_)) => Some(None),
        Some(At::Micros(at)) => Some(Some(at)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures time_says(Some(out)) == Some(limit)))]
pub fn valid_at_message(limit: Option<i64>) -> ValidAt {
    ValidAt { at: Some(match limit { None => At::TransactionTime(EmptyType {}), Some(at) => At::Micros(at) }) }
}

/// How much of a value names its group. `Some(None)` is the whole value.
#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures
    out == width_says(wire),
    (out is Some) == limit_known(wire is Some, match wire { Some(msg) => msg.width is Some, None => false }),
))]
pub fn group_width(wire: Option<GroupWidth>) -> Option<Option<u32>> {
    let Some(GroupWidth { width }) = wire else { return None };
    match width {
        Some(Width::WholeValue(_)) => Some(None),
        Some(Width::PrefixBytes(bytes)) => Some(Some(bytes)),
        None => None,
    }
}

#[cfg_attr(all(verus_keep_ghost, told_messages), verus_spec(out => ensures width_says(Some(out)) == Some(limit)))]
pub fn group_width_message(limit: Option<u32>) -> GroupWidth {
    GroupWidth { width: Some(match limit { None => Width::WholeValue(EmptyType {}), Some(bytes) => Width::PrefixBytes(bytes) }) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_lost_limit_is_told_apart_from_one_that_says_none() {
        assert_eq!(key_bound(Some(key_bound_message(None))), Some(None));
        assert_eq!(key_bound(Some(key_bound_message(Some(Vec::new())))), Some(Some(Vec::new())));
        assert_eq!((key_bound(None), key_bound(Some(KeyBound { bound: None }))), (None, None));
        assert_eq!(valid_at(Some(valid_at_message(None))), Some(None));
        assert_eq!(valid_at(Some(valid_at_message(Some(0)))), Some(Some(0)));
        assert_eq!((valid_at(None), valid_at(Some(ValidAt { at: None }))), (None, None));
        assert_eq!(group_width(Some(group_width_message(None))), Some(None));
        assert_eq!(group_width(Some(group_width_message(Some(4)))), Some(Some(4)));
        assert_eq!((group_width(None), group_width(Some(GroupWidth { width: None }))), (None, None));
    }
}
