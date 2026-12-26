//! Whose a setting's name is, how a Boolean may be shortened, and what becomes of a value.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a session does with a setting.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Verdict<T> {
    Taken,
    /// Nobody knows the name.
    Unknown,
    /// Every session has this value, and the setting asks for another one.
    Fixed(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn starts(whole: Seq<u8>, part: Seq<u8>) -> bool {
    part.len() <= whole.len() && forall|i: int| 0 <= i < part.len() ==> #[trigger] part[i] == whole[i]
}

pub open spec fn holds(whole: Seq<u8>, wanted: u8) -> bool {
    exists|i: int| 0 <= i < whole.len() && #[trigger] whole[i] == wanted
}

// lean-link: session_admission = RTDB.Query.ExplicitSession.settingValue
pub open spec fn truth_spec(yes: bool, no: bool) -> Option<bool> {
    if yes || no { Some(yes) } else { None }
}

pub open spec fn judged<T>(stands: Option<(T, bool)>, kept: bool) -> Verdict<T> {
    match stands {
        Some((only, same)) => if same { Verdict::Taken } else { Verdict::Fixed(only) },
        None => if kept { Verdict::Taken } else { Verdict::Unknown },
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> starts(whole@, part@),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn begins_with(whole: &[u8], part: &[u8]) -> bool {
    if part.len() > whole.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= part@.len(),
            part@.len() <= whole@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] part@[i] == whole@[i],
        decreases part@.len() - at,
    ))]
    while at < part.len() {
        if part[at] != whole[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(part@[at as int] != whole@[at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> holds(whole@, wanted),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn contains(whole: &[u8], wanted: u8) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= whole@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] whole@[i] != wanted,
        decreases whole@.len() - at,
    ))]
    while at < whole.len() {
        if whole[at] == wanted {
            #[cfg(verus_keep_ghost)]
            proof! { assert(whole@[at as int] == wanted); }
            return true;
        }
        at += 1;
    }
    false
}

/// A name with a dot belongs to the application, but for those that start as the server's `own` do.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> holds(name@, 46u8) && !starts(name@, own@),
))]
pub(crate) fn of_application(name: &[u8], own: &[u8]) -> bool {
    contains(name, 46) && !begins_with(name, own)
}

/// Whether a setting that changes no answer keeps whatever value it is given.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> application || identity || listed || family,
))]
pub(crate) fn is_kept(application: bool, identity: bool, listed: bool, family: bool) -> bool {
    application || identity || listed || family
}

/// Whether `value` is a beginning of `word` that is long enough to name no other word.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> least <= value@.len() && starts(word@, value@),
))]
pub(crate) fn abbreviates(word: &[u8], value: &[u8], least: usize) -> bool {
    value.len() >= least && begins_with(word, value)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == truth_spec(yes, no),
        yes ==> out == Some(true),
        !yes && no ==> out == Some(false),
        !yes && !no ==> out is None,
))]
pub(crate) fn truth(yes: bool, no: bool) -> Option<bool> {
    if yes { Some(true) } else if no { Some(false) } else { None }
}

/// Whether a value was read, and as the `wanted` one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (read == Some(wanted)),
))]
// lean-link: session_admission = RTDB.Query.ExplicitSession.settingAgrees
pub(crate) fn says(read: Option<bool>, wanted: bool) -> bool {
    match read {
        Some(value) => value == wanted,
        None => false,
    }
}

/// Whether a timeout was read, and as none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (read is Ok && read->Ok_0 is None),
))]
pub(crate) fn is_unlimited<T, E>(read: Result<Option<T>, E>) -> bool {
    match read {
        Ok(None) => true,
        Ok(Some(_)) => false,
        Err(_) => false,
    }
}

/// `stands`: the value that every session has, for a name with a bearing, and whether the setting asks for the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == judged(stands, kept),
))]
pub(crate) fn verdict<T>(stands: Option<(T, bool)>, kept: bool) -> Verdict<T> {
    match stands {
        Some((only, same)) => if same { Verdict::Taken } else { Verdict::Fixed(only) },
        None => if kept { Verdict::Taken } else { Verdict::Unknown },
    }
}

#[cfg(test)]
#[test]
fn an_unrecognized_word_cannot_satisfy_either_fixed_value() {
    for wanted in [false, true] {
        assert!(!says(truth(false, false), wanted));
        assert!(says(truth(wanted, !wanted), wanted));
        assert!(!says(truth(!wanted, wanted), wanted));
    }
    assert_eq!(truth(true, true), Some(true));
}
