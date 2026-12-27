//! What the content audit of an erase searches, how it joins its readings, and which objects it reads once.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What reading one object for an erase's subjects found.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_review
pub(crate) enum Read {
    /// No reader opens a subject in the object. A page whose key is destroyed counts as clean too, so this never says that the
    /// row is absent from the stored bytes.
    Clean,
    Holds,
    /// The pass's page budget ran out before the object was read, or it holds a row whose units cannot be read.
    Unread,
}

/// What a clean read of one data object discharges.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_review
pub(crate) enum ReadRole {
    Subjects,
    Attachment,
    Below(u64),
    Whole,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.Review.priorData
pub(crate) open spec fn prior_data_spec<T>(writes: bool, prior: Option<T>) -> Result<Option<T>, ()> {
    if writes {
        match prior { Some(key) => Ok(Some(key)), None => Err(()) }
    } else {
        Ok(None)
    }
}

// lean-link: erase_review = RTDB.Erase.Review.readRole
pub(crate) open spec fn read_role_spec(attached: bool, unnamed: Option<u64>) -> ReadRole {
    match unnamed {
        Some(limit) => if limit == u64::MAX { ReadRole::Whole }
            else if attached { ReadRole::Attachment } else { ReadRole::Below(limit) },
        None => if attached { ReadRole::Attachment } else { ReadRole::Subjects },
    }
}

// lean-link: erase_review = RTDB.Erase.Review.combine
pub(crate) open spec fn joined_spec(left: Read, right: Read) -> Read {
    match left {
        Read::Clean => right,
        Read::Holds => Read::Holds,
        Read::Unread => match right {
            Read::Holds => Read::Holds,
            _ => Read::Unread,
        },
    }
}

// lean-link: erase_review = RTDB.Erase.Review.cached
pub(crate) open spec fn remembered_spec(clean: bool, unread: bool, held: bool) -> Option<Read> {
    if clean { Some(Read::Clean) }
    else if unread { Some(Read::Unread) }
    else if held { Some(Read::Holds) }
    else { None }
}

// lean-link: erase_review = RTDB.Erase.Review.LeftOpen
pub(crate) open spec fn leave_open_spec(found: bool, judged: bool) -> bool {
    !(found || judged)
}

// lean-link: erase_review = RTDB.Erase.Review.NeedsReading
pub(crate) open spec fn owes_reading_spec(whole: bool, before: bool, named: bool) -> bool {
    !named && (whole || before)
}

pub(crate) open spec fn rank(read: Read) -> int {
    match read {
        Read::Clean => 0,
        Read::Unread => 1,
        Read::Holds => 2,
    }
}

pub(crate) open spec fn by_unit(attached: bool, unnamed: Option<u64>) -> bool {
    attached || unnamed is Some
}

pub(crate) open spec fn bounded(attached: bool, unnamed: Option<u64>) -> bool {
    !attached && unnamed is Some && unnamed->Some_0 != u64::MAX
}

} // verus!

/// Traverse every link but debit only replacements by this issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (author matches Some(owner) && owner == issuer),
))]
// lean-link: erase_review = RTDB.Erase.Review.OwnPatch
pub(crate) fn own_patch(issuer: u128, author: Option<u128>) -> bool {
    match author { Some(owner) => issuer == owner, None => false }
}

/// A metadata-only patch carries the old data forward.
/// A data replacement must account for the exact object that it superseded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == prior_data_spec(writes, prior)))]
pub(crate) fn prior_data<T>(writes: bool, prior: Option<T>) -> Result<Option<T>, ()> {
    match (writes, prior) {
        (false, _) => Ok(None),
        (true, Some(key)) => Ok(Some(key)),
        (true, None) => Err(()),
    }
}

/// A lost routing key authorizes one exact footer read. Every other failure ends the audit with that error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lost { Ok(()) } else { Err(error) }),
))]
// lean-link: erase_review = RTDB.Erase.Review.footerPermission
pub(crate) fn require_lost_route<E>(lost: bool, error: E) -> Result<(), E> {
    if !lost { return Err(error); }
    Ok(())
}

/// What the pass already knows of an object, so that it is read once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == remembered_spec(clean, unread, held),
        clean ==> out == Some(Read::Clean),
        !clean && unread ==> out == Some(Read::Unread),
        !clean && !unread && held ==> out == Some(Read::Holds),
        !clean && !unread && !held ==> out is None,
))]
pub(crate) fn remembered(clean: bool, unread: bool, held: bool) -> Option<Read> {
    if clean {
        Some(Read::Clean)
    } else if unread {
        Some(Read::Unread)
    } else if held {
        Some(Read::Holds)
    } else {
        None
    }
}

/// Unread candidates also require the issuer's ledger, even without a decoded version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (versions > 0 || unread > 0)))]
// lean-link: erase_review = RTDB.Erase.Review.NeedsLedger
pub(crate) fn needs_ledger(versions: usize, unread: usize) -> bool {
    versions != 0 || unread != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if holds { Read::Holds } else { Read::Clean }),
))]
// lean-link: erase_review = RTDB.Erase.Review.verdict
pub(crate) fn verdict(holds: bool) -> Read {
    if holds { Read::Holds } else { Read::Clean }
}

/// A positive finding already fails the audit. Otherwise every relevant row needs a judgement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (found || judged), out <==> leave_open_spec(found, judged),
))]
pub(crate) fn leave_open(found: bool, judged: bool) -> bool {
    !found && !judged
}

/// The verdict over two readings: one that holds a subject decides, and one left unread keeps the erase open.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == joined_spec(left, right),
        out == left || out == right,
        rank(out) >= rank(left),
        rank(out) >= rank(right),
))]
pub(crate) fn joined(left: Read, right: Read) -> Read {
    match (left, right) {
        (Read::Holds, _) | (_, Read::Holds) => Read::Holds,
        (Read::Unread, _) | (_, Read::Unread) => Read::Unread,
        (Read::Clean, Read::Clean) => Read::Clean,
    }
}

/// Whether the file is searched for rows of the closed units, beside the subjects of its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> by_unit(attached, unnamed),
))]
pub(crate) fn searches_units(attached: bool, unnamed: Option<u64>) -> bool {
    attached || unnamed.is_some()
}

/// The version below which the search by unit looks. An attached unit, and a file of another line, are searched whole.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bounded(attached, unnamed) { unnamed } else { None },
))]
pub(crate) fn unit_bound(attached: bool, unnamed: Option<u64>) -> Option<u64> {
    match unnamed {
        Some(below) => if !attached && below != u64::MAX { Some(below) } else { None },
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> unnamed == Some(u64::MAX),
))]
pub(crate) fn searched_whole(unnamed: Option<u64>) -> bool {
    match unnamed {
        Some(below) => below == u64::MAX,
        None => false,
    }
}

/// An attachment search and a whole-history search both read all pages, but only the latter
/// owes unread rows beyond the local erase order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == read_role_spec(attached, unnamed),
    out is Whole <==> unnamed == Some(u64::MAX),
    out is Subjects <==> !by_unit(attached, unnamed),
    out is Below <==> bounded(attached, unnamed),
    out matches ReadRole::Below(limit) ==> unnamed == Some(limit),
))]
pub(crate) fn read_role(attached: bool, unnamed: Option<u64>) -> ReadRole {
    if searched_whole(unnamed) { ReadRole::Whole }
    else if let Some(limit) = unit_bound(attached, unnamed) { ReadRole::Below(limit) }
    else if searches_units(attached, unnamed) { ReadRole::Attachment }
    else { ReadRole::Subjects }
}

/// Whether nothing in the file can be a row of the erase: no unit is searched and no subject reaches its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!(units || reached)),
))]
// lean-link: erase_review = RTDB.Erase.Review.OutOfReach
pub(crate) fn out_of_reach(units: bool, reached: bool) -> bool {
    !units && !reached
}

/// Whether a row whose units cannot be read keeps the erase open: it can be one of the erase, and no subject names it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (whole || before) && !named, out <==> owes_reading_spec(whole, before, named),
))]
pub(crate) fn owes_reading(whole: bool, before: bool, named: bool) -> bool {
    (whole || before) && !named
}

/// The last valid time that a file cap leaves shown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        last matches Some(time) ==> out == time,
        last is None ==> out == i64::MAX,
))]
pub(crate) fn shown_through(last: Option<i64>) -> i64 {
    match last {
        Some(time) => time,
        None => i64::MAX,
    }
}

/// Whether a walk met more metadata objects than `chain` successors of `chain` originals can make.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> seen as int > chain as int * chain as int,
))]
pub(crate) fn walk_exceeded(seen: usize, chain: usize) -> bool {
    match chain.checked_mul(chain) {
        Some(limit) => seen > limit,
        None => false,
    }
}

/// Whether a catalog record says more of its rows' valid times than the coarse grain does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> coarsened == Some(false),
))]
pub(crate) fn bears_value(coarsened: Option<bool>) -> bool {
    match coarsened {
        Some(coarse) => !coarse,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (puncturable && !held)))]
pub(super) fn needs_open(puncturable: bool, held: bool) -> bool {
    puncturable && !held
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_replacement_needs_its_own_issuer_and_predecessor() {
        assert!(own_patch(u128::MAX, Some(u128::MAX)));
        assert!(!own_patch(u128::MAX, Some(u64::MAX as u128)));
        assert!(!own_patch(0, None));
        assert_eq!(prior_data(true, Some("base")), Ok(Some("base")));
        assert_eq!(prior_data::<u64>(true, None), Err(()));
        assert_eq!(prior_data(false, Some("base")), Ok(None));
        assert_eq!(prior_data::<u64>(false, None), Ok(None));
    }

    #[test]
    fn a_whole_history_search_cannot_reuse_clean_attachment_evidence() {
        assert_eq!(read_role(false, None), ReadRole::Subjects);
        assert_eq!(read_role(false, Some(0)), ReadRole::Below(0));
        assert_eq!(read_role(false, Some(u64::MAX - 1)), ReadRole::Below(u64::MAX - 1));
        assert_eq!(read_role(true, Some(12)), ReadRole::Attachment);
        assert_eq!(read_role(true, None), ReadRole::Attachment);
        for attached in [false, true] {
            assert_eq!(read_role(attached, Some(u64::MAX)), ReadRole::Whole);
        }
        assert!(!owes_reading(false, false, false));
        assert!(owes_reading(true, false, false));
    }

    #[test]
    fn a_routing_error_is_preserved_unless_the_metadata_key_was_lost() {
        assert_eq!(require_lost_route(false, 37u64), Err(37));
        assert_eq!(require_lost_route(true, 37u64), Ok(()));
    }

    #[test]
    fn unread_rows_alone_force_a_ledger_check_and_block_a_clean_join() {
        assert!(!needs_ledger(0, 0));
        assert!(needs_ledger(0, 1));
        assert!(needs_ledger(1, 0));
        assert!(needs_ledger(usize::MAX, usize::MAX));
        for left in [Read::Clean, Read::Unread, Read::Holds] {
            for right in [Read::Clean, Read::Unread, Read::Holds] {
                assert_eq!(joined(left, right) == Read::Clean, left == Read::Clean && right == Read::Clean);
                assert_eq!(joined(left, right) == Read::Holds, left == Read::Holds || right == Read::Holds);
            }
        }
    }

    #[test]
    fn only_a_judged_search_without_a_finding_can_be_clean() {
        for found in [false, true] {
            for judged in [false, true] {
                let read = if leave_open(found, judged) { Read::Unread } else { verdict(found) };
                assert_eq!(read == Read::Clean, judged && !found);
                assert_eq!(read == Read::Holds, found);
            }
        }
    }
}
