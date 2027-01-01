//! Pure decisions of a database subscription: its feed range, its cursor and what it reports.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `end` is `start` up to `at`, with the byte at `at` one higher.
pub(crate) open spec fn succeeds(start: Seq<u8>, at: int, end: Seq<u8>) -> bool {
    &&& 0 <= at < start.len()
    &&& end.len() == at + 1
    &&& end[at] == start[at] + 1
    &&& forall|j: int| 0 <= j < at ==> #[trigger] end[j] == start[j]
}

pub(crate) open spec fn charge(encoded: usize, capacity: usize, entry: usize) -> int {
    4 * (encoded as int) + capacity as int * entry as int
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires len <= bytes@.len(),
    ensures
        out@.len() == len,
        forall|j: int| 0 <= j < len ==> #[trigger] out@[j] == bytes@[j],
))]
pub(crate) fn copy_prefix(bytes: &[u8], len: usize) -> Vec<u8> {
    let mut prefix = Vec::new();
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= len,
            len <= bytes@.len(),
            prefix@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] prefix@[j] == bytes@[j],
        decreases len - i,
    ))]
    while i < len {
        prefix.push(bytes[i]);
        i += 1;
    }
    prefix
}

/// The last byte that has a successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None ==> forall|j: int| 0 <= j < start@.len() ==> #[trigger] start@[j] == 255,
        out matches Some(at) ==> at < start@.len() && start@[at as int] < 255
            && forall|j: int| at < j < start@.len() ==> #[trigger] start@[j] == 255,
))]
pub(crate) fn last_open(start: &[u8]) -> Option<usize> {
    let mut at = start.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= start@.len(),
            forall|j: int| at <= j < start@.len() ==> #[trigger] start@[j] == 255,
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        if start[at] < 255 {
            return Some(at);
        }
    }
    None
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at < start@.len(), start@[at as int] < 255,
    ensures succeeds(start@, at as int, out@),
))]
pub(crate) fn successor(start: &[u8], at: usize) -> Vec<u8> {
    let mut end = copy_prefix(start, at);
    end.push(start[at] + 1);
    end
}

/// The end of the range that holds the key `start` alone, or none where no key of `limit` bytes follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        start@.len() < limit ==> match out {
            Some(end) => end@.len() == start@.len() + 1
                && end@[start@.len() as int] == 0
                && (forall|j: int| 0 <= j < start@.len() ==> #[trigger] end@[j] == start@[j]),
            None => false,
        },
        start@.len() >= limit ==> match out {
            Some(end) => end@.len() > 0 && succeeds(start@, end@.len() - 1, end@),
            None => forall|j: int| 0 <= j < start@.len() ==> #[trigger] start@[j] == 255,
        },
))]
pub(crate) fn interval_end(start: &[u8], limit: usize) -> Option<Vec<u8>> {
    if start.len() < limit {
        let mut end = copy_prefix(start, start.len());
        end.push(0);
        return Some(end);
    }
    match last_open(start) {
        Some(at) => Some(successor(start, at)),
        None => None,
    }
}

/// A resume cursor goes with the starting cut when it names the same database and nothing committed after the cut.
/// `committed` holds none for a cut that lost its position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_database && match committed {
        None => true,
        Some(None) => false,
        Some(Some(at)) => at <= from,
    }),
))]
pub(crate) fn cursor_matches(same_database: bool, committed: Option<Option<u64>>, from: u64) -> bool {
    same_database && match committed {
        None => true,
        Some(None) => false,
        Some(Some(at)) => at <= from,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held < version,
))]
pub(crate) fn past_cut(version: u64, held: u64) -> bool {
    version > held
}

/// The change that a head read gave, and otherwise the refusal it stands for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read {
        Ok(Some(change)) => (Some(change), None),
        Ok(None) => (None, Some(absent)),
        Err(refused) => (None, Some(refused)),
    },
))]
pub(crate) fn head_answer<T, E>(read: Result<Option<T>, E>, absent: E) -> (Option<T>, Option<E>) {
    match read {
        Ok(Some(change)) => (Some(change), None),
        Ok(None) => (None, Some(absent)),
        Err(refused) => (None, Some(refused)),
    }
}

/// A head that could not be read ends the subscription only when the read before gave none either.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        repeated ==> out == unread,
        !repeated ==> out is None,
))]
pub(crate) fn repeated_refusal<E>(unread: Option<E>, repeated: bool) -> Option<E> {
    if repeated { unread } else { None }
}

/// Every log position lies above a starting cut that no position is known for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        reported matches Some(at) ==> out == at,
        reported is None ==> out == 0,
))]
pub(crate) fn log_start(reported: Option<u64>) -> u64 {
    match reported {
        Some(at) => at,
        None => 0,
    }
}

/// The first record of a log is at position one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> at > 0,
))]
pub(crate) fn holds_records(at: u64) -> bool {
    at > 0
}

/// `same` compares the new scope with the one before, and holds none for the first scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> same == Some(false),
))]
pub(crate) fn scope_moved(same: Option<bool>) -> bool {
    match same {
        Some(same) => !same,
        None => false,
    }
}

/// The first item of the page, when the resume cursor grew over its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        encoded > limit ==> out == first,
        encoded <= limit ==> out is None,
))]
pub(crate) fn oversized_item<T>(encoded: usize, limit: usize, first: Option<T>) -> Option<T> {
    if encoded > limit { first } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> charge(encoded, capacity, entry) > usize::MAX as int,
        out matches Some(bytes) ==> bytes as int == charge(encoded, capacity, entry),
))]
pub(crate) fn retained_charge(encoded: usize, capacity: usize, entry: usize) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(0 <= capacity as int * entry as int) by (nonlinear_arith)
            requires capacity >= 0, entry >= 0;
    }
    let messages = encoded.checked_mul(4);
    let events = capacity.checked_mul(entry);
    match (messages, events) {
        (Some(messages), Some(events)) => messages.checked_add(events),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match cut { Some(Ok(at)) => out == Some(at), None | Some(Err(_)) => out is None },
))]
pub(crate) fn starting_position<E>(cut: Option<Result<u64, E>>) -> Option<u64> {
    match cut { Some(Ok(at)) => Some(at), None | Some(Err(_)) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (cursor is None || cursor == Some((true, true))),
))]
pub(crate) fn valid_resume(cursor: Option<(bool, bool)>) -> bool {
    match cursor { None => true, Some((scoped, bound)) => scoped && bound }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match committed { None => true, Some(at) => at <= held },
))]
pub(crate) fn line_accepts(committed: Option<u64>, held: u64) -> bool {
    match committed { None => true, Some(at) => !past_cut(at, held) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if restored { Err::<Option<T>, ()>(()) } else { Ok::<Option<T>, ()>(head) },
))]
pub(crate) fn lifecycle_head<T>(restored: bool, head: Option<T>) -> Result<Option<T>, ()> {
    if restored { Err(()) } else { Ok(head) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match at { None => true, Some(version) => version >= held },
))]
pub(crate) fn scope_current(at: Option<u64>, held: u64) -> bool {
    match at { None => true, Some(version) => version >= held }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn resume_and_scope_include_the_boundary_version() {
    assert_eq!(starting_position(Some(Err(()))), None);
    assert!(!valid_resume(Some((true, false))));
    assert!(line_accepts(Some(4), 4));
    assert!(!line_accepts(Some(5), 4));
    assert_eq!(lifecycle_head(true, Some(4)), Err(()));
    assert!(scope_current(Some(4), 4));
    assert!(!scope_current(Some(3), 4));
}
