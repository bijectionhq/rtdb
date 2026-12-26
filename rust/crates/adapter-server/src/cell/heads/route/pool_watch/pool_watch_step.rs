//! Pure decisions for pool watch.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum TransportFailure<T> {
    Internal,
    Item(T),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum EvidenceFailure {
    Incomplete,
    Forward,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn fits(length: usize, limit: usize) -> bool { length <= limit }
pub(crate) open spec fn failure<T>(first: Option<T>) -> TransportFailure<T> {
    match first {
        Some(item) => TransportFailure::Item(item),
        None => TransportFailure::Internal,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if committed { scope } else { None },
))]
pub(crate) fn counter_scope<T>(committed: bool, scope: Option<T>) -> Option<T> {
    if committed { scope } else { None }
}

/// A cursor never lowers the starting cut, and a seal never lowers the recorded end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed {
        Some(position) => if floor < position { position } else { floor },
        None => floor,
    },
))]
// lean-link: watch_opening = RTDB.Read.WatchOpening.headProgress
pub(crate) fn head_progress(floor: u64, observed: Option<u64>) -> u64 {
    if let Some(position) = observed {
        if position > floor { return position; }
    }
    floor
}

/// An unseen live head is news only when requested by id. An unseen end is always news.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if by_id || ended { 0u64 } else { version },
))]
pub(crate) fn unheld_version(by_id: bool, ended: bool, version: u64) -> u64 {
    if ended || by_id { 0 } else { version }
}

/// A stated version, including zero, takes precedence over the unheld policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match known { Some(version) => version, None => unheld },
))]
pub(crate) fn held_version(known: Option<u64>, unheld: u64) -> u64 {
    match known {
        Some(version) => version,
        None => unheld,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(length, limit),
))]
pub(crate) fn transport_fits(length: usize, limit: usize) -> bool {
    length <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == failure(first),
))]
pub(crate) fn transport_failure<T>(first: Option<T>) -> TransportFailure<T> {
    match first { Some(item) => TransportFailure::Item(item), None => TransportFailure::Internal }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match *result { Ok(allowed) => Some(allowed), Err(_) => None },
))]
pub(crate) fn read_grant<E>(result: &Result<bool, E>) -> Option<bool> {
    match result { Ok(allowed) => Some(*allowed), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if forked { fork } else { ordinary },
))]
pub(crate) fn lifecycle<T>(forked: bool, ordinary: T, fork: T) -> T {
    if forked { fork } else { ordinary }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Incomplete) <==> (corrupt || equivocated),
))]
pub(crate) fn seal_failure(corrupt: bool, equivocated: bool) -> EvidenceFailure {
    if corrupt || equivocated { EvidenceFailure::Incomplete } else { EvidenceFailure::Forward }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Forward) <==> other_replication,
))]
pub(crate) fn genesis_failure(other_replication: bool) -> EvidenceFailure {
    if other_replication { EvidenceFailure::Forward } else { EvidenceFailure::Incomplete }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_cell && covered),
))]
pub(crate) fn resume_allowed(same_cell: bool, covered: bool) -> bool {
    same_cell && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn ranges_present(count: usize) -> bool {
    count > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) <==> bytes@.len() == 16,
        out matches Some(id) ==> (forall|j: int| 0 <= j < 16 ==> #[trigger] id@[j] == bytes@[j]),
))]
pub(crate) fn database_bytes(bytes: &[u8]) -> Option<[u8; 16]> {
    if bytes.len() != 16 { return None; }
    let mut id = [0u8; 16];
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() == 16,
            i <= 16,
            forall|j: int| 0 <= j < i ==> #[trigger] id@[j] == bytes@[j],
        decreases 16 - i,
    ))]
    while i < 16 {
        id[i] = bytes[i];
        i += 1;
    }
    Some(id)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn cursors_and_seals_only_advance_the_point() {
        assert_eq!(head_progress(7, None), 7);
        assert_eq!(head_progress(7, Some(0)), 7);
        assert_eq!(head_progress(7, Some(7)), 7);
        assert_eq!(head_progress(7, Some(u64::MAX)), u64::MAX);
        assert_eq!(head_progress(u64::MAX, Some(7)), u64::MAX);
    }

    #[test]
    fn a_held_version_overrides_the_live_and_terminal_defaults() {
        for by_id in [false, true] {
            for ended in [false, true] {
                let fallback = unheld_version(by_id, ended, 42);
                assert_eq!(held_version(None, fallback), if by_id || ended { 0 } else { 42 });
                assert_eq!(held_version(Some(0), fallback), 0);
                assert_eq!(held_version(Some(41), fallback), 41);
            }
        }
    }
}
