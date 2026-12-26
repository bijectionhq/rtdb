//! What the relay of a family read decides: which feature a header asks for, which exchange a call takes, and whether a
//! failure says that the pool has no relay.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a family read reaches the home pool.
pub(super) enum ReadExchange {
    /// The answer is passed on as it streams.
    Stream,
    /// The home pool hands out its remote members, which this ingress reads for it.
    Scan,
}

/// Which exchange of one family member a path names.
pub(super) enum MemberExchange {
    Page,
    BindingProbe,
    /// This route relays nothing else.
    Refused,
}

/// What the caller is told of a failed exchange.
pub(super) enum Failure {
    /// The pool has no relay.
    Unsupported,
    /// The status as it came.
    Told,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A header value has no other white space.
pub(super) open spec fn blank(byte: u8) -> bool { byte == 32 || byte == 9 }

/// The bytes of `names` from `start` up to `stop` are `feature`.
pub(super) open spec fn spells(names: Seq<u8>, start: int, stop: int, feature: Seq<u8>) -> bool {
    &&& 0 <= start <= stop <= names.len()
    &&& stop - start == feature.len()
    &&& forall|i: int| 0 <= i < feature.len() ==> names[start + i] == #[trigger] feature[i]
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> blank(byte)))]
pub(super) fn is_blank(byte: u8) -> bool {
    byte == 32 || byte == 9
}

/// Where the name that starts at `from` ends: at the next comma, or with the header.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        from <= out,
        from <= names@.len() ==> out <= names@.len(),
        out < names@.len() ==> names@[out as int] == 44,
        forall|i: int| from <= i < out && i < names@.len() ==> #[trigger] names@[i] != 44,
))]
pub(super) fn name_end(names: &[u8], from: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at,
            at <= names@.len() || at == from,
            forall|i: int| from <= i < at && i < names@.len() ==> #[trigger] names@[i] != 44,
        decreases names@.len() - at,
    ))]
    while at < names.len() && names[at] != 44 {
        at += 1;
    }
    at
}

/// Where the name between `from` and `end` starts, behind its blanks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        from <= out,
        out <= end || out == from,
        forall|i: int| from <= i < out && i < names@.len() ==> blank(#[trigger] names@[i]),
        out < end && out < names@.len() ==> !blank(names@[out as int]),
))]
pub(super) fn name_start(names: &[u8], from: usize, end: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at,
            at <= end || at == from,
            forall|i: int| from <= i < at && i < names@.len() ==> blank(#[trigger] names@[i]),
        decreases names@.len() - at,
    ))]
    while at < end && at < names.len() && is_blank(names[at]) {
        at += 1;
    }
    at
}

/// Where the name between `start` and `end` stops, before its blanks.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= end,
        start <= end ==> start <= out,
        forall|i: int| out <= i < end && i < names@.len() ==> blank(#[trigger] names@[i]),
        start < out <= names@.len() ==> !blank(names@[out - 1]),
))]
pub(super) fn name_stop(names: &[u8], start: usize, end: usize) -> usize {
    let mut at = end;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= end,
            start <= end ==> start <= at,
            forall|i: int| at <= i < end && i < names@.len() ==> blank(#[trigger] names@[i]),
        decreases at,
    ))]
    while start < at && at <= names.len() && is_blank(names[at - 1]) {
        at -= 1;
    }
    at
}

/// Whether the name from `start` up to `stop` is `feature`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> spells(names@, start as int, stop as int, feature@),
))]
pub(super) fn names_feature(names: &[u8], start: usize, stop: usize, feature: &[u8]) -> bool {
    if start > stop || stop > names.len() || stop - start != feature.len() {
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            start <= stop <= names@.len(),
            stop - start == feature@.len(),
            at <= feature@.len(),
            forall|i: int| 0 <= i < at ==> names@[start + i] == #[trigger] feature@[i],
        decreases feature@.len() - at,
    ))]
    while at < feature.len() {
        if names[start + at] != feature[at] {
            return false;
        }
        at += 1;
    }
    true
}

/// Where the next name starts, behind the comma at `end`. A header that ends there has no other name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures end < length ==> out == Some((end + 1) as usize), end >= length ==> out is None,
))]
pub(super) fn next_name(length: usize, end: usize) -> Option<usize> {
    if end < length { Some(end + 1) } else { None }
}

/// Only a query for family subjects can need the members of another pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Scan <==> family_subjects))]
pub(super) fn read_exchange(family_subjects: bool) -> ReadExchange {
    if family_subjects { ReadExchange::Scan } else { ReadExchange::Stream }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Page <==> page, out is BindingProbe <==> !page && binding_probe,
))]
pub(super) fn member_exchange(page: bool, binding_probe: bool) -> MemberExchange {
    if page {
        MemberExchange::Page
    } else if binding_probe {
        MemberExchange::BindingProbe
    } else {
        MemberExchange::Refused
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Unsupported <==> relay_absent))]
pub(super) fn failure(relay_absent: bool) -> Failure {
    if relay_absent { Failure::Unsupported } else { Failure::Told }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_read_between_its_commas_and_without_its_blanks() {
        let names = b"one, \ttwo\t ,,";
        assert_eq!((name_end(names, 0), next_name(names.len(), 3)), (3, Some(4)));
        let end = name_end(names, 4);
        let start = name_start(names, 4, end);
        let stop = name_stop(names, start, end);
        assert_eq!((start, stop, end), (6, 9, 11));
        assert!(names_feature(names, start, stop, b"two"));
        assert!(!names_feature(names, start, end, b"two") && !names_feature(names, start, stop, b"twe"));
        assert_eq!((name_start(b"  ", 0, 2), name_stop(b"  ", 2, 2)), (2, 2));
        assert_eq!((name_end(b"", 0), next_name(0, 0)), (0, None));
    }
}
