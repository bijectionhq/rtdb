//! Where the cookies of a header state the session, and who owns a caller.
//!
//! `verification/verus/w26_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whose the connection of a caller is.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Owner {
    Nobody,
    /// An identity that is drawn for this login.
    Drawn,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn blank(byte: u8) -> bool {
    byte == 32 || byte == 9
}

/// `end` is the first `sign` from `from` on, or `limit` where there is none.
pub open spec fn runs_to(bytes: Seq<u8>, sign: u8, from: int, limit: int, end: int) -> bool {
    &&& from <= end <= limit
    &&& forall|i: int| from <= i < end ==> #[trigger] bytes[i] != sign
    &&& end < limit ==> bytes[end] == sign
}

/// The bytes from `first` to `last` are those from `from` to `limit` without the blanks around them.
pub open spec fn shows(bytes: Seq<u8>, from: int, limit: int, first: int, last: int) -> bool {
    &&& from <= first <= last <= limit
    &&& forall|i: int| from <= i < first ==> blank(#[trigger] bytes[i])
    &&& forall|i: int| last <= i < limit ==> blank(#[trigger] bytes[i])
    &&& first < last ==> !blank(bytes[first]) && !blank(bytes[last - 1])
}

pub open spec fn names(bytes: Seq<u8>, from: int, limit: int, name: Seq<u8>) -> bool {
    &&& limit - from == name.len()
    &&& forall|i: int| 0 <= i < name.len() ==> #[trigger] name[i] == bytes[from + i]
}

/// A name that a cookie can have.
pub open spec fn plain(name: Seq<u8>) -> bool {
    &&& name.len() > 0
    &&& !blank(name[0])
    &&& forall|i: int| 0 <= i < name.len() ==> #[trigger] name[i] != 61
}

/// The cookie from `from` to `limit` has this name and the nonempty value from `start` to `end`.
pub open spec fn is_value(bytes: Seq<u8>, name: Seq<u8>, from: int, limit: int, start: int, end: int) -> bool {
    &&& from <= start - 1 - name.len()
    &&& start < end <= limit
    &&& bytes[start - 1] == 61
    &&& names(bytes, start - 1 - name.len(), start - 1, name)
    &&& forall|i: int| from <= i < start - 1 - name.len() ==> blank(#[trigger] bytes[i])
    &&& forall|i: int| end <= i < limit ==> blank(#[trigger] bytes[i])
    &&& !blank(bytes[end - 1])
}

/// A header holds a cookie from `from` to `limit`.
pub open spec fn cookie_at(bytes: Seq<u8>, from: int, limit: int) -> bool {
    &&& 0 <= from
    &&& from == 0 || bytes[from - 1] == 59
    &&& runs_to(bytes, 59, from, bytes.len() as int, limit)
}

/// No cookie that begins before `before` has the name and a value.
pub open spec fn none_before(bytes: Seq<u8>, name: Seq<u8>, before: int) -> bool {
    forall|from: int, limit: int, start: int, end: int|
        0 <= from < before && cookie_at(bytes, from, limit) ==> !#[trigger] is_value(bytes, name, from, limit, start, end)
}

/// What a cookie shows and where its sign stands leave one place for a value.
proof fn a_value_has_one_place(
    bytes: Seq<u8>, name: Seq<u8>, from: int, limit: int, first: int, last: int, sign: int, start: int, end: int,
)
    requires
        0 <= from,
        limit <= bytes.len(),
        plain(name),
        from <= first <= limit,
        forall|i: int| from <= i < first ==> blank(#[trigger] bytes[i]),
        first < limit ==> !blank(bytes[first]),
        first <= last <= limit,
        forall|i: int| last <= i < limit ==> blank(#[trigger] bytes[i]),
        last > first ==> !blank(bytes[last - 1]),
        runs_to(bytes, 61, first, last, sign),
        is_value(bytes, name, from, limit, start, end),
    ensures
        first == start - 1 - name.len(),
        sign == start - 1,
        last == end,
{
    let begin = start - 1 - name.len();
    assert(name[0] == bytes[begin + 0]);
    assert(!blank(bytes[begin]));
    if begin < first {
        assert(blank(bytes[begin]));
    }
    if first < begin {
        assert(blank(bytes[first]));
    }
    assert(first == begin);
    if last < end {
        assert(blank(bytes[end - 1]));
    }
    if end < last {
        assert(blank(bytes[last - 1]));
    }
    assert(last == end);
    if start - 1 < sign {
        assert(bytes[start - 1] != 61);
    }
    if sign < start - 1 {
        assert(bytes[sign] == 61);
        assert(name[sign - begin] == bytes[begin + (sign - begin)]);
        assert(name[sign - begin] != 61);
    }
}

/// A cookie without the value leaves the search at the next one.
proof fn a_cookie_is_passed(bytes: Seq<u8>, name: Seq<u8>, from: int, limit: int)
    requires
        none_before(bytes, name, from),
        cookie_at(bytes, from, limit),
        forall|start: int, end: int| !#[trigger] is_value(bytes, name, from, limit, start, end),
    ensures none_before(bytes, name, limit + 1),
{
    assert forall|p: int, q: int, start: int, end: int| 0 <= p < limit + 1 && cookie_at(bytes, p, q)
        implies !#[trigger] is_value(bytes, name, p, q, start, end) by {
        if from < p {
            assert(bytes[p - 1] == 59);
            assert(bytes[p - 1] != 59);
        } else if p == from {
            if q < limit {
                assert(bytes[q] == 59);
                assert(bytes[q] != 59);
            }
            if limit < q {
                assert(bytes[limit] == 59);
                assert(bytes[limit] != 59);
            }
            assert(q == limit);
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> blank(byte)))]
pub(crate) fn is_blank(byte: u8) -> bool {
    byte == b' ' || byte == b'\t'
}

/// The first `sign` between two places, or the later place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= limit <= bytes@.len(),
    ensures runs_to(bytes@, sign, from as int, limit as int, out as int),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn sign_at(bytes: &[u8], sign: u8, from: usize, limit: usize) -> usize {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= limit,
            limit <= bytes@.len(),
            forall|i: int| from <= i < at ==> #[trigger] bytes@[i] != sign,
        decreases limit - at,
    ))]
    while at < limit {
        if bytes[at] == sign {
            return at;
        }
        at += 1;
    }
    limit
}

/// The first byte between two places that is not blank, or the later place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= limit <= bytes@.len(),
    ensures
        from <= out <= limit,
        forall|i: int| from <= i < out ==> blank(#[trigger] bytes@[i]),
        out < limit ==> !blank(bytes@[out as int]),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn first_shown(bytes: &[u8], from: usize, limit: usize) -> usize {
    let mut first = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= first <= limit,
            limit <= bytes@.len(),
            forall|i: int| from <= i < first ==> blank(#[trigger] bytes@[i]),
        decreases limit - first,
    ))]
    while first < limit {
        if !is_blank(bytes[first]) {
            return first;
        }
        first += 1;
    }
    limit
}

/// Behind the last byte between two places that is not blank, or the earlier place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= limit <= bytes@.len(),
    ensures
        from <= out <= limit,
        forall|i: int| out <= i < limit ==> blank(#[trigger] bytes@[i]),
        out > from ==> !blank(bytes@[out - 1]),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn last_shown(bytes: &[u8], from: usize, limit: usize) -> usize {
    let mut last = limit;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= last <= limit,
            limit <= bytes@.len(),
            forall|i: int| last <= i < limit ==> blank(#[trigger] bytes@[i]),
        decreases last - from,
    ))]
    while last > from {
        if !is_blank(bytes[last - 1]) {
            return last;
        }
        last -= 1;
    }
    from
}

/// Whether the bytes between two places are this name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= limit <= bytes@.len(),
    ensures out <==> names(bytes@, from as int, limit as int, name@),
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(crate) fn is_name(bytes: &[u8], from: usize, limit: usize, name: &[u8]) -> bool {
    if limit - from != name.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(),
            limit - from == name@.len(),
            from <= limit <= bytes@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] name@[i] == bytes@[from + i],
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if name[at] != bytes[from + at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(name@[at as int] != bytes@[from + at as int]); }
            return false;
        }
        at += 1;
    }
    true
}

/// The nonempty value of the cookie between two places, if it has this name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from <= limit <= bytes@.len(), plain(name@),
    ensures
        out matches Some(value) ==> is_value(bytes@, name@, from as int, limit as int, value.0 as int, value.1 as int),
        out is None ==> forall|start: int, end: int|
            !#[trigger] is_value(bytes@, name@, from as int, limit as int, start, end),
))]
pub(crate) fn cookie_value(bytes: &[u8], from: usize, limit: usize, name: &[u8]) -> Option<(usize, usize)> {
    let first = first_shown(bytes, from, limit);
    let last = last_shown(bytes, first, limit);
    let sign = sign_at(bytes, b'=', first, last);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|start: int, end: int|
            #[trigger] is_value(bytes@, name@, from as int, limit as int, start, end)
            implies first == start - 1 - name@.len() && sign == start - 1 && last == end by {
            a_value_has_one_place(
                bytes@, name@, from as int, limit as int, first as int, last as int, sign as int, start, end,
            );
        }
    }
    if sign < last && last - sign > 1 && is_name(bytes, first, sign, name) {
        #[cfg(verus_keep_ghost)]
        proof! { assert(sign as int - name@.len() == first as int); }
        Some((sign + 1, last))
    } else {
        None
    }
}

/// The value of the first cookie of a header that has this name and a value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires plain(name@),
    ensures
        out matches Some(value) ==> exists|from: int, limit: int| {
            &&& cookie_at(bytes@, from, limit)
            &&& none_before(bytes@, name@, from)
            &&& #[trigger] is_value(bytes@, name@, from, limit, value.0 as int, value.1 as int)
        },
        out is None ==> none_before(bytes@, name@, (bytes@.len() + 1) as int),
))]
pub(crate) fn first_value(bytes: &[u8], name: &[u8]) -> Option<(usize, usize)> {
    let mut from = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= bytes@.len(),
            from == 0 || bytes@[from - 1] == 59,
            plain(name@),
            none_before(bytes@, name@, from as int),
        decreases bytes@.len() - from,
    ))]
    loop {
        let limit = sign_at(bytes, b';', from, bytes.len());
        #[cfg(verus_keep_ghost)]
        proof! { assert(cookie_at(bytes@, from as int, limit as int)); }
        if let Some((start, end)) = cookie_value(bytes, from, limit, name) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(is_value(bytes@, name@, from as int, limit as int, start as int, end as int)); }
            return Some((start, end));
        }
        #[cfg(verus_keep_ghost)]
        proof! { a_cookie_is_passed(bytes@, name@, from as int, limit as int); }
        if limit == bytes.len() {
            return None;
        }
        from = limit + 1;
    }
}

/// Only a login with neither credentials nor a keyed connection shares the anonymous owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Nobody <==> (without_credentials && !keyed),
        out is Drawn <==> (!without_credentials || keyed),
))]
pub(crate) fn owner_of(without_credentials: bool, keyed: bool) -> Owner {
    if without_credentials && !keyed { Owner::Nobody } else { Owner::Drawn }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_an_unkeyed_login_without_credentials_is_anonymous() {
    assert!(matches!(owner_of(true, false), Owner::Nobody));
    assert!(matches!(owner_of(true, true), Owner::Drawn));
    assert!(matches!(owner_of(false, false), Owner::Drawn));
    assert!(matches!(owner_of(false, true), Owner::Drawn));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_value_is_that_of_the_first_cookie_of_the_name() {
    let found = |header: &'static str| first_value(header.as_bytes(), b"id").and_then(|(start, end)| header.get(start..end));
    assert_eq!(found("x=y; id=one; id=two"), Some("one"));
    assert_eq!(found("id=;\tid=a=b \t"), Some("a=b"));
    assert_eq!(found(" id= one"), Some(" one"));
    for header in ["", ";", "id", "id=", "id= ;", "id =one", "idx=one", "i=d"] {
        assert_eq!(found(header), None, "{header}");
    }
}
