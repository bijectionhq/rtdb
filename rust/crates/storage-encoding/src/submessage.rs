//! Length-delimited protobuf fields with one-byte keys.
//! The caller owns the key and gets back exactly the following suffix.

#![allow(unexpected_cfgs)]

use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// A text field is accepted exactly when the supplied decoder recognizes UTF-8.
    /// Both history entries and physical admissions use this interface.
    pub open spec fn utf8<F: Fn(&[u8]) -> Option<String>>(decode: F) -> bool {
        &&& forall|name: &[u8]| #[trigger] decode.requires((name,))
        &&& forall|name: &[u8], text: Option<String>| #[trigger] decode.ensures((name,), text) ==> {
            &&& text.is_some() == vstd::utf8::valid_utf8(name@)
            &&& text matches Some(s) ==> s@ == vstd::utf8::decode_utf8(name@)
        }
    }

    pub open spec fn bytes(tag: u8, value: Seq<u8>) -> Seq<u8> {
        seq![tag] + varint::bytes(value.len() as u64) + value
    }

    /// An embedded writer only has to handle the prefix it receives.
    pub open spec fn writer<F: FnOnce(Vec<u8>) -> Option<Vec<u8>>>(
        write: F, prefix: Seq<u8>, value: Option<Seq<u8>>,
    ) -> bool {
        &&& forall|v: Vec<u8>| v@ == prefix ==> #[trigger] call_requires(write, (v,))
        &&& forall|v: Vec<u8>, o: Option<Vec<u8>>| v@ == prefix &&
            #[trigger] call_ensures(write, (v,), o) ==> match value {
                Some(bytes) => o matches Some(out) && out@ == prefix + bytes,
                None => o.is_none(),
            }
    }

    pub open spec fn parse(input: Seq<u8>, tag: u8) -> Option<(Seq<u8>, Seq<u8>)> {
        if input.len() == 0 || input[0] != tag { None }
        else {
            match varint::parse(input.skip(1), u64::MAX) {
                Ok((size, data)) if size <= data.len() =>
                    Some((data.take(size as int), data.skip(size as int))),
                _ => None,
            }
        }
    }

    pub proof fn appended(tag: u8, value: Seq<u8>, tail: Seq<u8>)
        requires value.len() <= u64::MAX,
        ensures
            parse(bytes(tag, value) + tail, tag) == Some((value, tail)),
            2 + value.len() <= bytes(tag, value).len() <= 11 + value.len(),
    {
        let n = value.len() as u64;
        let input = bytes(tag, value) + tail;
        varint::width(n);
        varint::prepend(n, value + tail, u64::MAX);
        assert(input[0] == tag);
        assert(input.skip(1) =~= varint::bytes(n) + (value + tail));
        assert((value + tail).take(n as int) =~= value);
        assert((value + tail).skip(n as int) =~= tail);
    }

    pub proof fn sized(tag: u8, value: Seq<u8>)
        requires value.len() <= u64::MAX,
        ensures bytes(tag, value).len() == varint::delimited(value.len() as u64),
    {
        varint::measured(value.len() as u64);
    }

    pub proof fn canonical(input: Seq<u8>, tag: u8)
        ensures parse(input, tag) matches Some((value, tail)) ==>
            input == bytes(tag, value) + tail && value.len() <= u64::MAX &&
            2 + value.len() <= bytes(tag, value).len() <= 11 + value.len(),
    {
        if input.len() == 0 || input[0] != tag { return; }
        let rest = input.skip(1);
        varint::canonical(rest, u64::MAX);
        if let Ok((n, data)) = varint::parse(rest, u64::MAX) {
            if n <= data.len() {
                let value = data.take(n as int);
                let tail = data.skip(n as int);
                varint::width(n);
                assert(input =~= seq![tag] + rest);
                assert(data =~= value + tail);
                assert(input =~= bytes(tag, value) + tail);
            }
        }
    }

    pub proof fn interrupted(tag: u8, value: Seq<u8>, cut: int)
        requires value.len() <= u64::MAX, 0 <= cut < bytes(tag, value).len(),
        ensures parse(bytes(tag, value).take(cut), tag) == None,
    {
        let all = bytes(tag, value);
        let short = all.take(cut);
        let missing = all.skip(cut);
        appended(tag, value, Seq::empty());
        assert(all + Seq::<u8>::empty() =~= all);
        canonical(short, tag);
        if let Some((part, tail)) = parse(short, tag) {
            appended(tag, part, tail + missing);
            assert(all =~= short + missing);
            assert((bytes(tag, part) + tail) + missing =~= bytes(tag, part) + (tail + missing));
            assert(false);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    final(out)@ == old(out)@ + bytes(tag, value@),
    value@.len() <= u64::MAX,
))]
pub fn append(out: &mut Vec<u8>, tag: u8, value: &[u8]) {
    out.push(tag);
    varint::append(out, value.len() as u64);
    out.extend_from_slice(value);
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((value, tail)) ==> parse(input@, tag) == Some((value@, tail@)) &&
        input@ == bytes(tag, value@) + tail@ &&
        2 + value@.len() <= bytes(tag, value@).len() <= 11 + value@.len(),
    out.is_none() == parse(input@, tag).is_none(),
))]
pub fn split(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! { canonical(input@, tag); }
    if input.is_empty() || input[0] != tag { return None; }
    let Ok((size, data)) = varint::split(&input[1..]) else { return None; };
    if size > data.len() as u64 { return None; }
    Some((&data[..size as usize], &data[size as usize..]))
}

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn owned(rows: Seq<Vec<u8>>) -> Seq<Seq<u8>> {
        rows.map_values(|bytes: Vec<u8>| bytes@)
    }

    pub open spec fn borrowed(rows: Seq<&[u8]>) -> Seq<Seq<u8>> {
        rows.map_values(|bytes: &[u8]| bytes@)
    }

    #[verifier::opaque]
    pub open spec fn rows(tag: u8, values: Seq<Seq<u8>>) -> Seq<u8>
        decreases values.len(),
    {
        if values.len() == 0 { Seq::empty() }
        else { rows(tag, values.drop_last()) + bytes(tag, values.last()) }
    }

    pub proof fn next_row(tag: u8, values: Seq<Seq<u8>>, i: int)
        requires 0 <= i < values.len(),
        ensures rows(tag, values.take(i + 1)) == rows(tag, values.take(i)) + bytes(tag, values[i]),
    {
        reveal(rows);
        let next = values.take(i + 1);
        assert(next.drop_last() =~= values.take(i));
        assert(next.last() == values[i]);
    }

    pub proof fn prefix_bound(tag: u8, values: Seq<Seq<u8>>, i: int)
        requires 0 <= i <= values.len(),
        ensures rows(tag, values.take(i)).len() <= rows(tag, values).len(),
        decreases values.len() - i,
    {
        if i == values.len() {
            assert(values.take(i) =~= values);
        } else {
            next_row(tag, values, i);
            prefix_bound(tag, values, i + 1);
        }
    }

    #[verifier::opaque]
    pub open spec fn scan(tag: u8, input: Seq<u8>, seen: Seq<Seq<u8>>) ->
        Option<(Seq<Seq<u8>>, Seq<u8>)>
        decreases input.len(),
    {
        if input.len() == 0 || input[0] != tag { Some((seen, input)) }
        else {
            match parse(input, tag) {
                Some((v, tail)) if tail.len() < input.len() => scan(tag, tail, seen.push(v)),
                _ => None,
            }
        }
    }

    pub proof fn with_rows(tag: u8, values: Seq<Seq<u8>>, tail: Seq<u8>)
        requires
            forall|i: int| 0 <= i < values.len() ==> #[trigger] values[i].len() <= u64::MAX,
        ensures scan(tag, rows(tag, values) + tail, Seq::empty()) == scan(tag, tail, values),
            (tail.len() == 0 || tail[0] != tag) ==> scan(tag, tail, values) == Some((values, tail)),
        decreases values.len(),
    {
        reveal(rows);
        reveal(scan);
        if values.len() == 0 {
            assert(rows(tag, values) + tail =~= tail);
            assert(values =~= Seq::<Seq<u8>>::empty());
        } else {
            let last = values.last();
            let start = values.drop_last();
            let next = bytes(tag, last) + tail;
            assert(last.len() <= u64::MAX);
            assert(next[0] == tag);
            assert forall|i: int| 0 <= i < start.len() implies #[trigger] start[i].len() <= u64::MAX by {
                assert(start[i] == values[i]);
            }
            with_rows(tag, start, next);
            appended(tag, last, tail);
            assert(rows(tag, values) + tail =~= rows(tag, start) + next);
            assert(start.push(last) =~= values);
        }
    }
}

/// Encode the ordered occurrences of a repeated length-delimited field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == rows(tag, owned(values@)),
    forall|i: int| 0 <= i < values@.len() ==> #[trigger] owned(values@)[i].len() <= u64::MAX,
))]
pub fn pack(tag: u8, values: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows(tag, owned(values@.take(0))) == Seq::<u8>::empty()) by { reveal(rows); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= values.len(), out@ == rows(tag, owned(values@.take(i as int))),
            forall|j: int| 0 <= j < i ==> #[trigger] values@[j]@.len() <= u64::MAX,
        decreases values.len() - i,
    ))]
    while i < values.len() {
        append(&mut out, tag, &values[i]);
        #[cfg(verus_keep_ghost)]
        proof! {
            let extended = owned(values@.take(i + 1));
            assert(extended.drop_last() =~= owned(values@.take(i as int)));
            assert(extended.last() == values@[i as int]@);
            assert(out@ == rows(tag, extended)) by { reveal(rows); }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(values@.take(i as int) =~= values@);
        assert forall|j: int| 0 <= j < values@.len() implies
            #[trigger] owned(values@)[j].len() <= u64::MAX by {
            assert(owned(values@)[j] == values@[j]@);
        }
    }
    out
}

/// Consume all consecutive occurrences of the field and return the exact tail.
/// A malformed occurrence refuses the entire prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == scan(tag, input@, Seq::empty()).is_none(),
    out matches Some((values, rest)) ==>
        scan(tag, input@, Seq::empty()) == Some((borrowed(values@), rest@)) &&
        input@ == rows(tag, borrowed(values@)) + rest@ &&
        2 * values@.len() + rest@.len() <= input@.len() &&
        (rest@.len() == 0 || rest@[0] != tag),
))]
pub fn unpack(input: &[u8], tag: u8) -> Option<(Vec<&[u8]>, &[u8])> {
    let mut values = Vec::new();
    let mut rest = input;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(borrowed(values@) =~= Seq::<Seq<u8>>::empty());
        assert(rows(tag, borrowed(values@)) == Seq::<u8>::empty()) by { reveal(rows); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            scan(tag, input@, Seq::empty()) == scan(tag, rest@, borrowed(values@)),
            input@ == rows(tag, borrowed(values@)) + rest@,
            2 * values@.len() + rest@.len() <= input@.len(),
        decreases rest.len(),
    ))]
    while !rest.is_empty() && rest[0] == tag {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(scan); }
        let (body, next) = split(rest, tag)?;
        #[cfg(verus_keep_ghost)]
        proof! {
            let seen = borrowed(values@);
            let extended = borrowed(values@.push(body));
            assert(extended =~= seen.push(body@));
            assert(extended.drop_last() =~= seen);
            assert(extended.last() == body@);
            assert(rows(tag, extended) + next@ =~= rows(tag, seen) + rest@) by { reveal(rows); }
        }
        values.push(body);
        rest = next;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(scan(tag, rest@, borrowed(values@)) == Some((borrowed(values@), rest@))) by { reveal(scan); }
    }
    Some((values, rest))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_repeated_field_stops_at_the_first_other_tag() {
        let values = [vec![], vec![18, 0], vec![7; 128]];
        let mut bytes = pack(10, &values);
        append(&mut bytes, 18, &[31, 32]);
        let (seen, rest) = unpack(&bytes, 10).unwrap();
        assert_eq!(seen, values.iter().map(Vec::as_slice).collect::<Vec<_>>());
        assert_eq!(rest, &[18, 2, 31, 32]);
        let (body, tail) = split(rest, 18).unwrap();
        assert_eq!(body, &[31, 32]);
        assert!(tail.is_empty());
    }

    #[test]
    fn a_broken_occurrence_refuses_the_whole_prefix() {
        let mut bytes = pack(10, &[vec![11]]);
        let complete = bytes.len();
        append(&mut bytes, 10, &[1; 128]);
        for cut in complete + 1..bytes.len() {
            assert!(unpack(&bytes[..cut], 10).is_none());
        }
        assert!(unpack(&[10, 0, 10, 128, 0], 10).is_none());
        assert!(unpack(&[10, 0, 10, 1], 10).is_none());
    }
}
