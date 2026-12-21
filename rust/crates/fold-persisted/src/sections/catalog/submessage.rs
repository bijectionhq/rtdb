//! One length-delimited protobuf field with a one-byte key.
//! The caller owns the key and gets back exactly the following suffix.

#![allow(unexpected_cfgs)]

use rtdb_value::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn bytes(tag: u8, value: Seq<u8>) -> Seq<u8> {
        seq![tag] + varint::bytes(value.len() as u64) + value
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
pub(super) fn append(out: &mut Vec<u8>, tag: u8, value: &[u8]) {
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
pub(super) fn split(input: &[u8], tag: u8) -> Option<(&[u8], &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! { canonical(input@, tag); }
    if input.is_empty() || input[0] != tag { return None; }
    let Ok((size, data)) = varint::split(&input[1..]) else { return None; };
    if size > data.len() as u64 { return None; }
    Some((&data[..size as usize], &data[size as usize..]))
}
