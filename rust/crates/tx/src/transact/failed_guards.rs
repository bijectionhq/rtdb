//! The failed guard ordinals of one Otherwise decision. Resolution visits
//! guards in request order and takes the alternative only after a failure.
//! One packed uint64 field preserves exactly that ordered nonempty list.

#![allow(unexpected_cfgs)]

use rtdb_scalar::varint;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
#[verifier::opaque]
spec fn ordered(indices: Seq<usize>) -> bool
    decreases indices.len(),
{
    indices.len() <= 1 || (ordered(indices.drop_last()) && indices.drop_last().last() < indices.last())
}

pub(super) closed spec fn valid(indices: Seq<usize>) -> bool {
    indices.len() > 0 && ordered(indices)
}

pub(super) proof fn increasing(indices: Seq<usize>, i: int, j: int)
    requires valid(indices), 0 <= i < j < indices.len(),
    ensures indices[i] < indices[j],
    decreases indices.len(),
{
    reveal(ordered);
    let rest = indices.drop_last();
    if j + 1 == indices.len() {
        if i + 1 < j { increasing(rest, i, j - 1); }
        assert(rest.last() == indices[j - 1]);
    } else {
        increasing(rest, i, j);
    }
    assert(rest[i] == indices[i]);
}

/// Exactly the possible ordinal lists, independently of the guard predicates.
pub(super) proof fn valid_iff(indices: Seq<usize>)
    ensures valid(indices) == (indices.len() > 0 &&
        forall|i: int, j: int| 0 <= i < j < indices.len() ==>
            #[trigger] indices[i] < #[trigger] indices[j]),
    decreases indices.len(),
{
    reveal(ordered);
    if valid(indices) {
        assert forall|i: int, j: int| 0 <= i < j < indices.len() implies
            #[trigger] indices[i] < #[trigger] indices[j] by { increasing(indices, i, j); }
    } else if indices.len() > 1 {
        let rest = indices.drop_last();
        valid_iff(rest);
        if forall|i: int, j: int| 0 <= i < j < indices.len() ==>
            #[trigger] indices[i] < #[trigger] indices[j] {
            assert forall|i: int, j: int| 0 <= i < j < rest.len() implies
                #[trigger] rest[i] < #[trigger] rest[j] by {
                assert(rest[i] == indices[i]);
                assert(rest[j] == indices[j]);
            }
            assert(rest.last() == indices[indices.len() - 2]);
            assert(indices.last() == indices[indices.len() - 1]);
            assert(false);
        }
    }
}

#[verifier::opaque]
pub(super) open spec fn bytes(indices: Seq<usize>) -> Seq<u8>
    decreases indices.len(),
{
    if indices.len() == 0 { Seq::empty() }
    else { bytes(indices.drop_last()) + varint::bytes(indices.last() as u64) }
}

proof fn extend(seen: Seq<usize>, next: usize)
    ensures
        ordered(seen.push(next)) == (ordered(seen) && (seen.len() == 0 || seen.last() < next)),
        bytes(seen.push(next)) == bytes(seen) + varint::bytes(next as u64),
{
    reveal(ordered);
    reveal(bytes);
    assert(seen.push(next).drop_last() =~= seen);
    assert(seen.push(next).last() == next);
}

#[verifier::opaque]
spec fn scan(input: Seq<u8>, seen: Seq<usize>) -> Option<Seq<usize>>
    decreases input.len(),
{
    if input.len() == 0 { if seen.len() == 0 { None } else { Some(seen) } }
    else {
        match varint::parse(input, u64::MAX) {
            Ok((n, rest)) if n <= usize::MAX && rest.len() < input.len() &&
                (seen.len() == 0 || seen.last() < n) => scan(rest, seen.push(n as usize)),
            _ => None,
        }
    }
}

pub(super) closed spec fn parse(input: Seq<u8>) -> Option<Seq<usize>> {
    scan(input, Seq::empty())
}

proof fn prepend(indices: Seq<usize>, tail: Seq<u8>)
    requires ordered(indices),
    ensures
        scan(bytes(indices) + tail, Seq::empty()) == scan(tail, indices),
        indices.len() <= bytes(indices).len() <= 10 * indices.len(),
    decreases indices.len(),
{
    reveal(bytes);
    reveal(scan);
    if indices.len() == 0 {
        assert(indices =~= Seq::<usize>::empty());
        assert(bytes(indices) + tail =~= tail);
    } else {
        let start = indices.drop_last();
        let n = indices.last();
        let next = varint::bytes(n as u64) + tail;
        varint::width(n as u64);
        varint::prepend(n as u64, tail, u64::MAX);
        assert(start.push(n) =~= indices);
        extend(start, n);
        prepend(start, next);
        assert(bytes(indices) + tail =~= bytes(start) + next);
    }
}

pub(super) proof fn recover(indices: Seq<usize>)
    requires valid(indices),
    ensures
        parse(bytes(indices)) == Some(indices),
        indices.len() <= bytes(indices).len() <= 10 * indices.len(),
{
    reveal(scan);
    prepend(indices, Seq::empty());
    assert(bytes(indices) + Seq::<u8>::empty() =~= bytes(indices));
}
}

/// The checked original ordinals and the exact size of their packed
/// representation. No second vector of widened indices is needed.
#[derive(Clone, Copy)]
pub(super) struct Packed<'a> {
    failed: &'a [usize],
    len: usize,
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> Packed<'a> {
    pub(super) closed spec fn indices(self) -> Seq<usize> { self.failed@ }

    pub(super) closed spec fn admitted(self) -> bool {
        valid(self.indices()) && bytes(self.indices()).len() == self.len
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == (valid(failed@) && bytes(failed@).len() <= usize::MAX),
    out matches Some(p) ==> p.admitted() && p.indices() == failed@,
))]
pub(super) fn declare(failed: &[usize]) -> Option<Packed<'_>> {
    if failed.is_empty() { return None; }
    let mut encoded = 0u128;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(ordered(failed@.take(0))) by { reveal(ordered); }
        assert(bytes(failed@.take(0)).len() == 0) by { reveal(bytes); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= failed.len(), !failed.is_empty(),
            ordered(failed@.take(i as int)),
            encoded == bytes(failed@.take(i as int)).len(), encoded <= 10 * i,
        decreases failed.len() - i,
    ))]
    while i < failed.len() {
        let next = failed[i];
        if i > 0 && failed[i - 1] >= next {
            #[cfg(verus_keep_ghost)]
            proof! { if valid(failed@) { increasing(failed@, i - 1, i as int); } }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let start = failed@.take(i as int);
            if i > 0 { assert(start.last() == failed@[i - 1]); }
            extend(start, next);
            assert(start.push(next) =~= failed@.take(i + 1));
        }
        encoded += varint::encoded_len(next as u64) as u128;
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(failed@.take(i as int) =~= failed@); }
    if encoded > usize::MAX as u128 { return None; }
    Some(Packed { failed, len: encoded as usize })
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Packed<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.admitted(),
        ensures out == bytes(self.indices()).len(), valid(self.indices()),
    ))]
    pub(super) fn len(self) -> usize { self.len }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires self.admitted(),
        ensures final(out)@ == old(out)@ + bytes(self.indices()) &&
            parse(bytes(self.indices())) == Some(self.indices()),
    ))]
    pub(super) fn append(self, out: &mut Vec<u8>) {
        let mut i = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            recover(self.indices());
            assert(out@ =~= old(out)@ + bytes(self.indices().take(0))) by { reveal(bytes); }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.failed.len(),
                out@ == old(out)@ + bytes(self.indices().take(i as int)),
            decreases self.failed.len() - i,
        ))]
        while i < self.failed.len() {
            let next = self.failed[i];
            varint::append(out, next as u64);
            #[cfg(verus_keep_ghost)]
            proof! {
                let start = self.indices().take(i as int);
                extend(start, next);
                assert(start.push(next) =~= self.indices().take(i + 1));
                assert(out@ =~= old(out)@ + bytes(self.indices().take(i + 1)));
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.indices().take(i as int) =~= self.indices()); }
    }
}

/// The entire packed field must decode. Do not truncate ordinals on a
/// narrower reader or lose a non-minimal or incomplete final number.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_none() == parse(input@).is_none(),
    out matches Some(failed) ==> parse(input@) == Some(failed@) &&
        valid(failed@) && input@ == bytes(failed@) &&
        failed@.len() <= input@.len() <= 10 * failed@.len(),
))]
pub(super) fn decode(input: &[u8]) -> Option<Vec<usize>> {
    let mut failed: Vec<usize> = Vec::new();
    let mut rest = input;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(failed@ =~= Seq::<usize>::empty());
        assert(ordered(failed@)) by { reveal(ordered); }
        assert(bytes(failed@) + rest@ =~= input@) by { reveal(bytes); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            scan(rest@, failed@) == parse(input@),
            ordered(failed@), input@ == bytes(failed@) + rest@,
        decreases rest.len(),
    ))]
    while !rest.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(scan); }
        let Ok((n, tail)) = varint::split(rest) else { return None; };
        #[cfg(verus_keep_ghost)]
        proof! { varint::width(n); }
        if n > usize::MAX as u64 { return None; }
        let next = n as usize;
        if !failed.is_empty() && failed[failed.len() - 1] >= next { return None; }
        #[cfg(verus_keep_ghost)]
        proof! {
            extend(failed@, next);
            assert(input@ =~= bytes(failed@.push(next)) + tail@);
        }
        failed.push(next);
        rest = tail;
    }
    #[cfg(verus_keep_ghost)]
    proof! { reveal(scan); }
    if failed.is_empty() { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(input@ =~= bytes(failed@));
        recover(failed@);
    }
    Some(failed)
}
