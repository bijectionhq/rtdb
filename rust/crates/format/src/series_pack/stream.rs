//! The outer form of a series stream: its magic, the count of its values, its body and eight bytes that check it all. For a
//! stream of floats the body is its pages, one behind the other.
//!
//! A stream has one stored form, and bytes that are refused are the form of none. The pages cover the count and nothing
//! follows them. That the check is the digest of the bytes before it is decided by the caller.
//! `verification/verus/page_codes` mounts this file.

#![allow(unexpected_cfgs)]

use super::float_frame::{Encoding, Misread, read_page, write_page};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use super::float_frame::{page_parts, proper_page, stored_page, tag_of};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::field::taken;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

/// The bytes that check a stream.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const CHECK: usize = 8;

/// The values that fit in memory at eight bytes each.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_VALUES: u64 = 0x0fff_ffff_ffff_ffff;

/// A stored count may exceed the address space of the reader.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> count <= usize::MAX,
        out matches Some(rows) ==> rows as int == count as int,
))]
pub(crate) fn native_count(count: u64) -> Option<usize> {
    if count > usize::MAX as u64 { None } else { Some(count as usize) }
}

/// The parts of a stream.
pub struct Envelope<'a> {
    /// The bytes that the check stands for.
    pub signed: &'a [u8],
    pub check: &'a [u8],
    pub count: u64,
    pub body: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

/// What the check of a stream stands for.
pub open spec fn enclosed(magic: Seq<u8>, count: u64, body: Seq<u8>) -> Seq<u8> {
    magic + (spec_u64_to_le_bytes(count) + body)
}

/// The stored form of a stream.
pub open spec fn sealed(magic: Seq<u8>, count: u64, body: Seq<u8>, check: Seq<u8>) -> Seq<u8> {
    enclosed(magic, count, body) + check
}

pub proof fn envelope_parts(magic: Seq<u8>, count: u64, body: Seq<u8>, check: Seq<u8>)
    requires magic.len() == 4, check.len() == 8,
    ensures ({
        let signed = enclosed(magic, count, body);
        let stored = sealed(magic, count, body, check);
        &&& stored.len() == signed.len() + 8 && signed.len() == 12 + body.len()
        &&& taken(stored, stored.len() - 8) == Some((signed, check))
        &&& taken(signed, 4) == Some((magic, spec_u64_to_le_bytes(count) + body))
        &&& taken(spec_u64_to_le_bytes(count) + body, 8) == Some((spec_u64_to_le_bytes(count), body))
        &&& spec_u64_from_le_bytes(spec_u64_to_le_bytes(count)) == count
    }),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let number = spec_u64_to_le_bytes(count);
    assert(number.len() == 8);
    field::a_part_is_taken(enclosed(magic, count, body), check);
    field::a_part_is_taken(magic, number + body);
    field::a_part_is_taken(number, body);
}

/// The pages of a stream in front of `tail`.
#[verifier::opaque]
pub open spec fn stored_onto(pages: Seq<(Encoding, Seq<u8>)>, tail: Seq<u8>) -> Seq<u8>
    decreases pages.len(),
{
    if pages.len() == 0 { tail } else { stored_page(pages[0].0, pages[0].1, stored_onto(pages.drop_first(), tail)) }
}

/// How many of `count` values stand on page `page`.
pub open spec fn rows_in(count: int, page: int) -> int { if count - 128 * page < 128 { count - 128 * page } else { 128 } }

pub open spec fn each_proper(pages: Seq<(Encoding, Seq<u8>)>, count: int) -> bool {
    forall|i: int| 0 <= i < pages.len() ==> proper_page((#[trigger] pages[i]).0, pages[i].1, rows_in(count, i))
}

/// `pages` hold `count` values, 128 on each but the last.
pub open spec fn covers(pages: Seq<(Encoding, Seq<u8>)>, count: int) -> bool {
    pages.len() == (count + 127) / 128 && each_proper(pages, count)
}

/// The length of each page fits its field.
pub open spec fn short(pages: Seq<(Encoding, Seq<u8>)>) -> bool {
    forall|i: int| 0 <= i < pages.len() ==> (#[trigger] pages[i]).1.len() <= u16::MAX
}

/// The pages as they were read.
pub open spec fn seen(pages: Seq<(Encoding, &[u8])>) -> Seq<(Encoding, Seq<u8>)> {
    Seq::new(pages.len(), |i: int| (pages[i].0, pages[i].1@))
}

/// The pages as they are written.
pub open spec fn kept(pages: Seq<(Encoding, Vec<u8>)>) -> Seq<(Encoding, Seq<u8>)> {
    Seq::new(pages.len(), |i: int| (pages[i].0, pages[i].1@))
}

pub proof fn proper_pages_are_short(pages: Seq<(Encoding, Seq<u8>)>, count: int)
    requires each_proper(pages, count),
    ensures short(pages),
{
    assert forall|i: int| 0 <= i < pages.len() implies (#[trigger] pages[i]).1.len() <= u16::MAX by {
        assert(proper_page(pages[i].0, pages[i].1, rows_in(count, i)));
    }
}

/// The next page stands behind those before it.
pub proof fn one_more_page(pages: Seq<(Encoding, Seq<u8>)>, next: (Encoding, Seq<u8>), tail: Seq<u8>)
    ensures stored_onto(pages.push(next), tail) == stored_onto(pages, stored_page(next.0, next.1, tail)),
    decreases pages.len(),
{
    reveal(stored_onto);
    let more = pages.push(next);
    if pages.len() == 0 {
        assert(more.drop_first() =~= Seq::<(Encoding, Seq<u8>)>::empty());
        assert(stored_onto(more.drop_first(), tail) == tail);
        assert(more[0] == next);
    } else {
        one_more_page(pages.drop_first(), next, tail);
        assert(more.drop_first() =~= pages.drop_first().push(next));
        assert(more[0] == pages[0]);
    }
}

/// What follows the pages does not change them.
pub proof fn a_tail_follows(pages: Seq<(Encoding, Seq<u8>)>, tail: Seq<u8>)
    ensures stored_onto(pages, tail) == stored_onto(pages, Seq::empty()) + tail,
    decreases pages.len(),
{
    reveal(stored_onto);
    if pages.len() == 0 {
        assert(Seq::<u8>::empty() + tail =~= tail);
    } else {
        let ahead = pages.drop_first();
        a_tail_follows(ahead, tail);
        assert(stored_page(pages[0].0, pages[0].1, stored_onto(ahead, Seq::empty()) + tail)
            =~= stored_page(pages[0].0, pages[0].1, stored_onto(ahead, Seq::empty())) + tail);
    }
}

/// Two readings of the same bytes agree for as long as the shorter one goes.
pub proof fn one_reading_of_pages(a: Seq<(Encoding, Seq<u8>)>, r: Seq<u8>, b: Seq<(Encoding, Seq<u8>)>, t: Seq<u8>)
    requires a.len() <= b.len(), short(a), short(b), stored_onto(a, r) == stored_onto(b, t),
    ensures a == b.take(a.len() as int), r == stored_onto(b.skip(a.len() as int), t),
    decreases a.len(),
{
    reveal(stored_onto);
    let n = a.len() as int;
    if n == 0 {
        assert(a =~= b.take(0));
        assert(b.skip(0) =~= b);
    } else {
        let (p, q) = (a.drop_first(), b.drop_first());
        page_parts(a[0].0, a[0].1, stored_onto(p, r));
        page_parts(b[0].0, b[0].1, stored_onto(q, t));
        assert(seq![tag_of(a[0].0)][0] == tag_of(a[0].0) && seq![tag_of(b[0].0)][0] == tag_of(b[0].0));
        assert(a[0].0 == b[0].0 && a[0].1 == b[0].1);
        assert forall|i: int| 0 <= i < p.len() implies (#[trigger] p[i]).1.len() <= u16::MAX by { assert(p[i] == a[i + 1]); }
        assert forall|i: int| 0 <= i < q.len() implies (#[trigger] q[i]).1.len() <= u16::MAX by { assert(q[i] == b[i + 1]); }
        one_reading_of_pages(p, r, q, t);
        assert forall|i: int| 0 <= i < n implies a[i] == b.take(n)[i] by {
            if i > 0 { assert(a[i] == p[i - 1] && p[i - 1] == q.take(n - 1)[i - 1] && q[i - 1] == b[i]); }
        }
        assert(a =~= b.take(n));
        assert(q.skip(n - 1) =~= b.skip(n));
    }
}

}

/// The parts of the stream that `bytes` are under `magic`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(parts) ==> parts.check@.len() == 8 && parts.count <= MAX_VALUES
        && parts.signed@ == enclosed(magic@, parts.count, parts.body@)
        && bytes@ == sealed(magic@, parts.count, parts.body@, parts.check@),
    out is None ==> forall|count: u64, body: Seq<u8>, check: Seq<u8>| count <= MAX_VALUES && check.len() == 8 ==>
        bytes@ != #[trigger] sealed(magic@, count, body, check),
))]
pub fn read_envelope<'a>(bytes: &'a [u8], magic: &[u8; 4]) -> Option<Envelope<'a>> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|count: u64, body: Seq<u8>, check: Seq<u8>| check.len() == 8
            && bytes@ == #[trigger] sealed(magic@, count, body, check) implies ({
                let signed = enclosed(magic@, count, body);
                &&& bytes@.len() == signed.len() + 8 && signed.len() == 12 + body.len()
                &&& taken(bytes@, bytes@.len() - 8) == Some((signed, check))
                &&& taken(signed, 4) == Some((magic@, spec_u64_to_le_bytes(count) + body))
                &&& taken(spec_u64_to_le_bytes(count) + body, 8) == Some((spec_u64_to_le_bytes(count), body))
                &&& spec_u64_from_le_bytes(spec_u64_to_le_bytes(count)) == count
            }) by {
            envelope_parts(magic@, count, body, check);
        }
        lemma_auto_spec_u64_to_from_le_bytes();
    }
    if bytes.len() < CHECK { return None; }
    let mut check: &'a [u8] = bytes;
    #[cfg(verus_keep_ghost)]
    proof! { field::a_take_splits(bytes@, bytes@.len() - 8); }
    let signed = match field::take(&mut check, bytes.len() - CHECK) {
        Some(signed) => signed,
        None => return None,
    };
    let mut body: &'a [u8] = signed;
    #[cfg(verus_keep_ghost)]
    proof! { field::a_take_splits(signed@, 4); }
    let first = match field::array::<4>(&mut body) {
        Some(first) => first,
        None => return None,
    };
    if first[0] != magic[0] || first[1] != magic[1] || first[2] != magic[2] || first[3] != magic[3] { return None; }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_count = body@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first@ =~= magic@);
        field::a_take_splits(at_count, 8);
    }
    let count = match field::u64_le(&mut body) {
        Some(count) => count,
        None => return None,
    };
    if count > MAX_VALUES { return None; }
    #[cfg(verus_keep_ghost)]
    proof! { assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_count.take(8))) == at_count.take(8)); }
    Some(Envelope { signed, check, count, body })
}

/// A stream of `count` values without its body and its check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == enclosed(magic@, count, Seq::empty())))]
pub fn begin(magic: &[u8; 4], count: u64) -> Vec<u8> {
    let mut out: Vec<u8> = Vec::new();
    field::put(&mut out, magic);
    field::put_u64(&mut out, count);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= enclosed(magic@, count, Seq::empty())); }
    out
}

/// The pages that `input` is for `count` values, each with its encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(pages) ==> covers(seen(pages@), count as int) && input@ == stored_onto(seen(pages@), Seq::empty()),
    out is Err ==> forall|pages: Seq<(Encoding, Seq<u8>)>| covers(pages, count as int) ==>
        input@ != #[trigger] stored_onto(pages, Seq::empty()),
))]
pub fn read_pages<'a>(input: &'a [u8], count: usize) -> Result<Vec<(Encoding, &'a [u8])>, Misread> {
    let mut rest: &'a [u8] = input;
    let mut left = count;
    let mut pages: Vec<(Encoding, &'a [u8])> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! { assert(input@ == stored_onto(seen(pages@), rest@)) by { reveal(stored_onto); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            left > 0 ==> left == count - 128 * pages@.len(),
            left == 0 ==> pages@.len() == (count + 127) / 128,
            each_proper(seen(pages@), count as int),
            input@ == stored_onto(seen(pages@), rest@),
        decreases left,
    ))]
    while left > 0 {
        let rows = if left < 128 { left } else { 128 };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = seen(pages@);
            let ghost ahead = rest@;
        }
        let (encoding, data) = match read_page(&mut rest, rows) {
            Ok(page) => page,
            Err(why) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|other: Seq<(Encoding, Seq<u8>)>| covers(other, count as int) implies
                        input@ != #[trigger] stored_onto(other, Seq::empty()) by {
                        if input@ == stored_onto(other, Seq::empty()) {
                            let at = before.len() as int;
                            proper_pages_are_short(before, count as int);
                            proper_pages_are_short(other, count as int);
                            one_reading_of_pages(before, ahead, other, Seq::empty());
                            let later = other.skip(at);
                            assert(later[0] == other[at]);
                            assert(proper_page(other[at].0, other[at].1, rows_in(count as int, at)));
                            assert(ahead == stored_page(later[0].0, later[0].1, stored_onto(later.drop_first(), Seq::empty()))) by {
                                reveal(stored_onto);
                            }
                        }
                    }
                }
                return Err(why);
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! { one_more_page(before, (encoding, data@), rest@); }
        pages.push((encoding, data));
        left -= rows;
        #[cfg(verus_keep_ghost)]
        proof! { assert(seen(pages@) =~= before.push((encoding, data@))); }
    }
    if rest.len() > 0 {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: Seq<(Encoding, Seq<u8>)>| covers(other, count as int) implies
                input@ != #[trigger] stored_onto(other, Seq::empty()) by {
                if input@ == stored_onto(other, Seq::empty()) {
                    proper_pages_are_short(seen(pages@), count as int);
                    proper_pages_are_short(other, count as int);
                    one_reading_of_pages(seen(pages@), rest@, other, Seq::empty());
                    assert(other.skip(other.len() as int).len() == 0);
                    assert(rest@ == Seq::<u8>::empty()) by { reveal(stored_onto); }
                }
            }
        }
        return Err(Misread::Spare);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= Seq::<u8>::empty()); }
    Ok(pages)
}

/// Writes the pages of a stream behind what `out` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires short(kept(pages@)),
    ensures final(out)@ == old(out)@ + stored_onto(kept(pages@), Seq::empty()),
))]
pub fn write_pages(out: &mut Vec<u8>, pages: &[(Encoding, Vec<u8>)]) {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost first = out@; }
    let mut at = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= first + stored_onto(kept(pages@.take(0)), Seq::empty())) by { reveal(stored_onto); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= pages@.len(),
            short(kept(pages@)),
            out@ == first + stored_onto(kept(pages@.take(at as int)), Seq::empty()),
        decreases pages@.len() - at,
    ))]
    while at < pages.len() {
        let page = &pages[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(kept(pages@)[at as int].1 == page.1@); }
        write_page(out, page.0, page.1.as_slice());
        #[cfg(verus_keep_ghost)]
        proof! {
            let written = kept(pages@.take(at as int));
            let next = stored_page(page.0, page.1@, Seq::empty());
            one_more_page(written, (page.0, page.1@), Seq::empty());
            a_tail_follows(written, next);
            assert(kept(pages@.take(at + 1)) =~= written.push((page.0, page.1@)));
            assert(out@ =~= first + stored_onto(kept(pages@.take(at + 1)), Seq::empty()));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(pages@.take(at as int) =~= pages@); }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAGIC: &[u8; 4] = b"TEST";

    #[test]
    fn native_counts_preserve_the_last_addressable_row_count() {
        let limit = usize::MAX as u64;
        assert_eq!(native_count(limit), Some(usize::MAX));
        if let Some(too_many) = limit.checked_add(1) {
            assert_eq!(native_count(too_many), None);
        }
    }

    #[test]
    fn the_parts_of_a_stream_are_read_whole_or_not_at_all() {
        let mut bytes = begin(MAGIC, 3);
        bytes.extend([7, 8]);
        let signed = bytes.clone();
        bytes.extend([1; CHECK]);
        let parts = read_envelope(&bytes, MAGIC).unwrap();
        assert_eq!((parts.signed, parts.check, parts.count, parts.body), (&signed[..], &[1; CHECK][..], 3, &[7, 8][..]));
        for end in 0..CHECK + 12 { assert!(read_envelope(&bytes[..end], MAGIC).is_none(), "{end} bytes hold no stream"); }
        for at in 0..4 {
            let mut bad = bytes.clone();
            bad[at] ^= 1;
            assert!(read_envelope(&bad, MAGIC).is_none());
        }
        let stream = |count| [begin(MAGIC, count), vec![1; CHECK]].concat();
        assert!(read_envelope(&stream(MAX_VALUES), MAGIC).is_some());
        assert!(read_envelope(&stream(MAX_VALUES + 1), MAGIC).is_none());
    }

    #[test]
    fn pages_cover_the_count_and_nothing_follows_them() {
        let pages = [(Encoding::Raw, vec![5; 1024]), (Encoding::Xor, vec![6, 7])];
        let mut bytes = Vec::new();
        write_pages(&mut bytes, &pages);
        let read = read_pages(&bytes, 129).unwrap();
        assert_eq!(read, [(Encoding::Raw, &[5; 1024][..]), (Encoding::Xor, &[6, 7][..])]);
        assert_eq!(read_pages(&bytes, 128), Err(Misread::Spare));
        assert_eq!(read_pages(&bytes, 257), Err(Misread::Truncated));
        assert_eq!(read_pages(&bytes, 127), Err(Misread::Page), "a raw page has all its rows");
        assert_eq!(read_pages(&[], 0), Ok(Vec::new()));
        assert_eq!(read_pages(&[0], 0), Err(Misread::Spare));
        bytes.push(0);
        assert_eq!(read_pages(&bytes, 129), Err(Misread::Spare));
    }
}
