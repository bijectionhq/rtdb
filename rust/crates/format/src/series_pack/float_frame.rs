//! The stored frames of one page of floats: read from bytes that are not trusted yet, and written.
//!
//! A page names its encoding in one byte and its length in two, and stands behind them. A decimal page holds two exponents,
//! the width of its codes, how many values stand apart, the least integer, the packed codes, and each value that stands apart
//! with its row. A value that stands apart keeps its place with a zero code. A frame has one stored form, and bytes that are
//! refused are the form of none. Which encoding, scale and width a writer takes is its own choice, so the same floats can be
//! stored in several ways. That the rows stored apart ascend is decided by `apart_of`.
//! `verification/verus/page_codes` mounts this file.

#![allow(unexpected_cfgs)]

use super::{code_frame::{pack, unpack}, page_codes::ROWS};
use rtdb_storage_encoding::field;
#[cfg(verus_keep_ghost)]
use super::code_frame::{all_narrow, one_form_of_codes, one_reading_of_codes, packs};
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::field::{bytes16, each_has, joined, number16, taken};
#[cfg(verus_keep_ghost)]
use vstd::{bytes::*, prelude::*};

/// The largest exponent of a decimal scale.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub const MAX_EXPONENT: u8 = 18;
/// A row in two bytes and the bits of its value in eight.
#[cfg_attr(verus_keep_ghost, verus_verify)]
const APART: usize = 10;

/// How a page stores its values.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Encoding { Decimal, Xor, Raw }

/// What a decimal page stores.
pub struct DecimalFrame {
    pub e: u8,
    pub f: u8,
    pub width: u8,
    /// The least integer, as its bits.
    pub base: u64,
    /// How far each integer lies above the least one. Zero past the last row and for each row stored apart.
    pub codes: [u64; ROWS],
    /// The rows stored apart, each with its bits.
    pub listed: Vec<(usize, u64)>,
}

/// Why bytes are no frame.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Misread {
    Truncated,
    /// The encoding is unknown or its page has another length.
    Page,
    /// The scale, or how many rows stand apart.
    Scale,
    Codes,
    /// The bytes behind the codes are not those of the rows stored apart.
    Length,
    /// A row stored apart is none of the page, or has a code.
    Row,
    /// Bytes follow the last page.
    Spare,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn tag_of(encoding: Encoding) -> u8 {
    match encoding { Encoding::Decimal => 0, Encoding::Xor => 1, Encoding::Raw => 2 }
}

/// `data` can be a page of `count` floats.
pub open spec fn proper_page(encoding: Encoding, data: Seq<u8>, count: int) -> bool {
    0 < data.len() <= 8 * count && (encoding is Raw ==> data.len() == 8 * count)
}

/// The stored form of a page in front of `tail`.
pub open spec fn stored_page(encoding: Encoding, data: Seq<u8>, tail: Seq<u8>) -> Seq<u8> {
    seq![tag_of(encoding)] + (bytes16(data.len() as u16) + (data + tail))
}

pub proof fn page_parts(encoding: Encoding, data: Seq<u8>, tail: Seq<u8>)
    requires data.len() <= u16::MAX,
    ensures ({
        let at_length = bytes16(data.len() as u16) + (data + tail);
        &&& taken(stored_page(encoding, data, tail), 1) == Some((seq![tag_of(encoding)], at_length))
        &&& taken(at_length, 2) == Some((bytes16(data.len() as u16), data + tail))
        &&& number16(bytes16(data.len() as u16)) == data.len()
        &&& taken(data + tail, data.len() as int) == Some((data, tail))
    }),
{
    field::numbers_have_one_form();
    assert(bytes16(data.len() as u16).len() == 2);
    field::a_part_is_taken(seq![tag_of(encoding)], bytes16(data.len() as u16) + (data + tail));
    field::a_part_is_taken(bytes16(data.len() as u16), data + tail);
    field::a_part_is_taken(data, tail);
}

pub open spec fn apart_bytes(entry: (usize, u64)) -> Seq<u8> { bytes16(entry.0 as u16) + spec_u64_to_le_bytes(entry.1) }

/// Each entry in ten bytes.
pub open spec fn entries(listed: Seq<(usize, u64)>) -> Seq<Seq<u8>> {
    Seq::new(listed.len(), |i: int| apart_bytes(listed[i]))
}

pub open spec fn laid_out(listed: Seq<(usize, u64)>) -> Seq<u8> { joined(entries(listed)) }

/// The rows stored apart are rows of a page, and none has a code.
pub open spec fn without_codes(listed: Seq<(usize, u64)>, codes: Seq<u64>) -> bool {
    forall|i: int| 0 <= i < listed.len() ==> (#[trigger] listed[i]).0 < 128 && codes[listed[i].0 as int] == 0
}

/// The fields of `frame` fit their places in the stored form.
pub open spec fn shaped(frame: DecimalFrame, count: int) -> bool {
    &&& frame.e <= MAX_EXPONENT && frame.f <= MAX_EXPONENT && frame.width <= 64
    &&& frame.listed@.len() <= count
    &&& all_narrow(frame.codes@, frame.width as int)
    &&& forall|i: int| count <= i < 128 ==> #[trigger] frame.codes@[i] == 0
    &&& forall|i: int| 0 <= i < frame.listed@.len() ==> (#[trigger] frame.listed@[i]).0 <= u16::MAX
}

/// `frame` can be stored for `count` rows.
pub open spec fn proper(frame: DecimalFrame, count: int) -> bool {
    shaped(frame, count) && without_codes(frame.listed@, frame.codes@)
}

pub open spec fn head(frame: DecimalFrame) -> Seq<u8> { seq![frame.e, frame.f, frame.width, frame.listed@.len() as u8] }

/// `page` is the stored form of `frame`, whose codes are `data`.
pub open spec fn stores_with(page: Seq<u8>, frame: DecimalFrame, count: int, data: Seq<u8>) -> bool {
    &&& packs(data, frame.codes@.take(count), frame.width as int)
    &&& page == head(frame) + (spec_u64_to_le_bytes(frame.base) + (data + laid_out(frame.listed@)))
}

pub open spec fn stores(page: Seq<u8>, frame: DecimalFrame, count: int) -> bool {
    exists|data: Seq<u8>| stores_with(page, frame, count, data)
}

pub proof fn decimal_parts(page: Seq<u8>, frame: DecimalFrame, count: int, data: Seq<u8>)
    requires stores_with(page, frame, count, data),
    ensures ({
        let at_base = spec_u64_to_le_bytes(frame.base) + (data + laid_out(frame.listed@));
        &&& taken(page, 4) == Some((head(frame), at_base))
        &&& taken(at_base, 8) == Some((spec_u64_to_le_bytes(frame.base), data + laid_out(frame.listed@)))
        &&& spec_u64_from_le_bytes(spec_u64_to_le_bytes(frame.base)) == frame.base
    }),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    let base = spec_u64_to_le_bytes(frame.base);
    assert(base.len() == 8 && head(frame).len() == 4);
    field::a_part_is_taken(head(frame), base + (data + laid_out(frame.listed@)));
    field::a_part_is_taken(base, data + laid_out(frame.listed@));
}

/// The parts that a reader takes from `page` are those of `frame`.
spec fn in_parts(page: Seq<u8>, frame: DecimalFrame, count: int) -> bool {
    match taken(page, 4) {
        Some((first, at_base)) => first == head(frame) && match taken(at_base, 8) {
            Some((base, body)) => spec_u64_from_le_bytes(base) == frame.base && exists|data: Seq<u8>|
                #[trigger] packs(data, frame.codes@.take(count), frame.width as int) && body == data + laid_out(frame.listed@),
            None => false,
        },
        None => false,
    }
}

proof fn a_stored_frame_is_in_parts(page: Seq<u8>, frame: DecimalFrame, count: int)
    requires stores(page, frame, count),
    ensures in_parts(page, frame, count),
{
    let data = choose|data: Seq<u8>| stores_with(page, frame, count, data);
    decimal_parts(page, frame, count, data);
    assert(packs(data, frame.codes@.take(count), frame.width as int));
}

proof fn laid_out_length(listed: Seq<(usize, u64)>)
    ensures each_has(entries(listed), 10), laid_out(listed).len() == 10 * listed.len(),
{
    lemma_auto_spec_u64_to_from_le_bytes();
    assert forall|i: int| 0 <= i < listed.len() implies (#[trigger] entries(listed)[i]).len() == 10 by {
        assert(entries(listed)[i] == bytes16(listed[i].0 as u16) + spec_u64_to_le_bytes(listed[i].1));
    }
    field::joined_length(entries(listed), 10);
}

/// Entries are known by their bytes.
pub proof fn same_entries(a: Seq<(usize, u64)>, b: Seq<(usize, u64)>)
    requires
        laid_out(a) == laid_out(b),
        forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).0 <= u16::MAX,
        forall|i: int| 0 <= i < b.len() ==> (#[trigger] b[i]).0 <= u16::MAX,
    ensures a == b,
{
    laid_out_length(a);
    laid_out_length(b);
    field::same_entries(entries(a), entries(b), 10);
    assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by {
        let (x, y) = (apart_bytes(a[i]), apart_bytes(b[i]));
        assert(entries(a)[i] == x && entries(b)[i] == y);
        lemma_auto_spec_u64_to_from_le_bytes();
        field::numbers_have_one_form();
        let (p, q) = (bytes16(a[i].0 as u16), bytes16(b[i].0 as u16));
        assert(p =~= x.take(2) && q =~= y.take(2));
        assert(number16(p) == a[i].0 && number16(q) == b[i].0);
        let (r, s) = (spec_u64_to_le_bytes(a[i].1), spec_u64_to_le_bytes(b[i].1));
        assert(r =~= x.skip(2) && s =~= y.skip(2));
        assert(spec_u64_from_le_bytes(r) == a[i].1 && spec_u64_from_le_bytes(s) == b[i].1);
    }
    assert(a =~= b);
}

/// The next entry stands behind those before it.
proof fn one_more_entry(listed: Seq<(usize, u64)>, next: (usize, u64))
    ensures laid_out(listed.push(next)) == laid_out(listed) + apart_bytes(next),
{
    field::one_more_entry(entries(listed), apart_bytes(next));
    assert(entries(listed.push(next)) =~= entries(listed).push(apart_bytes(next)));
}

/// Two frames of one page are the same.
pub proof fn one_reading(page: Seq<u8>, a: DecimalFrame, b: DecimalFrame, count: int)
    requires 0 <= count <= 128, shaped(a, count), shaped(b, count), stores(page, a, count), stores(page, b, count),
    ensures
        a.e == b.e, a.f == b.f, a.width == b.width, a.base == b.base, a.codes@ == b.codes@, a.listed@ == b.listed@,
{
    let x = choose|data: Seq<u8>| stores_with(page, a, count, data);
    let y = choose|data: Seq<u8>| stores_with(page, b, count, data);
    decimal_parts(page, a, count, x);
    decimal_parts(page, b, count, y);
    assert(head(a)[0] == a.e && head(a)[1] == a.f && head(a)[2] == a.width);
    assert(head(b)[0] == b.e && head(b)[1] == b.f && head(b)[2] == b.width);
    same_body(x, y, a, b, count);
}

/// Codes and entries that stand in the same bytes are the same.
proof fn same_body(x: Seq<u8>, y: Seq<u8>, a: DecimalFrame, b: DecimalFrame, count: int)
    requires
        0 <= count <= 128, shaped(a, count), shaped(b, count), a.width == b.width,
        packs(x, a.codes@.take(count), a.width as int), packs(y, b.codes@.take(count), b.width as int),
        x + laid_out(a.listed@) == y + laid_out(b.listed@),
    ensures a.codes@ == b.codes@, a.listed@ == b.listed@,
{
    let width = a.width as int;
    let (p, q) = (a.codes@.take(count), b.codes@.take(count));
    assert(p.len() == count && q.len() == count && x.len() == y.len());
    field::a_part_is_taken(x, laid_out(a.listed@));
    field::a_part_is_taken(y, laid_out(b.listed@));
    assert(x == y);
    assert forall|i: int| 0 <= i < count implies p[i] == a.codes@[i] && q[i] == b.codes@[i] by {}
    assert(all_narrow(p, width) && all_narrow(q, width));
    one_reading_of_codes(x, p, q, width);
    assert forall|i: int| 0 <= i < 128 implies a.codes@[i] == b.codes@[i] by {
        if i < count { assert(p[i] == q[i]); }
    }
    assert(a.codes@ =~= b.codes@);
    same_entries(a.listed@, b.listed@);
}

/// A frame has one stored form.
pub proof fn one_form(a: Seq<u8>, b: Seq<u8>, frame: DecimalFrame, count: int)
    requires stores(a, frame, count), stores(b, frame, count),
    ensures a == b,
{
    let x = choose|data: Seq<u8>| stores_with(a, frame, count, data);
    let y = choose|data: Seq<u8>| stores_with(b, frame, count, data);
    one_form_of_codes(x, y, frame.codes@.take(count), frame.width as int);
}

}

/// Takes the next page of `count` floats. A refusal leaves the cursor where it was.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= 128,
    ensures
        out matches Ok((encoding, data)) ==> proper_page(encoding, data@, count as int)
            && (*old(input))@ == stored_page(encoding, data@, (*final(input))@),
        out is Err ==> *final(input) == *old(input) && forall|encoding: Encoding, data: Seq<u8>, tail: Seq<u8>|
            proper_page(encoding, data, count as int) ==> (*old(input))@ != #[trigger] stored_page(encoding, data, tail),
))]
pub fn read_page<'a>(input: &mut &'a [u8], count: usize) -> Result<(Encoding, &'a [u8]), Misread> {
    let mut rest: &'a [u8] = *input;
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost whole = rest@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|encoding: Encoding, data: Seq<u8>, tail: Seq<u8>| proper_page(encoding, data, count as int)
            && whole == #[trigger] stored_page(encoding, data, tail) implies ({
                let at_length = bytes16(data.len() as u16) + (data + tail);
                &&& taken(whole, 1) == Some((seq![tag_of(encoding)], at_length))
                &&& seq![tag_of(encoding)][0] == tag_of(encoding)
                &&& taken(at_length, 2) == Some((bytes16(data.len() as u16), data + tail))
                &&& number16(bytes16(data.len() as u16)) == data.len()
                &&& taken(data + tail, data.len() as int) == Some((data, tail))
            }) by {
            page_parts(encoding, data, tail);
        }
        field::numbers_have_one_form();
        field::a_take_splits(whole, 1);
    }
    let tag = match field::array::<1>(&mut rest) {
        Some(tag) => tag[0],
        None => return Err(Misread::Truncated),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_length = rest@; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(whole.take(1) =~= seq![tag]);
        field::a_take_splits(at_length, 2);
    }
    let length = match field::u16_le(&mut rest) {
        Some(length) => length as usize,
        None => return Err(Misread::Truncated),
    };
    #[cfg(verus_keep_ghost)]
    proof! { field::a_take_splits(rest@, length as int); }
    let data = match field::take(&mut rest, length) {
        Some(data) => data,
        None => return Err(Misread::Truncated),
    };
    let encoding = match tag {
        0 => Encoding::Decimal,
        1 => Encoding::Xor,
        2 => Encoding::Raw,
        _ => return Err(Misread::Page),
    };
    if length == 0 || length > 8 * count || (tag == 2 && length != 8 * count) { return Err(Misread::Page); }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(data@.len() as u16 == number16(at_length.take(2)));
        assert(bytes16(data@.len() as u16) == at_length.take(2));
    }
    *input = rest;
    Ok((encoding, data))
}

/// Writes a page behind what `out` holds.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires data@.len() <= u16::MAX,
    ensures final(out)@ == old(out)@ + stored_page(encoding, data@, Seq::empty()),
))]
pub fn write_page(out: &mut Vec<u8>, encoding: Encoding, data: &[u8]) {
    let tag = match encoding { Encoding::Decimal => 0u8, Encoding::Xor => 1, Encoding::Raw => 2 };
    field::put(out, &[tag]);
    field::put_u16(out, data.len() as u16);
    field::put(out, data);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(out@ =~= old(out)@ + (seq![tag_of(encoding)] + (bytes16(data@.len() as u16) + (data@ + Seq::<u8>::empty()))));
    }
}

/// Whether each row of `listed` is a row of a page and has no code.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == without_codes(listed@, codes@)))]
fn none_has_a_code(listed: &[(usize, u64)], codes: &[u64; ROWS]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= listed@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] listed@[i]).0 < 128 && codes@[listed@[i].0 as int] == 0,
        decreases listed@.len() - at,
    ))]
    while at < listed.len() {
        let row = listed[at].0;
        if row >= ROWS || codes[row] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(listed@[at as int].0 == row); }
            return false;
        }
        at += 1;
    }
    true
}

/// The entries that `input` is. `None` where it is not `count` of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> input@.len() == 10 * count,
    out matches Some(listed) ==> laid_out(listed@) == input@ && listed@.len() == count
        && forall|i: int| 0 <= i < count ==> (#[trigger] listed@[i]).0 <= u16::MAX,
))]
fn read_entries(input: &[u8], count: u8) -> Option<Vec<(usize, u64)>> {
    let count = count as usize;
    if input.len() != APART * count { return None; }
    let mut rest: &[u8] = input;
    let mut listed: Vec<(usize, u64)> = Vec::with_capacity(count);
    #[cfg(verus_keep_ghost)]
    proof! { assert(laid_out(listed@) + rest@ =~= input@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            listed@.len() <= count, count <= 255, input@.len() == 10 * count,
            rest@.len() == 10 * (count - listed@.len()),
            laid_out(listed@) + rest@ == input@,
            forall|i: int| 0 <= i < listed@.len() ==> (#[trigger] listed@[i]).0 <= u16::MAX,
        decreases count - listed@.len(),
    ))]
    while listed.len() < count {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = listed@;
            let ghost ahead = rest@;
        }
        let row = match field::u16_le(&mut rest) {
            Some(row) => row,
            None => return None,
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost at_bits = rest@; }
        let bits = match field::u64_le(&mut rest) {
            Some(bits) => bits,
            None => return None,
        };
        listed.push((row as usize, bits));
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_auto_spec_u64_to_from_le_bytes();
            field::numbers_have_one_form();
            field::a_take_splits(ahead, 2);
            field::a_take_splits(at_bits, 8);
            let entry = (row as usize, bits);
            assert(bytes16(number16(ahead.take(2))) == ahead.take(2));
            assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_bits.take(8))) == at_bits.take(8));
            assert(apart_bytes(entry) + rest@ =~= ahead);
            one_more_entry(before, entry);
            assert(laid_out(listed@) + rest@ =~= laid_out(before) + ahead);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(laid_out(listed@) + rest@ =~= laid_out(listed@)); }
    Some(listed)
}

/// The decimal frame that `page` is, for `count` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= 128,
    ensures
        out matches Ok(frame) ==> proper(frame, count as int) && stores(page@, frame, count as int),
        out is Err ==> forall|frame: DecimalFrame| proper(frame, count as int) ==> !#[trigger] stores(page@, frame, count as int),
))]
pub fn read_decimal(page: &[u8], count: usize) -> Result<DecimalFrame, Misread> {
    let mut rest: &[u8] = page;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|frame: DecimalFrame| #[trigger] stores(page@, frame, count as int) implies
            in_parts(page@, frame, count as int) by {
            a_stored_frame_is_in_parts(page@, frame, count as int);
        }
        lemma_auto_spec_u64_to_from_le_bytes();
        field::a_take_splits(page@, 4);
    }
    let first = match field::array::<4>(&mut rest) {
        Some(first) => first,
        None => return Err(Misread::Truncated),
    };
    let (e, f, width, apart) = (first[0], first[1], first[2], first[3]);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|frame: DecimalFrame| proper(frame, count as int) && #[trigger] stores(page@, frame, count as int) implies
            frame.e == e && frame.f == f && frame.width == width && frame.listed@.len() == apart by {
            let stored = head(frame);
            assert(first@ == stored);
            assert(stored[0] == frame.e && stored[1] == frame.f && stored[2] == frame.width
                && stored[3] == frame.listed@.len() as u8);
        }
        field::a_take_splits(rest@, 8);
    }
    if e > MAX_EXPONENT || f > MAX_EXPONENT || apart as usize > count { return Err(Misread::Scale); }
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost at_base = rest@; }
    let base = match field::u64_le(&mut rest) {
        Some(base) => base,
        None => return Err(Misread::Truncated),
    };
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost body = rest@; }
    let packed = match unpack(&mut rest, count, width) {
        Ok(packed) => packed,
        Err(_) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|frame: DecimalFrame| proper(frame, count as int) implies
                    !#[trigger] stores(page@, frame, count as int) by {
                    if stores(page@, frame, count as int) {
                        let codes = frame.codes@.take(count as int);
                        let data = choose|data: Seq<u8>| #[trigger] packs(data, codes, frame.width as int)
                            && body == data + laid_out(frame.listed@);
                        assert(codes.len() == count && packs(data, codes, width as int));
                        assert(body != data + laid_out(frame.listed@));
                    }
                }
            }
            return Err(Misread::Codes);
        }
    };
    let codes = packed.codes();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost data = packed.bytes();
        let ghost at_entries = rest@;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|frame: DecimalFrame| proper(frame, count as int) && #[trigger] stores(page@, frame, count as int) implies
            at_entries.len() == 10 * frame.listed@.len() by {
            laid_out_length(frame.listed@);
            let other = choose|other: Seq<u8>| #[trigger] packs(other, frame.codes@.take(count as int), frame.width as int)
                && body == other + laid_out(frame.listed@);
            assert(frame.codes@.take(count as int).len() == count && codes@.take(count as int).len() == count);
            assert(other.len() == data.len());
        }
    }
    let listed = match read_entries(rest, apart) {
        Some(listed) => listed,
        None => return Err(Misread::Length),
    };
    let frame = DecimalFrame { e, f, width, base, codes, listed };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first@ =~= head(frame));
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(at_base.take(8))) == at_base.take(8));
        assert(stores_with(page@, frame, count as int, data));
        assert(all_narrow(frame.codes@, frame.width as int));
        assert(frame.listed@.len() <= count);
        assert forall|i: int| count <= i < 128 implies #[trigger] frame.codes@[i] == 0 by {}
        assert forall|i: int| 0 <= i < frame.listed@.len() implies (#[trigger] frame.listed@[i]).0 <= u16::MAX by {}
        assert(shaped(frame, count as int));
        assert forall|other: DecimalFrame| proper(other, count as int) && #[trigger] stores(page@, other, count as int) implies
            without_codes(frame.listed@, frame.codes@) by {
            one_reading(page@, frame, other, count as int);
        }
    }
    if !none_has_a_code(frame.listed.as_slice(), &frame.codes) { return Err(Misread::Row); }
    Ok(frame)
}

/// The stored form of `frame` for `count` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count <= 128, proper(*frame, count as int),
    ensures stores(out@, *frame, count as int),
))]
pub fn write_decimal(frame: &DecimalFrame, count: usize) -> Vec<u8> {
    let listed = frame.listed.as_slice();
    let mut out: Vec<u8> = Vec::new();
    field::put(&mut out, &[frame.e, frame.f, frame.width, listed.len() as u8]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= head(*frame)); }
    field::put_u64(&mut out, frame.base);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = out@; }
    pack(&mut out, &frame.codes, count, frame.width);
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost coded = out@;
        let ghost data = coded.skip(before.len() as int);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(coded =~= coded.take(before.len() as int) + data);
        assert(out@ =~= coded + laid_out(listed@.take(0)));
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant at <= listed@.len(), out@ == coded + laid_out(listed@.take(at as int)),
        decreases listed@.len() - at,
    ))]
    while at < listed.len() {
        let (row, bits) = listed[at];
        field::put_u16(&mut out, row as u16);
        field::put_u64(&mut out, bits);
        #[cfg(verus_keep_ghost)]
        proof! {
            let written = listed@.take(at as int);
            one_more_entry(written, listed@[at as int]);
            assert(listed@.take(at + 1) =~= written.push(listed@[at as int]));
            assert(out@ =~= coded + laid_out(listed@.take(at + 1)));
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(listed@.take(at as int) =~= listed@);
        assert(out@ =~= head(*frame) + (spec_u64_to_le_bytes(frame.base) + (data + laid_out(listed@))));
        assert(stores_with(out@, *frame, count as int, data));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(listed: &[(usize, u64)]) -> DecimalFrame {
        let mut codes = [0; ROWS];
        codes[1] = 5;
        DecimalFrame { e: 2, f: 0, width: 3, base: (-7i64) as u64, codes, listed: listed.to_vec() }
    }

    #[test]
    fn a_decimal_frame_reads_back_and_no_other_bytes_do() {
        let bytes = write_decimal(&frame(&[(0, 9), (2, u64::MAX)]), 3);
        assert_eq!(bytes[..14], [2, 0, 3, 2, 0xf9, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0b0010_1000, 0]);
        let read = read_decimal(&bytes, 3).ok().unwrap();
        assert_eq!((read.e, read.f, read.width, read.base as i64), (2, 0, 3, -7));
        assert_eq!((read.codes[..3].to_vec(), read.listed), (vec![0, 5, 0], vec![(0, 9), (2, u64::MAX)]));

        let refusal = |bytes: &[u8]| read_decimal(bytes, 3).err();
        for end in 0..12 { assert_eq!(refusal(&bytes[..end]), Some(Misread::Truncated)); }
        for end in 14..bytes.len() { assert_eq!(refusal(&bytes[..end]), Some(Misread::Length)); }
        assert_eq!(refusal(&[&bytes[..], &[0]].concat()), Some(Misread::Length));
        for (at, byte, why) in [
            (0, 19, Misread::Scale), (1, 19, Misread::Scale), (3, 4, Misread::Scale), (3, 1, Misread::Length),
            (2, 65, Misread::Codes), (13, 0x80, Misread::Codes), (14, 1, Misread::Row), (15, 1, Misread::Row),
        ] {
            let mut bad = bytes.clone();
            bad[at] = byte;
            assert_eq!(refusal(&bad), Some(why), "byte {at}");
        }
    }

    #[test]
    fn a_page_is_read_whole_or_not_at_all() {
        let mut bytes = Vec::new();
        write_page(&mut bytes, Encoding::Raw, &[7; 16]);
        write_page(&mut bytes, Encoding::Xor, &[8]);
        assert_eq!((&bytes[..3], &bytes[19..]), (&[2, 16, 0][..], &[1, 1, 0, 8][..]));
        let mut input = bytes.as_slice();
        assert_eq!(read_page(&mut input, 2), Ok((Encoding::Raw, &[7; 16][..])));
        assert_eq!(read_page(&mut input, 2), Ok((Encoding::Xor, &[8][..])));
        assert_eq!((read_page(&mut input, 2), input), (Err(Misread::Truncated), &[][..]));
        for (bad, why) in [
            (&[0, 0, 0][..], Misread::Page),
            (&[3, 1, 0, 9][..], Misread::Page),
            (&[2, 1, 0, 9][..], Misread::Page),
            (&[1, 9, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9][..], Misread::Page),
            (&[1, 2, 0, 9][..], Misread::Truncated),
        ] {
            let mut input = bad;
            assert_eq!((read_page(&mut input, 1), input), (Err(why), bad));
        }
    }
}
