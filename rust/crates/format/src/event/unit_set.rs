//! The stored form of the units that a delete depends on: each unit behind its length in four big-endian bytes.
//!
//! The units ascend and none is empty, so a set has one encoding only. The writer refuses what the reader would refuse, and
//! the reader gets back the units that were written. `verification/verus/unit_set` mounts this file.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_value::lex_native::compare;
#[cfg(verus_keep_ghost)]
use rtdb_value::lex::before;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::field;
#[cfg(verus_keep_ghost)]
use crate::field::{be_number, prefixed_field};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn listed(units: Seq<&[u8]>) -> Seq<Seq<u8>> { Seq::new(units.len(), |i: int| units[i]@) }

/// Units that a delete may name: they ascend, and each has a byte and a length that fits its field.
pub open spec fn proper(units: Seq<Seq<u8>>) -> bool {
    &&& forall|i: int| 0 <= i < units.len() ==> 0 < (#[trigger] units[i]).len() <= u32::MAX
    &&& forall|i: int, j: int| 0 <= i && j == i + 1 && j < units.len() ==> before(#[trigger] units[i], #[trigger] units[j])
}

pub open spec fn length_field(length: u32) -> Seq<u8> {
    seq![(length >> 24u32) as u8, (length >> 16u32) as u8, (length >> 8u32) as u8, length as u8]
}

pub open spec fn framed(unit: Seq<u8>) -> Seq<u8> { length_field(unit.len() as u32) + unit }

/// The units one after another.
pub open spec fn encoded(units: Seq<Seq<u8>>) -> Seq<u8>
    decreases units.len(),
{
    if units.len() == 0 { Seq::empty() } else { framed(units[0]) + encoded(units.skip(1)) }
}

/// The units that `bytes` hold, or nothing where they end inside one.
pub open spec fn read(bytes: Seq<u8>) -> Option<Seq<Seq<u8>>>
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        Some(Seq::empty())
    } else {
        match prefixed_field(bytes) {
            Some((unit, rest)) => if rest.len() < bytes.len() {
                match read(rest) { Some(units) => Some(seq![unit] + units), None => None }
            } else {
                None
            },
            None => None,
        }
    }
}

/// Every unit of `bytes` is proper and comes after the one before it, the first one after `last`.
pub open spec fn ascends_after(last: Option<Seq<u8>>, bytes: Seq<u8>) -> bool
    decreases bytes.len(),
{
    bytes.len() == 0 || match prefixed_field(bytes) {
        Some((unit, rest)) => rest.len() < bytes.len() && unit.len() > 0
            && (last matches Some(last) ==> before(last, unit)) && ascends_after(Some(unit), rest),
        None => false,
    }
}

proof fn a_length_reads_back(length: u32)
    ensures be_number(length_field(length)) == length,
{
    assert((((length >> 24u32) as u8) as u32) << 24u32 | (((length >> 16u32) as u8) as u32) << 16u32
        | (((length >> 8u32) as u8) as u32) << 8u32 | ((length as u8) as u32) == length) by (bit_vector);
}

/// Four bytes are the field of the number that they give.
proof fn a_length_has_one_field(field: Seq<u8>)
    requires field.len() == 4,
    ensures length_field(be_number(field)) == field,
{
    let (a, b, c, d) = (field[0], field[1], field[2], field[3]);
    let n = ((a as u32) << 24u32) | ((b as u32) << 16u32) | ((c as u32) << 8u32) | d as u32;
    assert(n == ((a as u32) << 24u32) | ((b as u32) << 16u32) | ((c as u32) << 8u32) | d as u32
        ==> (n >> 24u32) as u8 == a && (n >> 16u32) as u8 == b && (n >> 8u32) as u8 == c && n as u8 == d) by (bit_vector);
    assert(length_field(be_number(field)) =~= field);
}

proof fn a_unit_reads_back(unit: Seq<u8>, tail: Seq<u8>)
    requires unit.len() <= u32::MAX,
    ensures prefixed_field(framed(unit) + tail) == Some((unit, tail)),
{
    let bytes = framed(unit) + tail;
    let length = length_field(unit.len() as u32);
    a_length_reads_back(unit.len() as u32);
    assert(bytes.take(4) =~= length);
    assert(bytes.skip(4) =~= unit + tail);
    assert((unit + tail).take(unit.len() as int) =~= unit);
    assert((unit + tail).skip(unit.len() as int) =~= tail);
}

/// What is written is what is read.
pub proof fn units_read_back(units: Seq<Seq<u8>>)
    requires forall|i: int| 0 <= i < units.len() ==> (#[trigger] units[i]).len() <= u32::MAX,
    ensures read(encoded(units)) == Some(units),
    decreases units.len(),
{
    if units.len() == 0 {
        assert(units =~= Seq::empty());
    } else {
        let rest = units.skip(1);
        assert forall|i: int| 0 <= i < rest.len() implies (#[trigger] rest[i]).len() <= u32::MAX by {
            assert(rest[i] == units[i + 1]);
        }
        units_read_back(rest);
        a_unit_reads_back(units[0], encoded(rest));
        assert(seq![units[0]] + rest =~= units);
    }
}

/// Bytes that are read are the one encoding of their units.
pub proof fn one_encoding(bytes: Seq<u8>)
    ensures read(bytes) matches Some(units) ==> encoded(units) == bytes,
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        assert(encoded(Seq::empty()) =~= bytes);
    } else if let Some((unit, rest)) = prefixed_field(bytes) {
        if rest.len() < bytes.len() {
            one_encoding(rest);
            if let Some(units) = read(rest) {
                let all = seq![unit] + units;
                a_length_has_one_field(bytes.take(4));
                assert(all[0] == unit);
                assert(all.skip(1) =~= units);
                assert(framed(unit) + rest =~= bytes);
            }
        }
    }
}

/// The reader's test is that the bytes hold proper units.
pub proof fn ascending_units_are_proper(last: Option<Seq<u8>>, bytes: Seq<u8>)
    ensures
        ascends_after(last, bytes) == (read(bytes) matches Some(units) && proper(units)
            && (last matches Some(last) ==> units.len() > 0 ==> before(last, units[0]))),
    decreases bytes.len(),
{
    if bytes.len() > 0 {
        if let Some((unit, rest)) = prefixed_field(bytes) {
            if rest.len() < bytes.len() {
                ascending_units_are_proper(Some(unit), rest);
                if let Some(units) = read(rest) {
                    let all = seq![unit] + units;
                    assert(all[0] == unit);
                    assert forall|i: int| 0 < i < all.len() implies #[trigger] all[i] == units[i - 1] by {}
                    if proper(units) && unit.len() > 0 && (units.len() > 0 ==> before(unit, units[0])) {
                        assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < all.len()
                            implies before(#[trigger] all[i], #[trigger] all[j]) by {
                            if i > 0 { assert(before(units[i - 1], units[j - 1])); }
                        }
                    }
                    if proper(all) {
                        assert forall|i: int| 0 <= i < units.len() implies 0 < (#[trigger] units[i]).len() <= u32::MAX by {
                            assert(all[i + 1] == units[i]);
                        }
                        assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < units.len()
                            implies before(#[trigger] units[i], #[trigger] units[j]) by {
                            assert(before(all[i + 1], all[j + 1]));
                        }
                        if units.len() > 0 { assert(before(all[0], all[1])); }
                    }
                }
            }
        }
    }
}

proof fn one_more_unit(units: Seq<Seq<u8>>, unit: Seq<u8>)
    ensures encoded(units.push(unit)) == encoded(units) + framed(unit),
    decreases units.len(),
{
    let all = units.push(unit);
    if units.len() == 0 {
        assert(all.skip(1) =~= Seq::empty());
        assert(encoded(all) =~= encoded(units) + framed(unit));
    } else {
        assert(all[0] == units[0]);
        assert(all.skip(1) =~= units.skip(1).push(unit));
        one_more_unit(units.skip(1), unit);
        assert(encoded(all) =~= encoded(units) + framed(unit));
    }
}

}

/// The encoding of `units`, or nothing where a reader would refuse it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> proper(listed(units@)),
    out matches Some(bytes) ==> bytes@ == encoded(listed(units@)),
))]
pub fn encode(units: &[&[u8]]) -> Option<Vec<u8>> {
    let mut bytes: Vec<u8> = Vec::new();
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(listed(units@).take(0) =~= Seq::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= units@.len(), bytes@ == encoded(listed(units@).take(at as int)), proper(listed(units@).take(at as int)),
        decreases units@.len() - at,
    ))]
    while at < units.len() {
        let unit = units[at];
        #[cfg(verus_keep_ghost)]
        proof! { assert(listed(units@)[at as int] == unit@); }
        if unit.is_empty() || unit.len() > u32::MAX as usize { return None; }
        if at > 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(listed(units@)[at - 1] == units@[at - 1]@); }
            if !matches!(compare(units[at - 1], unit), Ordering::Less) { return None; }
        }
        let length = unit.len() as u32;
        bytes.push((length >> 24u32) as u8);
        bytes.push((length >> 16u32) as u8);
        bytes.push((length >> 8u32) as u8);
        bytes.push(length as u8);
        bytes.extend_from_slice(unit);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (before_it, with_it) = (listed(units@).take(at as int), listed(units@).take(at + 1));
            assert(with_it =~= before_it.push(unit@));
            one_more_unit(before_it, unit@);
            assert(bytes@ =~= encoded(before_it) + framed(unit@));
            assert forall|i: int, j: int| 0 <= i && j == i + 1 && j < with_it.len()
                implies before(#[trigger] with_it[i], #[trigger] with_it[j]) by {
                if j < at { assert(before(before_it[i], before_it[j])); }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(listed(units@).take(at as int) =~= listed(units@)); }
    Some(bytes)
}

/// Whether `bytes` are the encoding of at least one unit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (read(bytes@) matches Some(units) && units.len() > 0 && proper(units)),
))]
pub fn admits(bytes: &[u8]) -> bool {
    if bytes.is_empty() { return false; }
    let mut rest = bytes;
    let mut last: Option<&[u8]> = None;
    #[cfg(verus_keep_ghost)]
    proof! { ascending_units_are_proper(None, bytes@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            bytes@.len() > 0,
            ascends_after(None, bytes@) == ascends_after(match last { Some(last) => Some(last@), None => None }, rest@),
            ascends_after(None, bytes@) == (read(bytes@) matches Some(units) && proper(units)),
        decreases rest@.len(),
    ))]
    while !rest.is_empty() {
        let unit = match field::prefixed(&mut rest) {
            Some(unit) => unit,
            None => return false,
        };
        if unit.is_empty() { return false; }
        if let Some(last) = last {
            if !matches!(compare(last, unit), Ordering::Less) { return false; }
        }
        last = Some(unit);
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{admits, encode};

    #[test]
    fn the_writer_takes_what_the_reader_admits() {
        let written = encode(&[b"a", b"ab", b"b"]).unwrap();
        assert_eq!(written, [0, 0, 0, 1, b'a', 0, 0, 0, 2, b'a', b'b', 0, 0, 0, 1, b'b']);
        assert!(admits(&written));
        assert!(!admits(&written[..written.len() - 1]));
        for refused in [vec![&b""[..]], vec![&b"b"[..], b"a"], vec![&b"a"[..], b"a"], vec![&b""[..], b"a"]] {
            assert_eq!(encode(&refused), None);
        }
        assert_eq!(encode(&[]), Some(Vec::new()));
        assert!(!admits(&[]));
    }
}
