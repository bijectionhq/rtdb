//! The low values of a serialized bitmap that stand in a list or in a bitmap: which of them it holds.
//!
//! A list has two bytes for each value, little-endian. [`Lows`] admits a list only where it ascends, so that one
//! bisection finds the only place where a value can stand. A bitmap has one bit for each of the 65536 low values. A Bloom
//! filter may never deny a value that it holds. `verification/verus/run_container` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::{bytes::spec_u16_from_le_bytes, prelude::*};

/// Values that ascend, each once.
pub(super) struct Lows<'a> {
    values: &'a [[u8; 2]],
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn low(value: [u8; 2]) -> int { spec_u16_from_le_bytes(value@) as int }

pub open spec fn climbs(values: Seq<[u8; 2]>) -> bool {
    forall|i: int, j: int| 0 <= i < j < values.len() ==> low(#[trigger] values[i]) < low(#[trigger] values[j])
}

pub open spec fn listed(values: Seq<[u8; 2]>, wanted: int) -> bool {
    exists|i: int| 0 <= i < values.len() && low(#[trigger] values[i]) == wanted
}

/// The bit of `wanted`, the lowest of each byte first.
pub open spec fn marked(bitmap: Seq<u8>, wanted: u16) -> bool {
    (bitmap[wanted as int / 8] >> ((wanted % 8) as u8)) & 1u8 == 1u8
}

impl Lows<'_> {
    pub closed spec fn all(self) -> Seq<[u8; 2]> { self.values@ }
}

}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == low(*value)))]
fn read(value: &[u8; 2]) -> u16 { u16::from_le_bytes(*value) }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> Lows<'a> {
    /// `None` where a value does not exceed the one before it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> climbs(values@),
        out matches Some(admitted) ==> admitted.all() == values@,
    ))]
    pub fn admit(values: &'a [[u8; 2]]) -> Option<Self> {
        let mut at = 1usize;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                1 <= at,
                forall|i: int, j: int| 0 <= i < j < at && j < values@.len()
                    ==> low(#[trigger] values@[i]) < low(#[trigger] values@[j]),
            decreases values@.len() - at,
        ))]
        while at < values.len() {
            if read(&values[at]) <= read(&values[at - 1]) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(low(values@[at - 1]) >= low(values@[at as int])); }
                return None;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int, j: int| 0 <= i < j < at + 1 && j < values@.len() implies
                    low(#[trigger] values@[i]) < low(#[trigger] values@[j]) by {
                    if j == at && i < at - 1 { assert(low(values@[i]) < low(values@[at - 1])); }
                }
            }
            at += 1;
        }
        Some(Self { values })
    }

    /// Whether `wanted` stands in the list.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires climbs(self.all()),
        ensures out == listed(self.all(), wanted as int),
    ))]
    pub fn holds(&self, wanted: u16) -> bool {
        let values = self.values;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost below: cut::Test<[u8; 2]> = |value: [u8; 2]| low(value) < wanted; }
        let test = {
            #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (low(*value) < wanted)))]
            |value: &[u8; 2]| -> bool { read(value) < wanted }
        };
        #[cfg(verus_keep_ghost)]
        proof_with! { Ghost(below) }
        let at = cut::partition_point(values, test);
        #[cfg(verus_keep_ghost)]
        proof! {
            let count = values@.len() as int;
            assert forall|i: int, j: int| 0 <= i < j < count && below(#[trigger] values@[j]) implies
                below(#[trigger] values@[i]) by {
                assert(low(values@[i]) < low(values@[j]));
            }
            assert(cut::cut(values@, below, 0, at as int, count));
            assert forall|i: int| 0 <= i < count && low(#[trigger] values@[i]) == wanted implies i == at by {
                assert(!below(values@[i]));
                if at < i {
                    assert(!below(values@[at as int]));
                    assert(low(values@[at as int]) < low(values@[i]));
                }
            }
        }
        at < values.len() && read(&values[at]) == wanted
    }
}

/// Whether the bitmap marks `wanted`. It has a bit for every low value.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == marked(bitmap@, wanted)))]
pub(super) fn is_marked(bitmap: &[u8; 8192], wanted: u16) -> bool {
    (bitmap[wanted as usize / 8] >> ((wanted % 8) as u8)) & 1 == 1
}

#[cfg(test)]
mod tests {
    use super::{Lows, is_marked};

    #[test]
    fn a_value_is_held_exactly_where_it_is_listed() {
        let all: Vec<_> = (0..4096u16).map(|i| (i * 16 + 15).to_le_bytes()).collect();
        let list = Lows::admit(&all).unwrap();
        for low in 0..=u16::MAX { assert_eq!(list.holds(low), low % 16 == 15, "{low}"); }
        for count in 0..=33 {
            let list = Lows::admit(&all[..count]).unwrap();
            for low in 0..=544u16 { assert_eq!(list.holds(low), all[..count].contains(&low.to_le_bytes()), "{count} {low}"); }
        }
    }

    #[test]
    fn a_list_that_repeats_or_descends_is_refused() {
        for values in [[1u16, 2, 2], [2, 1, 3], [255, 256, 1]] {
            assert!(Lows::admit(&values.map(u16::to_le_bytes)).is_none(), "{values:?}");
        }
    }

    #[test]
    fn a_bitmap_marks_the_lowest_bit_of_a_byte_first() {
        let mut bitmap = [0u8; 8192];
        for low in [0u16, 7, 9, 65_535] { bitmap[usize::from(low / 8)] |= 1 << (low % 8); }
        for low in 0..=u16::MAX { assert_eq!(is_marked(&bitmap, low), [0, 7, 9, 65_535].contains(&low), "{low}"); }
    }
}
