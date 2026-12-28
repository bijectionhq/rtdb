//! The registers of a sketch in their stored bytes: four big-endian bytes for each.
//!
//! Stored bytes are a sketch only where they hold `2^bits` registers and each register is zero or a rank that a hash can
//! say in a sketch of that size. The union of two sketches takes the greater register at each place.
//! `verification/verus/sketch_bytes` mounts this file.

#![allow(unexpected_cfgs)]

use super::register_step::{index_bits, is_register, raise};
#[cfg(verus_keep_ghost)]
use super::register_step::{MAX_RANK, raised, union};
#[cfg(verus_keep_ghost)]
use {rtdb_value::field::be_number, vstd::prelude::*};

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct Hll { pub(super) bytes: Vec<u8> }

#[cfg(verus_keep_ghost)]
verus! {
    impl Hll {
        pub closed spec fn register_bytes(&self) -> Seq<u8> { self.bytes@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Hll {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.register_bytes()))]
    pub fn as_bytes(&self) -> &[u8] { &self.bytes }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.register_bytes()))]
    pub fn into_bytes(self) -> Vec<u8> { self.bytes }
}

/// Why stored bytes are no sketch, or two of them have no union.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Unsound {
    /// They are not `2^bits` registers.
    Shape,
    /// No hash says this rank.
    Rank,
    /// The two sketches do not have the same number of registers.
    Uneven,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn register(bytes: Seq<u8>, i: int) -> i32 { be_number(bytes.subrange(4 * i, 4 * i + 4)) as i32 }

pub open spec fn registers(bytes: Seq<u8>) -> Seq<i32> {
    Seq::new((bytes.len() / 4) as nat, |i: int| register(bytes, i))
}

/// `bytes` are a sketch of `2^bits` registers.
pub(crate) open spec fn sketch(bytes: Seq<u8>, bits: u32) -> bool {
    &&& 1 <= bits <= 20
    &&& bytes.len() == 4 * ((1u32 << bits) as int)
    &&& forall|i: int| 0 <= i < bytes.len() / 4 ==> 0 <= #[trigger] register(bytes, i) <= MAX_RANK - bits
}

/// The number of registers names the size of a sketch.
pub proof fn one_size(a: u32, b: u32)
    requires 1u32 << a == 1u32 << b, a <= 20, b <= 20,
    ensures a == b,
{
    assert(1u32 << a == 1u32 << b && a <= 20 && b <= 20 ==> a == b) by (bit_vector);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 4 * at + 4 <= bytes@.len(),
    ensures out == register(bytes@, at as int),
))]
fn register_at(bytes: &[u8], at: usize) -> i32 {
    let start = at * 4;
    #[cfg(verus_keep_ghost)]
    proof! {
        let field = bytes@.subrange(4 * at, 4 * at + 4);
        assert(field[0] == bytes@[start as int] && field[1] == bytes@[start + 1]);
        assert(field[2] == bytes@[start + 2] && field[3] == bytes@[start + 3]);
    }
    (((bytes[start] as u32) << 24u32) | ((bytes[start + 1] as u32) << 16u32) | ((bytes[start + 2] as u32) << 8u32)
        | bytes[start + 3] as u32) as i32
}

/// Refuses stored bytes that are no sketch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Ok <==> exists|bits: u32| #[trigger] sketch(bytes@, bits)))]
pub(super) fn check(bytes: &[u8]) -> Result<(), Unsound> {
    if bytes.len() % 4 != 0 { return Err(Unsound::Shape); }
    let count = bytes.len() / 4;
    let bits = match index_bits(count) { Some(bits) => bits, None => return Err(Unsound::Shape) };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: u32| #[trigger] sketch(bytes@, other) implies other == bits by { one_size(other, bits); }
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count, count == bytes@.len() / 4, bytes@.len() == 4 * ((1u32 << bits) as int), 1 <= bits <= 20,
            forall|other: u32| #[trigger] sketch(bytes@, other) ==> other == bits,
            forall|i: int| 0 <= i < at ==> 0 <= #[trigger] register(bytes@, i) <= MAX_RANK - bits,
        decreases count - at,
    ))]
    while at < count {
        if !is_register(register_at(bytes, at), bits) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!(0 <= register(bytes@, at as int) <= MAX_RANK - bits)); }
            return Err(Unsound::Rank);
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(sketch(bytes@, bits)); }
    Ok(())
}

/// The union of two sketches in their stored bytes, which must have the same number of registers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ok <==> left@.len() == right@.len() && left@.len() % 4 == 0,
    out matches Err(reason) ==> reason is Uneven,
    out matches Ok(both) ==> both@.len() == left@.len()
        && registers(both@) == union(registers(left@), registers(right@))
        && (left@ == right@ ==> both@ == left@),
))]
pub(crate) fn union_of(left: &[u8], right: &[u8]) -> Result<Vec<u8>, Unsound> {
    if left.len() != right.len() || left.len() % 4 != 0 { return Err(Unsound::Uneven); }
    let count = left.len() / 4;
    let mut both: Vec<u8> = Vec::with_capacity(left.len());
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= count, left@.len() == 4 * count, right@.len() == 4 * count, both@.len() == 4 * at,
            left@ == right@ ==> (forall|i: int| 0 <= i < 4 * at ==> #[trigger] both@[i] == left@[i]),
            forall|i: int| 0 <= i < at
                ==> #[trigger] register(both@, i) == raised(register(left@, i), register(right@, i)),
        decreases count - at,
    ))]
    while at < count {
        let (held, other) = (register_at(left, at), register_at(right, at));
        let from: &[u8] = if raise(held, other) == held { left } else { right };
        #[cfg(verus_keep_ghost)]
        proof! { assert(left.len() <= usize::MAX); }
        let start = at * 4;
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = both@; }
        both.push(from[start]);
        both.push(from[start + 1]);
        both.push(from[start + 2]);
        both.push(from[start + 3]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(both@.subrange(4 * at, 4 * at + 4) =~= from@.subrange(4 * at, 4 * at + 4));
            if left@ == right@ {
                assert(from@ == left@);
                assert forall|i: int| 0 <= i < 4 * at + 4 implies #[trigger] both@[i] == left@[i] by {
                    if i < 4 * at {
                        assert(before[i] == left@[i]);
                    } else {
                        assert(i == start || i == start + 1 || i == start + 2 || i == start + 3);
                    }
                }
            }
            assert forall|i: int| 0 <= i < at + 1 implies
                #[trigger] register(both@, i) == raised(register(left@, i), register(right@, i)) by {
                if i < at {
                    assert(both@.subrange(4 * i, 4 * i + 4) =~= before.subrange(4 * i, 4 * i + 4));
                    assert(register(before, i) == raised(register(left@, i), register(right@, i)));
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(registers(both@) =~= union(registers(left@), registers(right@)));
        if left@ == right@ { assert(both@ =~= left@); }
    }
    Ok(both)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unsound {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == match self {
        Self::Shape => "HLL must contain a power-of-two array of big-endian i32 registers"@,
        Self::Rank => "HLL register is outside its hash-width range"@,
        Self::Uneven => "HLL buffers must have the same register count"@,
    }))]
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Shape => "HLL must contain a power-of-two array of big-endian i32 registers",
            Self::Rank => "HLL register is outside its hash-width range",
            Self::Uneven => "HLL buffers must have the same register count",
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    fn stored(registers: &[i32]) -> Vec<u8> { registers.iter().flat_map(|register| register.to_be_bytes()).collect() }

    #[test]
    fn only_registers_that_a_hash_can_say_are_a_sketch() {
        assert_eq!(check(&stored(&[0, 32])), Ok(()));
        assert_eq!(check(&stored(&[0, 33])), Err(Unsound::Rank));
        assert_eq!(check(&stored(&[-1, 0])), Err(Unsound::Rank));
        assert_eq!(check(&stored(&[0, 1, 2])), Err(Unsound::Shape));
        assert_eq!(check(&stored(&[0, 1])[..7]), Err(Unsound::Shape));
        assert_eq!(check(&[]), Err(Unsound::Shape));
    }

    #[test]
    fn a_union_takes_the_greater_register_at_each_place() {
        assert_eq!(union_of(&stored(&[3, 0, 7]), &stored(&[1, 2, 7])), Ok(stored(&[3, 2, 7])));
        assert_eq!(union_of(&[0; 4], &[0; 8]), Err(Unsound::Uneven));
        assert_eq!(union_of(&[0; 5], &[0; 5]), Err(Unsound::Uneven));
    }
}
