//! The exact sum of whole numbers of up to 256 bits, which SUM and AVG over decimals and durations keep.
//!
//! The state is a number of 384 bits. Fewer than 2^64 rows of 256 bits each cannot fill it, and no process holds more
//! rows, so no partial sum is refused. The total is judged once, at the end ([`CoefficientSum::narrowed`]). So the
//! answer and the refusal depend on the rows, never on their order.
//!
//! The Verus area `decimal_total` states that over a list of rows and any other order of them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use rtdb_scalar::limbs::{low, low_is_below_its_place, low_reads_its_limbs, place};
#[cfg(verus_keep_ghost)]
use super::state::{empty_limbs, same, same_sum, same_through, wraps};
#[cfg(verus_keep_ghost)]
use vstd::{
    bytes::{lemma_auto_spec_u64_to_from_le_bytes, spec_u64_from_le_bytes,
        spec_u64_to_le_bytes, spec_u64_to_le_bytes_open, spec_u64_to_le_bytes_to_open},
    prelude::*,
};

use super::state::add_limbs;

/// The exact sum of the coefficients that it took.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct CoefficientSum {
    pub(super) limbs: [u64; 6],
}

#[cfg(verus_keep_ghost)]
verus! {

/// The number that the first `n` limbs write in two's complement.
pub open spec fn written(limbs: Seq<u64>, n: nat) -> int {
    let whole = low(limbs, n);
    if 2 * whole < place(n) { whole } else { whole - place(n) }
}

/// Four limbs can write the number.
pub open spec fn fits(total: int) -> bool { -place(4) <= 2 * total < place(4) }

/// The limb above a number whose highest limb is `top`.
pub open spec fn above(top: u64) -> u64 { if top >= 0x8000_0000_0000_0000 { u64::MAX } else { 0 } }

impl CoefficientSum {
    /// The four low words when the remaining two carry only the sign.
    pub closed spec fn coefficient(self) -> Option<[u64; 4]> {
        let w = self.limbs@;
        if w[4] == above(w[3]) && w[5] == above(w[3]) {
            Some([w[0], w[1], w[2], w[3]])
        } else {
            None
        }
    }

    /// The state holds `total`, modulo its size.
    pub closed spec fn stands(self, total: int) -> bool { same(low(self.limbs@, 6), total, place(6)) }

    /// The signed 384-bit two's-complement integer held in `limbs`.
    pub closed spec fn signed_value(self) -> int { written(self.limbs@, 6) }
}

pub(super) proof fn signed_value_is_written(sum: CoefficientSum)
    ensures sum.signed_value() == written(sum.limbs@, 6),
{}

/// Six limbs, by their weights.
proof fn six(limbs: Seq<u64>)
    requires limbs.len() == 6,
    ensures
        place(4) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int,
        place(6) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int,
        0 <= low(limbs, 4) < 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int,
        low(limbs, 6) == low(limbs, 4) + limbs[4] * 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int + limbs[5] * 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int,
        2 * low(limbs, 4) >= 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int <==> limbs[3] >= 0x8000_0000_0000_0000,
{
    assert(place(3) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (compute);
    assert(place(4) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (compute);
    assert(place(5) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (compute);
    assert(place(6) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (compute);
    low_is_below_its_place(limbs, 3);
    low_is_below_its_place(limbs, 4);
    assert(low(limbs, 4) == low(limbs, 3) + limbs[3] * place(3));
    assert(low(limbs, 5) == low(limbs, 4) + limbs[4] * place(4));
    assert(low(limbs, 6) == low(limbs, 5) + limbs[5] * place(5));
    assert(limbs[3] * place(3) == limbs[3] * 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (nonlinear_arith) requires place(3) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int;
    assert(limbs[4] * place(4) == limbs[4] * 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (nonlinear_arith) requires place(4) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int;
    assert(limbs[5] * place(5) == limbs[5] * 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (nonlinear_arith) requires place(5) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int;
}

/// Four limbs with two more of their sign write the same number.
proof fn its_sign_is_repeated(coefficient: Seq<u64>, more: Seq<u64>)
    requires
        coefficient.len() == 4, more.len() == 6,
        forall|i: int| 0 <= i < 4 ==> #[trigger] more[i] == coefficient[i],
        more[4] == above(coefficient[3]), more[5] == above(coefficient[3]),
    ensures same(low(more, 6), written(coefficient, 4), place(6)),
{
    six(more);
    low_reads_its_limbs(more, coefficient, 4);
    if coefficient[3] >= 0x8000_0000_0000_0000 {
        assert(wraps(low(more, 6), written(coefficient, 4), place(6), 1));
    } else {
        assert(wraps(low(more, 6), written(coefficient, 4), place(6), 0));
    }
}

/// A total that six limbs hold fits four exactly where the two upper limbs repeat the sign of the fourth.
proof fn one_writing(limbs: Seq<u64>, total: int)
    requires limbs.len() == 6, same(low(limbs, 6), total, place(6)), -place(6) <= 2 * total < place(6),
    ensures
        limbs[4] == above(limbs[3]) && limbs[5] == above(limbs[3]) ==> written(limbs, 4) == total,
        !(limbs[4] == above(limbs[3]) && limbs[5] == above(limbs[3])) ==> !fits(total),
{
    six(limbs);
    low_is_below_its_place(limbs, 6);
    let turns = choose|turns: int| #[trigger] wraps(low(limbs, 6), total, place(6), turns);
    assert(turns * place(6) == turns * 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int) by (nonlinear_arith) requires place(6) == 0x1_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000_0000int;
    assert(turns == 0 || turns == 1);
}

}

/// The limb above a number whose highest limb is `top`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == above(top)))]
fn sign_of(top: u64) -> u64 { if top >= 0x8000_0000_0000_0000 { u64::MAX } else { 0 } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CoefficientSum {
    /// The sum of no row.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.stands(0), out.signed_value() == 0))]
    pub fn zero() -> Self {
        let out = Self { limbs: [0; 6] };
        #[cfg(verus_keep_ghost)]
        proof! {
            empty_limbs(out.limbs@, 0, 6);
            six(out.limbs@);
            assert(wraps(low(out.limbs@, 6), 0, place(6), 0));
        }
        out
    }

    /// Adds a coefficient of 256 bits in two's complement, the lowest limb first.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures forall|total: int| #[trigger] old(self).stands(total) ==> final(self).stands(total + written(coefficient@, 4)),
    ))]
    pub fn add(&mut self, coefficient: [u64; 4]) {
        let sign = sign_of(coefficient[3]);
        let more = [coefficient[0], coefficient[1], coefficient[2], coefficient[3], sign, sign];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = self.limbs@; }
        add_limbs(&mut self.limbs, &more);
        #[cfg(verus_keep_ghost)]
        proof! {
            its_sign_is_repeated(coefficient@, more@);
            assert forall|total: int| #[trigger] old(self).stands(total) implies self.stands(total + written(coefficient@, 4)) by {
                same_sum(low(was, 6), total, low(more@, 6), written(coefficient@, 4), place(6));
                same_through(low(self.limbs@, 6), low(was, 6) + low(more@, 6), total + written(coefficient@, 4), place(6));
            }
        }
    }

    /// The total in 256 bits, or nothing where it needs more.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == self.coefficient(),
            forall|total: int| #[trigger] self.stands(total) && -place(6) <= 2 * total < place(6) ==> match out {
                Some(coefficient) => written(coefficient@, 4) == total,
                None => !fits(total),
            },
    ))]
    pub fn narrowed(&self) -> Option<[u64; 4]> {
        let limbs = self.limbs;
        let sign = sign_of(limbs[3]);
        let out = [limbs[0], limbs[1], limbs[2], limbs[3]];
        #[cfg(verus_keep_ghost)]
        proof! {
            low_reads_its_limbs(out@, limbs@, 4);
            assert forall|total: int| #[trigger] self.stands(total) && -place(6) <= 2 * total < place(6) implies
                if limbs@[4] == sign && limbs@[5] == sign { written(out@, 4) == total } else { !fits(total) } by {
                one_writing(limbs@, total);
            }
        }
        if limbs[4] == sign && limbs[5] == sign { Some(out) } else { None }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The four limbs of a coefficient in little-endian order.
    pub open spec fn layout(words: Seq<u64>) -> Seq<u8>
        recommends words.len() == 4,
    {
        spec_u64_to_le_bytes(words[0]) + spec_u64_to_le_bytes(words[1])
            + spec_u64_to_le_bytes(words[2]) + spec_u64_to_le_bytes(words[3])
    }
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= 24,
    ensures spec_u64_to_le_bytes(out) == bytes@.subrange(start as int, start + 8),
))]
fn read_word(bytes: &[u8; 32], start: usize) -> u64 {
    let part = [
        bytes[start], bytes[start + 1], bytes[start + 2], bytes[start + 3],
        bytes[start + 4], bytes[start + 5], bytes[start + 6], bytes[start + 7],
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(part@ =~= bytes@.subrange(start as int, start + 8));
        lemma_auto_spec_u64_to_from_le_bytes();
        assert(spec_u64_to_le_bytes(spec_u64_from_le_bytes(part@)) == part@);
    }
    u64::from_le_bytes(part)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures layout(out@) == bytes@))]
pub(super) fn decode(bytes: [u8; 32]) -> [u64; 4] {
    let words = [read_word(&bytes, 0), read_word(&bytes, 8), read_word(&bytes, 16), read_word(&bytes, 24)];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.subrange(0, 8) + bytes@.subrange(8, 16)
            + bytes@.subrange(16, 24) + bytes@.subrange(24, 32) =~= bytes@);
    }
    words
}

#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == spec_u64_to_le_bytes(n)))]
fn write_word(n: u64) -> [u8; 8] {
    let part = [
        (n & 255) as u8, ((n >> 8u64) & 255) as u8, ((n >> 16u64) & 255) as u8, ((n >> 24u64) & 255) as u8,
        ((n >> 32u64) & 255) as u8, ((n >> 40u64) & 255) as u8, ((n >> 48u64) & 255) as u8, ((n >> 56u64) & 255) as u8,
    ];
    #[cfg(verus_keep_ghost)]
    proof! {
        spec_u64_to_le_bytes_to_open(n);
        assert(part@ =~= spec_u64_to_le_bytes_open(n));
    }
    part
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == layout(words@)))]
pub(super) fn encode(words: [u64; 4]) -> [u8; 32] {
    let a = write_word(words[0]);
    let b = write_word(words[1]);
    let c = write_word(words[2]);
    let d = write_word(words[3]);
    let bytes = [
        a[0], a[1], a[2], a[3], a[4], a[5], a[6], a[7],
        b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7],
        d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= a@ + b@ + c@ + d@); }
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (words@[3] >= 0x8000_0000_0000_0000)))]
pub(super) fn sign_bit(words: [u64; 4]) -> bool {
    sign_of(words[3]) != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    same(low(out@, 4), low(left@, 4) + low(right@, 4), place(4)),
))]
pub(super) fn add_modulo(left: [u64; 4], right: [u64; 4]) -> [u64; 4] {
    let mut result = left;
    add_limbs(&mut result, &right);
    result
}
