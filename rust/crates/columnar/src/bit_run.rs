//! Bits appended to a bitmap of bytes, lowest bit first, and the count of the clear ones.
//!
//! Every validity bitmap and boolean column that this crate builds sets its bits here. A set touches only the bits that
//! it names, so the bits past the last appended one stay clear. `verification/verus/bit_run` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many bits a bitmap holds, and how many of them are clear.
#[derive(Clone, Copy)]
pub struct Filled { len: usize, clear: usize }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn bit(bytes: Seq<u8>, at: int) -> bool {
    (bytes[at / 8] >> ((at % 8) as u8)) & 1u8 == 1u8
}

/// How many of the flags are false.
#[verifier::opaque]
pub open spec fn cleared(flags: Seq<bool>) -> nat
    decreases flags.len(),
{
    if flags.len() == 0 { 0 } else { cleared(flags.drop_last()) + if flags.last() { 0nat } else { 1nat } }
}

impl Filled {
    /// The bits, and the clear ones among them.
    pub closed spec fn counts(self) -> (int, int) { (self.len as int, self.clear as int) }

    pub open spec fn well(self) -> bool { 0 <= self.counts().1 <= self.counts().0 }
}

proof fn marked_byte(byte: u8, i: u8, j: u8)
    requires i < 8, j < 8,
    ensures ((byte | (1u8 << i)) >> j) & 1u8 == 1u8 <==> (i == j || (byte >> j) & 1u8 == 1u8),
{
    assert(((byte | (1u8 << i)) >> j) & 1u8 == 1u8 <==> (i == j || (byte >> j) & 1u8 == 1u8)) by (bit_vector)
        requires i < 8u8, j < 8u8;
}

proof fn full_byte(j: u8)
    requires j < 8,
    ensures (0xffu8 >> j) & 1u8 == 1u8,
{
    assert((0xffu8 >> j) & 1u8 == 1u8) by (bit_vector)
        requires j < 8u8;
}

proof fn joined_byte(byte: u8, more: u8, j: u8)
    requires j < 8,
    ensures ((byte | more) >> j) & 1u8 == 1u8 <==> ((byte >> j) & 1u8 == 1u8 || (more >> j) & 1u8 == 1u8),
{
    assert(((byte | more) >> j) & 1u8 == 1u8 <==> ((byte >> j) & 1u8 == 1u8 || (more >> j) & 1u8 == 1u8)) by (bit_vector)
        requires j < 8u8;
}

/// One more flag adds itself to the count of the clear ones.
proof fn one_more(flags: Seq<bool>, done: int)
    requires 0 <= done < flags.len(),
    ensures cleared(flags.take(done + 1)) == cleared(flags.take(done)) + if flags[done] { 0nat } else { 1nat },
{
    reveal(cleared);
    assert(flags.take(done + 1).drop_last() =~= flags.take(done));
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Filled {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.well(), out.counts() == (0int, 0int)))]
    pub fn none() -> Self { Self { len: 0, clear: 0 } }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.counts().0))]
    pub fn len(self) -> usize { self.len }

    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.counts().1))]
    pub fn clear(self) -> usize { self.clear }

    /// The counts after `bits` more, of which `clear` are clear, or what `refuse` says where no length holds them.
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.well(), clear <= bits, call_requires(refuse, ()),
        ensures
            (out is Ok) == (self.counts().0 + bits <= usize::MAX),
            out matches Ok(after) ==> after.well()
                && after.counts() == (self.counts().0 + bits, self.counts().1 + clear),
            out matches Err(refusal) ==> call_ensures(refuse, (), refusal),
    ))]
    pub fn after<E, F: FnOnce() -> E>(self, bits: usize, clear: usize, refuse: F) -> Result<Self, E> {
        if bits > usize::MAX - self.len { return Err(refuse()); }
        Ok(Self { len: self.len + bits, clear: self.clear + clear })
    }
}

/// How many bytes hold `bits` bits.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures bits <= 8 * out < bits + 8))]
pub fn bytes_for(bits: usize) -> usize {
    if bits % 8 == 0 { bits / 8 } else { bits / 8 + 1 }
}

/// Sets one bit and leaves every other as it was.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires at < 8 * old(bytes)@.len(),
    ensures
        final(bytes)@.len() == old(bytes)@.len(),
        forall|other: int| 0 <= other < 8 * old(bytes)@.len() ==>
            #[trigger] bit(final(bytes)@, other) == (other == at || bit(old(bytes)@, other)),
))]
pub fn set(bytes: &mut [u8], at: usize) {
    let byte = bytes[at / 8];
    bytes[at / 8] = byte | (1u8 << ((at % 8) as u8));
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|other: int| 0 <= other < 8 * bytes@.len() implies
            #[trigger] bit(bytes@, other) == (other == at || bit(old(bytes)@, other)) by {
            if other / 8 == at as int / 8 {
                marked_byte(byte, (at % 8) as u8, (other % 8) as u8);
            }
        }
    }
}

/// Sets the bits from `from` up to `to` and leaves every other as it was. A long run is written in blocks of 64
/// bytes, and what is left of it in whole bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires from <= to <= 8 * old(bytes)@.len(),
    ensures
        final(bytes)@.len() == old(bytes)@.len(),
        forall|other: int| 0 <= other < 8 * old(bytes)@.len() ==>
            #[trigger] bit(final(bytes)@, other) == (from <= other < to || bit(old(bytes)@, other)),
))]
pub fn set_run(bytes: &mut [u8], from: usize, to: usize) {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to, to <= 8 * bytes@.len(), bytes@.len() == old(bytes)@.len(),
            forall|other: int| 0 <= other < 8 * bytes@.len() ==>
                #[trigger] bit(bytes@, other) == (from <= other < at || bit(old(bytes)@, other)),
        decreases to - at,
    ))]
    while at < to && at % 8 != 0 {
        set(bytes, at);
        at += 1;
    }
    let full = [0xffu8; 64];
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to, to <= 8 * bytes@.len(), bytes@.len() == old(bytes)@.len(), at == to || at % 8 == 0,
            forall|k: int| 0 <= k < 64 ==> #[trigger] full@[k] == 0xffu8,
            forall|other: int| 0 <= other < 8 * bytes@.len() ==>
                #[trigger] bit(bytes@, other) == (from <= other < at || bit(old(bytes)@, other)),
        decreases to - at,
    ))]
    while to - at >= 512 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = bytes@; }
        let first = at / 8;
        bytes[first..first + 64].copy_from_slice(&full);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@ =~= before.take(first as int) + full@ + before.skip(first + 64));
            assert forall|other: int| 0 <= other < 8 * bytes@.len() implies
                #[trigger] bit(bytes@, other) == (from <= other < at + 512 || bit(old(bytes)@, other)) by {
                if first <= other / 8 < first + 64 {
                    assert(bytes@[other / 8] == full@[other / 8 - first]);
                    full_byte((other % 8) as u8);
                } else {
                    assert(bit(bytes@, other) == bit(before, other));
                }
            }
        }
        at += 512;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to, to <= 8 * bytes@.len(), bytes@.len() == old(bytes)@.len(), at == to || at % 8 == 0,
            forall|other: int| 0 <= other < 8 * bytes@.len() ==>
                #[trigger] bit(bytes@, other) == (from <= other < at || bit(old(bytes)@, other)),
        decreases to - at,
    ))]
    while to - at >= 8 {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = bytes@; }
        bytes[at / 8] = 0xff;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: int| 0 <= other < 8 * bytes@.len() implies
                #[trigger] bit(bytes@, other) == (from <= other < at + 8 || bit(old(bytes)@, other)) by {
                if other / 8 == at as int / 8 {
                    full_byte((other % 8) as u8);
                } else {
                    assert(bit(bytes@, other) == bit(before, other));
                }
            }
        }
        at += 8;
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at <= to, to <= 8 * bytes@.len(), bytes@.len() == old(bytes)@.len(),
            forall|other: int| 0 <= other < 8 * bytes@.len() ==>
                #[trigger] bit(bytes@, other) == (from <= other < at || bit(old(bytes)@, other)),
        decreases to - at,
    ))]
    while at < to {
        set(bytes, at);
        at += 1;
    }
}

/// Eight flags as one byte, the first in the lowest bit, and how many of them are false.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires at + 8 <= flags@.len(),
    ensures
        forall|j: int| 0 <= j < 8 ==> ((#[trigger] (out.0 >> (j as u8))) & 1u8 == 1u8) == flags@[at + j],
        out.1 <= 8, cleared(flags@.take(at + 8)) == cleared(flags@.take(at as int)) + out.1,
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
fn packed(flags: &[bool], at: usize) -> (u8, usize) {
    let a = if flags[at] { 1u8 } else { 0u8 };
    let b = if flags[at + 1] { 1u8 } else { 0u8 };
    let c = if flags[at + 2] { 1u8 } else { 0u8 };
    let d = if flags[at + 3] { 1u8 } else { 0u8 };
    let e = if flags[at + 4] { 1u8 } else { 0u8 };
    let f = if flags[at + 5] { 1u8 } else { 0u8 };
    let g = if flags[at + 6] { 1u8 } else { 0u8 };
    let h = if flags[at + 7] { 1u8 } else { 0u8 };
    let byte = a | (b << 1u8) | (c << 2u8) | (d << 3u8) | (e << 4u8) | (f << 5u8) | (g << 6u8) | (h << 7u8);
    let clear = (8 - (a + b + c + d + e + f + g + h)) as usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert((byte >> 0u8) & 1u8 == a && (byte >> 1u8) & 1u8 == b && (byte >> 2u8) & 1u8 == c && (byte >> 3u8) & 1u8 == d
            && (byte >> 4u8) & 1u8 == e && (byte >> 5u8) & 1u8 == f && (byte >> 6u8) & 1u8 == g && (byte >> 7u8) & 1u8 == h)
            by (bit_vector) requires
                byte == a | (b << 1u8) | (c << 2u8) | (d << 3u8) | (e << 4u8) | (f << 5u8) | (g << 6u8) | (h << 7u8),
                a <= 1u8, b <= 1u8, c <= 1u8, d <= 1u8, e <= 1u8, f <= 1u8, g <= 1u8, h <= 1u8;
        assert forall|j: int| 0 <= j < 8 implies ((#[trigger] (byte >> (j as u8))) & 1u8 == 1u8) == flags@[at + j] by {
            assert(j == 0 || j == 1 || j == 2 || j == 3 || j == 4 || j == 5 || j == 6 || j == 7);
        }
        let from = at as int;
        one_more(flags@, from); one_more(flags@, from + 1); one_more(flags@, from + 2); one_more(flags@, from + 3);
        one_more(flags@, from + 4); one_more(flags@, from + 5); one_more(flags@, from + 6); one_more(flags@, from + 7);
    }
    (byte, clear)
}

/// Sets the bits from `from` whose flag is true, leaves every other as it was, and answers how many flags are false.
/// Between the first and the last partial byte, eight flags are written as one byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires from + flags@.len() <= 8 * old(bytes)@.len(), from + flags@.len() <= usize::MAX,
    ensures
        out == cleared(flags@), out <= flags@.len(),
        final(bytes)@.len() == old(bytes)@.len(),
        forall|other: int| 0 <= other < 8 * old(bytes)@.len() ==> #[trigger] bit(final(bytes)@, other)
            == ((from <= other < from + flags@.len() && flags@[other - from]) || bit(old(bytes)@, other)),
))]
pub fn set_flags(bytes: &mut [u8], from: usize, flags: &[bool]) -> usize {
    let mut done = 0;
    let mut clear = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(cleared(flags@.take(0)) == 0) by { reveal(cleared); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            done <= flags@.len(), clear <= done, clear == cleared(flags@.take(done as int)),
            from + flags@.len() <= 8 * bytes@.len(), from + flags@.len() <= usize::MAX,
            bytes@.len() == old(bytes)@.len(),
            forall|other: int| 0 <= other < 8 * bytes@.len() ==> #[trigger] bit(bytes@, other)
                == ((from <= other < from + done && flags@[other - from]) || bit(old(bytes)@, other)),
        decreases flags@.len() - done,
    ))]
    while done < flags.len() {
        let at = from + done;
        if at % 8 == 0 && flags.len() - done >= 8 {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = bytes@; }
            let (more, absent) = packed(flags, done);
            let byte = bytes[at / 8];
            bytes[at / 8] = byte | more;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: int| 0 <= other < 8 * bytes@.len() implies #[trigger] bit(bytes@, other)
                    == ((from <= other < from + done + 8 && flags@[other - from]) || bit(old(bytes)@, other)) by {
                    if other / 8 == at as int / 8 {
                        let j = other % 8;
                        joined_byte(byte, more, j as u8);
                        assert(((more >> (j as u8)) & 1u8 == 1u8) == flags@[done + j]);
                        assert(bit(before, other) == ((byte >> (j as u8)) & 1u8 == 1u8));
                        assert(done + j == other - from);
                    } else {
                        assert(bit(bytes@, other) == bit(before, other));
                    }
                }
            }
            clear += absent;
            done += 8;
        } else {
            #[cfg(verus_keep_ghost)]
            proof! { one_more(flags@, done as int); }
            if flags[done] { set(bytes, at); } else { clear += 1; }
            done += 1;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(flags@.take(done as int) =~= flags@); }
    clear
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{Filled, bytes_for, set_flags, set_run};

    fn read(bytes: &[u8]) -> Vec<bool> { (0..bytes.len() * 8).map(|at| (bytes[at / 8] >> (at % 8)) & 1 == 1).collect() }

    #[test]
    fn a_run_sets_its_own_bits_and_no_other() {
        for from in 0..=24 {
            for to in from..=24 {
                let mut bytes = [0b0100_0001, 0, 0b1000_0000];
                let before = read(&bytes);
                set_run(&mut bytes, from, to);
                for (at, held) in read(&bytes).into_iter().enumerate() {
                    assert_eq!(held, (from..to).contains(&at) || before[at], "{at} in {from}..{to}");
                }
            }
        }
    }

    #[test]
    fn flags_are_written_in_order_and_the_clear_ones_counted() {
        let flags = [true, false, true, true, false, false, true, true, false, true];
        let mut bytes = [0; 3];
        assert_eq!(set_flags(&mut bytes, 5, &flags), 4);
        let mut wanted = vec![false; 24];
        wanted[5..15].copy_from_slice(&flags);
        assert_eq!(read(&bytes), wanted);
    }

    #[test]
    fn long_runs_and_flags_agree_with_one_bit_at_a_time() {
        for from in [0, 1, 7, 8, 9, 64] {
            for count in [511, 512, 513, 520, 1024, 1500] {
                let flags: Vec<bool> = (0..count).map(|at| at % 3 == 0 || at % 7 == 2).collect();
                let mut bytes = vec![0; bytes_for(from + count) + 1];
                assert_eq!(set_flags(&mut bytes, from, &flags), flags.iter().filter(|flag| !**flag).count());
                let read_back = read(&bytes);
                assert_eq!(&read_back[from..from + count], flags.as_slice());
                assert!(!read_back[..from].iter().chain(&read_back[from + count..]).any(|held| *held));

                let mut bytes = vec![0; bytes_for(from + count) + 1];
                set_run(&mut bytes, from, from + count);
                assert!(read(&bytes).into_iter().enumerate().all(|(at, held)| held == (from..from + count).contains(&at)));
            }
        }
    }

    #[test]
    fn a_length_past_the_address_space_is_refused() {
        let full = Filled::none().after(usize::MAX, 3, || ()).unwrap();
        assert_eq!((full.len(), full.clear()), (usize::MAX, 3));
        assert!(full.after(1, 0, || ()).is_err());
        assert_eq!([0, 1, 8, 9].map(bytes_for), [0, 1, 1, 2]);
    }
}
