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

/// Sets the bits from `from` up to `to` and leaves every other as it was. Whole bytes are written at once.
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

/// Sets the bits from `from` whose flag is true, leaves every other as it was, and answers how many flags are false.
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
        #[cfg(verus_keep_ghost)]
        proof! { assert(flags@.take(done + 1).drop_last() =~= flags@.take(done as int)); }
        if flags[done] { set(bytes, from + done); } else { clear += 1; }
        done += 1;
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
    fn a_length_past_the_address_space_is_refused() {
        let full = Filled::none().after(usize::MAX, 3, || ()).unwrap();
        assert_eq!((full.len(), full.clear()), (usize::MAX, 3));
        assert!(full.after(1, 0, || ()).is_err());
        assert_eq!([0, 1, 8, 9].map(bytes_for), [0, 1, 1, 2]);
    }
}
