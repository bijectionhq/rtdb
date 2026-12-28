//! The first bytes of a stored unit: the fork family, the keyring and the object under which its pages are sealed.
//!
//! They stand in the clear, and the seal of each page authenticates them with the name of the object. Here each part is
//! found again where it was written, so a reader takes the key of the seal and no other.
//! `verification/verus/unit_locator` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) const LOCATOR_BYTES: usize = 16 + 16 + 2;

/// What a locator names. The object is one of the keyring's.
pub(crate) struct Located {
    pub(crate) lineage: [u8; 16],
    pub(crate) keyring: [u8; 16],
    pub(crate) object: u16,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn locator(lineage: Seq<u8>, keyring: Seq<u8>, object: u16) -> Seq<u8> {
    lineage + keyring + seq![(object >> 8u16) as u8, object as u8]
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == locator(at.lineage@, at.keyring@, at.object)))]
#[allow(clippy::indexing_slicing, reason = "`next` stays below sixteen, the length of both parts.")]
pub(crate) fn encode(at: &Located) -> [u8; LOCATOR_BYTES] {
    let mut bytes = [0u8; LOCATOR_BYTES];
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 16, bytes@.len() == 34,
            forall|i: int| 0 <= i < next ==> #[trigger] bytes@[i] == at.lineage@[i],
            forall|i: int| 16 <= i < 16 + next ==> #[trigger] bytes@[i] == at.keyring@[i - 16],
        decreases 16 - next,
    ))]
    while next < 16 {
        bytes[next] = at.lineage[next];
        bytes[16 + next] = at.keyring[next];
        next += 1;
    }
    bytes[32] = (at.object >> 8) as u8;
    bytes[33] = at.object as u8;
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= locator(at.lineage@, at.keyring@, at.object)); };
    bytes
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|lineage: Seq<u8>, keyring: Seq<u8>, object: u16|
        lineage.len() == 16 && keyring.len() == 16 && bytes@ == #[trigger] locator(lineage, keyring, object)
            ==> out.lineage@ == lineage && out.keyring@ == keyring && out.object == object,
))]
#[allow(clippy::indexing_slicing, reason = "`next` stays below sixteen, and a locator has thirty-four bytes.")]
pub(crate) fn decode(bytes: &[u8; LOCATOR_BYTES]) -> Located {
    let mut lineage = [0u8; 16];
    let mut keyring = [0u8; 16];
    let mut next = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 16, bytes@.len() == 34, lineage@.len() == 16, keyring@.len() == 16,
            forall|i: int| 0 <= i < next ==> #[trigger] lineage@[i] == bytes@[i],
            forall|i: int| 0 <= i < next ==> #[trigger] keyring@[i] == bytes@[16 + i],
        decreases 16 - next,
    ))]
    while next < 16 {
        lineage[next] = bytes[next];
        keyring[next] = bytes[16 + next];
        next += 1;
    }
    let object = (bytes[32] as u16) << 8 | bytes[33] as u16;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|first: Seq<u8>, second: Seq<u8>, number: u16|
            first.len() == 16 && second.len() == 16 && bytes@ == #[trigger] locator(first, second, number)
            implies lineage@ == first && keyring@ == second && object == number by {
            let whole = locator(first, second, number);
            assert(whole[32] == (number >> 8u16) as u8);
            assert(whole[33] == number as u8);
            assert((((number >> 8u16) as u8 as u16) << 8u16) | (number as u8 as u16) == number) by (bit_vector);
            assert forall|i: int| 0 <= i < 16 implies #[trigger] keyring@[i] == second[i] by { assert(whole[16 + i] == second[i]); };
            assert forall|i: int| 0 <= i < 16 implies #[trigger] lineage@[i] == first[i] by { assert(whole[i] == first[i]); };
            assert(lineage@ =~= first);
            assert(keyring@ =~= second);
        }
    };
    Located { lineage, keyring, object }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_locator_gives_its_parts_back() {
        let at = Located { lineage: std::array::from_fn(|at| at as u8), keyring: [9; 16], object: 0x0102 };
        let bytes = encode(&at);
        assert_eq!((&bytes[..16], &bytes[16..32], &bytes[32..]), (&at.lineage[..], &at.keyring[..], &[1, 2][..]));
        let read = decode(&bytes);
        assert_eq!((read.lineage, read.keyring, read.object), (at.lineage, at.keyring, at.object));
    }
}
