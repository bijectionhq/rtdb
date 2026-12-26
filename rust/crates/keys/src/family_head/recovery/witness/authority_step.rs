//! Which regional medium, key, settled fence and family tip recovery can use.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bytes > 0)))]
pub(crate) fn named_region(bytes: usize) -> bool {
    bytes != 0
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: witness_record = RTDB.Erase.FamilyHead.identicalName
pub(crate) open spec fn same_name_spec(left: Seq<u8>, right: Seq<u8>) -> bool {
    left =~= right
}
}

/// Region and domain names are compared in their entirety, as are the bytes naming a family head.
#[allow(clippy::indexing_slicing, reason = "The lengths agree and the loop stops at the common bound.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == same_name_spec(left@, right@)))]
pub(crate) fn same_name(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() { return false; }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= left.len(),
            left.len() == right.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] left@[j] == right@[j],
        decreases left.len() - i,
    ))]
    while i < left.len() {
        if left[i] != right[i] { return false; }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == asked)))]
pub(crate) fn same_generation(held: (u128, u64), asked: (u128, u64)) -> bool {
    held.0 == asked.0 && held.1 == asked.1
}

/// A name from one region and the generation of its partner do not identify a regional key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((name@ =~= region@) && held == asked),
))]
pub(crate) fn regional_key(name: &[u8], held: (u128, u64), region: &[u8], asked: (u128, u64)) -> bool {
    same_generation(held, asked) && same_name(name, region)
}

/// Keep the first matching entry, including when a malformed pair repeats a name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if left.0@ =~= region@ { Some(left.1) }
        else if right.0@ =~= region@ { Some(right.1) } else { None },
))]
pub(crate) fn local_key<T>(region: &[u8], left: (&[u8], T), right: (&[u8], T)) -> Option<T> {
    if same_name(left.0, region) { return Some(left.1); }
    if same_name(right.0, region) { Some(right.1) } else { None }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Custody<T> {
    OutsidePair,
    Missing,
    Found(T),
}

/// Signed and local pairs need not be in the same order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if !(first@ =~= region@) && !(second@ =~= region@) { Custody::OutsidePair }
        else if left.0@ =~= region@ { Custody::Found(left.1) }
        else if right.0@ =~= region@ { Custody::Found(right.1) }
        else { Custody::Missing },
))]
pub(crate) fn custody_medium<T>(
    region: &[u8], first: &[u8], second: &[u8], left: (&[u8], T), right: (&[u8], T),
) -> Custody<T> {
    if !same_name(first, region) && !same_name(second, region) {
        return Custody::OutsidePair;
    }
    match local_key(region, left, right) {
        Some(medium) => Custody::Found(medium),
        None => Custody::Missing,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (((left.0@ =~= asked.0@) && left.1 == asked.1)
        || ((right.0@ =~= asked.0@) && right.1 == asked.1)),
))]
pub(crate) fn regional_member(
    left: (&[u8], (u128, u64)), right: (&[u8], (u128, u64)), asked: (&[u8], (u128, u64)),
) -> bool {
    regional_key(left.0, left.1, asked.0, asked.1) || regional_key(right.0, right.1, asked.0, asked.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_loss && held == expected)))]
pub(crate) fn settled(same_loss: bool, held: u64, expected: u64) -> bool {
    held == expected && same_loss
}

/// Only the grant read from this witness can supply the reader deadline.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match grant {
        Some((reader, loss, generation)) => if loss && generation == expected { Some(reader) } else { None },
        None => None,
    },
))]
pub(crate) fn fenced<T>(grant: Option<(T, bool, u64)>, expected: u64) -> Option<T> {
    match grant {
        Some((reader, loss, generation)) if settled(loss, generation, expected) => Some(reader),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (actual.0 == observed.0 && (actual.1@ =~= observed.1@)),
))]
pub(crate) fn same_head(actual: (u64, &[u8]), observed: (u64, &[u8])) -> bool {
    actual.0 == observed.0 && same_name(actual.1, observed.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (tip matches Some(head) && head.0 == observed.0 && (head.1@ =~= observed.1@)),
))]
pub(crate) fn still_current(tip: Option<(u64, &[u8])>, observed: (u64, &[u8])) -> bool {
    match tip {
        Some(head) => same_head(head, observed),
        None => false,
    }
}

#[cfg(test)]
#[test]
fn the_name_generation_fence_and_tip_must_each_be_exact() {
    assert!(!named_region(0));
    let west = (b"west".as_slice(), (4, 8));
    let east = (b"east".as_slice(), (4, 9));
    assert_eq!(local_key(b"west", west, east), Some(west.1));
    assert_eq!(local_key(b"east", west, east), Some(east.1));
    assert_eq!(local_key(b"north", west, east), None);
    assert_eq!(local_key(b"west", west, (west.0, east.1)), Some(west.1));
    assert!(regional_member(west, east, west));
    assert!(regional_member(west, east, east));
    assert!(!regional_member(west, east, (west.0, east.1)));
    assert!(regional_key(b"west", (4, 8), b"west", (4, 8)));
    assert!(!regional_key(b"west", (4, 8), b"east", (4, 8)));
    assert!(!regional_key(b"west", (4, 8), b"west", (5, 8)));
    assert!(!regional_key(b"west", (4, 8), b"west", (4, 9)));
    assert_eq!(fenced(Some((41, true, 3)), 3), Some(41));
    assert_eq!(fenced(Some((41, false, 3)), 3), None);
    assert_eq!(fenced(Some((41, true, 4)), 3), None);
    assert_eq!(fenced::<u64>(None, 3), None);
    let observed = (7, b"tip".as_slice());
    assert!(still_current(Some(observed), observed));
    assert!(!still_current(None, observed));
    assert!(!still_current(Some((8, b"tip")), observed));
    assert!(!still_current(Some((7, b"tie")), observed));
    assert!(!still_current(Some((7, b"tip2")), observed));
}
