//! The comparisons that decide which keeper chain an image stands on.
//!
//! [`continues`] is asked for each packet a fold takes and [`names`] for each checkpoint that names a fold.
//! `verification/verus/image_end` mounts this file. Lean `RTDB.System.Compose.ImageChain` states both over a chain
//! step, and `RTDB.System.RecoveredState` derives from them that an image holds the acknowledged records.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The end of a signed packet: its segment, its last position and the keeper chain there.
#[derive(Clone, Copy)]
// lean-link: image_end
pub struct PacketEnd {
    pub segment: u128,
    pub last: u64,
    pub chain: [u8; 32],
}

/// Where a reader stood before a packet: after position `last`, on the chain `opens`.
#[derive(Clone, Copy)]
// lean-link: image_end
pub struct PacketStart {
    pub last: u64,
    pub opens: StartChain,
}

#[derive(Clone, Copy)]
// lean-link: image_end
pub enum StartChain {
    /// The packet opens a segment that continues none.
    Fresh,
    /// The chain at the end of `segment`, or inside it.
    Of { segment: u128, chain: [u8; 32] },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The packet lies above `prior`. When it starts right after `prior` and in its segment, it starts on its chain.
// lean-link: image_end = RTDB.System.Compose.ImageChain.continues
pub open spec fn continues_spec(tip: PacketEnd, start: PacketStart, prior: PacketEnd) -> bool {
    tip.last > prior.last && (start.last != prior.last || match start.opens {
        StartChain::Fresh => true,
        StartChain::Of { segment, chain } => segment != prior.segment || chain@ == prior.chain@,
    })
}

/// The end `through` of `segment`, which starts at `base`, is where the packets end.
// lean-link: image_end = RTDB.System.Compose.ImageChain.names
pub open spec fn names_spec(tip: PacketEnd, segment: u128, base: u64, through: u64, chain: [u8; 32]) -> bool {
    through == tip.last && if segment == tip.segment { chain@ == tip.chain@ } else { through < base }
}

/// Follow a retained predecessor only when it is the named, empty segment.
// lean-link: image_end = RTDB.System.Compose.ImageChain.followEmpty
pub open spec fn follow_empty_spec(base: u64, through: u64, named: u128, candidate: u128) -> bool {
    through + 1 == base && named == candidate
}

}

/// The last log position has no successor and cannot precede an empty segment's base.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == follow_empty_spec(base, through, named, candidate),
))]
pub(super) fn follow_empty(base: u64, through: u64, named: u128, candidate: u128) -> bool {
    named == candidate && through < base && base - through == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (a@ == b@),
))]
fn same_chain(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        i <= 32,
        forall|j: int| 0 <= j < i ==> a@[j] == b@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        if a[i] != b[i] {
            return false;
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(a@ =~= b@); }
    true
}

/// Whether the packet that ends at `tip` stands on `prior`, the last end the same fold recorded. Packets that the fold
/// took without an end leave a gap, and an empty segment between the two holds a chain of its own. Neither compares
/// anything. [`names`] still decides the whole chain at the end of the fold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == continues_spec(tip, start, prior),
))]
pub(super) fn continues(tip: PacketEnd, start: PacketStart, prior: PacketEnd) -> bool {
    if tip.last <= prior.last {
        return false;
    }
    if start.last != prior.last {
        return true;
    }
    match start.opens {
        StartChain::Fresh => true,
        StartChain::Of { segment, chain } => segment != prior.segment || same_chain(&chain, &prior.chain),
    }
}

/// Whether a checkpoint, or the end a fence recovered, at `through` of `segment` can name the records that end at
/// `tip`. It cannot when it names this position under another chain, or under another segment that holds the position. A
/// segment that ends below its base holds no record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == names_spec(tip, segment, base, through, chain),
))]
pub(super) fn names(tip: PacketEnd, segment: u128, base: u64, through: u64, chain: [u8; 32]) -> bool {
    if through != tip.last {
        return false;
    }
    if segment == tip.segment {
        same_chain(&chain, &tip.chain)
    } else {
        through < base
    }
}

#[cfg(test)]
#[test]
fn only_the_named_immediate_empty_predecessor_can_be_skipped() {
    assert!(follow_empty(1, 0, 3, 3));
    assert!(follow_empty(u64::MAX, u64::MAX - 1, 3, 3));
    assert!(!follow_empty(1, 0, 3, 4));
    assert!(!follow_empty(2, 0, 3, 3));
    assert!(!follow_empty(2, 2, 3, 3));
    assert!(!follow_empty(0, u64::MAX, 3, 3));
}
