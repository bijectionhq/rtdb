#![allow(unexpected_cfgs)]

use logkeeper_contract::{AppendCommitment, BatchSeal, VerifiedPacket};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which verified reply owns the outstanding path after one more packet.
pub(super) enum Cover<'a> {
    Held(&'a [BatchSeal]),
    Reply(&'a [BatchSeal]),
}

impl<'a> Cover<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self { Self::Held(path) | Self::Reply(path) => path }
    ))]
    pub(super) fn seals(self) -> &'a [BatchSeal] {
        match self { Self::Held(path) | Self::Reply(path) => path }
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> Cover<'a> {
    pub(super) open spec fn path(self) -> Seq<BatchSeal> {
        match self { Self::Held(path) | Self::Reply(path) => path@ }
    }
}

// A re-signature can change the commit and signature. A future seal
// cannot constrain the next send's wall ceiling.
pub(super) open spec fn point(seal: BatchSeal) -> (int, u64, AppendCommitment) {
    (seal.previous_last.0 as int + 1, seal.last.0, AppendCommitment::Sealed {
        plain_root: seal.plain_root, previous: seal.previous, chain: seal.chain,
    })
}

pub(super) open spec fn request(packet: VerifiedPacket) -> (int, u64, AppendCommitment) {
    let claim = packet.request(true);
    (claim.at.0 as int, claim.last.0, claim.commitment)
}

pub(super) open spec fn agrees(old: Seq<BatchSeal>, packet: VerifiedPacket, links: Seq<BatchSeal>) -> bool {
    old.len() == 0 || (point(old[0]) == request(packet)
        && forall |i: int| 0 <= i < links.len() && i + 1 < old.len() ==>
            point(old[i + 1]) == point(#[trigger] links[i]))
}

pub(super) open spec fn matches_at(
    old: Seq<BatchSeal>, packet: VerifiedPacket, links: Seq<BatchSeal>, i: int,
) -> bool {
    point(old[i]) == if i == 0 { request(packet) } else { point(links[i - 1]) }
}
}

/// Both paths have passed Appended::verify under the same opening.
/// Compare all common packets and retain the longer unspent suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == agrees(outstanding@, packet, links@),
    out matches Some(carry) ==> merged(outstanding@, links@, carry.path()),
    out matches Some(carry) ==> final(scanned)@ + carry.path().len() == outstanding@.len() + links@.len(),
    final(scanned)@ <= outstanding@.len() && final(scanned)@ <= links@.len() + 1,
    out is Some ==> (final(scanned)@ == outstanding@.len() || final(scanned)@ == links@.len() + 1),
    out is None ==> final(scanned)@ > 0
        && !matches_at(outstanding@, packet, links@, final(scanned)@ - 1),
    forall |i: int| 0 <= i < final(scanned)@ - 1 ==>
        #[trigger] matches_at(outstanding@, packet, links@, i),
    out matches Some(Cover::Held(path)) ==> outstanding@.len() > links@.len() + 1
        && path@ == outstanding@.skip(1),
    out matches Some(Cover::Reply(path)) ==> outstanding@.len() <= links@.len() + 1 && path == links,
))]
pub(super) fn advance_cover<'a>(
    outstanding: &'a [BatchSeal], packet: VerifiedPacket, links: &'a [BatchSeal],
    #[cfg(verus_keep_ghost)] scanned: &mut Ghost<nat>,
) -> Option<Cover<'a>> {
    #[cfg(verus_keep_ghost)]
    proof! { *scanned = Ghost(0nat); }
    if outstanding.is_empty() { return Some(Cover::Reply(links)); }
    let first = &outstanding[0];
    #[cfg(verus_keep_ghost)]
    proof! { *scanned = Ghost(1nat); }
    let claim = packet.expectation();
    let AppendCommitment::Sealed { plain_root, previous, chain } = claim.commitment() else { return None };
    if first.previous_last.0.checked_add(1) != Some(claim.at().0)
        || first.last.0 != claim.last().0
        || first.plain_root != plain_root || first.previous != previous || first.chain != chain
    {
        return None;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(first.plain_root =~= plain_root);
        assert(first.previous =~= previous);
        assert(first.chain =~= chain);
    }
    let rest = outstanding.split_at(1).1;
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= rest.len(), i <= links.len(),
            scanned@ == i + 1,
            outstanding@.len() == rest@.len() + 1,
            rest@ == outstanding@.skip(1),
            point(outstanding@[0]) == request(packet),
            forall |j: int| 0 <= j < i ==> point(outstanding@[j + 1]) == point(#[trigger] links@[j]),
        decreases rest.len() - i,
    ))]
    while i < rest.len() && i < links.len() {
        #[cfg(verus_keep_ghost)]
        proof! { *scanned = Ghost(scanned@ + 1); }
        if !links[i].reseals(&rest[i]) { return None; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { survivor(outstanding@, packet, links@); }
    Some(if rest.len() > links.len() { Cover::Held(rest) } else { Cover::Reply(links) })
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn covers(path: Seq<BatchSeal>, claims: Seq<BatchSeal>) -> bool {
    &&& claims.len() <= path.len()
    &&& forall |i: int| 0 <= i < claims.len() ==> point(path[i]) == point(#[trigger] claims[i])
}

pub(super) open spec fn merged(old: Seq<BatchSeal>, links: Seq<BatchSeal>, path: Seq<BatchSeal>) -> bool {
    &&& covers(path, links)
    &&& old.len() > 0 ==> covers(path, old.skip(1))
    &&& path.len() == links.len() || path.len() + 1 == old.len()
}

pub(super) proof fn survivor(old: Seq<BatchSeal>, packet: VerifiedPacket, links: Seq<BatchSeal>)
    requires agrees(old, packet, links),
    ensures merged(old, links, if old.len() > links.len() + 1 { old.skip(1) } else { links }),
{
    if old.len() > links.len() + 1 {
        assert forall |i: int| 0 <= i < links.len() implies
            point(old.skip(1)[i]) == point(#[trigger] links[i]) by {
            assert(old.skip(1)[i] == old[i + 1]);
        }
    } else if old.len() > 0 {
        assert forall |i: int| 0 <= i < old.skip(1).len() implies
            point(links[i]) == point(#[trigger] old.skip(1)[i]) by {
            assert(old.skip(1)[i] == old[i + 1]);
        }
    }
}
}

/// The prefix keeps its last reply inline. Its index is the number of
/// earlier replies. On a certified roll, only the new segment contributes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (last < usize::MAX && (!same || (covering <= last
        && last - covering <= source@.len()
        && agrees(source@.skip(last - covering), packet, links@)))),
    final(scanned)@ <= links@.len() + 1,
    !same ==> final(scanned)@ == 0,
    out matches Some(index) ==> index <= last + 1 && (index == last + 1 || index == covering),
    out matches Some(index) ==> (!same ==> index == last + 1),
    out matches Some(index) ==> (same ==> {
        let old = source@.skip(last - covering);
        &&& final(scanned)@ <= old.len()
        &&& (final(scanned)@ == old.len() || final(scanned)@ == links@.len() + 1)
        &&& (index == last + 1) == (old.len() <= links@.len() + 1)
        &&& index == covering ==> last + 1 - covering <= source@.len()
        &&& {
            let path = if index == last + 1 { links@ } else { source@.skip(last + 1 - covering) };
            &&& merged(old, links@, path)
            &&& final(scanned)@ + path.len() == old.len() + links@.len()
        }
    }),
))]
pub(super) fn advance_index(
    source: &[BatchSeal], covering: usize, last: usize, same: bool, packet: VerifiedPacket, links: &[BatchSeal],
    #[cfg(verus_keep_ghost)] scanned: &mut Ghost<nat>,
) -> Option<usize> {
    #[cfg(verus_keep_ghost)]
    proof! { *scanned = Ghost(0nat); }
    let next = last.checked_add(1)?;
    if !same { return Some(next); }
    let spent = last.checked_sub(covering)?;
    if spent > source.len() { return None; }
    let old = source.split_at(spent).1;
    let result = advance_cover(old, packet, links, #[cfg(verus_keep_ghost)] scanned)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        if old@.len() > 0 {
            assert(old@.skip(1) =~= source@.skip(last + 1 - covering));
        }
    }
    Some(match result { Cover::Held(_) => covering, Cover::Reply(_) => next })
}
