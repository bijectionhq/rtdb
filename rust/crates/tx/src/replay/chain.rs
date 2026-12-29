#![allow(unexpected_cfgs)]

//! The checkpoint chain links the full frame digests in increasing
//! physical order. A partial trailing digest invalidates the interval.
//! [`FrameChain`] keeps the chain with the position it stands at, and a root
//! takes its digest only for the cut it covers.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub type Step<C> = spec_fn(C, Seq<u8>) -> C;

pub open spec fn links_as<C, F: Fn(C, [u8; 32]) -> C>(link: F, step: Step<C>) -> bool {
    forall |c: C, d: [u8; 32], next: C| #[trigger] link.ensures((c, d), next)
        ==> next == step(c, d@)
}

/// `seed`, the chain at `base`, linked over the frames of `log` through `through`.
#[verifier::opaque]
pub open spec fn linked<C>(seed: C, step: Step<C>, log: spec_fn(int) -> Seq<u8>, base: int, through: int) -> C
    decreases through - base
{
    if through <= base { seed } else { step(linked(seed, step, log, base, through - 1), log(through)) }
}

pub open spec fn frames(bytes: Seq<u8>, count: nat) -> Seq<Seq<u8>> {
    Seq::new(count, |i: int| bytes.subrange(i * 32, (i + 1) * 32))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        exists |step: Step<C>| #[trigger] links_as(link, step),
    ensures forall |step: Step<C>| #[trigger] links_as(link, step) ==>
        out == if bytes@.len() % 32 == 0 {
            Some(frames(bytes@, bytes@.len() / 32).fold_left(seed, step))
        } else { None },
))]
pub(crate) fn fold<C: Copy, F: Fn(C, [u8; 32]) -> C>(seed: C, bytes: &[u8], link: F) -> Option<C> {
    if bytes.len() % 32 != 0 { return None; }
    let mut at = 0;
    let mut chain = seed;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            at % 32 == 0,
            bytes@.len() % 32 == 0,
            forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
            forall |step: Step<C>| #[trigger] links_as(link, step) ==>
                chain == frames(bytes@, (at / 32) as nat).fold_left(seed, step),
        decreases bytes@.len() - at,
    ))]
    while at < bytes.len() {
        let mut digest = [0u8; 32];
        digest.copy_from_slice(&bytes[at..at + 32]);
        let next = link(chain, digest);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(link.ensures((chain, digest), next));
            let n = (at / 32) as nat;
            let seen = frames(bytes@, n + 1);
            assert(seen.drop_last() =~= frames(bytes@, n));
            assert(seen.last() == digest@);
            reveal_with_fuel(Seq::fold_left, 2);
            assert forall |step: Step<C>| #[trigger] links_as(link, step) implies
                next == seen.fold_left(seed, step) by {
                assert(next == step(chain, digest@));
                assert(chain == seen.drop_last().fold_left(seed, step));
            }
        }
        chain = next;
        at += 32;
    }
    Some(chain)
}

/// The log's frame chain at one position: its digest links every frame through `through`.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub struct FrameChain<C> {
    digest: C,
    through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<C> FrameChain<C> {
    pub closed spec fn at(self) -> C { self.digest }

    pub closed spec fn position(self) -> u64 { self.through }

    /// This is the chain of `log`, which stood at `seed` at `base`.
    pub open spec fn of(self, seed: C, step: Step<C>, log: spec_fn(int) -> Seq<u8>, base: int) -> bool {
        base <= self.position() && self.at() == linked(seed, step, log, base, self.position() as int)
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<C: Copy> FrameChain<C> {
    /// The chain a published root names at its cut, or the seed at the position before the log's first frame.
    /// The pair comes from one record: outside this crate only [`super::published_chain`] and [`super::seeded_chain`]
    /// make a chain, so no caller joins the digest of one root to the position of another.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == digest, out.position() == through))]
    pub(crate) fn anchored(digest: C, through: u64) -> Self { Self { digest, through } }

    /// The chain one frame on. Only the frame after this position extends it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        ensures
            out.is_some() == (at == self.position() + 1),
            out matches Some(next) ==> next.position() == at && link.ensures((self.at(), frame), next.at()),
    ))]
    pub fn link<F: Fn(C, [u8; 32]) -> C>(self, at: u64, frame: [u8; 32], link: F) -> Option<Self> {
        if at == 0 || at - 1 != self.through { return None; }
        let digest = link(self.digest, frame);
        Some(Self { digest, through: at })
    }

    /// The chain at `target`, where `bytes` holds the digest of every frame between, in order, and nothing else.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
            exists |step: Step<C>| #[trigger] links_as(link, step),
        ensures
            out.is_some() == (bytes@.len() == (target - self.position()) * 32),
            out matches Some(next) ==> next.position() == target,
            forall |step: Step<C>| #[trigger] links_as(link, step) ==>
                (out matches Some(next) ==> next.at() ==
                    frames(bytes@, (target - self.position()) as nat).fold_left(self.at(), step)),
    ))]
    pub fn extended<F: Fn(C, [u8; 32]) -> C>(self, target: u64, bytes: &[u8], link: F) -> Option<Self> {
        if target < self.through || bytes.len() % 32 != 0 || (bytes.len() / 32) as u64 != target - self.through {
            return None;
        }
        let linked = fold(self.digest, bytes, link);
        #[cfg(verus_keep_ghost)]
        proof! {
            let step = choose |step: Step<C>| #[trigger] links_as(link, step);
            assert(links_as(link, step));
            assert(linked is Some);
        }
        match linked {
            Some(digest) => Some(Self { digest, through: target }),
            None => None,
        }
    }

    /// The chain once the frame at `at` was read. A frame at or below this position is already in the chain, and a
    /// frame past the next one leaves a gap, after which no position is known.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        ensures
            out.is_some() == (at <= self.position() + 1),
            at <= self.position() ==> out == Some(self),
            out matches Some(next) ==> at == self.position() + 1 ==>
                next.position() == at && link.ensures((self.at(), frame), next.at()),
    ))]
    pub(crate) fn read<F: Fn(C, [u8; 32]) -> C>(self, at: u64, frame: [u8; 32], link: F) -> Option<Self> {
        if at <= self.through { return Some(self); }
        let next = self.link(at, frame, link);
        next
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.position()))]
    pub fn through(&self) -> u64 { self.through }

    /// The digest a root covering `through` publishes. A chain at another position supplies none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == if through == self.position() { Some(self.at()) } else { None },
    ))]
    pub fn covering(&self, through: u64) -> Option<C> {
        if through == self.through { Some(self.digest) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl FrameChain<[u8; 32]> {
    /// Whether a root that covers `through` and names `digest` was published over exactly these frames.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (through == self.position() && digest@ == self.at()@),
    ))]
    pub(crate) fn names(&self, through: u64, digest: &[u8; 32]) -> bool {
        if through != self.through { return false; }
        let equal = self.digest == *digest;
        #[cfg(verus_keep_ghost)]
        proof! {
            if equal { assert(digest@ =~= self.at()@); }
        }
        equal
    }
}
