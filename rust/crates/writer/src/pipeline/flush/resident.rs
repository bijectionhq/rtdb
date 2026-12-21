#![allow(unexpected_cfgs)]

//! The checkpoint chain links the full frame digests in increasing
//! physical order. A partial trailing digest invalidates the interval.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) type Step<C> = spec_fn(C, Seq<u8>) -> C;

pub(super) open spec fn frames(bytes: Seq<u8>, count: nat) -> Seq<Seq<u8>> {
    Seq::new(count, |i: int| bytes.subrange(i * 32, (i + 1) * 32))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    with Ghost(step): Ghost<Step<C>>
    requires
        forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
        forall |c: C, d: [u8; 32], next: C| #[trigger] link.ensures((c, d), next)
            ==> next == step(c, d@),
    ensures
        out == if bytes@.len() % 32 == 0 {
            Some(frames(bytes@, bytes@.len() / 32).fold_left(seed, step))
        } else { None },
))]
pub(super) fn fold<C: Copy, F: Fn(C, [u8; 32]) -> C>(seed: C, bytes: &[u8], link: F) -> Option<C> {
    if bytes.len() % 32 != 0 { return None; }
    let mut at = 0;
    let mut chain = seed;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= bytes@.len(),
            at % 32 == 0,
            bytes@.len() % 32 == 0,
            chain == frames(bytes@, (at / 32) as nat).fold_left(seed, step),
            forall |c: C, d: [u8; 32]| #[trigger] link.requires((c, d)),
            forall |c: C, d: [u8; 32], next: C| #[trigger] link.ensures((c, d), next)
                ==> next == step(c, d@),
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
            assert(next == seen.fold_left(seed, step));
        }
        chain = next;
        at += 32;
    }
    Some(chain)
}
