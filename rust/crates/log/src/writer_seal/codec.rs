//! A kept writer seal ends in exactly one fixed-width Logkeeper batch.
//! The prefix is the complete genesis. Its length is recoverable from the tail.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{BATCH_SEAL_BYTES, BatchSeal};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) type Language = spec_fn(Seq<u8>) -> bool;

pub(super) open spec fn bytes(genesis: Seq<u8>, batch: BatchSeal) -> Seq<u8> {
    genesis + batch.encoded()
}

pub(super) open spec fn prefix(wire: Seq<u8>) -> Seq<u8> {
    wire.take(wire.len() - BATCH_SEAL_BYTES)
}

pub(super) open spec fn sealed(valid: Language, wire: Seq<u8>) -> bool {
    wire.len() > BATCH_SEAL_BYTES && valid(prefix(wire))
}

pub(super) open spec fn parsed<G, F: Fn(&[u8]) -> Option<G>>(parse: F, input: Seq<u8>, g: G) -> bool {
    exists|p: &[u8]| p@ == input && #[trigger] parse.ensures((p,), Some(g))
}

pub(super) open spec fn prefix_free(valid: Language) -> bool {
    forall|a: Seq<u8>, b: Seq<u8>| 0 < a.len() < b.len() && #[trigger] valid(a)
        && #[trigger] valid(b) ==> b.take(a.len() as int) != a
}

// Every full-width byte vector parses as a batch, before checking its
// signature. Thus adding the suffix preserves and reflects prefix freedom.
pub(super) proof fn prefix_iff(valid: Language)
    ensures prefix_free(valid) == prefix_free(|wire| sealed(valid, wire)),
{
    if prefix_free(valid) {
        assert forall|a: Seq<u8>, b: Seq<u8>| 0 < a.len() < b.len() && #[trigger] sealed(valid, a)
            && #[trigger] sealed(valid, b) implies b.take(a.len() as int) != a by {
            if b.take(a.len() as int) == a {
                assert(prefix(b).take(prefix(a).len() as int) =~= prefix(a));
            }
        }
    }
    let frames = |wire: Seq<u8>| sealed(valid, wire);
    if prefix_free(frames) {
        assert forall|a: Seq<u8>, b: Seq<u8>| 0 < a.len() < b.len() && #[trigger] valid(a)
            && #[trigger] valid(b) implies b.take(a.len() as int) != a by {
            if b.take(a.len() as int) == a {
                let longer = b + Seq::new(BATCH_SEAL_BYTES as nat, |_: int| 0u8);
                let shorter = longer.take(a.len() + BATCH_SEAL_BYTES);
                assert(prefix(longer) =~= b);
                assert(prefix(shorter) =~= a);
                assert(frames(shorter) && frames(longer));
            }
        }
    }
}

pub(super) proof fn cuts(valid: Language, wire: Seq<u8>, n: int, tail: Seq<u8>)
    requires prefix_free(valid), sealed(valid, wire), 0 <= n < wire.len(), tail.len() > 0,
    ensures !sealed(valid, wire.take(n)), !sealed(valid, wire + tail),
{
    prefix_iff(valid);
    let frames = |x: Seq<u8>| sealed(valid, x);
    assert(frames(wire));
    assert((wire + tail).take(wire.len() as int) =~= wire);
    if frames(wire.take(n)) { assert(false); }
    if frames(wire + tail) { assert(false); }
}

pub(super) proof fn unique(g: Seq<u8>, h: Seq<u8>, a: BatchSeal, b: BatchSeal)
    requires bytes(g, a) == bytes(h, b),
    ensures g == h, a == b,
{
    assert(a.encoded().len() == b.encoded().len());
    assert(bytes(g, a).len() == g.len() + a.encoded().len());
    assert(bytes(h, b).len() == h.len() + b.encoded().len());
    assert(g.len() == h.len());
    assert(bytes(g, a).take(g.len() as int) =~= g);
    assert(bytes(h, b).take(h.len() as int) =~= h);
    assert(bytes(g, a).skip(g.len() as int) =~= a.encoded());
    assert(bytes(h, b).skip(h.len() as int) =~= b.encoded());
    a.same_encoding(&b);
}
}

/// Reuse the genesis allocation and refuse a record that cannot fit a Rust byte vector.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.is_some() == (0 < genesis@.len() && genesis@.len() + BATCH_SEAL_BYTES <= isize::MAX),
    out matches Some(wire) ==> wire@ == bytes(genesis@, *batch)
        && wire@.len() == genesis@.len() + BATCH_SEAL_BYTES,
))]
pub(super) fn finish(mut genesis: Vec<u8>, batch: &BatchSeal) -> Option<Vec<u8>> {
    let len = genesis.len().checked_add(BATCH_SEAL_BYTES)?;
    if genesis.is_empty() || len > isize::MAX as usize {
        return None;
    }
    #[cfg(verus_keep_ghost)]
    let original = verus_exec_expr! { Ghost(genesis@) };
    batch.put(&mut genesis);
    #[cfg(verus_keep_ghost)]
    proof! { assert(genesis@ =~= bytes(original@, *batch)); }
    Some(genesis)
}

/// The parser receives precisely the bytes before the fixed-width seal.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out =>
    with valid: Ghost<Language>
    requires
        forall|p: &[u8]| #[trigger] parse.requires((p,)),
        forall|p: &[u8], r: Option<G>| #[trigger] parse.ensures((p,), r) ==> r.is_some() == valid@(p@),
    ensures
        out.is_some() == sealed(valid@, wire@),
        out matches Some((g, b)) ==> {
            &&& bytes(prefix(wire@), b) == wire@
            &&& parsed(parse, prefix(wire@), g)
        },
))]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires
        forall|p: &[u8]| #[trigger] parse.requires((p,)),
        forall|p: &[u8], r: Option<G>| #[trigger] parse.ensures((p,), r) ==> r.is_some() == valid@(p@),
    ensures
        out.is_some() == sealed(valid@, wire@),
        out matches Some((g, b)) ==> {
            &&& bytes(prefix(wire@), b) == wire@
            &&& parsed(parse, prefix(wire@), g)
        },
))]
pub(super) fn decode<G, F: Fn(&[u8]) -> Option<G>>(
    wire: &[u8], parse: F, #[cfg(all(verus_keep_ghost, not(feature = "verus")))] valid: Ghost<Language>,
) -> Option<(G, BatchSeal)> {
    if wire.len() <= BATCH_SEAL_BYTES { return None; }
    let (genesis, batch) = wire.split_at(wire.len() - BATCH_SEAL_BYTES);
    let g = parse(genesis)?;
    let b = BatchSeal::decode(batch)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(genesis@ =~= prefix(wire@));
        assert(parse.ensures((genesis,), Some(g)));
        assert(exists|p: &[u8]| p@ == prefix(wire@) && #[trigger] parse.ensures((p,), Some(g)));
        assert(parsed(parse, prefix(wire@), g));
        assert(bytes(prefix(wire@), b) =~= wire@);
    }
    Some((g, b))
}

// Compose both production routines. The variable-width dependency supplies
// its exact acceptance language and recovers the submitted genesis object.
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
pub(super) fn round_trip<G, F: Fn(&[u8]) -> Option<G>>(
    genesis: Vec<u8>, batch: BatchSeal, parse: F, Ghost(valid): Ghost<Language>, Ghost(value): Ghost<G>,
) -> (out: Option<(G, BatchSeal)>)
    requires
        0 < genesis@.len(),
        genesis@.len() + BATCH_SEAL_BYTES <= isize::MAX,
        valid(genesis@),
        forall|p: &[u8]| #[trigger] parse.requires((p,)),
        forall|p: &[u8], r: Option<G>| #[trigger] parse.ensures((p,), r) ==> {
            &&& r.is_some() == valid(p@)
            &&& p@ == genesis@ ==> r == Some(value)
        },
    ensures out == Some((value, batch)),
{
    let ghost source = genesis@;
    let wire = finish(genesis, &batch)?;
    proof {
        assert(prefix(wire@) =~= source);
        assert(sealed(valid, wire@));
    }
    let (g, b) = decode(wire.as_slice(), parse, Ghost(valid))?;
    proof {
        unique(source, prefix(wire@), batch, b);
        assert(parsed(parse, source, g));
        let p = choose|p: &[u8]| p@ == source && #[trigger] parse.ensures((p,), Some(g));
        assert(Some(g) == Some(value));
    }
    Some((g, b))
}
}
