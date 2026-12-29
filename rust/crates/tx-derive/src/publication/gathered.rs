//! The rows of a staged publication, gathered again from its parts.
//!
//! A client cuts each list of its batch into the parts it stages. Publish judges the lists that the parts give back. Each row
//! of each part is there once, in the order of the manifest.
//!
//! `verification/verus/gathered_parts` mounts this file and proves that a list cut in order comes back as it was sent.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The parts one after the other.
#[verifier::opaque]
pub open spec fn joined<'a, T>(parts: Seq<&'a [T]>) -> Seq<T>
    decreases parts.len(),
{
    if parts.len() == 0 { Seq::empty() } else { joined(parts.drop_last()) + parts.last()@ }
}

/// What the borrowed rows are.
pub open spec fn rows<'a, T>(borrowed: Seq<&'a T>) -> Seq<T> { Seq::new(borrowed.len(), |i: int| *borrowed[i]) }

}

/// Every row of every part, in the order of the parts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures rows(out@) == joined(parts@),
))]
pub(super) fn gathered<'a, T>(parts: &[&'a [T]]) -> Vec<&'a T> {
    let mut out: Vec<&'a T> = Vec::new();
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { assert(rows(out@) =~= joined(parts@.take(0))) by { reveal(joined); } };
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= parts@.len(),
            rows(out@) == joined(parts@.take(i as int)),
        decreases parts@.len() - i,
    ))]
    while i < parts.len() {
        let part: &'a [T] = parts[i];
        let mut j = 0;
        #[cfg(verus_keep_ghost)]
        proof! { assert(rows(out@) =~= joined(parts@.take(i as int)) + part@.take(0)); };
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i < parts@.len(),
                part == parts@[i as int],
                j <= part@.len(),
                rows(out@) == joined(parts@.take(i as int)) + part@.take(j as int),
            decreases part@.len() - j,
        ))]
        while j < part.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = out@; }
            out.push(&part[j]);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(rows(out@) =~= rows(before).push(part@[j as int]));
                assert(part@.take(j as int + 1) =~= part@.take(j as int).push(part@[j as int]));
                assert(rows(out@) =~= joined(parts@.take(i as int)) + part@.take(j + 1));
            };
            j += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(part@.take(j as int) =~= part@);
            assert(parts@.take(i + 1).drop_last() =~= parts@.take(i as int));
            assert(parts@.take(i + 1).last() == parts@[i as int]);
            assert(joined(parts@.take(i + 1)) == joined(parts@.take(i as int)) + part@) by { reveal(joined); }
        };
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(parts@.take(i as int) =~= parts@); };
    out
}
