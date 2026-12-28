//! Prefix-free component and field encodings shared by the read and write paths.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: change_posting = RTDB.Core.ChangePosting.ordered
pub open spec fn ordered_spec(bytes: Seq<u8>) -> Seq<u8>
    decreases bytes.len(),
{
    if bytes.len() == 0 {
        seq![0u8, 1u8]
    } else if bytes[0] == 0 {
        seq![0u8, 255u8] + ordered_spec(bytes.drop_first())
    } else {
        seq![bytes[0]] + ordered_spec(bytes.drop_first())
    }
}

proof fn lemma_nonzero_step(bytes: Seq<u8>, start: int, i: int)
    requires
        0 <= start <= i < bytes.len(),
        bytes[i] != 0,
    ensures
        bytes.subrange(start, i) + ordered_spec(bytes.subrange(i, bytes.len() as int))
            == bytes.subrange(start, i + 1) + ordered_spec(bytes.subrange(i + 1, bytes.len() as int)),
{
    let rest = bytes.subrange(i, bytes.len() as int);
    assert(rest[0] == bytes[i]);
    assert(rest.drop_first() =~= bytes.subrange(i + 1, bytes.len() as int));
    reveal_with_fuel(ordered_spec, 2);
    assert(bytes.subrange(start, i) + seq![bytes[i]] =~= bytes.subrange(start, i + 1));
    assert(
        bytes.subrange(start, i) + (seq![bytes[i]] + ordered_spec(bytes.subrange(i + 1, bytes.len() as int)))
            =~= (bytes.subrange(start, i) + seq![bytes[i]]) + ordered_spec(bytes.subrange(i + 1, bytes.len() as int))
    );
}
}

/// A component's ordered form: zero bytes escaped as `00 FF`, ended by `00 01`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == ordered_spec(component@),
))]
#[inline]
pub fn ordered_component(component: &[u8]) -> Vec<u8> {
    let mut ordered = Vec::with_capacity(component.len().saturating_add(2));
    ordered_bytes(component, &mut ordered);
    ordered
}

/// Variable-length bytes in ordered, prefix-free form: zero bytes escaped as `00 FF`, ended by `00 01`.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures final(out)@ == old(out)@ + ordered_spec(bytes@),
))]
#[inline]
pub fn ordered_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    let mut start = 0usize;
    let mut i = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.subrange(0, 0) =~= Seq::<u8>::empty());
        assert(bytes@.subrange(0, bytes@.len() as int) =~= bytes@);
        assert(out@ + Seq::<u8>::empty() =~= out@);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        start <= i <= bytes.len(),
        out@ + bytes@.subrange(start as int, i as int)
            + ordered_spec(bytes@.subrange(i as int, bytes@.len() as int))
            == old(out)@ + ordered_spec(bytes@),
        decreases bytes.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] == 0 {
            #[cfg(verus_keep_ghost)]
            proof! {
                let rest = bytes@.subrange(i as int, bytes@.len() as int);
                assert(rest[0] == 0u8);
                assert(rest.drop_first() =~= bytes@.subrange(i + 1, bytes@.len() as int));
                reveal_with_fuel(ordered_spec, 2);
            }
            if start < i {
                out.extend_from_slice(&bytes[start..i]);
            } else {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(bytes@.subrange(start as int, i as int) =~= Seq::<u8>::empty());
                    assert(out@ + bytes@.subrange(start as int, i as int) =~= out@);
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                let esc = seq![0u8, 0xFFu8];
                assert(
                    (out@ + esc) + ordered_spec(bytes@.subrange(i + 1, bytes@.len() as int))
                        =~= out@ + (esc + ordered_spec(bytes@.subrange(i + 1, bytes@.len() as int)))
                );
            }
            out.extend_from_slice(&[0, 0xFF]);
            i += 1;
            start = i;
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(bytes@.subrange(start as int, i as int) =~= Seq::<u8>::empty());
                assert(out@ + bytes@.subrange(start as int, i as int) =~= out@);
            }
        } else {
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_nonzero_step(bytes@, start as int, i as int);
                assert(
                    (out@ + bytes@.subrange(start as int, i as int))
                        + ordered_spec(bytes@.subrange(i as int, bytes@.len() as int))
                        =~= out@ + (bytes@.subrange(start as int, i as int)
                            + ordered_spec(bytes@.subrange(i as int, bytes@.len() as int)))
                );
                assert(
                    out@ + (bytes@.subrange(start as int, i + 1)
                        + ordered_spec(bytes@.subrange(i + 1, bytes@.len() as int)))
                        =~= (out@ + bytes@.subrange(start as int, i + 1))
                            + ordered_spec(bytes@.subrange(i + 1, bytes@.len() as int))
                );
            }
            i += 1;
        }
    }
    if start < i {
        out.extend_from_slice(&bytes[start..i]);
    } else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@.subrange(start as int, i as int) =~= Seq::<u8>::empty());
            assert(out@ + bytes@.subrange(start as int, i as int) =~= out@);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@.subrange(i as int, bytes@.len() as int) =~= Seq::<u8>::empty());
        reveal_with_fuel(ordered_spec, 2);
        assert(out@ + seq![0u8, 1u8] =~= old(out)@ + ordered_spec(bytes@));
    }
    out.extend_from_slice(&[0, 1]);
}
