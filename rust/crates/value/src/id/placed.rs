//! The address of a placed row: the four bytes of its place, then the first twelve bytes of its address at `Home`.
//!
//! `verification/verus/placed_address` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == place@ + home@.subrange(0, 12),
))]
pub(super) fn at(place: [u8; 4], home: &[u8; 16]) -> [u8; 16] {
    let out = [
        place[0], place[1], place[2], place[3], home[0], home[1], home[2], home[3],
        home[4], home[5], home[6], home[7], home[8], home[9], home[10], home[11],
    ];
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= place@ + home@.subrange(0, 12)); }
    out
}

/// Whether `stated` addresses the row whose address at `Home` is `home`: it carries that row's bytes, and starts with
/// `place` where the caller knows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (stated@.subrange(4, 16) == home@.subrange(0, 12)
        && (place matches Some(known) ==> stated@.subrange(0, 4) == known@)),
))]
pub(super) fn addresses(place: Option<[u8; 4]>, home: &[u8; 16], stated: &[u8; 16]) -> bool {
    let prefix = match place {
        Some(place) => place,
        None => [stated[0], stated[1], stated[2], stated[3]],
    };
    let expected = at(prefix, home);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(expected@.subrange(0, 4) =~= prefix@);
        assert(expected@.subrange(4, 16) =~= home@.subrange(0, 12));
        assert(expected@ =~= expected@.subrange(0, 4) + expected@.subrange(4, 16));
        assert(stated@ =~= stated@.subrange(0, 4) + stated@.subrange(4, 16));
        if place is None { assert(prefix@ =~= stated@.subrange(0, 4)); }
    }
    let same = expected == *stated;
    #[cfg(verus_keep_ghost)]
    proof! {
        if same { assert(expected@ =~= stated@); }
    }
    same
}
