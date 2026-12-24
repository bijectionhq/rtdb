//! Whether what a push tells of its quorum can be of one. Verus area `read_selection`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An epoch and a digest of zeros are what unset fields read as, and a frame that no keeper acknowledged has no quorum.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (writer_epoch > 0 && quorum_acks > 0 && frame_digest@ != [0u8; 32usize]@),
))]
pub(super) fn is_well_formed(writer_epoch: u64, quorum_acks: u16, frame_digest: [u8; 32]) -> bool {
    let empty = [0u8; 32];
    let unset = frame_digest == empty;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(empty@ =~= [0u8; 32usize]@);
        if unset { assert(frame_digest@ =~= empty@); }
    }
    writer_epoch > 0 && quorum_acks > 0 && !unset
}
