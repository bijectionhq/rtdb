//! The stored form of the basis beside a root object's reference bytes: one tag, then the checkpoint that it names, in
//! Logkeeper's form.
//!
//! The end of a lost database is a fact of its head, and no root object states it. The root that survives a loss keeps the
//! basis it was stored on.

use rtdb_log::RootBasis;
use rtdb_log::physical::Checkpoint;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis_codec_step;
use basis_codec_step::{Stated, stated_by, tag_of};

/// The bytes of `basis`, or `None` for one that no root object may state.
pub(super) fn bytes(basis: &RootBasis) -> Option<Vec<u8>> {
    let (stated, checkpoint) = match basis {
        RootBasis::Empty => (Stated::Empty, None),
        RootBasis::Checkpoint(checkpoint) => (Stated::Checkpoint, Some(checkpoint)),
        RootBasis::Fork { parent } => (Stated::Fork, Some(parent)),
        RootBasis::Lost { .. } => return None,
    };
    let mut out = vec![tag_of(stated)];
    if let Some(checkpoint) = checkpoint { checkpoint.put_checkpoint(&mut out); }
    Some(out)
}

/// The basis that is exactly `bytes`.
pub(super) fn read(bytes: &[u8]) -> Option<RootBasis> {
    let (tag, rest) = bytes.split_first()?;
    Some(match stated_by(*tag, rest.len())? {
        Stated::Empty => RootBasis::Empty,
        Stated::Checkpoint => RootBasis::Checkpoint(Box::new(Checkpoint::decode(rest)?)),
        Stated::Fork => RootBasis::Fork { parent: Box::new(Checkpoint::decode(rest)?) },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_basis_with_more_bytes_or_another_tag_is_refused() {
        assert_eq!(read(&bytes(&RootBasis::Empty).unwrap()), Some(RootBasis::Empty));
        for refused in [&[][..], &[0, 0], &[1], &[2], &[3]] { assert_eq!(read(refused), None); }
    }
}
