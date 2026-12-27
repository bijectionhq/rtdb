//! The stored form of the basis beside a root object's reference bytes: one tag, then the checkpoint that it names, in
//! Logkeeper's form.
//!
//! The end of a lost database is a fact of its head, and no root object states it. The root that survives a loss keeps the
//! basis it was stored on.

use rtdb_log::RootBasis;
use rtdb_log::physical::Checkpoint;

const EMPTY: u8 = 0;
const CHECKPOINT: u8 = 1;
const FORK: u8 = 2;

/// The bytes of `basis`, or `None` for one that no root object may state.
pub(super) fn bytes(basis: &RootBasis) -> Option<Vec<u8>> {
    let (tag, checkpoint) = match basis {
        RootBasis::Empty => (EMPTY, None),
        RootBasis::Checkpoint(checkpoint) => (CHECKPOINT, Some(checkpoint)),
        RootBasis::Fork { parent } => (FORK, Some(parent)),
        RootBasis::Lost { .. } => return None,
    };
    let mut out = vec![tag];
    if let Some(checkpoint) = checkpoint { checkpoint.put_checkpoint(&mut out); }
    Some(out)
}

/// The basis that is exactly `bytes`.
pub(super) fn read(bytes: &[u8]) -> Option<RootBasis> {
    let (tag, rest) = bytes.split_first()?;
    match *tag {
        EMPTY => rest.is_empty().then_some(RootBasis::Empty),
        CHECKPOINT => Some(RootBasis::Checkpoint(Box::new(Checkpoint::decode(rest)?))),
        FORK => Some(RootBasis::Fork { parent: Box::new(Checkpoint::decode(rest)?) }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_basis_with_more_bytes_or_another_tag_is_refused() {
        assert_eq!(read(&bytes(&RootBasis::Empty).unwrap()), Some(RootBasis::Empty));
        for refused in [&[][..], &[EMPTY, 0], &[CHECKPOINT], &[FORK], &[3]] { assert_eq!(read(refused), None); }
    }
}
