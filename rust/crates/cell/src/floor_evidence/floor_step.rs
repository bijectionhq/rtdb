//! Which evidence shows that a log without a restorable floor began empty.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn empty_image(through: u64, empty_basis: bool) -> bool { through == 0 && empty_basis }
}

/// Whether a root is of a log that never held a record and inherited none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == empty_image(through, empty_basis)))]
pub(crate) fn is_empty_image(through: u64, empty_basis: bool) -> bool {
    through == 0 && empty_basis
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BirthEvidence<P> {
    Fork(P),
    Genesis(Option<P>),
    Unavailable,
    InspectImage,
}

/// Only an unstated birth needs an image read. A stated fork requires its packet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match forked {
        None => out == BirthEvidence::<P>::InspectImage,
        Some(false) => out == BirthEvidence::Genesis(packet),
        Some(true) => match packet {
            Some(proof) => out == BirthEvidence::Fork(proof),
            None => out == BirthEvidence::<P>::Unavailable,
        },
    },
))]
pub(super) fn birth_evidence_step<P>(forked: Option<bool>, packet: Option<P>) -> BirthEvidence<P> {
    match (forked, packet) {
        (None, _) => BirthEvidence::InspectImage,
        (Some(false), packet) => BirthEvidence::Genesis(packet),
        (Some(true), Some(proof)) => BirthEvidence::Fork(proof),
        (Some(true), None) => BirthEvidence::Unavailable,
    }
}

#[cfg(test)]
mod tests {
    use super::{BirthEvidence::*, birth_evidence_step};

    #[test]
    fn missing_fork_evidence_cannot_be_replaced_by_an_empty_image() {
        assert!(matches!(birth_evidence_step(Some(true), None::<u8>), Unavailable));
        assert!(matches!(birth_evidence_step(Some(true), Some(3)), Fork(3)));
        assert!(matches!(birth_evidence_step(Some(false), Some(4)), Genesis(Some(4))));
        assert!(matches!(birth_evidence_step(None, None::<u8>), InspectImage));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> !same_database || first != birth,
))]
pub(super) fn birth_matches(same_database: bool, first: u64, birth: u64) -> bool {
    same_database && first == birth
}
