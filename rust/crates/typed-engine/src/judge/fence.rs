use rtdb_typed_model::fence::{FenceClaim, FenceIncarnation, FenceRefusal, FenceRegister, FenceValue};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod claims;

use claims::{Observed, Refused, first_refused};

/// The claims are common to both arms and are judged before either arm's mutations.
#[allow(clippy::indexing_slicing, reason = "`first_refused` names one of the observed claims, and each claim is observed once.")]
pub fn judge_fence_claims(
    predecessor: &FenceRegister,
    incarnation: FenceIncarnation,
    open_enrolled: bool,
    claims: &[FenceClaim],
) -> Result<(), FenceRefusal> {
    let observed: Vec<_> = claims.iter().map(|&FenceClaim { fence, value }| Observed {
        enrolled: fence.key.lineage.permits_claim(
            open_enrolled,
            predecessor.claim_enrollment(fence.namespace, fence.key.lineage.ledger).map(|tag| tag.lineage),
        ),
        confirmed: predecessor.confirms(fence, incarnation),
        current: predecessor.get(fence).and_then(|state| match state.value {
            FenceValue::At(current) => Some(current.get()),
            FenceValue::Sealed => None,
        }),
        claimed: value.get(),
    }).collect();
    let Some((at, why)) = first_refused(&observed) else { return Ok(()); };
    let fence = claims[at].fence;
    Err(match why {
        Refused::Unenrolled => FenceRefusal::FencesUnenrolled { fence },
        Refused::Unconfirmed => FenceRefusal::FencesUnconfirmed { fence },
        Refused::Fenced => FenceRefusal::Fenced { fence, current: predecessor.get(fence) },
    })
}
