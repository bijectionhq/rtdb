use crate::fence::{FenceClaim, FenceIncarnation, FenceRefusal, FenceRegister, FenceValue};

/// The claims are common to both arms and are judged before either arm's mutations.
pub fn judge_fence_claims(
    predecessor: &FenceRegister,
    incarnation: FenceIncarnation,
    open_enrolled: bool,
    claims: &[FenceClaim],
) -> Result<(), FenceRefusal> {
    for &FenceClaim { fence, value } in claims {
        if !open_enrolled
            || !predecessor.claim_enrollment(fence.namespace, fence.key.lineage.ledger)
                .is_some_and(|tag| tag.lineage == fence.key.lineage)
        {
            return Err(FenceRefusal::FencesUnenrolled { fence });
        }
        if !predecessor.confirms(fence, incarnation) {
            return Err(FenceRefusal::FencesUnconfirmed { fence });
        }
        let current = predecessor.get(fence);
        if !current.is_some_and(|state| state.value == FenceValue::At(value)) {
            return Err(FenceRefusal::Fenced { fence, current });
        }
    }
    Ok(())
}
