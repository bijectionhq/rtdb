//! The fence premises that travel with a canonical ordered write.

use rtdb_fold_persisted::history::DbHead;
use rtdb_typed::{
    fence::{FenceClaim, FenceIncarnation, FenceRefusal},
    judge::judge_fence_claims,
    submit::Refusal,
};

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FencePremises {
    pub claims: Vec<FenceClaim>,
    pub expected_incarnation: Option<FenceIncarnation>,
}

impl FencePremises {
    pub fn is_empty(&self) -> bool {
        self.claims.is_empty() && self.expected_incarnation.is_none()
    }
}

/// The owner's application of the home enrollment gate at the ordered predecessor.
#[derive(Clone, Copy, Debug)]
pub struct FenceGate {
    pub incarnation: FenceIncarnation,
    pub enrolled: bool,
}

impl FenceGate {
    pub(super) fn for_predecessor(head: &DbHead, owner_gate: Option<Self>, placed: bool) -> Self {
        if placed {
            owner_gate.unwrap_or_else(|| Self {
                incarnation: head.fence_incarnation(),
                enrolled: false,
            })
        } else {
            Self {
                incarnation: head.fence_incarnation(),
                enrolled: true,
            }
        }
    }

    pub(super) fn require_incarnation(
        self,
        expected: Option<FenceIncarnation>,
    ) -> Result<(), Refusal> {
        if expected.is_some_and(|expected| self.incarnation != expected) {
            return Err(Refusal::IncarnationChanged);
        }
        Ok(())
    }

    pub(super) fn judge(self, head: &DbHead, claims: &[FenceClaim]) -> Result<(), FenceRefusal> {
        judge_fence_claims(head.fence_floors(), self.incarnation, self.enrolled, claims)
    }
}
