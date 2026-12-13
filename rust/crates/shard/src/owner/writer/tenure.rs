use std::borrow::Cow;

use rtdb_tx::transact::{FenceEnrollment, FenceGate, GuardedWrite};
use rtdb_value::error::Result;

use crate::{FenceGrant, ShardGrant};

use super::ShardWriter;

impl ShardWriter {
    /// Bind the owner fold at the ordered predecessor. A custody claim never reads the cell register.
    pub(super) fn bind_tenure_fences<'a>(
        &self, request: &'a GuardedWrite, grant: ShardGrant,
    ) -> Result<Cow<'a, GuardedWrite>> {
        let Some(premises) = request.fence_premises().filter(|premises| !premises.is_empty()) else {
            return Ok(Cow::Borrowed(request));
        };
        let enrollment = if !premises.claims.is_empty() && grant.fence_enrollment == FenceGrant::Unavailable {
            FenceEnrollment::Unavailable
        } else if grant.fence_enrollment.folded_before(self.globals_through, grant.version) {
            FenceEnrollment::Enrolled
        } else {
            FenceEnrollment::Unenrolled
        };
        let predecessor = self.pipeline.meta();
        Ok(Cow::Owned(request.clone().with_fence_gate(FenceGate {
            incarnation: predecessor.fence_incarnation(),
            enrollment,
        })?))
    }
}
