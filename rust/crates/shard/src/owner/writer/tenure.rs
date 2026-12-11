use std::borrow::Cow;

use rtdb_tx::transact::{FenceGate, GuardedWrite};
use rtdb_value::error::{Anomaly, Result};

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
        if !premises.claims.is_empty() && grant.fence_enrollment == FenceGrant::Unavailable {
            return Err(Anomaly::from_code(rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE,
                "The cell fence registers were unreachable during home enrollment"));
        }
        let enrolled = grant.fence_enrollment.folded_before(self.globals_through, grant.version);
        let predecessor = self.pipeline.meta();
        Ok(Cow::Owned(request.clone().with_fence_gate(FenceGate {
            incarnation: predecessor.fence_incarnation(),
            enrolled,
            pending: None,
        })?))
    }
}
