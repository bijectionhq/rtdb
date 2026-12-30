use rtdb_value::error::{Anomaly, InterruptedKind, Kind};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Only an unqualified cancellation can be retold as a statement timeout.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (reason.code.detail is None && reason.kind == Kind::Interrupted(InterruptedKind::Cancelled)),
))]
pub(super) fn is_statement_cancellation(reason: &Anomaly) -> bool {
    reason.is(&Kind::Interrupted(InterruptedKind::Cancelled))
}
