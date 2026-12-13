//! A typed submission's global operations.

use rtdb_typed::submit::{Mutation, Submit};

/// Whether a typed submission can order a visible global together with placed effects (R114).
/// Erases by unit take the scope-first path and tenure-fence writes keep their R84 path.
pub fn can_commit_global(submit: &Submit) -> bool {
    !submit.erases() && !submit.has_fence_writes() && !submit.explicitly_raises_generation_floor()
        && has_mixed_global(submit)
}

/// Whether either branch names an R114 global.
pub fn has_mixed_global(submit: &Submit) -> bool {
    submit.all_ops().any(|op| matches!(op, Mutation::Define(_) | Mutation::DefineGoverned { .. }
            | Mutation::DefineWithCoverage { .. } | Mutation::DropTable { .. } | Mutation::SetGlobal { .. }))
}
