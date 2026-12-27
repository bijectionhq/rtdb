//! What an order needs before its receipt, and what the attempts under one receipt say of it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An outsider can claim a suspension or drop only under a plan naming the requested database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> planned == Some(requested)))]
pub(super) fn plan_database_step(planned: Option<u128>, requested: u128) -> bool {
    match planned {
        Some(database) => database == requested,
        None => false,
    }
}

/// The issue time up to which receipts may be gone. A pool without a watermark deleted none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        watermark matches Some(at) ==> out == at,
        watermark is None ==> out == i64::MIN,
))]
pub(super) fn expired_through(watermark: Option<i64>) -> i64 {
    match watermark {
        Some(at) => at,
        None => i64::MIN,
    }
}

/// Whether a refusal must say that an earlier attempt may have taken effect. `on_its_way` says that the database is moving or
/// resuming, and `moved` that it is served elsewhere by now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !created_fresh && (on_its_way || moved),
))]
pub(super) fn prior_use_unknown(created_fresh: bool, on_its_way: bool, moved: bool) -> bool {
    !created_fresh && (on_its_way || moved)
}

/// Whether the refusal of a restore stands as it was given: the restore may have taken effect, or it was given up already.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> not_applied && !given_up,
))]
pub(super) fn refusal_stands(not_applied: bool, given_up: bool) -> bool {
    !not_applied || given_up
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (child && parent),
))]
pub(super) fn fork_answer(child: bool, parent: bool) -> bool {
    child && parent
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (owned && local),
))]
pub(super) fn founder_reserved(owned: bool, local: bool) -> bool {
    owned && local
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (fresh && !moving),
))]
pub(super) fn remove_unfinished(fresh: bool, moving: bool) -> bool {
    fresh && !moving
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 <==> (fresh && !continued),
        out.1 <==> (held && fresh && !continued),
))]
pub(super) fn birth_attempt(held: bool, fresh: bool, continued: bool) -> (bool, bool) {
    let first = fresh && !continued;
    (first, held && first)
}

#[cfg(test)]
mod tests {
    #[test]
    fn absent_and_foreign_plans_do_not_identify_an_outsider_order() {
        assert!(!super::plan_database_step(None, 0));
        assert!(!super::plan_database_step(Some(1 << 100), 0));
        assert!(super::plan_database_step(Some(7), 7));
    }
}
