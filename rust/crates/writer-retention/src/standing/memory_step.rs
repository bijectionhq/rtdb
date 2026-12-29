//! Decisions made while the in-memory standing is locked.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Edit {
    AlreadyStated,
    Stale,
    Apply,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: retention_holds = RTDB.Writer.RetentionHolds.alreadyRecorded
pub(super) open spec fn covers_spec(recorded: Option<u64>, requested: u64) -> bool {
    match recorded { Some(bound) => requested <= bound, None => false }
}

}

/// The first revision and the exclusive collection boundary of a new database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 1, out.1 == 0))]
pub(super) fn initial() -> (u64, u64) {
    (1, 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires current < u64::MAX,
    ensures out as int == current as int + 1,
))]
pub(super) fn next_revision(current: u64) -> u64 {
    current + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is AlreadyStated <==> stated,
    out is Stale <==> !stated && current != prior,
    out is Apply <==> !stated && current == prior,
))]
pub(super) fn decide_edit(current: u64, prior: u64, stated: bool) -> Edit {
    if stated { Edit::AlreadyStated } else if current != prior { Edit::Stale } else { Edit::Apply }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers_spec(position, requested),
))]
pub(super) fn floor_stands(position: Option<u64>, requested: u64) -> bool {
    match position { Some(version) => version >= requested, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == covers_spec(Some(collected), before)))]
pub(super) fn collection_stands(collected: u64, before: u64) -> bool {
    collected >= before
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers_spec(frame, requested),
))]
pub(super) fn restore_stands(frame: Option<u64>, requested: u64) -> bool {
    match frame { Some(lsn) => lsn >= requested, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded is Some && recorded->0@ == retry@),
))]
pub(super) fn already_given_up(recorded: Option<&[u8; 32]>, retry: &[u8; 32]) -> bool {
    match recorded {
        Some(key) => {
            let same = key.as_slice() == retry.as_slice();
            #[cfg(verus_keep_ghost)]
            proof! { if same { assert(key@ =~= retry@); } }
            same
        }
        None => false,
    }
}
