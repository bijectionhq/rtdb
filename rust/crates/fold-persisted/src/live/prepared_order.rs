#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Application ordinals stay first. Order metadata stays in the same transaction.
#[cfg_attr(verus_keep_ghost, verus_spec(shifted => ensures
    (shifted is Some) == (event matches Some((transaction, ordinal))
        && transaction == assigned && ordinal as int + application_rows as int <= u64::MAX),
    shifted is Some ==> shifted->Some_0 == (assigned, ((event->Some_0).1 as int + application_rows as int) as u64),
))]
pub(super) fn shift_metadata_position(
    event: Option<(i64, u64)>, assigned: i64, application_rows: u64,
) -> Option<(i64, u64)> {
    let (transaction, ordinal) = event?;
    if transaction != assigned {
        return None;
    }
    Some((transaction, ordinal.checked_add(application_rows)?))
}
