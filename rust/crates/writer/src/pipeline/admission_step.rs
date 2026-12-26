//! Initial writer admission and the refusal owed for a quarantined database.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fresh() -> (u64, bool) { (0, false) }

pub open spec fn blocked<T>(quarantined: bool, database: T) -> Option<T> {
    if quarantined { Some(database) } else { None }
}

pub open spec fn subject(database: Seq<char>) -> Seq<char> { "Database "@ + database }

pub open spec fn message(database: Seq<char>) -> Seq<char> {
    subject(database) + " is quarantined after a writer equivocation"@
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(crate) fn initial_retirement() -> u64 {
    0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == false,
))]
pub(crate) fn initial_quarantine() -> bool {
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh(),
))]
pub(crate) fn initial_state() -> (u64, bool) {
    (initial_retirement(), initial_quarantine())
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !quarantined,
))]
pub(crate) fn clear(quarantined: bool) -> bool {
    !quarantined
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == blocked(quarantined, database),
))]
pub(crate) fn refused_database<T>(quarantined: bool, database: T) -> Option<T> {
    if clear(quarantined) { None } else { Some(database) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == subject(database@),
))]
pub(crate) fn database_label(database: &str) -> String {
    let prefix = "Database ";
    let mut label = String::new();
    label.push_str(prefix);
    #[cfg(verus_keep_ghost)]
    proof! { assert(label@ =~= prefix@); }
    label.push_str(database);
    label
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == " is quarantined after a writer equivocation"@,
))]
pub(crate) fn quarantine_reason() -> &'static str {
    " is quarantined after a writer equivocation"
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == message(database@),
))]
pub(crate) fn quarantine_message(database: &str) -> String {
    let mut label = database_label(database);
    label.push_str(quarantine_reason());
    label
}
