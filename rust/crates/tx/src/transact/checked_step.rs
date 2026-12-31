//! Receipt timing, internal fault routing and disclosure of missing evidence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn before_floor(committed: i64, floor: i64) -> bool { committed < floor }

pub open spec fn disclosed<T>(named: bool, table: T) -> Option<T> {
    if named { Some(table) } else { None }
}

pub open spec fn subject(name: Option<&str>) -> Seq<char> {
    match name { Some(text) => text@, None => "a table"@ }
}

pub open spec fn fault(detail: Seq<char>) -> Seq<char> {
    detail + ", which is a fault of the server and not of the request"@
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> before_floor(committed, floor),
))]
pub(crate) fn early(committed: i64, floor: i64) -> bool {
    committed < floor
}

/// Whether a proof made before the append answers for the record that the log holds: over the same head, at the same place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_head && recorded == position),
))]
pub(crate) fn proof_stands(same_head: bool, recorded: u64, position: u64) -> bool {
    same_head && recorded == position
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if internal { None } else { Some(cause) },
))]
pub(crate) fn preserved_cause<T>(internal: bool, cause: T) -> Option<T> {
    if internal { None } else { Some(cause) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(named, table),
))]
pub(crate) fn visible_table<T>(named: bool, table: T) -> Option<T> {
    if named { Some(table) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == subject(name),
))]
pub(crate) fn evidence_subject<'a>(name: Option<&'a str>) -> &'a str {
    match name {
        Some(text) => text,
        None => "a table",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == fault(detail@),
))]
pub(crate) fn server_fault(mut detail: String) -> String {
    detail.push_str(", which is a fault of the server and not of the request");
    detail
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == fault("Nothing was written. The writer could not append its own decision"@),
))]
pub(crate) fn writer_message() -> String {
    let prefix = "Nothing was written. The writer could not append its own decision";
    let mut detail = String::new();
    detail.push_str(prefix);
    #[cfg(verus_keep_ghost)]
    proof! { assert(detail@ =~= prefix@); }
    server_fault(detail)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == fault("Nothing was written. The stored rows of "@ + table@ + " contradict each other"@)
        + ". Sending the request again does not help"@,
))]
pub(crate) fn contradiction_message(table: &str) -> String {
    let prefix = "Nothing was written. The stored rows of ";
    let mut detail = String::new();
    detail.push_str(prefix);
    #[cfg(verus_keep_ghost)]
    proof! { assert(detail@ =~= prefix@); }
    detail.push_str(table);
    detail.push_str(" contradict each other");
    let mut message = server_fault(detail);
    message.push_str(". Sending the request again does not help");
    message
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == fault("Nothing was written. The writer did not read the "@ + piece@ + " of "@
        + subject(name) + " that this decision needs"@),
))]
pub(crate) fn evidence_message(piece: &str, name: Option<&str>) -> String {
    let prefix = "Nothing was written. The writer did not read the ";
    let mut detail = String::new();
    detail.push_str(prefix);
    #[cfg(verus_keep_ghost)]
    proof! { assert(detail@ =~= prefix@); }
    detail.push_str(piece);
    detail.push_str(" of ");
    detail.push_str(evidence_subject(name));
    detail.push_str(" that this decision needs");
    server_fault(detail)
}
