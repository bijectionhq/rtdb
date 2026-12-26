//! Which field walk to perform, and what the decoded request retains.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (name@ == expected@),
))]
fn same_name(name: &str, expected: &str) -> bool {
    name == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (message@ == ".rtdb.data.v1.ReadRequest"@ || message@ == ".rtdb.data.v1.SealedReadRequest"@),
))]
fn read_message(message: &str) -> bool {
    same_name(message, ".rtdb.data.v1.ReadRequest") || same_name(message, ".rtdb.data.v1.SealedReadRequest")
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (field@ == "queries"@),
))]
fn queries_field(field: &str) -> bool {
    same_name(field, "queries")
}

/// Bound the list of queries on both read messages and no other field.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (
            (message@ == ".rtdb.data.v1.ReadRequest"@ || message@ == ".rtdb.data.v1.SealedReadRequest"@)
            && field@ == "queries"@
        ),
        out is Some ==> out == Some(maximum),
))]
pub(super) fn query_limit(message: &str, field: &str, maximum: usize) -> Option<usize> {
    if read_message(message) && queries_field(field) { Some(maximum) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held + more <= usize::MAX),
))]
fn charge_fits(held: usize, more: usize) -> bool {
    more <= usize::MAX - held
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (held + more <= usize::MAX),
        out matches Some(total) ==> total == held + more,
))]
fn exact_charge(held: usize, more: usize) -> Option<usize> {
    if charge_fits(held, more) { Some(held + more) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if held + more <= usize::MAX { held + more } else { usize::MAX as int },
))]
fn capped_charge(held: usize, more: usize) -> usize {
    match exact_charge(held, more) {
        Some(total) => total,
        None => usize::MAX,
    }
}

/// Prost fields can point into the retained frame even after the descriptor walk is finished.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        frame + message + overhead <= usize::MAX ==> out == frame + message + overhead,
        frame + message + overhead > usize::MAX ==> out == usize::MAX,
))]
fn retained_bytes(frame: usize, message: usize, overhead: usize) -> usize {
    capped_charge(frame, capped_charge(message, overhead))
}

/// Charge the retained frame alongside the decoded message, its allocation overhead and the field walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        walked + frame + message + overhead <= usize::MAX ==> out == walked + frame + message + overhead,
        walked + frame + message + overhead > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn request_memory(walked: usize, frame: usize, message: usize, overhead: usize) -> usize {
    capped_charge(walked, retained_bytes(frame, message, overhead))
}

/// Where a message is read determines when its evidence is admitted and what an unread field means.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Check {
    Request,
    Refusal,
    Reply,
}

/// A status relay reads the shape of a refusal. Its eventual reader admits the evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> mode is Reply,
))]
pub(super) fn admit_evidence(mode: Check) -> bool {
    match mode {
        Check::Reply => true,
        Check::Request | Check::Refusal => false,
    }
}

/// Only a rejected request is known to have been stopped before execution.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (mode is Reply || mode is Refusal),
))]
pub(super) fn unread_effect_unknown(mode: Check) -> bool {
    match mode {
        Check::Request => false,
        Check::Reply | Check::Refusal => true,
    }
}
