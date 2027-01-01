//! Predecessor cuts, publication admission and counter evidence for typed judgments.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: predecessor_step = RTDB.Transaction.Predecessor.readThrough
pub closed spec fn read_through_spec(validation: bool, position: u64, rows: Option<u64>, globals: u64) -> bool {
    rows == (if validation { None } else { Some(globals) })
        && (if position == 0 { globals == 0 } else { globals + 1 == position })
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.incarnationAdmitted
pub closed spec fn incarnation_admitted_spec(comparison: Option<(bool, bool)>) -> bool {
    match comparison {
        None => true,
        Some((database, marker)) => database && marker,
    }
}

// lean-link: predecessor_step = RTDB.Transaction.Predecessor.censusTime
pub open spec fn census_time_spec(grant: Option<i64>, clock: i64, floor: i64) -> i64 {
    match grant {
        Some(time) => time,
        None => if floor > clock { floor } else { clock },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (manifest && !settlement),
))]
pub(crate) fn missing_settlement(manifest: bool, settlement: bool) -> bool {
    manifest && !settlement
}

/// Whether the staged-publication directory is another one than the settlement was prepared on. `stands` compares the two,
/// where the submission has a settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stands == Some(false),
))]
pub(crate) fn directory_moved(stands: Option<bool>) -> bool {
    match stands {
        Some(stands) => !stands,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(incarnation && !publication),
))]
pub(crate) fn invalid_counter_context(publication: bool, incarnation: bool) -> bool {
    publication || !incarnation
}

/// Only validation omits the row cut. Globals always stop immediately before the proposed position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures read_through_spec(validation, position, out.0, out.1),
))]
pub(crate) fn read_through(validation: bool, position: u64) -> (Option<u64>, u64) {
    let prior = if position == 0 { 0 } else { position - 1 };
    (if validation { None } else { Some(prior) }, prior)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == census_time_spec(grant, at, floor),
))]
pub(crate) fn census_time(grant: Option<i64>, at: i64, floor: i64) -> i64 {
    match grant {
        Some(time) => time,
        None => if at < floor { floor } else { at },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> epoch > 0,
))]
pub(crate) fn valid_epoch(epoch: u64) -> bool {
    epoch != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rows > 0,
))]
pub(crate) fn record_debt(rows: usize) -> bool {
    rows != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> adds > 0,
))]
pub(crate) fn needs_actor(adds: usize) -> bool {
    adds != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !settlement,
))]
pub(crate) fn answer_validation(settlement: bool) -> bool {
    !settlement
}

/// An unbound request has no incarnation premise. A bound request must match both fields.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> incarnation_admitted_spec(comparison),
))]
pub(crate) fn incarnation_admitted(comparison: Option<(bool, bool)>) -> bool {
    match comparison {
        None => true,
        Some((same_database, same_marker)) => same_database && same_marker,
    }
}

#[cfg(test)]
mod tests {
    use super::read_through;

    #[test]
    fn only_validation_omits_the_row_cut_and_globals_always_use_the_predecessor() {
        for (position, prior) in [(0, 0), (1, 0), (17, 16), (u64::MAX, u64::MAX - 1)] {
            assert_eq!(read_through(false, position), (Some(prior), prior));
            assert_eq!(read_through(true, position), (None, prior));
        }
    }
}
