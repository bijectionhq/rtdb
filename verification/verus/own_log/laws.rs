//! The probe log over its whole life, by the heads that the register takes.

use crate::own_log::*;
use vstd::prelude::*;

verus! {

/// A keeper takes `len` records at `at` only inside the bounds that the segment's header states.
spec fn takes(base: u64, last_allowed: u64, at: int, len: int) -> bool {
    len > 0 && base <= at && at + len - 1 <= last_allowed
}

/// **No record ever enters the probe log.** Whatever its writer sends, no keeper of a segment that the register took for it
/// takes a record, and so the segment ends where it began.
fn a_probe_log_takes_no_record(bare: bool, held: Option<bool>, base: u64, last_allowed: u64) -> (out: bool)
    ensures out ==> forall|at: int, len: int| !#[trigger] takes(base, last_allowed, at, len),
{
    admits(OwnLog::Probe, bare, held, Opens::Segment { base, last_allowed })
}

/// **The probe log can always be tried again.** Its birth is taken, and after any head that was taken so is the next empty
/// segment. That one starts at position one again, because the one before took nothing.
fn a_probe_log_can_always_roll() -> (out: (bool, bool))
    ensures out.0, out.1,
{
    let born = admits(OwnLog::Probe, true, None, Opens::Empty);
    let rolled = admits(OwnLog::Probe, true, Some(true), Opens::Segment { base: 1, last_allowed: 0 });
    (born, rolled)
}

/// **Neither log takes over anything.** A write with an annex or an input, an image, an end, and a segment over another
/// database are refused.
fn an_own_log_imports_nothing(log: OwnLog, held: Option<bool>, opens: Opens) -> (out: (bool, bool, bool))
    ensures !out.0, !out.1, !out.2,
{
    (admits(log, false, held, opens), admits(log, true, held, Opens::Other), admits(log, true, Some(false), opens))
}

}
