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
fn a_probe_log_takes_no_record(gone: bool, bare: bool, held: Option<bool>, base: u64, last_allowed: u64) -> (out: bool)
    ensures out ==> forall|at: int, len: int| !#[trigger] takes(base, last_allowed, at, len),
{
    admits(OwnLog::Probe, gone, bare, held, Opens::Segment { base, last_allowed })
}

/// **The probe log can always be tried again.** Its birth is taken, and after any head that was taken so is the next empty
/// segment. That one starts at position one again, because the one before took nothing.
fn a_probe_log_can_always_roll() -> (out: (bool, bool))
    ensures out.0, out.1,
{
    let born = admits(OwnLog::Probe, false, true, None, Opens::Empty);
    let rolled = admits(OwnLog::Probe, false, true, Some(true), Opens::Segment { base: 1, last_allowed: 0 });
    (born, rolled)
}

/// **Neither log takes over anything.** A write with an annex or an input, an image, another end than a plain terminal one, and
/// a head over another database are refused.
fn an_own_log_imports_nothing(log: OwnLog, gone: bool, held: Option<bool>, opens: Opens) -> (out: (bool, bool, bool))
    ensures !out.0, !out.1, !out.2,
{
    (admits(log, gone, false, held, opens), admits(log, gone, true, held, Opens::Other), admits(log, gone, true, Some(false), opens))
}

/// **A running node's log never ends.** Neither does one that was never born.
fn only_an_ended_node_s_log_ends(log: OwnLog, gone: bool, bare: bool, held: Option<bool>) -> (out: bool)
    ensures out ==> gone && held is Some,
{
    admits(log, gone, bare, held, Opens::End)
}

/// **No log of an ended node is born.** So a log that is ended or was made impossible stays so.
fn an_ended_node_bears_no_log(log: OwnLog, bare: bool, held: Option<bool>) -> (out: bool)
    ensures !out,
{
    admits(log, true, bare, held, Opens::Empty)
}

/// While a node runs, no list of ended nodes ends one of its two logs.
fn a_running_node_ends_no_log_of_its_own(served: bool, probe: bool, ended: Option<OwnLog>, bare: bool, held: Option<bool>) -> (ends: bool)
    requires served || probe,
    ensures !ends,
{
    let next = Opens::End;
    match whose(here(served, probe), ended) {
        Some((log, gone)) => admits(log, gone, bare, held, next),
        None => false,
    }
}

}
