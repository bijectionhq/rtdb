//! A node's own log over its whole life, by the heads that the register takes.

use crate::own_log::*;
use vstd::prelude::*;

verus! {

/// **The log takes over nothing.** A write with an annex or an input, an image, another end than a plain terminal one, and
/// a head over another database are refused.
fn an_own_log_imports_nothing(gone: bool, held: Option<bool>, opens: Opens) -> (out: (bool, bool, bool))
    ensures !out.0, !out.1, !out.2,
{
    (admits(gone, false, held, opens), admits(gone, true, held, Opens::Other), admits(gone, true, Some(false), opens))
}

/// **A running node's log never ends.** Neither does one that was never born.
fn only_an_ended_node_s_log_ends(gone: bool, bare: bool, held: Option<bool>) -> (out: bool)
    ensures out ==> gone && held is Some,
{
    admits(gone, bare, held, Opens::End)
}

/// **No log of an ended node is born.** So a log that is ended or was made impossible stays so.
fn an_ended_node_bears_no_log(bare: bool, held: Option<bool>) -> (out: bool)
    ensures !out,
{
    admits(true, bare, held, Opens::Empty)
}

/// While a node runs, no list of ended nodes ends its log.
fn a_running_node_does_not_end_its_log(listed: bool, bare: bool, held: Option<bool>) -> (ends: bool)
    ensures !ends,
{
    match whose(true, listed) {
        Some(gone) => admits(gone, bare, held, Opens::End),
        None => false,
    }
}

}
