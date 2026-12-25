//! Two refusals that no file explains take a table apart, but not two of one root. A refusal waits its time and no longer.

use super::refusal_step::{Asked, Blame, Wait, blame};
use logkeeper_contract::effects::Tick;
use vstd::prelude::*;

verus! {

/// REFUSED-FILES-1: any three refusals of whole rewrites of one root, whatever root stands from before that is not earlier,
/// leave every file to its own trial.
fn refusals_of_one_root_take_no_table_apart(files: usize, root: u64) -> (out: (Blame, Blame, Blame))
    requires files > 1,
    ensures !(out.0 is Table), !(out.1 is Table), !(out.2 is Table), !(out.2 is Files),
{
    let first = blame(files, false, false, None, root);
    let held = match first { Blame::Rewrite { root } => Some(root), _ => None };
    let second = blame(files, false, false, held, root);
    let held = match second { Blame::Rewrite { root } => Some(root), _ => None };
    (first, second, blame(files, false, false, held, root))
}

/// REFUSED-FILES-2: a refusal of a later root ends the merges of a table, so files that only fail together are not merged for
/// ever.
fn a_later_refusal_takes_the_table_apart(files: usize, first: u64, second: u64) -> (out: Blame)
    requires files > 1, first < second,
    ensures out is Table,
{
    let held = match blame(files, false, false, None, first) { Blame::Rewrite { root } => Some(root), _ => None };
    blame(files, false, false, held, second)
}

/// REFUSED-FILES-3: a refusal that is told in between ends no later for it. Whatever is asked at `between`, the trial is due from
/// `retry_at` on, and a report was given.
fn a_report_does_not_prolong_a_wait(retry_at: Tick, report_at: Tick, between: Tick, now: Tick, again: Tick) -> (out: Asked)
    requires retry_at.at() <= now.at(),
    ensures !out.waits,
{
    let mut wait = Wait::new(retry_at, report_at);
    let _ = wait.asked(between, again);
    wait.asked(now, again)
}

/// REFUSED-FILES-4: two plans before `again`, when the next report is due, tell a refusal once.
fn a_refusal_is_told_once_in_an_interval(retry_at: Tick, report_at: Tick, first: Tick, second: Tick, again: Tick) -> (out: (Asked, Asked))
    requires first.at() <= second.at() < again.at(),
    ensures !(out.0.report && out.1.report),
{
    let mut wait = Wait::new(retry_at, report_at);
    let one = wait.asked(first, again);
    (one, wait.asked(second, again))
}

/// REFUSED-FILES-5: a failure that began at `since` and stands until it is told is told at the first pass after `lasts`, also
/// where no pass came between.
fn a_failure_that_lasts_is_told_however_rare_the_passes(lasts: Tick, now: Tick, again: Tick) -> (out: Asked)
    requires lasts.at() <= now.at(),
    ensures out.report,
{
    let mut wait = Wait::new(lasts, lasts);
    wait.asked(now, again)
}

}
