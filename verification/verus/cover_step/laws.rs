#![allow(dead_code)]

use crate::cover_step::*;
use vstd::prelude::*;

verus! {

/// A root is covered over a job only if the job ran, or if the erase was told of the root and the job is armed.
fn a_covered_root_has_a_told_and_armed_job_or_one_that_ran(told: bool, arming: Arming, commits_wait: bool, ran: bool) -> (out: bool)
    ensures out ==> ran || (told && arming is Armed),
{
    is_settled(job_of(told, arming, commits_wait), ran)
}

/// An unknown answer to arming keeps the root withheld while commits wait, and no commit waits for the job.
fn an_unknown_answer_is_neither_armed_nor_refused(told: bool, ran: bool) -> (out: (Job, bool))
    ensures !(out.0 is Carried), !(out.0 is RunHere), !out.1,
{
    let job = job_of(told, Arming::Unknown, true);
    (job, is_settled(job, ran))
}

/// Where nobody waits, no job is left for later: each one is carried or run here.
fn a_park_leaves_no_job_open(told: bool, arming: Arming) -> (out: bool)
    ensures out,
{
    is_settled(job_of(told, arming, false), true)
}

}
