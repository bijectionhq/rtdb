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

/// No root is left owing a job without a person hearing of it, and none hears of a job that a due carries.
fn no_root_is_withheld_in_silence(told: bool, arming: Arming, commits_wait: bool, ran: bool) -> (out: (bool, bool))
    ensures !out.0 && ran ==> out.1, out.1 ==> !(told && arming is Armed),
{
    let job = job_of(told, arming, commits_wait);
    (is_settled(job, ran), needs_a_person(arming, job))
}

/// A due that was refused for good withholds no root: the job runs here, and the root is covered once it ran.
fn a_refusal_for_good_withholds_nothing(told: bool, commits_wait: bool) -> (out: (bool, bool))
    ensures out.0, out.1,
{
    let job = job_of(told, Arming::Refused, commits_wait);
    (is_settled(job, true), needs_a_person(Arming::Refused, job))
}

/// Where nobody waits, no job is left for later: each one is carried or run here.
fn a_park_leaves_no_job_open(told: bool, arming: Arming) -> (out: bool)
    ensures out,
{
    is_settled(job_of(told, arming, false), true)
}

}
