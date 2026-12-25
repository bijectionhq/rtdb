//! Who runs the erase job that a new root owes. The root names files that the job did not see, and commits wait for whatever the
//! writer does itself. So the root is first recorded as owed, then the job is armed, and the writer runs it only where no one else
//! is there to. `verification/verus/cover_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What is known of a due after it was armed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Arming {
    /// The control plane holds it.
    Armed,
    /// This process has no control plane, so nothing holds it.
    Nobody,
    /// The control plane refused it for good, so nothing holds it and to ask again does not help.
    Refused,
    /// The answer was an error. The due may stand or not.
    Unknown,
}

/// What becomes of the job of one issuer.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Job {
    /// The due runs it. The erase knows the root and does not end before an audit judged it.
    Carried,
    /// The writer runs it before the root is covered.
    RunHere,
    /// Neither. The root stays withheld, and the next one asks again.
    Withheld,
}

/// What becomes of a job. `told` says that the root is recorded as owed to the erases of the issuer, and `commits_wait` that a
/// commit could wait for a job that runs here. An unknown answer counts as neither armed nor refused. Running a job that is armed
/// as well does no harm, so where nobody waits it is run.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Carried <==> told && arming is Armed,
    arming is Nobody || arming is Refused ==> out is RunHere,
    commits_wait && (arming is Armed || arming is Unknown) ==> !(out is RunHere),
    !commits_wait ==> !(out is Withheld),
))]
pub(super) fn job_of(told: bool, arming: Arming, commits_wait: bool) -> Job {
    match arming {
        Arming::Armed => if told { Job::Carried } else { left_open(commits_wait) },
        Arming::Nobody | Arming::Refused => Job::RunHere,
        Arming::Unknown => left_open(commits_wait),
    }
}

/// What becomes of a job that the due does not carry for certain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures if commits_wait { out is Withheld } else { out is RunHere }))]
fn left_open(commits_wait: bool) -> Job { if commits_wait { Job::Withheld } else { Job::RunHere } }

/// Whether an operator has to hear of a job. One that was refused for good runs here before each root, and a root that is withheld
/// keeps the log from being trimmed for as long as nobody answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (arming is Refused || job is Withheld)))]
pub(super) fn needs_a_person(arming: Arming, job: Job) -> bool {
    matches!(arming, Arming::Refused) || matches!(job, Job::Withheld)
}

/// Whether the root owes the job no more. `ran` says that the job ran here to its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (job is Carried || (job is RunHere && ran))))]
pub(super) fn is_settled(job: Job, ran: bool) -> bool {
    match job {
        Job::Carried => true,
        Job::RunHere => ran,
        Job::Withheld => false,
    }
}
