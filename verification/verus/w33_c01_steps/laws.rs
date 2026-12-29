//! Composition laws for the decisions of an embedded database and for the steps of a log under pressure.

use crate::{database_w33_step, log_pressure_w33_step, relief_step};
use relief_step::{LoadFacts, Relief};
use vstd::prelude::*;

verus! {

/// Whatever the host asked for where there is no database, one that is there is opened.
proof fn a_database_that_is_there_is_never_created_over(may_create: bool)
    ensures database_w33_step::opened(true, may_create) is Open,
{
}

/// Only a host that refuses a new database is told that there is none.
proof fn only_a_refused_creation_finds_nothing(present: bool, may_create: bool)
    ensures
        database_w33_step::opened(present, may_create) is Absent <==> !present && !may_create,
        database_w33_step::opened(present, may_create) is Create ==> !present,
{
}

/// A host that lowers the limit of a database that opened can still open it.
proof fn a_lower_limit_is_admitted_too(lower: usize, asked: usize, limit: usize)
    requires lower <= asked, database_w33_step::admitted(asked, limit),
    ensures database_w33_step::admitted(lower, limit),
{
}

/// The measure of evidence never takes the place of a step that releases bytes of the log.
proof fn a_measure_waits_for_every_release(load: LoadFacts, unmeasured: bool)
    ensures
        relief_step::next_step(load) is Some
            ==> log_pressure_w33_step::asked(relief_step::next_step(load), unmeasured) == relief_step::next_step(load),
        log_pressure_w33_step::asked(relief_step::next_step(load), unmeasured) == Some(Relief::Measure)
            <==> relief_step::next_step(load) is None && unmeasured,
{
}

/// After a refusal, the writer can idle exactly when neither release nor measurement is possible.
fn idle_after_refusal(load: LoadFacts, unmeasured: bool)
    requires load.noted,
{
    let exhausted = relief_step::exhausted(load);
    let release = relief_step::relief(load);
    let step = log_pressure_w33_step::asked_step(release, unmeasured);
    assert((step is None) <==> (exhausted && !unmeasured));
    assert((step == Some(Relief::Measure)) <==> (exhausted && unmeasured));
}

/// Pressure that survives the retained-byte check must have a release to run before measurement.
fn outstanding_pressure_gets_a_release(load: LoadFacts, noted: u64, retained: u64, unmeasured: bool)
    requires load.noted,
{
    if !relief_step::relieved(noted, retained, load) {
        let release = relief_step::relief(load);
        let step = log_pressure_w33_step::asked_step(release, unmeasured);
        assert(step is Some && step != Some(Relief::Measure));
        assert(step == release);
    }
}

}
