// What a scope check under a suspension keeps (Lean `RTDB.Writer.Suspension` and `RTDB.Writer.SuspensionKind`).
use crate::scope_step::{ScopeVerdict, judged};
use vstd::prelude::*;

verus! {

/// An admitted call names the epoch in force, which no resume retired.
proof fn an_admitted_call_names_the_live_epoch(named: u64, current: u64, retired: u64, suspended: bool, erasure: bool)
    requires judged(named, current, retired, suspended, erasure) == ScopeVerdict::Admitted,
    ensures named == current, current != 0, retired < named,
{
}

/// A suspension changes no answer to an erasure.
proof fn a_suspension_never_answers_an_erasure(named: u64, current: u64, retired: u64)
    ensures judged(named, current, retired, true, true) == judged(named, current, retired, false, true),
{
}

/// A retired epoch is told so whether or not the database is suspended, so its caller stops asking.
proof fn a_retired_epoch_is_told_before_the_suspension(named: u64, current: u64, retired: u64, suspended: bool, erasure: bool)
    requires retired != 0, named <= retired,
    ensures judged(named, current, retired, suspended, erasure) == ScopeVerdict::Retired,
{
}

}
