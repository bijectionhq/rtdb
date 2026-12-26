// What a record proves, and what it doesn't.
use crate::witness_step::*;
use vstd::prelude::*;

verus! {

/// RECORD-WITNESS-1: a reserved birth never goes on for another principal, except under the same key.
fn another_principal_owns_nothing(held: bool) {
    let owns = owns_birth(false, held, false);
    assert(!owns);
}

/// RECORD-WITNESS-2: the time that a held birth was asked is read back as it was, where it can be stored.
fn the_time_of_a_birth_reads_back(now: i64, kept: i64)
    requires 0 <= now, 0 <= kept, now * 1000 + kept <= i64::MAX,
{
    let until = held_until(now, kept);
    let asked = asked_at(until, kept);
    assert(asked == now * 1000);
}

/// RECORD-WITNESS-3: a listing with a member that could not be read proves no absence.
fn an_unread_member_proves_nothing(exhaustive: bool, names: u64, unread: usize)
    requires unread > 0,
{
    let absent = proves_absence(exhaustive, names, unread);
    assert(!absent);
}

/// RECORD-WITNESS-4: a revocation is carried on by every cut, and never retired or fenced away.
fn a_revocation_is_carried_on(proved: bool, fold: bool) {
    let family = if fold { Family::RevocationFolds } else { Family::Revocations };
    let retired = disposes(Disposed::Retired, family, proved);
    let fenced = disposes(Disposed::Fenced, family, proved);
    let carried = disposes(Disposed::CarriedOn, family, proved);
    assert(!retired && !fenced && carried == proved);
}

fn fencing_excludes_retiring_and_importing(family: Family, proved: bool) {
    let retired = disposes(Disposed::Retired, family, proved);
    let fenced = disposes(Disposed::Fenced, family, proved);
    let carried = disposes(Disposed::CarriedOn, family, proved);
    assert((fenced || carried) == proved);
    assert(fenced ==> !retired && !carried);
    assert(retired ==> carried);
}

/// RECORD-WITNESS-5: what an annex says of another database covers no head.
fn another_database_covers_nothing(a: HeadPlace, b: HeadPlace, through: u64) {
    let fence = fence_covers(false, a, b);
    let resume = resume_covers(false, a, b);
    let held = suspension_holds(false, a, through, b);
    assert(!fence && !resume && !held);
}

}
