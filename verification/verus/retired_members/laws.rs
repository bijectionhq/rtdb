// What the review of an erase may rest on once it closed each database of the family.
use crate::members::{Closing, admits, closing, shared};
use vstd::prelude::*;

verus! {

/// RETIRED-MEMBERS-1: whatever a database shares with the issuer through the erase at `erase`, a fork that would take the erase's
/// rows with it is refused. `through` is what it shares with a database that shares `held` with the issuer.
fn no_fork_is_born_on_the_shared_prefix(through: u64, held: u64, erase: u64, cut: u64)
    requires held <= erase < u64::MAX,
{
    let last = shared(through, held);
    let done = closing(Some(last), false);
    assert(cut <= through && cut <= held ==> !admits(done, cut));
}

/// RETIRED-MEMBERS-2: history that a database made by itself stays open to forks.
fn later_history_stays_open(through: u64, held: u64, cut: u64)
    requires held < u64::MAX,
{
    let last = shared(through, held);
    let done = closing(Some(last), false);
    assert(cut > through || cut > held ==> admits(done, cut));
}

/// RETIRED-MEMBERS-3: without a shared version that is known, only the end of the database lets the entry go.
fn an_unknown_branch_holds_the_entry_until_it_ends(ended: bool)
{
    let done = closing(None, ended);
    assert(done is Waits <==> !ended);
    assert(ended ==> forall|cut: u64| !admits(done, cut));
}

}
