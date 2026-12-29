use crate::carried_step::{Listed, takes};
use crate::posting_step::{Posting, decided_here, under_erase};
use crate::taken_step::{Below, ResolutionReading, Standing, all_shown, answered, may_take, needs_evidence, resolution_left, waits_for};
use vstd::prelude::*;

verus! {

/// Processing an erase before or after a put yields the same surviving content.
/// The first order tests admission and the second tests retention.
fn erase_in_either_order<T>(erase: crate::later::Precedence, put: crate::later::Precedence, body: T) {
    let after = crate::shown::arrival(Some(erase), put, crate::event::Operation::<T, ()>::Put(body));
    let before = crate::later::is_later(Some(erase), put);
    assert((after is Put) == before);
    assert(before == !crate::later::covers(erase, put));
}

fn one_reading_only_clears_its_own_erase(before: usize, reading: ResolutionReading) {
    let remaining = resolution_left(before, reading);
    let complete = all_shown(remaining);
    assert(complete <==> (before == 1 && reading != ResolutionReading::Current(false)));
    let absent = all_shown(None);
    assert(!absent);
}

fn a_retirement_cannot_cover_a_missing_resolution() {
    let remaining = resolution_left(2, ResolutionReading::Retired);
    assert(remaining == Some(1usize));
    if let Some(left) = remaining {
        let last = resolution_left(left, ResolutionReading::Current(false));
        let complete = all_shown(last);
        assert(!complete);
        let waiting = waits_for(Below::Rooted(Standing { ended: false, resolved: complete, unposted: false }));
        assert(waiting);
    }
}

/// A newer row erase makes a truncated read incomplete, even if the
/// omitted version listed no unit and the omission count saturated.
fn erase_after_eviction(
    floor: crate::later::Precedence, erase: crate::later::Precedence,
    held: usize, most: usize, count: usize, empty: bool,
) {
    let mut omitted = crate::given_up::GivenUp { count, emptied: false, short: false };
    if crate::given_up::is_over(held, most) {
        omitted.one(empty);
    }
    let before_erase = omitted;
    if crate::later::is_later(Some(floor), erase) {
        omitted.erased();
    }
    assert(omitted.count == before_erase.count && omitted.emptied == before_erase.emptied);
    assert(omitted.short == (!crate::later::covers(floor, erase) && (count > 0 || (held > most && held > 1))));
    assert(omitted.emptied == (held > most && held > 1 && empty));
}


/// The posting of `version` is hidden: the erase reaches the versions up to its own.
pub(crate) open spec fn hides(posting: Posting, erased_at: u64, version: u64) -> bool {
    posting is Hidden && version <= erased_at
}

// LAW: for a member that resolves an erase, a version whose posting is hidden is named by an entry. So the member names each
// version of a closed unit that stands in its history and that no entry names. The premise is about an erase that was decided
// in the reader's own history: its entry, or one before it, names every version that stood there. Nothing is said of an erase
// in another history, whatever the two share.
pub(crate) fn a_hidden_posting_has_its_version_named(
    shared: Option<u64>, erased_at: u64, version: u64, Ghost(named): Ghost<spec_fn(u64) -> bool>,
)
    requires
        decided_here(shared, erased_at) && version <= erased_at ==> named(version),
{
    let posting = under_erase(true, shared, erased_at);
    assert(hides(posting, erased_at, version) ==> named(version));
}

// LAW: the issuer wrote a row at 3 and at 7, the member was forked at 8, and a restore in place took the issuer back to 5. Its
// erase at 12 names version 3 alone. The member finds version 7.
pub(crate) fn a_version_that_a_restore_undid_in_the_issuer_is_found() {
    let posting = under_erase(true, Some(8), 12);
    assert(!hides(posting, 12, 7));
}

// LAW: a read that resolves nothing takes an erased posting for gone.
pub(crate) fn an_ordinary_read_finds_no_erased_posting(shared: Option<u64>, erased_at: u64, version: u64)
    requires
        version <= erased_at,
{
    let posting = under_erase(false, shared, erased_at);
    assert(hides(posting, erased_at, version));
}

// LAW: a version that carried a sought unit is named by an entry or taken by the resolution, also where a pass emptied it
// before. `carried` says that it carried one. The premise is what a pass leaves: the version as it was, or nothing of it.
pub(crate) fn a_version_that_a_pass_emptied_is_still_named(listed: Listed, named: bool, Ghost(carried): Ghost<bool>) -> (taken: bool)
    requires
        carried ==> listed is Nothing || listed == (Listed::Units { sought: true }),
    ensures
        carried ==> named || taken,
{
    takes(listed, true, named)
}

// LAW: once an entry names an emptied version no later part takes it, so a resolution of any number of parts ends.
pub(crate) fn no_part_names_an_emptied_version_twice(emptied: bool) {
    let again = takes(Listed::Nothing, emptied, true);
    assert(!again);
}

/// A member still owing work cannot be discharged by a previous head.
fn rooted_member_wait(ended: bool, unposted: bool, owing: bool, shown: bool) -> (wait: bool)
    ensures wait == (!ended && !unposted && (owing || !shown)),
{
    let resolved = needs_evidence(ended, unposted, owing) && shown;
    waits_for(Below::Rooted(Standing { ended, resolved, unposted }))
}

/// Even one newly discovered waiter vetoes a posting-removing swap.
fn late_member_veto(leaves: bool, edits: usize, waiting: usize) {
    let recheck = crate::taken_step::recheck_postings(leaves, edits);
    let clear = crate::taken_step::clear_to_write(waiting);
    assert(!leaves && edits > 0 && waiting > 0 ==> recheck && !clear);
}

// LAW: a posting goes only after each version of its unit is named that a living database below the issuer can show. `stands`
// says which versions the files of a member post, and `named` which ones an entry of the member or of a database above it
// names. The first premise is what `a_hidden_posting_has_its_version_named` gives for a member that has resolved: it found each
// version by its posting, or an entry named it. So the postings had to be there when it resolved.
// A fork under way has written nothing. It shows what its parent held at the cut, and an entry of the parent names each of these
// versions but those that a restore of the parent took back (`undone`).
pub(crate) fn a_posting_goes_only_after_every_version_is_named(
    below: &[Below], Ghost(stands): Ghost<spec_fn(int, u64) -> bool>, Ghost(named): Ghost<spec_fn(int, u64) -> bool>,
    Ghost(undone): Ghost<spec_fn(int, u64) -> bool>,
) -> (taken: bool)
    requires
        forall|i: int, version: u64| 0 <= i < below@.len() && #[trigger] stands(i, version) ==> match below@[i] {
            Below::Rooted(member) => (member.resolved ==> named(i, version)) && !member.unposted,
            Below::Unborn { parent_restored } => named(i, version) || (undone(i, version) && parent_restored),
        },
    ensures
        taken ==> forall|i: int, version: u64|
            0 <= i < below@.len() && !(below@[i] matches Below::Rooted(m) && m.ended) && #[trigger] stands(i, version)
                ==> named(i, version),
{
    let taken = may_take(below);
    proof {
        if taken {
            assert forall|i: int, version: u64|
                0 <= i < below@.len() && !(below@[i] matches Below::Rooted(m) && m.ended) && #[trigger] stands(i, version)
                    implies named(i, version) by {
                assert(answered(below@[i]));
            }
        }
    }
    taken
}

}
