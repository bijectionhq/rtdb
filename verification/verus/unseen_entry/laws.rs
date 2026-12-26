use crate::unseen::{self, unseen, Shown};
use vstd::prelude::*;

verus! {

/// Adding a section and a cap cannot exclude a hidden entry of an earlier root or of the new section.
fn no_hidden_entry_is_skipped(
    roots: &[Shown], oldest: u64, newest: u64, generation: Option<u64>, cap: u64, version: u64, starts: i64,
)
    requires
        (oldest <= version && version <= newest)
            || ((generation matches Some(at) ==> at <= version) && version <= cap),
{
    let first = unseen::oldest_generation(oldest, generation);
    let last = unseen::newest_cap(newest, cap);
    let keep = unseen::may_hide(roots, first, last);
    let search = unseen::search_needed(0, roots.len());
    let hidden = unseen::hidden(roots, version, starts);
    assert(first <= version && version <= last);
    assert(hidden ==> keep && search);
}

/// A row that some retained root shows stays findable: no erase takes its entry as one that nobody sees.
fn an_entry_that_a_root_shows_stays(roots: &[Shown], version: u64, starts: i64, Ghost(root): Ghost<int>) -> (out: bool)
    requires 0 <= root < roots@.len(), roots@[root].shows(version, starts),
    ensures !out,
{
    unseen::hidden(roots, version, starts)
}

/// The key of a version that no retained root shows does not outlive an erase by unit, whatever row is left.
fn an_entry_that_no_root_shows_goes(roots: &[Shown], version: u64, starts: i64) -> (out: bool)
    requires roots@.len() > 0, forall|i: int| 0 <= i < roots@.len() ==> !(#[trigger] roots@[i]).shows(version, starts),
    ensures out,
{
    unseen::hidden(roots, version, starts)
}

/// Without a root nothing is known, so nothing goes.
fn an_entry_stays_where_no_root_was_asked(roots: &[Shown], version: u64, starts: i64) -> (out: bool)
    requires roots@.len() == 0,
    ensures !out,
{
    unseen::hidden(roots, version, starts)
}

/// What a fork at a valid time leaves out goes, although its roots show other rows of the same commit.
fn an_entry_past_the_valid_time_of_a_fork_goes(roots: &[Shown], version: u64, starts: i64) -> (out: bool)
    requires roots@.len() > 0, forall|i: int| 0 <= i < roots@.len() ==> (#[trigger] roots@[i]).until < starts,
    ensures out,
{
    unseen::hidden(roots, version, starts)
}

/// Each section that holds such an entry is opened.
fn every_section_with_such_an_entry_is_opened(roots: &[Shown], oldest: u64, newest: u64, version: u64, starts: i64) -> (out: (bool, bool))
    requires oldest <= version, version <= newest,
    ensures out.0 ==> out.1,
{
    (unseen::hidden(roots, version, starts), unseen::may_hide(roots, oldest, newest))
}

}
