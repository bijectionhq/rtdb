//! What a caller of a storage root may still rely on after a loss of power.

use super::settled::*;
use vstd::prelude::*;

verus! {

/// What a handle remembers holds: at the count of the root, no directory in `durable` has a change that only the cache of the
/// machine holds. A handle with an older count relies on nothing before it has taken the lock.
spec fn holds(held: u64, durable: Set<int>, count: u64, unsynced: Set<int>) -> bool {
    &&& held <= count
    &&& held == count ==> forall|directory: int| durable.contains(directory) ==> !#[trigger] unsynced.contains(directory)
}

/// NAMES-1: no answer leaves the door while a loss of power can take it back. `kept`: the directory is synced. A directory that
/// is not there holds no object to lose, so only an absence can be told of it.
fn an_answer_survives_a_loss_of_power<T, E>(shown: Unsettled<T>, flush: Flush<E>, Ghost(kept): Ghost<bool>) -> (out: Option<T>)
    requires
        !(flush is Lease),
        flush is Known ==> kept,
        flush matches Flush::Ran(ran) ==> (ran is Ok ==> kept),
    ensures
        out is Some ==> kept || !shown.is_found(),
        out is Some && flush is Ran ==> kept,
        out matches Some(told) ==> told == shown.shown(),
{
    match shown.settled(flush) {
        Ok((told, _)) => Some(told),
        Err(_) => None,
    }
}

/// NAMES-2: a sync that fails after a change is never told as a refusal of the change.
fn a_failed_sync_after_a_change_is_unknown<T, E>(shown: Unsettled<T>, error: E)
    requires
        shown.during() is After,
{
    let out = shown.settled(Flush::Ran(Err(error)));
    assert(out is Err && out->Err_0.unknown);
}

/// NAMES-3: a handle that takes the lock relies only on directories that are durable, whatever the others did since.
fn a_lock_forgets_what_others_changed(
    held: u64, count: u64, Ghost(durable): Ghost<Set<int>>, Ghost(unsynced): Ghost<Set<int>>,
) -> (out: Ghost<Set<int>>)
    requires
        holds(held, durable, count, unsynced),
    ensures
        holds(count, out@, count, unsynced),
{
    if is_changed(held, count) { Ghost(Set::empty()) } else { Ghost(durable) }
}

/// NAMES-6: a read without the lock may rely on what the handle remembers while the count stands. It looked before it compared the
/// count, so each change that it could see is one that was announced by then.
fn a_count_that_stands_covers_what_was_seen(
    held: u64, count: u64, Ghost(durable): Ghost<Set<int>>, Ghost(unsynced): Ghost<Set<int>>, Ghost(directory): Ghost<int>,
) -> (out: bool)
    requires
        holds(held, durable, count, unsynced),
        durable.contains(directory),
    ensures
        out ==> !unsynced.contains(directory),
{
    !is_changed(held, count)
}

/// NAMES-4: a change that is announced before it is made, and whose writer may die before the sync, misleads nobody: neither
/// the handle that makes it nor any other.
fn an_announced_change_misleads_nobody(
    count: u64, Ghost(mine): Ghost<Set<int>>, other: u64, Ghost(theirs): Ghost<Set<int>>,
    Ghost(unsynced): Ghost<Set<int>>, Ghost(directory): Ghost<int>,
) -> (out: Option<u64>)
    requires
        holds(count, mine, count, unsynced),
        holds(other, theirs, count, unsynced),
    ensures
        out matches Some(next) ==> holds(next, mine.remove(directory), next, unsynced.insert(directory))
            && holds(other, theirs, next, unsynced.insert(directory)),
{
    raised(count)
}

/// NAMES-5: a directory that is synced under the lock may be remembered, and no other handle loses by it.
proof fn a_synced_directory_is_remembered(
    count: u64, mine: Set<int>, other: u64, theirs: Set<int>, unsynced: Set<int>, directory: int,
)
    requires
        holds(count, mine, count, unsynced),
        holds(other, theirs, count, unsynced),
    ensures
        holds(count, mine.insert(directory), count, unsynced.remove(directory)),
        holds(other, theirs, count, unsynced.remove(directory)),
{
}

}
