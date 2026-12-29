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
fn an_answer_survives_a_loss_of_power<T, E>(shown: Unsettled<T>, flush: Flush<E>, fallback: T, Ghost(kept): Ghost<bool>) -> (out: Option<T>)
    requires
        fallback == shown.shown(),
        !(flush is Lease),
        flush is Known ==> kept,
        flush matches Flush::Ran(ran) ==> (ran is Ok ==> kept),
    ensures
        out is Some ==> kept || !shown.is_found(),
        out is Some && flush is Ran ==> kept,
        out matches Some(told) ==> told == shown.shown(),
{
    let _ = &fallback;
    match shown.settled(flush) {
        Ok((told, _)) => Some(told),
        Err(_) => None,
    }
}

/// NAMES-2: a sync that fails after a change is never told as a refusal of the change.
fn a_failed_sync_after_a_change_is_unknown<T, E>(shown: Unsettled<T>, error: E)
    -> (out: Result<(T, bool), Refused<E>>)
    requires
        shown.during() is After,
    ensures
        out matches Err(refused) && refused.unknown && refused.error == error,
{
    shown.settled(Flush::Ran(Err(error)))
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
fn a_count_that_stands_covers_what_was_seen<E>(
    held: u64, read: Result<&[u8], E>, Ghost(count): Ghost<u64>,
    Ghost(durable): Ghost<Set<int>>, Ghost(unsynced): Ghost<Set<int>>, Ghost(directory): Ghost<int>,
) -> (out: bool)
    requires
        holds(held, durable, count, unsynced),
        durable.contains(directory),
        read matches Ok(bytes) ==> ((bytes@.len() == 0 ==> count == 0)
            && (bytes@.len() == 8 ==> count as int == be_u64_spec(bytes@))),
    ensures
        out ==> held == count && !unsynced.contains(directory),
{
    count_still_current(held, read)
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
) -> (remembered: Set<int>)
    requires
        holds(count, mine, count, unsynced),
        holds(other, theirs, count, unsynced),
    ensures
        remembered == mine.insert(directory),
        holds(count, remembered, count, unsynced.remove(directory)),
        holds(other, theirs, count, unsynced.remove(directory)),
{
    mine.insert(directory)
}

/// NAMES-7: object metadata packs and unpacks losslessly without mutating generation or digest bytes.
fn metadata_pack_unpack_roundtrips(generation: &[u8; 16], digest: &[u8; 32])
    -> (out: ([u8; 16], [u8; 32]))
    ensures
        out.0@ == generation@,
        out.1@ == digest@,
{
    let packed = pack_object_metadata(generation, digest);
    let xattr_ok = is_xattr_length_valid(METADATA_BYTES as isize);
    assert(xattr_ok);
    let (gen_out, dig_out) = unpack_object_metadata(&packed);
    assert(gen_out@ =~= generation@);
    assert(dig_out@ =~= digest@);
    (gen_out, dig_out)
}

/// A failed directory read leaves a gap even if the next page reaches a certified end.
fn a_directory_error_survives_a_clean_page(prior: bool, read: Option<Result<u8, i32>>, certified: bool) -> (ended: bool)
    ensures
        ended <==> (certified && !prior && (match read {
            Some(Err(_)) => false,
            Some(Ok(_)) => true,
            None => true,
        })),
{
    let missing = directory_read(read).is_err();
    let carried = child_interrupted(prior, missing);
    child_listing_ended(child_interrupted(carried, false), certified)
}

/// NAMES-8: byte-range checks prevent underflow and out-of-bounds reads, and durability/path/listing guards uphold
/// their safety boundaries.
fn fs_durability_and_path_guards(
    start: u64, end: u64, length: u64, raw_sync: Option<&[u8]>, count_bytes: &[u8],
    is_symlink: bool, is_dir: bool, is_file: bool, has_more: bool,
    requested: usize, cap: usize, prior_interruption: bool, missing_names: bool, certified: bool,
    expected_id: (u64, u64), observed_id: (u64, u64), name: &[u8], expected_len: Option<u64>,
) -> (ended: bool)
    ensures
        ended <==> (certified && !prior_interruption && !missing_names),
{
    if let Some(count) = checked_range_len(start, end, length) {
        assert(start <= end && end <= length && count as u64 == end - start);
        if let Some(mid) = transfer_split(true, count) {
            assert(start < start + mid < end);
        }
    }
    let cap_bytes = read_capacity(length);
    assert(cap_bytes as u64 <= length);
    let _ = parse_sync_setting(raw_sync);
    let decoded = decode_change_count(count_bytes);
    assert(decoded is Some <==> count_bytes@.len() == 0 || count_bytes@.len() == 8);
    let rstep = inspect_path_step(is_symlink, is_dir, has_more);
    assert(is_symlink ==> rstep is Reject);
    let istep = inventory_path_step(!has_more, is_file, is_dir);
    assert(!has_more ==> istep is Found);
    let lim = child_page_limit(requested, cap);
    assert(lim <= cap);
    let interrupted = child_interrupted(prior_interruption, missing_names);
    let same_id = is_same_identity(expected_id, observed_id);
    assert(same_id <==> expected_id == observed_id);
    let dot = is_dot_entry(name);
    assert(dot ==> name@.len() == 1 || name@.len() == 2);
    let sync_ok = is_sync_dir_valid(is_dir, is_symlink);
    assert(sync_ok ==> is_dir && !is_symlink);
    let len_ok = matches_expected_length(expected_len, length);
    assert(len_ok <==> (expected_len matches Some(l) ==> l == length));
    let hidden = is_hidden_inventory_name(true, false, false);
    assert(hidden);
    let skip = should_skip_inventory_entry(false, is_dir, false);
    assert(!skip);
    let visit = inventory_visit(requested, cap, true, true, true, false);
    assert(requested < cap ==> visit is Directory);
    assert(requested >= cap ==> visit is Stop);
    let cursor_ok = child_cursor_matches(true, true);
    assert(cursor_ok);
    let win_ok = is_plain_windows_entry(false, 0, 1);
    assert(!win_ok);
    child_listing_ended(interrupted, certified)
}

}
