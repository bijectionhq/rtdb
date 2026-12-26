// What the kept totals rely on (`rtdb_index::kept_total::KeptEvent`).
use crate::checkpoint;
use crate::ending::{ending, precedes, Ending};
use vstd::prelude::*;

verus! {

/// Once a row expired, no later cut ends it as an erase would.
proof fn an_expired_row_is_never_erased(version: (i64, u64), deadline: Option<i64>, first: (i64, u64), later: (i64, u64))
    requires
        ending(version, deadline, first) == Ending::Expiry,
        precedes(first, later),
    ensures ending(version, deadline, later) == Ending::Expiry,
{
}

/// A row without a deadline never expires.
proof fn a_row_without_a_deadline_never_expires(version: (i64, u64), cut: (i64, u64))
    ensures ending(version, None, cut) != Ending::Expiry,
{
}

/// A checkpoint includes equality as well as every version strictly preceding its cut.
fn grouped_cut(at: (i64, u64), cut: (i64, u64)) -> (out: bool)
    ensures
        out <==> precedes(at, cut) || at == cut,
        out <==> !precedes(cut, at),
{
    checkpoint::included(at, cut)
}

/// The compacted coordinate and its removed prefix account for every admission, in order.
fn grouped_run<T>(keys: &[T]) {
    match checkpoint::fold_run(keys) {
        None => { assert(keys@.len() <= 1); },
        Some((older, newest)) => {
            assert(older@.len() > 0);
            assert(older@.push(*newest) =~= keys@);
        },
    }
}

/// M59 over the grouped count and origin, including local and zero-valued origins.
fn grouped_round_trip(rows: i128, origin: Option<(u32, u64)>)
    requires 0 < rows <= i64::MAX,
{
    let count = checkpoint::write_rows(rows);
    assert(count is Some);
    if let Some(count) = count {
        let read = checkpoint::read_rows(count);
        assert(read == Some(rows as i64));
    }
    let (shard, place) = checkpoint::write_origin(origin);
    let read = checkpoint::read_origin(shard, place);
    assert(read == Ok(origin));
}

/// M59 keeps the section, group, coordinate, ending kind and both origin coordinates together.
fn grouped_slot_round_trip<S, G, C>(section: S, group: G, at: C, live: bool, width: usize, origin: Option<(u32, u64)>) {
    let ghost expected = (section, group, at, live, origin);
    let (giver, version) = checkpoint::write_origin(origin);
    let restored = checkpoint::read_slot((section, group, at, live), Some(width), width, giver, version);
    assert(restored == Ok(expected));
}

fn grouped_canonical(count: u64, shard: Option<u32>, place: Option<u64>) {
    if let Some(rows) = checkpoint::read_rows(count) {
        let written = checkpoint::write_rows(rows as i128);
        assert(written == Some(count));
    }
    if let Ok(origin) = checkpoint::read_origin(shard, place) {
        let written = checkpoint::write_origin(origin);
        assert(written == (shard, place));
    }
}

}
