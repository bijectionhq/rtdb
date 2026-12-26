//! Composition of the production steps at storage, visibility and acknowledgement boundaries.

use crate::{deadlines_step as deadlines, grant_roots_step as grants, key_home_step as home,
    pool_domain_step as pool, recent_frames_step as frames, transaction_reads_step as reads};
use vstd::prelude::*;

verus! {

proof fn the_two_registers_have_different_envelopes(pool_record: bool)
    ensures pool::envelope(pool_record) != pool::envelope(!pool_record),
{
}

proof fn recovery_uses_the_replica_region<B, K>(objects: B, primary: B, replica: B, key: K, backup: K)
    ensures home::recovery(objects, home::routed(primary, replica, key, backup)) == (objects, backup),
{
}

proof fn checking_both_buckets_cannot_make_one_name_sufficient(name: Seq<char>, versioned: Option<bool>)
    requires home::safe_bucket(versioned),
    ensures !home::separate(name, name), versioned == Some(false),
{
}

proof fn eviction_is_exactly_the_excess(limit: usize, held: usize, incoming: usize, room: usize)
    requires frames::room(limit, incoming) == Some(room),
    ensures frames::over(held, room) <==> held + incoming > limit,
{
}

proof fn a_group_covers_every_position_of_a_contained_batch(base: u64, len: usize, first: u64, last: u64, at: u64)
    requires frames::covers(base, len, first), frames::covers(base, len, last), first <= at <= last,
    ensures frames::covers(base, len, at),
{
}

fn a_later_cut_keeps_each_durable_arming(
    tx: Option<i64>, time: i64, basis: u64, through: i64, newer: u64, later: i64,
)
    requires basis <= newer, through <= later,
{
    let before = deadlines::durable(tx, time, basis, through);
    let after = deadlines::durable(tx, time, newer, later);
    assert(before ==> after);
    if let Some(position) = tx {
        assert(position >= 0 ==> (before == (position <= basis)));
        assert(position < 0 ==> (before == (time <= through)));
    } else {
        assert(before == (time <= through));
    }
}

proof fn a_position_overrides_the_timestamp(tx: i64, time: i64, basis: u64, through: i64)
    requires tx >= 0,
    ensures deadlines::covered(deadlines::position(tx), time, basis, through) <==> tx <= basis,
{
}

proof fn a_negative_position_uses_time(tx: i64, time: i64, basis: u64, through: i64)
    requires tx < 0,
    ensures deadlines::covered(deadlines::position(tx), time, basis, through) <==> time <= through,
{
}

proof fn a_missing_slot_is_final<T>(original: T)
    ensures
        deadlines::settled(original, Some(deadlines::live(original, None))) == None,
        deadlines::settled(original, None) == Some(original),
{
}

proof fn a_point_scan_reports_its_cursor<C, T, E>(claims: Option<C>, cursor: T)
    ensures
        reads::routed(true, claims) == reads::IntervalRead::Scan(claims),
        reads::finished::<T, E>(Ok(cursor)) == Ok(Some(cursor)),
{
}

/// Registration carries both payloads in order and acknowledges only the version actually applied.
fn registered_edit_keeps_its_fields<I, B, E>(version: u64, id: I, rule: B, ceiling: B, applied: Result<(), E>) {
    let (requested, root, change) = grants::register(version, id, rule, ceiling);
    assert(root == id);
    assert(change == (grants::Change::Register { rule, ceiling }));
    let reply = grants::acknowledged(requested, applied);
    assert(reply == grants::reply(version, applied));
}

/// A malformed field identifies itself even when all decoders return the same error.
fn rejected_fields_are_distinguishable(error: u64) {
    let id = grants::checked_id::<u64, u64>(Err(error));
    let rule = grants::checked_rule::<u64, u64>(Err(error));
    let ceiling = grants::checked_ceiling::<u64, u64>(Err(error));
    assert(id == Err::<u64, _>(grants::Invalid::Id));
    assert(rule == Err::<u64, _>(grants::Invalid::Rule));
    assert(ceiling == Err::<u64, _>(grants::Invalid::Ceiling));
}

proof fn the_acknowledgement_names_the_requested_version<I, B, E>(version: u64, id: I, change: grants::Change<B>)
    ensures grants::reply::<E>(grants::requested(version, id, change).0, Ok(())) == Ok(version),
{
}

proof fn an_edit_failure_is_never_an_acknowledgement<E>(version: u64, error: E)
    ensures grants::reply(version, Err(error)) == Err(error),
{
}

}
