//! Compositions of the shipped contracts at the caller boundaries.

use crate::{admin_step, admission_step, counts, row_lookup_step};
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound, lemma_div_pos_is_pos};
use vstd::prelude::*;

verus! {

/// Only a call that takes no place among the concurrent calls is bounded by the watch scope, and no relay carries it.
proof fn no_relay_carries_a_watch(route: admission_step::Route)
    requires admission_step::relayed_route(route),
    ensures !(admission_step::seated(route) is Watch),
{
}

/// A call that waits for its login is never one that nobody logs in for.
proof fn a_public_call_never_waits_for_a_login(route: admission_step::Route)
    requires admission_step::seated(route) is AfterLogin,
    ensures !(route is Public), !(route is FamilyMember), !(route is Watch),
{
}

/// The charge of a request does not depend on the order of its headers.
proof fn header_order_changes_no_charge(bytes: nat, one: nat, other: nat)
    ensures
        admission_step::capped(admission_step::capped((bytes + 16 * one) as int) + 16 * other)
            == admission_step::capped(admission_step::capped((bytes + 16 * other) as int) + 16 * one),
{
}

/// Evidence and headers stop at the same bound, so neither charge wraps to a small one.
proof fn no_charge_wraps(bytes: nat, more: nat)
    ensures
        row_lookup_step::capped((bytes + more) as int) >= row_lookup_step::capped(bytes as int),
        row_lookup_step::capped((bytes + more) as int) == admission_step::capped((bytes + more) as int),
{
}

/// An erase clears whatever the table shows, and a version that counts stays so if the table shows more.
proof fn a_counted_version_stays_counted(left_out: bool, at: u64, shown_from: u64, earlier: u64)
    requires earlier <= shown_from, row_lookup_step::fate(false, left_out, at, shown_from) is Counts,
    ensures
        row_lookup_step::fate(false, left_out, at, earlier) is Counts,
        row_lookup_step::fate(true, left_out, at, earlier) is Clears,
{
}


/// The radius may stop shrinking at one and either endpoint may saturate.
proof fn every_box_is_narrower_than_the_last(
    value: int, first: int, next: int, wide: counts::CountBand, narrow: counts::CountBand,
)
    requires
        0 <= value <= i128::MAX, 0 < first <= next,
        counts::band_at(wide, value, first), counts::band_at(narrow, value, next),
    ensures wide.min <= narrow.min <= value <= narrow.max <= wide.max,
{
    lemma_div_pos_is_pos(value, first);
    lemma_fundamental_div_mod(value, first);
    lemma_fundamental_div_mod(value, next);
    lemma_mod_pos_bound(value, first);
    lemma_mod_pos_bound(value, next);
    let a = value / first;
    let b = value / next;
    assert(b <= a) by (nonlinear_arith)
        requires 0 < first <= next, 0 <= a, next * b <= value, value < first * a + first;
    assert(counts::radius(value, next) <= counts::radius(value, first));
}

/// A proved bearer cannot exercise configured authority through any admin RPC.
fn a_capability_excludes_configured_authority<C, A>(grant: C, bearer: A, account: A) {
    let delegated = admin_step::configured_account(Some(grant), Some(bearer));
    let configured = admin_step::configured_account(None::<C>, Some(account));
    assert(delegated is None);
    assert(configured == Some(account));
}

/// A path that names no call is served by none, and one that names a call is not taken for another.
proof fn a_path_is_taken_for_its_own_call(path: admin_step::Paths)
    requires
        path.floor ==> !path.status && !path.create && !path.delete && !path.fork && !path.restore && !path.suspend && !path.resume,
        path.status ==> !path.create && !path.delete && !path.fork && !path.restore && !path.suspend && !path.resume,
        path.create ==> !path.delete && !path.fork && !path.restore && !path.suspend && !path.resume,
        path.delete ==> !path.fork && !path.restore && !path.suspend && !path.resume,
        path.fork ==> !path.restore && !path.suspend && !path.resume,
        path.restore ==> !path.suspend && !path.resume,
        path.suspend ==> !path.resume,
    ensures
        admin_step::named(path) is None <==> !path.floor && !path.status && !path.create && !path.delete && !path.fork && !path.restore && !path.suspend
            && !path.resume,
        admin_step::named(path) == Some(admin_step::Call::AdvanceRetentionFloor) <==> path.floor,
        admin_step::named(path) == Some(admin_step::Call::Status) <==> path.status,
        admin_step::named(path) == Some(admin_step::Call::Create) <==> path.create,
        admin_step::named(path) == Some(admin_step::Call::Delete) <==> path.delete,
        admin_step::named(path) == Some(admin_step::Call::Fork) <==> path.fork,
        admin_step::named(path) == Some(admin_step::Call::Restore) <==> path.restore,
        admin_step::named(path) == Some(admin_step::Call::Suspend) <==> path.suspend,
        admin_step::named(path) == Some(admin_step::Call::Resume) <==> path.resume,
{
}

}
