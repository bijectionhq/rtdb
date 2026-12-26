//! Compositions of the shipped contracts at the caller boundaries.

use vstd::prelude::*;

verus! {

/// Only a call that takes no place among the concurrent calls is bounded by the watch scope, and no relay carries it.
proof fn no_relay_carries_a_watch(route: admission_step::Route, public: bool)
    requires admission_step::relayed_route(route),
    ensures !(admission_step::seated(route, public) is Watch),
{
}

/// A call that waits for its login is never one that nobody logs in for.
proof fn a_public_call_never_waits_for_a_login(route: admission_step::Route, public: bool)
    requires admission_step::seated(route, public) is AfterLogin,
    ensures !public, !(route is Watch),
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


/// A path that names neither call is served by neither, and one that names a call is not taken for the other.
proof fn a_path_is_taken_for_its_own_call(create: bool, delete: bool)
    requires !(create && delete),
    ensures
        admin_step::named(create, delete) is None <==> !create && !delete,
        admin_step::named(create, delete) == Some(admin_step::Call::Delete) <==> delete,
{
}

}
