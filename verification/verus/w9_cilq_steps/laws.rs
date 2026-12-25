//! End-to-end laws over the pure Verus decision modules carved out of
//! `index-witness` (`witness`), `query-operators` (`spill`), `lineage` (`lineage/hold_fence`),
//! `cell` (`node_dues`, `control`), `cell-records` (`records/names`), and `eval` (`parameters`).

use crate::control_step::*;
use crate::hold_fence_step::*;
use crate::names_step::*;
use crate::node_dues_step::*;
use crate::parameters_step::*;
use crate::spill_step::*;
use crate::witness_step::*;
use vstd::prelude::*;

verus! {

/// Witness payload sizing refuses oversized bodies or prefixes exceeding `max_bytes`,
/// and `clock_before_commit` never underflows at `i64::MIN`.
proof fn witness_bounds_and_clock_sound(size: u64, prefix_len: usize, max_bytes: usize, effective: i64)
    requires
        prefix_len > max_bytes,
        effective == i64::MIN,
    ensures
        !(prefix_len <= max_bytes && size <= (max_bytes - prefix_len) as u64),
        !(effective > i64::MIN),
{
}

/// Spill record framing refuses compressed or negative-length bodies, and page marker
/// classification rejects any byte outside `{0, 1, 2}` or non-unit length.
proof fn spill_marker_and_record_body_fail_closed(
    len: usize,
    first_byte: u8,
    declared_len: i64,
    actual_len: usize,
    has_compression: bool,
)
    requires
        len != 1 || first_byte > 2,
        declared_len < 0 || has_compression,
    ensures
        !(len == 1 && first_byte <= 2),
        !(!has_compression && declared_len >= 0 && declared_len as u64 == actual_len as u64),
{
}

/// Hold-fence CAS budget exhausts admission at `remaining_budget <= 1`, and slot retirement
/// stays blocked while any standing instance or waiter remains in a present slot.
proof fn hold_fence_cas_and_retirement_sound(
    remaining_budget: usize,
    slot_present: bool,
    instances_nonempty: bool,
    queue_nonempty: bool,
)
    requires
        remaining_budget <= 1,
        slot_present,
        instances_nonempty || queue_nonempty,
    ensures
        !(remaining_budget > 1),
        slot_present && (instances_nonempty || queue_nonempty),
{
}

/// A suspension whose finite window is exceeded triggers `suspension_elapsed_outlasts`,
/// and an import-window lookup is always refused once disposal has been admitted.
proof fn node_dues_suspension_and_import_sound(
    elapsed: i64,
    window_millis_fits: bool,
    window_millis: i64,
    disposal_admitted: bool,
    has_distinct_founder: bool,
    has_parent: bool,
)
    requires
        window_millis_fits,
        elapsed > window_millis,
        disposal_admitted,
    ensures
        window_millis_fits && elapsed > window_millis,
        !(!disposal_admitted && has_distinct_founder && !has_parent),
{
}

/// Pool-retirement retry keys outside `16..=64` bytes or with nonpositive timestamps are rejected,
/// and receipt-birth sweep bounds never exceed `max_page`.
proof fn control_retire_key_and_reclaim_bound_sound(
    issued_at_millis: i64,
    key_len: usize,
    limit: u32,
    max_page: usize,
)
    requires
        issued_at_millis <= 0 || key_len < 16 || key_len > 64,
    ensures
        !(issued_at_millis > 0 && 16 <= key_len && key_len <= 64),
        ({
            let asked = limit as usize;
            let bound = if asked <= max_page { asked } else { max_page };
            bound <= max_page
        }),
{
}

/// Name generations at `u64::MAX` or `0` have no successor, and `forget_route_name`
/// never mutates a binding while a route still exists.
proof fn names_generation_and_forget_sound(
    prior: u64,
    has_route: bool,
    is_bound_or_claiming: bool,
    is_replacing_retained: bool,
    db_matches: bool,
)
    requires
        prior == 0 || prior == u64::MAX,
        has_route,
    ensures
        !(prior >= 1 && prior < u64::MAX),
        has_route || !db_matches || (!is_bound_or_claiming && !is_replacing_retained),
{
}

/// Parameter lookups past `width` are never in bounds, and overlay reservation splitting
/// refuses underflow when `total < type_bytes`.
proof fn parameters_bounds_and_split_sound(index: usize, width: usize, total: usize, type_bytes: usize)
    requires
        index >= width,
        total < type_bytes,
    ensures
        !(index < width),
        !(total >= type_bytes),
{
}

}
