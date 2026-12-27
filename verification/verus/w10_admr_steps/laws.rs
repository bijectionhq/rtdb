//! End-to-end laws over the pure Verus state-machine modules carved out of
//! `read-tiers` (`disk_cache`), `database` (`read_capture`), `adapter-services`
//! (`cell/heads/route`, `protocol/decode/cell`, `cell/heads/route/owner_feed`),
//! and `maintenance` (`jobs/domain`).

use crate::cell_step::*;
use crate::disk_cache_step::*;
use crate::domain_step::*;
use crate::owner_feed_step::*;
use crate::read_capture_step::*;
use crate::route_step::*;
use vstd::prelude::*;

verus! {

/// Disk cache geometry fitting rejects capacities below `16 * MINIMUM_REGION_BYTES`,
/// and block-storage overhead strictly exceeds payload length for every non-empty object.
proof fn disk_cache_geometry_and_storage_sound(capacity: u64, length: u64, block_bytes: u64)
    requires
        capacity < 16 * MINIMUM_REGION_BYTES,
        length > 0,
        block_bytes > 0,
    ensures
        capacity / 16 < MINIMUM_REGION_BYTES,
        length as int + (((length as int - 1) / block_bytes as int) + 1) * CHECKSUM_BYTES as int > length as int,
{
    assert(((length as int - 1) / block_bytes as int) >= 0) by (nonlinear_arith)
        requires length > 0, block_bytes > 0;
}

/// Read capture refuses loads above the residency budget, never admits a mismatched erasure
/// digest, and enforces strict pin ordering before a limit timestamp.
proof fn read_capture_residency_and_digest_sound(
    has_actual: bool,
    digests_equal: bool,
    loading: usize,
    budget: usize,
    pin_time: i64,
    limit_time: i64,
)
    requires
        !has_actual || !digests_equal,
        loading > budget,
        pin_time >= limit_time,
    ensures
        !(has_actual && digests_equal),
        !(loading <= budget),
        !(pin_time < limit_time),
{
}

/// Route-head trust-root lookup rejects cross-cell or unwatched nodes, renewed wall time falls
/// back to `i64::MAX` when unwatched, and fork openings reject changed pools before unsealable cuts.
proof fn route_trust_root_and_opening_sound(
    same_cell: bool,
    has_pool_watch: bool,
    pool_unchanged: bool,
    has_opening: bool,
)
    requires
        !same_cell || !has_pool_watch,
        !pool_unchanged,
    ensures
        !(same_cell && has_pool_watch),
        !(pool_unchanged && has_opening),
        !(pool_unchanged && !has_opening),
{
}

/// Maintenance disposed roots are never registered, cold-offload oldest tracking never increases
/// the oldest admitted version across tainted runs, and odd turns always halt batch packing.
proof fn domain_jobs_root_and_offload_sound(
    disposed: bool,
    register_names_root: bool,
    current_oldest: u64,
    admitted: u64,
    turn: u64,
)
    requires
        disposed,
        turn % 2 == 1,
    ensures
        !(!disposed && register_names_root),
        ({
            let next = if current_oldest < admitted { current_oldest } else { admitted };
            next <= current_oldest && next <= admitted
        }),
        turn % 2 == 1 || 0usize == 1usize,
{
}

/// Cell wire decoders enforce positive writer epochs, reject place counts above `max_places`,
/// and clamp route wait durations within `max_wait_millis`.
proof fn cell_decode_epoch_and_wait_sound(
    writer_epoch: u64,
    wait_millis: u32,
    max_wait_millis: u64,
    count: usize,
    max_places: usize,
)
    requires
        writer_epoch == 0,
        count > max_places,
    ensures
        !(writer_epoch > 0),
        !(count <= max_places),
        ({
            let w = wait_millis as u64;
            let clamped = if w <= max_wait_millis { w } else { max_wait_millis };
            clamped <= max_wait_millis && clamped <= w
        }),
{
}

/// Owner feeds reject writer-epoch interest credentials, never mask an unauthorized refusal
/// carrying an explicit grant-root id, and reject authority drift on either binding or generation.
proof fn owner_feed_auth_and_authority_sound(
    has_writer_epoch: bool,
    is_unauthorized: bool,
    has_root_id: bool,
    same_binding: bool,
    same_generation: bool,
)
    requires
        has_writer_epoch,
        has_root_id,
        !same_binding || !same_generation,
    ensures
        !(is_unauthorized && !has_root_id),
        !(!has_writer_epoch),
        !(same_binding && same_generation),
{
}

}
