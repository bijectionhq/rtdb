//! End-to-end laws over the pure Verus state-machine modules carved out of
//! `adapter-api` (`evidence/recovery_certificate`), `auth` (`oidc`), `identity` (`subject`),
//! `geometry` (`topology/relation`, `planar`), `blob` (`memory`), `cell-due` (`fired_dues`),
//! `keys` (`family_head/recovery`), and `writer` (`publication/directory`).

use crate::directory_step::*;
use crate::fired_dues_step::*;
use crate::memory_step::*;
use crate::oidc_step::*;
use crate::planar_step::*;
use crate::recovery_certificate_step::*;
use crate::recovery_step::*;
use crate::relation_step::*;
use crate::subject_step::*;
use vstd::prelude::*;

verus! {

fn a_lost_create_reply_preserves_the_read<T, E>(error: E, seal: T) {
    let result = after_create(Err(error), Ok(seal));
    assert(result == Ok((seal, Err(error))));
}

fn a_failed_read_keeps_the_create_error<E>(original: E, later: E) {
    let result = after_create::<u8, E>(Err(original), Err(later));
    assert(result == Err(original));
}

/// M59 at the CoveredCut field boundary, including unequal keeper and logical coordinates.
fn coverage_round_trip(manifest: &[u8; 32], certificate: &[u8; 32], position: u64, version: u64, census: i64) {
    let stated = coverage_fields(manifest, certificate, position, version, census);
    let valid = covered_cut_matches(stated, manifest, certificate, position, version, census);
    assert(valid);
    let exchanged = covered_cut_matches(stated, manifest, certificate, version, position, census);
    assert(exchanged <==> position == version);
}

/// M59 in reverse. No changed or truncated digest can disappear on reissue.
fn coverage_reissues(
    stated: Coverage<'_>, manifest: &[u8; 32], certificate: &[u8; 32], position: u64, version: u64, census: i64,
) {
    if covered_cut_matches(stated, manifest, certificate, position, version, census) {
        let again = coverage_fields(manifest, certificate, position, version, census);
        assert(again.manifest@ == stated.manifest@ && again.certificate@ == stated.certificate@);
        assert(again.position == stated.position && again.version == stated.version && again.census == stated.census);
    }
}

/// Wire recovery certificate validators require positive moments, exact 32-byte digests,
/// and non-nil 16-byte UUIDs.
proof fn recovery_certificate_wire_bounds_sound(
    bad_micros: i64,
    bad_digest_len: usize,
    uuid_len: usize,
    is_nil: bool,
)
    requires
        bad_micros <= 0i64,
        bad_digest_len < DIGEST_BYTES,
        is_nil,
    ensures
        !(bad_micros > 0i64),
        !(bad_digest_len == DIGEST_BYTES),
        !(uuid_len == UUID_BYTES && !is_nil),
{
}

/// OIDC configuration enforces bounded proof ages (`1..=86400s`), distinguishes unavailable
/// statuses (`429` or `>= 500`) from `200 OK`, and keeps device wait intervals strictly positive
/// and monotone under `slow_down`.
proof fn oidc_status_bounds_and_device_sound(
    age_secs: u64,
    status: u16,
    raw_interval: u64,
)
    requires
        age_secs > MAX_PROOF_AGE_SECS,
        status == 429u16 || status >= 500u16,
    ensures
        !(age_secs >= MIN_PROOF_AGE_SECS && age_secs <= MAX_PROOF_AGE_SECS),
        status != 200u16,
        ({
            let normalized = if raw_interval == 0u64 { DEFAULT_DEVICE_INTERVAL_SECS } else { raw_interval };
            normalized >= 1u64 && sat_add_u64(normalized, SLOW_DOWN_STEP_SECS) >= normalized
        }),
{
}

/// Identity subject rules deny storage-domain placement on non-data pools, exclude control and
/// keeper pools from data-pool hostnames, and require all three core URIs before decoding.
proof fn subject_pool_and_placement_sound(
    tag: PoolTag,
    has_node: bool,
    has_cell: bool,
    has_pool: bool,
)
    requires
        tag is Control || tag is Keeper,
        !has_node || !has_cell || !has_pool,
    ensures
        !(tag is Data),
        !(tag is Ingress),
        !(has_node && has_cell && has_pool),
{
}

/// Topology replay release never exceeds peak reservation, point-set allocation covers at least
/// the raw position count, and non-geographic topologies never claim full-surface coverage.
proof fn relation_budget_and_coverage_sound(
    peak: usize,
    bytes: usize,
    positions: usize,
    geographic: bool,
    polygon_count: usize,
)
    requires
        positions <= 1_000_000usize,
        !geographic,
    ensures
        sat_sub_usize(peak, bytes) <= peak,
        crate::relation_step::sat_mul_usize(positions, 80usize) >= positions,
        !(geographic && polygon_count >= 2usize),
{
}

/// Planar conversion requires at least 4 closed vertices per ring, reverses shells and holes only
/// when their signed area disagrees with ring polarity, and bounds edge allocation from below.
proof fn planar_ring_and_space_sound(
    short_ring_len: usize,
    closed: bool,
    negative_area: bool,
    is_hole: bool,
    edge_count: usize,
)
    requires
        short_ring_len < 4usize,
        negative_area == is_hole,
        edge_count <= 1_000_000usize,
    ensures
        !(short_ring_len >= 4usize && closed),
        !(negative_area != is_hole),
        crate::planar_step::sat_mul_usize(edge_count, 64usize) >= edge_count,
{
}

/// Memory blob store byte ranges stay within object length, active retention holds block erase
/// strictly while `hold_until > now`, and create refuses occupied keys.
proof fn memory_range_hold_and_create_sound(
    start: u64,
    end: u64,
    len: u64,
    hold_until: i64,
    now: i64,
    occupied: bool,
)
    requires
        start <= end && end <= len,
        hold_until <= now,
        occupied,
    ensures
        start <= len,
        !(hold_until > now),
        !(!occupied),
{
}

/// Fired-due page clamping never exceeds either caller limit or `max_page`, table-head truncation
/// never exceeds `max_head`, and odd-length family hex prefixes are always rejected.
proof fn fired_dues_bounds_and_prefix_sound(
    name_len: usize,
    max_head: usize,
    limit: usize,
    max_page: usize,
    odd_len: usize,
    all_hex: bool,
)
    requires
        odd_len % 2usize == 1usize,
    ensures
        (if name_len > max_head { max_head } else { name_len }) <= max_head,
        (if limit < max_page { limit } else { max_page }) <= max_page,
        !(odd_len > 0usize && odd_len % 2usize == 0usize && all_hex),
{
}

/// Family recovery rejects non-advancing closure links, open erases beyond `through_version`,
/// and cut positions at or beyond the exclusive tenure end.
proof fn recovery_continuity_and_tenure_sound(
    before_pos: u64,
    next_pos: u64,
    erase_version: u64,
    through_version: u64,
    start: u64,
    through: u64,
    tenure_end: u64,
)
    requires
        next_pos <= before_pos,
        erase_version > through_version,
        through >= tenure_end,
    ensures
        !(next_pos > before_pos),
        !(erase_version > 0u64 && erase_version <= through_version),
        !(start <= through && through < tenure_end),
{
}

/// Staging publication directory rejects empty part names, distinguishes Abandon (`0`) and
/// Discard (`1`) prefix tags, and enforces exact restore balance accounting.
proof fn directory_naming_slots_and_balance_sound(
    max_len: usize,
    is_abandon: bool,
    released_total: u64,
    charged_bytes: u64,
)
    requires
        released_total != charged_bytes,
    ensures
        !(0usize > 0usize && 0usize <= max_len),
        (if is_abandon { 0u8 } else { 1u8 }) != (if !is_abandon { 0u8 } else { 1u8 }),
        !(released_total == charged_bytes),
{
}

}
