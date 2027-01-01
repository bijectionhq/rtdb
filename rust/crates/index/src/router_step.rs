//! Pure verified validation, stride, split-bound, and ownership steps for `router.rs`.
//!
//! Covers dimension bounds, training population thresholds, decoded router validity,
//! calibration sample classification and probe stride ceiling division, trial wire bounds,
//! tree split eligibility and partition bounds, branch count summation, and owner calibration checks.
//!
//! `verification/verus/w12_fcfvi_steps` mounts this file and `rust/crates/index` verifies it in place.

#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a router's vector dimension lies in `1..=max_dimensions`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (dimensions >= 1usize && dimensions <= max_dimensions),
))]
pub fn dimensions_valid(dimensions: usize, max_dimensions: usize) -> bool {
    dimensions >= 1 && dimensions <= max_dimensions
}

/// Whether a place's population exceeds the flat-routing threshold and warrants training a router.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (population_len > flat_population),
))]
pub fn population_trains_router(population_len: usize, flat_population: usize) -> bool {
    population_len > flat_population
}

/// Whether a decoded router root holds more points than the flat threshold and is not a single leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > flat_population && !is_leaf),
))]
pub fn decoded_router_valid(count: u64, flat_population: u64, is_leaf: bool) -> bool {
    count > flat_population && !is_leaf
}

/// Classification of a calibration sample vector count before running neighbour probes.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SampleStatus {
    TooLarge,
    Trivial,
    Measure,
}

/// Classifies whether a calibration sample exceeds `max_sample`, has fewer than 2 points, or can be measured.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is TooLarge <==> (sample_len > max_sample),
        out is Trivial <==> (sample_len <= max_sample && sample_len < 2usize),
        out is Measure <==> (sample_len <= max_sample && sample_len >= 2usize),
))]
pub fn calibration_sample_status(sample_len: usize, max_sample: usize) -> SampleStatus {
    if sample_len > max_sample {
        SampleStatus::TooLarge
    } else if sample_len < 2 {
        SampleStatus::Trivial
    } else {
        SampleStatus::Measure
    }
}

/// Computes the ceiling stride `ceil(sample_len / max_probes)` used to step across calibration probes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires max_probes > 0usize,
    ensures
        ((out as int) * (max_probes as int)) >= (sample_len as int),
        (((out as int) - 1) * (max_probes as int)) < (sample_len as int),
        sample_len > 0usize ==> out >= 1usize,
))]
pub fn calibration_probe_stride(sample_len: usize, max_probes: usize) -> usize {
    let q = sample_len / max_probes;
    let r = sample_len % max_probes;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(
            (q as int) * (max_probes as int) + (r as int) == (sample_len as int)
            && 0 <= r as int && (r as int) < (max_probes as int)
            && (r != 0usize ==> (q as int) + 1 <= (usize::MAX as int))
            && (r != 0usize ==> ((q as int) + 1) * (max_probes as int) >= (sample_len as int))
            && (r != 0usize ==> (q as int) * (max_probes as int) < (sample_len as int))
            && (r == 0usize ==> ((q as int) - 1) * (max_probes as int) < (sample_len as int))
            && (r == 0usize && sample_len > 0usize ==> q >= 1usize)
        ) by (nonlinear_arith)
            requires
                q == sample_len / max_probes,
                r == sample_len % max_probes,
                max_probes > 0usize,
                sample_len <= usize::MAX;
    }
    if r == 0 {
        q
    } else {
        q + 1
    }
}

/// Whether a decoded calibration trial header's probe count is within `max_probes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (probes <= max_probes),
))]
pub fn trial_probes_valid(probes: usize, max_probes: usize) -> bool {
    probes <= max_probes
}

/// Whether a decoded calibration trial's neighbour count lies in `1..=max_neighbours`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (neighbours >= 1usize && neighbours <= max_neighbours),
))]
pub fn trial_neighbours_valid(neighbours: usize, max_neighbours: usize) -> bool {
    neighbours >= 1 && neighbours <= max_neighbours
}

/// Whether a decoded calibration cell position lies in `1..=leaves`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (cells > 0u16 && (cells as usize) <= leaves),
))]
pub fn trial_cell_position_valid(cells: u16, leaves: usize) -> bool {
    cells > 0 && (cells as usize) <= leaves
}

/// Whether a router training node has remaining depth and enough points for two minimum-size leaves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires min_leaf <= usize::MAX / 2,
    ensures out <==> (depth > 0usize && points_len >= 2usize * min_leaf),
))]
pub fn node_can_split(depth: usize, points_len: usize, min_leaf: usize) -> bool {
    depth > 0 && points_len >= 2 * min_leaf
}

/// Whether a candidate split index partitions `count` points into two leaves of at least `min_leaf`
/// with a strict projection gap across the boundary.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count >= min_leaf && split_at >= min_leaf && split_at <= count - min_leaf && strictly_less),
))]
pub fn split_position_valid(
    split_at: usize,
    count: usize,
    min_leaf: usize,
    strictly_less: bool,
) -> bool {
    count >= min_leaf && split_at >= min_leaf && split_at <= count - min_leaf && strictly_less
}

/// Checked sum of child point counts when decoding a router branch node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(total) ==> total as int == left_count as int + right_count as int,
        out is None ==> left_count as int + right_count as int > u64::MAX as int,
))]
pub fn branch_count_sum(left_count: u64, right_count: u64) -> Option<u64> {
    left_count.checked_add(right_count)
}

/// Whether a committed router's calibration belongs to `database` (present and unattributed or matching).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_calibration && (!has_measured_in || owner_matches)),
))]
pub fn calibrated_by_owner(
    has_calibration: bool,
    has_measured_in: bool,
    owner_matches: bool,
) -> bool {
    has_calibration && (!has_measured_in || owner_matches)
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NodeHeader {
    Leaf,
    Branch(usize),
    Invalid,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Leaf <==> tag == 0,
        out is Branch <==> (tag == 1 && depth > 0),
        out matches NodeHeader::Branch(child) ==> child as int + 1 == depth as int,
        out is Invalid <==> (tag > 1 || (tag == 1 && depth == 0)),
))]
pub fn node_header(tag: u8, depth: usize) -> NodeHeader {
    match tag {
        0 => NodeHeader::Leaf,
        1 if depth > 0 => NodeHeader::Branch(depth - 1),
        _ => NodeHeader::Invalid,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count >= minimum,
))]
pub fn leaf_admitted(count: u64, minimum: u64) -> bool {
    count >= minimum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!zero_norm && !excess_norm && !outside),
))]
pub fn split_admitted(zero_norm: bool, excess_norm: bool, outside: bool) -> bool {
    !(zero_norm || excess_norm || outside)
}

#[test]
fn decoding_spends_depth_only_on_branches_and_accepts_the_minimum_leaf() {
    assert_eq!(node_header(0, 0), NodeHeader::Leaf);
    assert_eq!(node_header(1, 0), NodeHeader::Invalid);
    assert_eq!(node_header(1, 1), NodeHeader::Branch(0));
    assert_eq!(node_header(2, 1), NodeHeader::Invalid);
    assert!(leaf_admitted(64, 64));
    assert!(!leaf_admitted(63, 64));
    assert!(split_admitted(false, false, false));
    assert!(!split_admitted(false, false, true));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> actual == declared,
))]
pub(super) fn point_fits(actual: usize, declared: usize) -> bool {
    actual == declared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> candidate != probe,
))]
pub(super) fn neighbour(candidate: usize, probe: usize) -> bool {
    candidate != probe
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if count >= minimum { Some(count) } else { None },
))]
pub(super) fn leaf_count(count: u64, minimum: u64) -> Option<u64> {
    if leaf_admitted(count, minimum) { Some(count) } else { None }
}
