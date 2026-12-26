use crate::admission_step::{
    Kind, declaration_within, interior_slots, kind_depth, kind_member_code, tolerance_rank,
    run_prefix, trajectory_allowance, trajectory_endpoints, trajectory_totals, trajectory_workspace,
    wkb_max_bytes, work_release, work_take,
};
use crate::arc_step::{ortho_axis_slot, ring_edges_adjacent, ring_next_vertex, shift_clamp};
use crate::contributions::{Contributions, components_fit};
use crate::time_step::{Visit, eligible, fresh_pair, intersection, offsets, overlaps, record_pair};
use vstd::prelude::*;

verus! {

/// An admitted duplicate followed by a retraction leaves exactly the previous count.
fn union_duplicate_then_retract(before: Contributions) {
    let one = Contributions::one();
    let gone = one.retracted();
    assert(gone is None);
    if let Some(total) = before.combined(one) {
        let after = total.retracted();
        assert(after is Some);
        let survivor = after.unwrap();
        assert(survivor.count() == before.count());
    }
}

/// Staging two sets of fresh leaves has the same limit as inserting their union at once.
fn union_component_batches(retained: usize, first: usize, second: usize, limit: usize)
    requires retained < limit, first + second <= usize::MAX,
{
    let together = components_fit(retained, first + second, limit);
    if components_fit(retained, first, limit) {
        let rest = components_fit(retained + first, second, limit);
        assert(rest == together);
    } else {
        assert(!together);
    }
}

/// Any common instant survives pruning by every hull enclosing the second motion.
/// The endpoints used for refinement are inside both motions, including a singleton contact.
fn encounter_time_cover(a: [i64; 2], b: [i64; 2], hull: [i64; 2], instant: i64)
    requires
        a@[0] <= a@[1],
        hull@[0] <= b@[0] <= b@[1] <= hull@[1],
{
    let (start, end) = intersection(a, b);
    let retained = overlaps(a, b);
    let visited = overlaps(hull, a);
    assert(retained <==> start <= end);
    assert(retained ==> visited);
    assert((start <= instant <= end) <==>
        (a@[0] <= instant <= a@[1] && b@[0] <= instant <= b@[1]));
    if retained {
        let (elapsed, duration) = offsets(a[0], a[1], end);
        let (first, span) = offsets(b[0], b[1], start);
        assert(0 <= elapsed <= duration && 0 <= first <= span);
    }
}

/// Recording the first visit excludes both a second seam hit and the reverse pair.
fn encounter_pair_once(i: usize, j: usize, seen: usize, a: usize, b: usize) {
    if fresh_pair(i, j, seen, a, b) {
        let duplicate = fresh_pair(i, j, i, a, b);
        let reverse = fresh_pair(j, i, seen, b, a);
        assert(!duplicate && !reverse && a != b);
    }
}

/// Two seam hits consume one slot. Crossing the bound is reported on the first hit.
fn encounter_pair_budget(left: Visit, right: Visit, prior: usize, maximum: usize)
    requires eligible(left, right, prior),
{
    let mut selected = Vec::new();
    let mut seen = prior;
    let exceeded = record_pair(left, right, &mut seen, &mut selected, maximum);
    assert(exceeded == (maximum == 0));
    assert(seen == left.index);
    let again = record_pair(left, right, &mut seen, &mut selected, maximum);
    assert(again == exceeded);
    assert(selected@.len() == 1 && selected@[0] == (left.index, right.index));
}

/// Admission rules out saturation. The slot decision then accounts for every run's endpoints.
fn trajectory_reserves_all_runs<T>(runs: &[Vec<T>], limit: usize, bits: u64) {
    let (points, endpoints) = trajectory_totals(runs);
    if trajectory_allowance(points, runs.len(), limit, bits) {
        let ghost exact = run_prefix(runs@, runs@.len());
        assert(points == exact.0 && endpoints == exact.1);
        let bytes = trajectory_workspace(points, runs.len());
        assert(bytes == (exact.0 + runs@.len()) * 64);
        let slots = interior_slots(endpoints, limit);
        assert((slots is None) == (exact.1 > limit));
        assert(slots matches Some(left) ==> left + exact.1 == limit);
    }
}

/// For an admitted run the scratch charge is exact and the endpoints always fit on their own.
fn trajectory_single_run(points: usize, limit: usize, bits: u64) {
    if trajectory_allowance(points, 1, limit, bits) {
        let bytes = trajectory_workspace(points, 1);
        assert(bytes == points * 64 + 64);
        let endpoints = trajectory_endpoints(points);
        let slots = interior_slots(endpoints, limit);
        assert(slots is Some && endpoints <= points);
        assert(points <= 2 ==> slots == Some((limit - points) as usize));
    }
}

/// A higher tolerance is needed exactly when the kept count would exceed the allowance.
/// Its rank is a valid index in the sorted interior points, even when no slots remain.
fn trajectory_cutoff_fits(endpoints: usize, above: usize, interior: usize, limit: usize)
    requires endpoints <= limit, above <= interior,
{
    let slots = interior_slots(endpoints, limit);
    assert(slots is Some);
    match tolerance_rank(above, slots.unwrap()) {
        Some(rank) => {
            assert(endpoints + above > limit);
            assert(rank < interior && endpoints + rank == limit);
        },
        None => assert(endpoints + above <= limit),
    }
}

/// Taking and immediately releasing the same byte count returns allocation to its prior value.
fn take_then_release_conserves_bytes(used: usize, observed: usize, amount: usize, limit: usize)
    requires used <= limit, amount <= limit - used, observed <= usize::MAX - amount,
{
    let after = work_take(used, amount, limit);
    assert(after == Some((used + amount) as usize));
    let rel = work_release(used + amount, observed + amount, amount);
    assert(rel == Some((used, amount, observed)));
}

fn kind_round_trip(kind: Kind, code: i64) {
    let encoded = kind.wkb_code();
    let decoded = Kind::from_wkb_code(encoded);
    assert(decoded == Some(kind));
    if let Some(parsed) = Kind::from_wkb_code(code) {
        let written = parsed.wkb_code();
        assert(written == code);
    }
    if let Some(member) = kind.member() {
        let outer = kind.depth();
        let inner = member.depth();
        assert(outer == inner + 1);
    }
}

/// Every multipart WKB geometry type has nesting depth one greater than its member type.
fn multipart_depth_exceeds_member_by_one(code: i64)
    requires 4 <= code <= 6,
{
    let member = kind_member_code(code);
    assert(member is Some);
    let m = member.unwrap();
    let d_code = kind_depth(code);
    let d_m = kind_depth(m);
    assert(d_code == d_m + 1);
}

/// 3D WKB bounds are strictly greater than 2D WKB bounds whenever at least one ring or position exists.
fn wkb_3d_exceeds_2d(coordinates: usize, rings: usize, ring_coordinates: usize)
    requires coordinates <= 10_000_000usize, rings <= 10_000_000usize, ring_coordinates <= 10_000_000usize,
{
    let b2 = wkb_max_bytes(coordinates, rings, ring_coordinates, false);
    let b3 = wkb_max_bytes(coordinates, rings, ring_coordinates, true);
    assert(b3 > b2);
}

/// Declaration subsumption is reflexive and transitive.
fn declaration_within_preorder(a_large: bool, b_large: bool, c_large: bool) {
    let r_aa = declaration_within(true, a_large, a_large);
    assert(r_aa);
    if declaration_within(true, a_large, b_large) && declaration_within(true, b_large, c_large) {
        let r_ac = declaration_within(true, a_large, c_large);
        assert(r_ac);
    }
}

/// The S2 `Ortho` slot is always distinct from the largest axis, and clamping is idempotent.
fn ortho_and_clamp_laws(largest: usize, diff: i64)
    requires largest < 3,
{
    let slot = ortho_axis_slot(largest);
    assert(slot < 3 && slot != largest);
    let clamped = shift_clamp(diff);
    let clamped2 = shift_clamp(clamped);
    assert(clamped2 == clamped);
}

/// In any simple ring of `n >= 3` vertices, edge `i` is always adjacent to its successor edge.
fn consecutive_ring_edges_are_adjacent(i: usize, n: usize)
    requires n >= 3, i < n,
{
    let next = ring_next_vertex(i, n);
    if i < next {
        let adj = ring_edges_adjacent(i, next, n);
        assert(adj);
    } else {
        let adj = ring_edges_adjacent(next, i, n);
        assert(adj);
    }
}

}
