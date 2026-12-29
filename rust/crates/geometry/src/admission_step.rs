//! Pure verified decisions for geometry admission, work-budget accounting, WKB size bounds, and
//! canonical JSON byte sizing.
//!
//! `verification/verus/w7_geometry_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn map_name_char(c: u8) -> bool {
    b'a' <= c <= b'z' || b'A' <= c <= b'Z' || b'0' <= c <= b'9'
        || c == b'_' || c == b'.' || c == b'-'
}

pub open spec fn lower_hex(c: u8) -> bool {
    b'0' <= c <= b'9' || b'a' <= c <= b'f'
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> map_name_char(c),
))]
fn resource_char(c: u8) -> bool {
    (c >= b'a' && c <= b'z') || (c >= b'A' && c <= b'Z') || (c >= b'0' && c <= b'9')
        || c == b'_' || c == b'.' || c == b'-'
}

/// A coordinate map names a single resource, excluding both directory aliases.
#[allow(clippy::indexing_slicing, reason = "Length guards cover the dot names and each loop index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (
        1 <= name@.len() <= 256
        && !(name@.len() == 1 && name@[0] == b'.')
        && !(name@.len() == 2 && name@[0] == b'.' && name@[1] == b'.')
        && forall|i: int| 0 <= i < name@.len() ==> map_name_char(#[trigger] name@[i])
    ),
))]
pub(crate) fn resource_name(name: &[u8]) -> bool {
    if name.is_empty() || name.len() > 256 { return false; }
    if name[0] == b'.' && (name.len() == 1 || (name.len() == 2 && name[1] == b'.')) {
        return false;
    }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(),
            1 <= name@.len() <= 256,
            !(name@.len() == 1 && name@[0] == b'.'),
            !(name@.len() == 2 && name@[0] == b'.' && name@[1] == b'.'),
            forall|i: int| 0 <= i < at ==> map_name_char(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !resource_char(name[at]) { return false; }
        at += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> lower_hex(c),
))]
fn digest_char(c: u8) -> bool {
    (c >= b'0' && c <= b'9') || (c >= b'a' && c <= b'f')
}

/// The content identifier has exactly 64 lowercase hexadecimal digits.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds each digest index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (digest@.len() == 64 &&
        forall|i: int| 0 <= i < digest@.len() ==> lower_hex(#[trigger] digest@[i])),
))]
pub(crate) fn resource_digest(digest: &[u8]) -> bool {
    if digest.len() != 64 { return false; }
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= digest@.len(),
            digest@.len() == 64,
            forall|i: int| 0 <= i < at ==> lower_hex(#[trigger] digest@[i]),
        decreases digest@.len() - at,
    ))]
    while at < digest.len() {
        if !digest_char(digest[at]) { return false; }
        at += 1;
    }
    true
}

/// Remaining budget capacity before saturating at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if used <= limit { (limit - used) as usize } else { 0usize },
))]
pub(crate) fn work_remaining(limit: usize, used: usize) -> usize {
    if used <= limit { limit - used } else { 0 }
}

/// Checked budget debit: advances `used` by `amount` only while the sum stays within `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (used <= limit && amount <= limit - used),
        out matches Some(next) ==> next == used + amount,
))]
pub(crate) fn work_take(used: usize, amount: usize, limit: usize) -> Option<usize> {
    if used > limit || amount > limit - used {
        return None;
    }
    Some(used + amount)
}

/// Checked budget release: returns `(new_allocated, released_observed, new_observed)` when `bytes <= allocated`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> bytes > allocated,
        out matches Some((new_alloc, rel_obs, new_obs)) ==> {
            &&& bytes <= allocated
            &&& new_alloc + bytes == allocated
            &&& rel_obs == if bytes <= observed { bytes } else { observed }
            &&& new_obs + rel_obs == observed
        },
))]
pub(crate) fn work_release(allocated: usize, observed: usize, bytes: usize) -> Option<(usize, usize, usize)> {
    if bytes > allocated {
        return None;
    }
    let rel_obs = if bytes <= observed { bytes } else { observed };
    Some((allocated - bytes, rel_obs, observed - rel_obs))
}

/// High-water mark after an allocation reaches `allocated`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= peak && out >= allocated && (out == peak || out == allocated),
))]
pub(crate) fn work_peak(peak: usize, allocated: usize) -> usize {
    if allocated > peak { allocated } else { peak }
}

/// Clamps a caller-requested work limit to the tier ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= requested && out <= max_limit && (out == requested || out == max_limit),
))]
pub(crate) fn work_clamp_limit(requested: usize, max_limit: usize) -> usize {
    if requested < max_limit { requested } else { max_limit }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: spatial_distance = RTDB.Query.Binary64.simplificationRequest
pub open spec fn trajectory_allowance_spec(points: usize, runs: usize, limit: usize, bits: u64) -> bool {
    points <= 10000 && runs <= 10000 && 2 <= limit && limit <= 10000
        && (bits <= 4681608360884174848 || bits == 9223372036854775808)
}

// lean-link: spatial_distance = RTDB.Query.Binary64.trajectoryEndpoints
pub open spec fn trajectory_endpoints_spec(points: usize) -> usize {
    if points <= 2 { points } else { 2 }
}

// lean-link: spatial_distance = RTDB.Query.Binary64.toleranceRank
pub open spec fn tolerance_rank_spec(above: usize, slots: usize) -> Option<usize> {
    if slots < above { Some(slots) } else { None }
}

/// Exact point and mandatory endpoint counts over the first `n` runs.
#[verifier::opaque]
pub open spec fn run_prefix<T>(runs: Seq<Vec<T>>, n: nat) -> (nat, nat)
    recommends n <= runs.len(),
    decreases n,
{
    if n == 0 { (0, 0) }
    else {
        let prior = run_prefix(runs, (n - 1) as nat);
        let length = runs[n - 1]@.len();
        (prior.0 + length, prior.1 + (if length < 2 { length } else { 2nat }))
    }
}

pub open spec fn capped_run_total(total: nat) -> nat {
    if total > usize::MAX { usize::MAX as nat } else { total }
}
}

/// A simplification request admits either zero and at most 100,000 metres.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> trajectory_allowance_spec(points, runs, limit, bits),
))]
pub(crate) fn trajectory_allowance(points: usize, runs: usize, limit: usize, bits: u64) -> bool {
    points <= 10_000 && runs <= 10_000 && limit >= 2 && limit <= 10_000
        && (bits <= 0x40f8_6a00_0000_0000 || bits == 0x8000_0000_0000_0000)
}

/// Each run has a header even if it has no points.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if (points + runs) * 64 > usize::MAX { usize::MAX as int } else { (points + runs) * 64 },
))]
pub(crate) fn trajectory_workspace(points: usize, runs: usize) -> usize {
    points.saturating_add(runs).saturating_mul(64)
}

/// Reserve the first and last positions once each, including a shared singleton.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == trajectory_endpoints_spec(points),
        out == if points <= 2 { points } else { 2usize },
))]
pub(crate) fn trajectory_endpoints(points: usize) -> usize {
    if points < 2 { points } else { 2 }
}

/// Count a run's points and its mandatory slots together, before reserving any workspace.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the run index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == capped_run_total(run_prefix(runs@, runs@.len()).0),
        out.1 == capped_run_total(run_prefix(runs@, runs@.len()).1),
        run_prefix(runs@, runs@.len()).1 <= run_prefix(runs@, runs@.len()).0,
        run_prefix(runs@, runs@.len()).1 <= 2 * runs@.len(),
        out.1 <= out.0,
))]
pub(crate) fn trajectory_totals<T>(runs: &[Vec<T>]) -> (usize, usize) {
    let mut at = 0usize;
    let mut points = 0usize;
    let mut endpoints = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(run_prefix(runs@, 0) == (0nat, 0nat)) by { reveal(run_prefix); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= runs@.len(),
            points == capped_run_total(run_prefix(runs@, at as nat).0),
            endpoints == capped_run_total(run_prefix(runs@, at as nat).1),
            run_prefix(runs@, at as nat).1 <= run_prefix(runs@, at as nat).0,
            run_prefix(runs@, at as nat).1 <= 2 * at,
        decreases runs@.len() - at,
    ))]
    while at < runs.len() {
        let length = runs[at].len();
        let mandatory = trajectory_endpoints(length);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(run_prefix);
            let prior = run_prefix(runs@, at as nat);
            let next = run_prefix(runs@, (at + 1) as nat);
            assert(next.0 == prior.0 + length);
            assert(next.1 == prior.1 + mandatory);
        }
        points = points.saturating_add(length);
        endpoints = endpoints.saturating_add(mandatory);
        at += 1;
    }
    (points, endpoints)
}

/// Interior points can only use slots left after all endpoints have been reserved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> endpoints > limit,
        out matches Some(slots) ==> slots + endpoints == limit,
))]
pub(crate) fn interior_slots(endpoints: usize, limit: usize) -> Option<usize> {
    if endpoints > limit { None } else { Some(limit - endpoints) }
}

/// In descending order, the first point beyond the available slots sets the new tolerance.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == tolerance_rank_spec(above, slots),
        out is None <==> above <= slots,
        out matches Some(rank) ==> rank == slots && rank < above,
))]
pub(crate) fn tolerance_rank(above: usize, slots: usize) -> Option<usize> {
    if above > slots { Some(slots) } else { None }
}

/// Whether a declaration of `(same_space, self_large)` is subsumed by `(other_large)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_space && (!self_large || other_large)),
))]
pub(crate) fn declaration_within(same_space: bool, self_large: bool, other_large: bool) -> bool {
    same_space && (!self_large || other_large)
}

/// Largest WKB byte length of one geometry within a tier's limits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        coordinates <= 10_000_000usize,
        rings <= 10_000_000usize,
        ring_coordinates <= 10_000_000usize,
    ensures ({
        let stride: int = if z { 24 } else { 16 };
        out as int == coordinates as int * stride + rings as int * 4 + (ring_coordinates as int + 1) * (9 + stride)
    }),
))]
pub(crate) fn wkb_max_bytes(coordinates: usize, rings: usize, ring_coordinates: usize, z: bool) -> usize {
    let stride: usize = if z { 24 } else { 16 };
    coordinates * stride + rings * 4 + (ring_coordinates + 1) * (9 + stride)
}

/// Limit enforced for each `TierBound` discriminant (`0..=8`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires tag <= 8,
    ensures
        (tag == 0 || tag == 6) ==> out == ring_coordinates,
        tag == 1 ==> out == coordinates,
        tag == 2 ==> out == rings,
        tag == 3 ==> out == bytes,
        tag == 4 ==> out == work_steps,
        tag == 5 ==> out == allocated_bytes,
        tag == 7 ==> out == 16usize,
        tag == 8 ==> out == wkb_bytes,
))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn tier_bound_limit(
    tag: u8,
    ring_coordinates: usize,
    coordinates: usize,
    rings: usize,
    bytes: usize,
    work_steps: usize,
    allocated_bytes: usize,
    wkb_bytes: usize,
) -> usize {
    if tag == 0 || tag == 6 {
        ring_coordinates
    } else if tag == 1 {
        coordinates
    } else if tag == 2 {
        rings
    } else if tag == 3 {
        bytes
    } else if tag == 4 {
        work_steps
    } else if tag == 5 {
        allocated_bytes
    } else if tag == 7 {
        16
    } else {
        wkb_bytes
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PointForm {
    Empty,
    Wrapped,
    Bare,
}

/// MultiPoint permits both coordinate syntaxes and an explicit empty member.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Empty <==> empty,
    out is Wrapped <==> (!empty && parenthesized),
    out is Bare <==> (!empty && !parenthesized),
))]
pub(crate) fn point_form_step(empty: bool, parenthesized: bool) -> PointForm {
    if empty { PointForm::Empty } else if parenthesized { PointForm::Wrapped } else { PointForm::Bare }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ListSite {
    Body,
    Member,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ListForm {
    EmptyBody,
    EmptyMember,
    Delimited,
}

/// Only a geometry body needs a separator between its type and EMPTY.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is EmptyBody <==> (count == 0 && site is Body),
    out is EmptyMember <==> (count == 0 && site is Member),
    out is Delimited <==> count > 0,
))]
pub(crate) fn list_form_step(site: ListSite, count: usize) -> ListForm {
    if count != 0 { return ListForm::Delimited; }
    match site {
        ListSite::Body => ListForm::EmptyBody,
        ListSite::Member => ListForm::EmptyMember,
    }
}

/// A GeoJSON geometry type, in the profile's canonical order.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "bindings", derive(ts_rs::TS))]
#[cfg_attr(feature = "bindings", ts(rename = "GeometryKind"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum Kind {
    Point,
    MultiPoint,
    LineString,
    MultiLineString,
    Polygon,
    MultiPolygon,
    GeometryCollection,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn names_kind(code: i64, kind: Kind) -> bool {
    ||| code == 1 && kind is Point
    ||| code == 2 && kind is LineString
    ||| code == 3 && kind is Polygon
    ||| code == 4 && kind is MultiPoint
    ||| code == 5 && kind is MultiLineString
    ||| code == 6 && kind is MultiPolygon
    ||| code == 7 && kind is GeometryCollection
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    /// Nesting depth of a position (geometry.py `_DEPTH`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            Kind::Point => 1usize,
            Kind::LineString | Kind::MultiPoint => 2usize,
            Kind::Polygon | Kind::MultiLineString => 3usize,
            Kind::MultiPolygon => 4usize,
            Kind::GeometryCollection => 0usize,
        },
    ))]
    pub fn depth(self) -> usize {
        kind_depth(self.wkb_code())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures names_kind(out, self), 1 <= out <= 7,
    ))]
    pub fn wkb_code(self) -> i64 {
        match self {
            Kind::Point => 1,
            Kind::LineString => 2,
            Kind::Polygon => 3,
            Kind::MultiPoint => 4,
            Kind::MultiLineString => 5,
            Kind::MultiPolygon => 6,
            Kind::GeometryCollection => 7,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> (1 <= code <= 7),
            out matches Some(kind) ==> names_kind(code, kind),
    ))]
    pub fn from_wkb_code(code: i64) -> Option<Self> {
        Some(match code {
            1 => Kind::Point,
            2 => Kind::LineString,
            3 => Kind::Polygon,
            4 => Kind::MultiPoint,
            5 => Kind::MultiLineString,
            6 => Kind::MultiPolygon,
            7 => Kind::GeometryCollection,
            _ => return None,
        })
    }

    /// The member type of a multipart type (`kind[5:]`).
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            Kind::MultiPoint => Some(Kind::Point),
            Kind::MultiLineString => Some(Kind::LineString),
            Kind::MultiPolygon => Some(Kind::Polygon),
            _ => None,
        },
    ))]
    pub fn member(self) -> Option<Self> {
        match kind_member_code(self.wkb_code()) {
            Some(code) => Self::from_wkb_code(code),
            None => None,
        }
    }
}

/// Coordinate nesting depth for a WKB geometry type code (`1..=7`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= code <= 7,
    ensures
        (code == 1) ==> out == 1usize,
        (code == 2 || code == 4) ==> out == 2usize,
        (code == 3 || code == 5) ==> out == 3usize,
        (code == 6) ==> out == 4usize,
        (code == 7) ==> out == 0usize,
))]
pub(crate) fn kind_depth(code: i64) -> usize {
    if code == 1 {
        1
    } else if code == 2 || code == 4 {
        2
    } else if code == 3 || code == 5 {
        3
    } else if code == 6 {
        4
    } else {
        0
    }
}

/// Member type code of a multipart WKB type code (`4..=6`), or `None` for single/collection types.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= code <= 7,
    ensures
        code == 4 ==> out == Some(1i64),
        code == 5 ==> out == Some(2i64),
        code == 6 ==> out == Some(3i64),
        (code <= 3 || code == 7) ==> out is None,
))]
pub(crate) fn kind_member_code(code: i64) -> Option<i64> {
    if code == 4 {
        Some(1)
    } else if code == 5 {
        Some(2)
    } else if code == 6 {
        Some(3)
    } else {
        None
    }
}

/// Whether recursion `depth` is within the allowed ceiling `max_depth`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (depth <= max_depth),
))]
pub(crate) fn admit_depth_ok(depth: usize, max_depth: usize) -> bool {
    depth <= max_depth
}

/// Whether a GeoJSON object's member keys are valid for its kind.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!has_unsupported && !(is_collection && has_coords) && !(!is_collection && has_geoms)),
))]
pub(crate) fn object_members_ok(
    is_collection: bool,
    has_unsupported: bool,
    has_coords: bool,
    has_geoms: bool,
) -> bool {
    if has_unsupported {
        return false;
    }
    if is_collection && has_coords {
        return false;
    }
    if !is_collection && has_geoms {
        return false;
    }
    true
}

/// Expected number of ordinates in one admitted position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if has_heights { 3usize } else { 2usize },
))]
pub(crate) fn position_arity(has_heights: bool) -> usize {
    if has_heights { 3 } else { 2 }
}

/// Minimum number of positions in a non-empty line or closed ring.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if is_ring { 4usize } else { 2usize },
))]
pub(crate) fn line_min_positions(is_ring: bool) -> usize {
    if is_ring { 4 } else { 2 }
}

/// Saturating accumulation step for one `GeometryCollection` member against tier bounds.
/// Returns `Err(0)` for component bound, `Err(1)` for position bound, `Err(2)` for ring bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let nc = if components > usize::MAX - add_components { usize::MAX as int } else { components + add_components };
        let np = if positions > usize::MAX - add_positions { usize::MAX as int } else { positions + add_positions };
        let nr = if rings > usize::MAX - add_rings { usize::MAX as int } else { rings + add_rings };
        match out {
            Ok((c, p, r)) => c == nc && p == np && r == nr
                && c <= max_components && p <= max_positions && r <= max_rings,
            Err(code) => (code == 0 && nc > max_components)
                || (code == 1 && nc <= max_components && np > max_positions)
                || (code == 2 && nc <= max_components && np <= max_positions && nr > max_rings),
        }
    }),
))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn collection_step(
    components: usize,
    positions: usize,
    rings: usize,
    add_components: usize,
    add_positions: usize,
    add_rings: usize,
    max_components: usize,
    max_positions: usize,
    max_rings: usize,
) -> Result<(usize, usize, usize), u8> {
    let nc = if components > usize::MAX - add_components { usize::MAX } else { components + add_components };
    if nc > max_components {
        return Err(0);
    }
    let np = if positions > usize::MAX - add_positions { usize::MAX } else { positions + add_positions };
    let nr = if rings > usize::MAX - add_rings { usize::MAX } else { rings + add_rings };
    if np > max_positions {
        return Err(1);
    }
    if nr > max_rings {
        return Err(2);
    }
    Ok((nc, np, nr))
}

/// Byte length of one Unicode scalar `code` (with UTF-8 byte length `utf8_len`) inside a JSON string.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= utf8_len <= 4,
    ensures
        1 <= out <= 6,
        (code == 0x22 || code == 0x5c || code == 0x0a || code == 0x0d || code == 0x09 || code == 0x08 || code == 0x0c)
            ==> out == 2usize,
        (code < 0x20 && code != 0x0a && code != 0x0d && code != 0x09 && code != 0x08 && code != 0x0c)
            ==> out == 6usize,
        (code >= 0x20 && code != 0x22 && code != 0x5c) ==> out == utf8_len,
))]
pub(crate) fn json_char_escaped_len(code: u32, utf8_len: usize) -> usize {
    if code == 0x22 || code == 0x5c || code == 0x0a || code == 0x0d || code == 0x09 || code == 0x08 || code == 0x0c {
        2
    } else if code < 0x20 {
        6
    } else {
        utf8_len
    }
}

/// Unsigned decimal body length in ECMAScript `Number::toString` for `count` significant digits,
/// decimal position `point`, and `exp_digits` digits in `|point - 1|`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= count <= 17, -400 <= point <= 400, 1 <= exp_digits <= 4,
    ensures
        out >= count,
        (1 <= point && point <= 21) ==> out == (if point as int >= count + if count > point as int { 1int } else { 0int } { point as int } else { count + if count > point as int { 1int } else { 0int } }),
        (-5 <= point && point <= 0) ==> out == 2 + (-point) as usize + count,
        (point < -5 || point > 21) ==> out == count + (if count > 1 { 1usize } else { 0usize }) + 2 + exp_digits,
))]
pub(crate) fn json_number_body_len(count: usize, point: i32, exp_digits: usize) -> usize {
    if 1 <= point && point <= 21 {
        let p = point as usize;
        let with_dot = count + if count > p { 1 } else { 0 };
        if p >= with_dot { p } else { with_dot }
    } else if -5 <= point && point <= 0 {
        2 + (-point) as usize + count
    } else {
        count + if count > 1 { 1 } else { 0 } + 2 + exp_digits
    }
}

/// Whether a deduplicated projected line collapses to a single point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (deduped_len == 1),
))]
pub(crate) fn ground_line_collapses(deduped_len: usize) -> bool {
    deduped_len == 1
}
