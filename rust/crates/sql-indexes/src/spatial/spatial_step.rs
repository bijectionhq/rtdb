//! Options, claim bytes, cover use and posting keys of a spatial index.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an index option comes to. A verdict on a text carries it.
pub(crate) enum OptionVerdict<T> {
    Accepted(T),
    UnknownOption,
    NotText,
    UnknownEncoding(T),
}

/// The constructor of a probe that a claim carries with its operands.
pub(crate) enum ConstructorKind {
    Raw,
    Text,
    GeoJson,
    Point,
    Envelope,
}

/// The expression that a radius comes from.
pub(crate) enum RadiusKind {
    Match,
    DWithin,
    Comparison,
}

/// The literals that a claim carries.
pub(crate) enum LiteralKind {
    Binary,
    Text,
    Number,
    Null,
}

/// What a posting stands for, by the byte after its place.
pub(crate) enum PostingKind {
    /// Its shape has no cover, so every read takes it.
    Residual,
    Covering,
    Corrupt,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn tag_of(kind: LiteralKind) -> u8 {
    match kind {
        LiteralKind::Binary => 0u8,
        LiteralKind::Text => 1u8,
        LiteralKind::Number => 2u8,
        LiteralKind::Null => 3u8,
    }
}

pub(crate) open spec fn kind_of(tag: u8) -> Option<LiteralKind> {
    if tag == 0 {
        Some(LiteralKind::Binary)
    } else if tag == 1 {
        Some(LiteralKind::Text)
    } else if tag == 2 {
        Some(LiteralKind::Number)
    } else if tag == 3 {
        Some(LiteralKind::Null)
    } else {
        None
    }
}

pub(crate) open spec fn constructor_tag_of(kind: ConstructorKind) -> u8 {
    match kind {
        ConstructorKind::Raw => 0u8,
        ConstructorKind::Text => 1u8,
        ConstructorKind::GeoJson => 2u8,
        ConstructorKind::Point => 3u8,
        ConstructorKind::Envelope => 4u8,
    }
}

pub(crate) open spec fn radius_tag_of(kind: RadiusKind) -> u8 {
    match kind {
        RadiusKind::Match => 0u8,
        RadiusKind::DWithin => 1u8,
        RadiusKind::Comparison => 2u8,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 < len <= 128),
))]
pub(crate) fn encoding_name_length(len: usize) -> bool {
    len > 0 && len <= 128
}

/// A spatial index stands over one stored column of the user.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (columns == 1 && !unnamed && !reserved),
))]
pub(crate) fn geometry_column(columns: usize, unnamed: bool, reserved: bool) -> bool {
    columns == 1 && !unnamed && !reserved
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UnknownOption <==> !encoding,
        out is NotText <==> encoding && name is None,
        out is UnknownEncoding <==> encoding && name is Some && !registered,
        out matches OptionVerdict::Accepted(text) ==> name == Some(text),
        out matches OptionVerdict::UnknownEncoding(text) ==> name == Some(text),
))]
pub(crate) fn option_verdict<T>(encoding: bool, name: Option<T>, registered: bool) -> OptionVerdict<T> {
    if !encoding {
        return OptionVerdict::UnknownOption;
    }
    match name {
        None => OptionVerdict::NotText,
        Some(text) => if registered { OptionVerdict::Accepted(text) } else { OptionVerdict::UnknownEncoding(text) },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag_of(kind),
))]
pub(crate) fn literal_tag(kind: LiteralKind) -> u8 {
    match kind {
        LiteralKind::Binary => 0,
        LiteralKind::Text => 1,
        LiteralKind::Number => 2,
        LiteralKind::Null => 3,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == kind_of(tag),
))]
pub(crate) fn literal_kind(tag: u8) -> Option<LiteralKind> {
    match tag {
        0 => Some(LiteralKind::Binary),
        1 => Some(LiteralKind::Text),
        2 => Some(LiteralKind::Number),
        3 => Some(LiteralKind::Null),
        _ => None,
    }
}

/// The byte of a claim that names the constructor of its probe.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == constructor_tag_of(kind),
))]
pub(crate) fn constructor_tag(kind: ConstructorKind) -> u8 {
    match kind {
        ConstructorKind::Raw => 0,
        ConstructorKind::Text => 1,
        ConstructorKind::GeoJson => 2,
        ConstructorKind::Point => 3,
        ConstructorKind::Envelope => 4,
    }
}

/// The constructor that a byte of a claim names, which is the one that [`constructor_tag`] writes as this byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> tag <= 4,
        out matches Some(kind) ==> constructor_tag_of(kind) == tag,
))]
pub(crate) fn constructor_kind(tag: u8) -> Option<ConstructorKind> {
    match tag {
        0 => Some(ConstructorKind::Raw),
        1 => Some(ConstructorKind::Text),
        2 => Some(ConstructorKind::GeoJson),
        3 => Some(ConstructorKind::Point),
        4 => Some(ConstructorKind::Envelope),
        _ => None,
    }
}

/// The byte of a claim that names where its radius comes from.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == radius_tag_of(kind),
))]
pub(crate) fn radius_tag(kind: RadiusKind) -> u8 {
    match kind {
        RadiusKind::Match => 0,
        RadiusKind::DWithin => 1,
        RadiusKind::Comparison => 2,
    }
}

/// The radius that a byte of a claim names, which is the one that [`radius_tag`] writes as this byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> tag <= 2,
        out matches Some(kind) ==> radius_tag_of(kind) == tag,
))]
pub(crate) fn radius_kind(tag: u8) -> Option<RadiusKind> {
    match tag {
        0 => Some(RadiusKind::Match),
        1 => Some(RadiusKind::DWithin),
        2 => Some(RadiusKind::Comparison),
        _ => None,
    }
}

/// Whether the postings bound a distance call. `metric` says whether the metric that the call names is one of the index, and
/// is none where it names none. A named metric measures from the indexed column, so it does not hold with the operands reversed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> match metric {
        None => standard || spatial,
        Some(known) => spatial && known && !reversed,
    },
))]
pub(super) fn distance_form_step(standard: bool, spatial: bool, reversed: bool, metric: Option<bool>) -> bool {
    match metric {
        None => standard || spatial,
        Some(known) => spatial && known && !reversed,
    }
}

/// A claimed radius that the distance predicate refuses leaves the scalar to report it, so it caps no ring.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bounded && !valid { None } else { cap },
))]
pub(super) fn nearest_cap_step<T>(cap: Option<Option<T>>, bounded: bool, valid: bool) -> Option<Option<T>> {
    if bounded && !valid { None } else { cap }
}

/// A ring nominates a row once, and only one that the read can answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (visible && !seen),
))]
pub(super) fn unseen_step(visible: bool, seen: bool) -> bool {
    visible && !seen
}

/// Whether a `spatial_match` call of so many arguments names a radius. None if it is no such call.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(false) <==> arguments == 3,
        out == Some(true) <==> arguments == 4,
))]
pub(crate) fn names_radius(arguments: usize) -> Option<bool> {
    if arguments == 3 {
        Some(false)
    } else if arguments == 4 {
        Some(true)
    } else {
        None
    }
}

/// A search for the nearest shapes grows its own rings, so no fixed cover bounds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bounded && !nearest),
))]
pub(crate) fn coverable(bounded: bool, nearest: bool) -> bool {
    bounded && !nearest
}

/// SQL equality cannot hold on null. Mixed families and bounds such as
/// signed zero need exact SQL comparison even when their atoms differ.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !null && (comparable ==> equal),
))]
pub(crate) fn may_equal(null: bool, comparable: bool, equal: bool) -> bool {
    !null && (!comparable || equal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Residual <==> marker == residual,
        out is Covering <==> marker != residual && marker == covering,
))]
pub(crate) fn posting_kind(marker: u8, residual: u8, covering: u8) -> PostingKind {
    if marker == residual {
        PostingKind::Residual
    } else if marker == covering {
        PostingKind::Covering
    } else {
        PostingKind::Corrupt
    }
}

/// What a claim serves before the shape of its probe is read.
pub(super) enum UnreadCover {
    Nothing,
    Everything,
    /// The shape decides.
    Shape,
}

/// A stored probe has no constructor that could fail, so a null radius or the operation `all` settles it at once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> (tagged && null_radius),
    out is Everything <==> (tagged && !null_radius && every),
))]
pub(super) fn unread_cover_step(tagged: bool, null_radius: bool, every: bool) -> UnreadCover {
    if tagged && null_radius {
        UnreadCover::Nothing
    } else if tagged && every {
        UnreadCover::Everything
    } else {
        UnreadCover::Shape
    }
}

/// Which postings a probe with a shape can reach.
pub(super) enum Reach {
    Nothing,
    /// Only the shapes that have no cover.
    Residual,
    Cells,
}

/// A comparison still evaluates `ST_Distance` on malformed stored values.
/// No admitted distance can satisfy a negative or null upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> null_radius,
    out is Residual <==> (!null_radius && compared && unreachable),
))]
pub(super) fn reach_step(null_radius: bool, compared: bool, unreachable: bool) -> Reach {
    if null_radius {
        Reach::Nothing
    } else if compared && unreachable {
        Reach::Residual
    } else {
        Reach::Cells
    }
}

/// Whether a key or a claim was read to its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (rest == 0),
))]
pub(crate) fn read_whole(rest: usize) -> bool {
    rest == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (matching || distance),
))]
pub(crate) fn registered_scalar(matching: bool, distance: bool) -> bool {
    matching || distance
}

/// The claim header carries a version, a radius flag and the encoding of the probe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (version == 4 && radius <= 1 && encoding <= 1),
    out matches Some((capped, wkb)) ==> capped == (radius == 1) && wkb == (encoding == 1),
))]
pub(super) fn claim_header_step(version: u8, radius: u8, encoding: u8) -> Option<(bool, bool)> {
    if version != 4 || radius > 1 || encoding > 1 { return None; }
    Some((radius != 0, encoding != 0))
}

/// Equality constrains the indexed column by the opposite operand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if names_left { Some(right) } else if names_right { Some(left) } else { None },
))]
pub(super) fn equality_operand_step<T>(left: T, right: T, names_left: bool, names_right: bool) -> Option<T> {
    if names_left { return Some(right); }
    if names_right { Some(left) } else { None }
}

/// An empty list would encode an unrestricted field.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (named && !negated && count > 0),
))]
pub(super) fn membership_step(named: bool, negated: bool, count: usize) -> Option<()> {
    if named && !negated && count != 0 { Some(()) } else { None }
}

/// A posting must end with the exact identity from the signed version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same && trailing == 0)))]
pub(super) fn posting_id_step(same: bool, trailing: usize) -> bool {
    same && read_whole(trailing)
}

/// A null on either side cannot match. A non-bound or a mixed family needs the residual comparison.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!stored_null && !bound_null && ((same_family && bound) ==> equal)),
))]
pub(super) fn posting_atom_step(stored_null: bool, bound_null: bool, same_family: bool, bound: bool, equal: bool) -> bool {
    may_equal(stored_null || bound_null, same_family && bound, equal)
}

/// An ordered claim has to repeat both the order expression's probe and the nearest operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_probe && nearest)))]
pub(super) fn nearest_probe_step(same_probe: bool, nearest: bool) -> bool {
    same_probe && nearest
}

/// Without a prepared WKB probe the scalar must handle the original argument.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!wkb || prepared)))]
pub(super) fn nearest_target_step(wkb: bool, prepared: bool) -> bool {
    prepared || !wkb
}

/// A missing cover drains the complement at the current bound.
/// A cover at the cap is scanned once without advertising a further frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> cover is None,
    out matches Some((next, ranges)) ==> {
        &&& cover == Some(ranges)
        &&& next == if below_cap == Some(false) { None } else { Some(radius) }
    },
))]
pub(super) fn ring_step<T, R>(radius: T, cover: Option<R>, below_cap: Option<bool>) -> Option<(Option<T>, R)> {
    let Some(ranges) = cover else { return None };
    let next = match below_cap {
        Some(false) => None,
        Some(true) | None => Some(radius),
    };
    Some((next, ranges))
}

/// Reversing the indexed and constant arguments reverses a directed predicate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if reversed { inverse } else { direct },
))]
pub(super) fn direction_step<T>(reversed: bool, direct: T, inverse: T) -> T {
    if reversed { inverse } else { direct }
}

/// Only the distance predicate takes a third argument.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> (distance && extra == 1),
    out == Some(false) <==> (!distance && extra == 0),
))]
pub(super) fn distance_arity_step(distance: bool, extra: usize) -> Option<bool> {
    match (distance, extra) {
        (true, 1) => Some(true),
        (false, 0) => Some(false),
        _ => None,
    }
}

pub(super) enum Restriction {
    Cap,
    Narrow,
    Unrestricted,
}

/// Only a radius about the order probe may stop its nearest scan.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Cap <==> (distance && has_radius && order_matches != Some(false)),
    out is Unrestricted <==> (unrestricted && !(out is Cap)),
    out is Narrow <==> (!unrestricted && !(out is Cap)),
))]
pub(super) fn restriction_step(
    distance: bool, has_radius: bool, order_matches: Option<bool>, unrestricted: bool,
) -> Restriction {
    if distance && has_radius && !matches!(order_matches, Some(false)) { return Restriction::Cap; }
    if unrestricted { Restriction::Unrestricted } else { Restriction::Narrow }
}

/// An existing radius wins ties and cannot be displaced by a radius around another probe.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (prior is None || prior == Some((true, true))),
))]
pub(super) fn replace_cap_step(prior: Option<(bool, bool)>) -> bool {
    match prior {
        None => true,
        Some((same_probe, tighter)) => same_probe && tighter,
    }
}

pub(super) enum Selection<O, P> {
    Ordered(O, Option<P>),
    Narrow(P),
}

/// An order with no competing restriction can stand alone.
/// A narrow predicate without a same-probe cap requires an exact sort.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> (order is None && cap is None && narrow is None && unrestricted is None),
    out matches Some(Selection::Ordered(chosen, bound)) ==> {
        &&& order == Some(chosen) && cap == bound
        &&& cap is Some || narrow is None
    },
    out matches Some(Selection::Narrow(chosen)) ==> {
        &&& order is None || (cap is None && narrow is Some)
        &&& Some(chosen) == if cap is Some { cap } else if narrow is Some { narrow } else { unrestricted }
    },
))]
pub(super) fn selection_step<O, P>(order: Option<O>, cap: Option<P>, narrow: Option<P>, unrestricted: Option<P>) -> Option<Selection<O, P>> {
    if let Some(request) = order {
        if cap.is_some() || narrow.is_none() { return Some(Selection::Ordered(request, cap)); }
    }
    match (cap, narrow, unrestricted) {
        (Some(payload), _, _) => Some(Selection::Narrow(payload)),
        (None, Some(payload), _) => Some(Selection::Narrow(payload)),
        (None, None, Some(payload)) => Some(Selection::Narrow(payload)),
        (None, None, None) => None,
    }
}

/// An unsuccessful geometry calculation supplies no restriction on the scan.
/// A successful cover, even an empty one, keeps exactly the ranges it computed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match attempt { Ok(cover) => cover, Err(_) => None },
))]
pub(super) fn cover_result_step<T, E>(attempt: Result<Option<Vec<T>>, E>) -> Option<Vec<T>> {
    match attempt {
        Ok(cover) => cover,
        Err(_) => None,
    }
}
