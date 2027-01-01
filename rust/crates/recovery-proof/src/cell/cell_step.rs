//! What a certified Cell point holds, which cuts a pass admits, and when a regional loss is the declared one.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the prefixes and regions of a database certificate stand against the Cell that names it.
#[derive(Clone, Copy)]
pub struct Place {
    /// Its own prefix lies under the prefix of the Cell.
    pub under: bool,
    /// Its own prefix is the one of the Cell.
    pub whole: bool,
    pub locator_under: bool,
    pub source_served: bool,
    pub partner_served: bool,
}

/// How a declared loss stands against the certified cut that it names.
#[derive(Clone, Copy)]
pub struct Declared {
    pub unnamed: bool,
    pub of_source: bool,
    pub unplaced: bool,
    pub in_place: bool,
    pub to_partner: bool,
    pub of_cut: bool,
}

/// What rules a replacement birth out against the certified point of its source.
#[derive(Clone, Copy)]
pub struct Birth {
    /// It names no replacement database.
    pub unnamed: bool,
    /// The certified point already holds the replacement.
    pub known: bool,
    /// It names no birth digest.
    pub blank: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: certified_cut = RTDB.System.RegionReturn.uniqueOpening
pub open spec fn one_opening(present: bool, repeated: bool) -> bool {
    present && !repeated
}

// lean-link: certified_cut = RTDB.System.RegionReturn.settledAt
pub open spec fn settled_time(covered: i64, bucket: i64, now: i64) -> bool {
    covered <= bucket && bucket <= now
}

// lean-link: certified_cut = RTDB.System.RegionReturn.censusMember
pub open spec fn census_member_spec(behind: bool, has_cut: bool) -> bool {
    has_cut || behind
}

// lean-link: certified_cut = RTDB.System.RegionReturn.retentionMatches
pub open spec fn retention_matches_spec(kept: Option<i64>, held: bool) -> bool {
    match kept {
        Some(_time) => held,
        None => !held,
    }
}

// lean-link: certified_cut = RTDB.System.RegionReturn.censusTime
pub open spec fn census_time_spec(behind: Option<Option<i64>>, held: bool, census: i64) -> Option<i64> {
    match behind {
        Some(earlier) => earlier,
        None => if !held { None } else { Some(census) },
    }
}

// lean-link: certified_cut = RTDB.System.RegionReturn.shipmentSlot
pub open spec fn shipment_slot_spec<T>(admitted: Option<bool>, vacant: Option<T>) -> Option<T> {
    match admitted {
        Some(accepted) => if accepted { vacant } else { None },
        None => None,
    }
}

// lean-link: certified_cut = RTDB.System.RegionReturn.retainedCut
pub open spec fn retained_cut_spec<T>(missed: Option<Option<i64>>, census: i64, cut: Option<T>) -> Option<(i64, T)> {
    match cut {
        None => None,
        Some(row) => match missed {
            None => Some((census, row)),
            Some(prior) => match prior {
                None => None,
                Some(time) => Some((time, row)),
            },
        },
    }
}

// lean-link: certified_cut = RTDB.System.RegionReturn.settledGrant
pub open spec fn settled_grant_spec(source: bool, same_fence: bool, successor: bool) -> bool {
    source && same_fence && successor
}

pub open spec fn later(a: i64, b: i64) -> i64 { if a >= b { a } else { b } }

pub open spec fn admits_place(place: Place) -> bool {
    place.under && !place.whole && place.locator_under && place.source_served && place.partner_served
}

pub open spec fn is_loss(loss: Declared) -> bool {
    !loss.unnamed && loss.of_source && !loss.unplaced && !loss.in_place && loss.to_partner && loss.of_cut
}

pub open spec fn is_birth(birth: Birth) -> bool {
    !birth.unnamed && !birth.known && !birth.blank
}

pub open spec fn open_loss(recorded: Option<(bool, i64)>, expires: i64) -> bool {
    match recorded {
        None => true,
        Some((same, held)) => same && held < expires,
    }
}
}

/// Whether a literal prefix of a regional grant admits `byte`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ((97 <= byte && byte <= 122) || (65 <= byte && byte <= 90) || (48 <= byte && byte <= 57)
        || byte == 47 || byte == 95 || byte == 126 || byte == 45),
))]
pub fn prefix_byte(byte: u8) -> bool {
    match byte {
        b'/' | b'_' | b'~' | b'-' => true,
        _ => (b'0' <= byte && byte <= b'9') || (b'A' <= byte && byte <= b'Z') || (b'a' <= byte && byte <= b'z'),
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Opening<T> {
    Absent,
    Repeated,
    Unique(T),
}

/// A repeated bucket is a witness fault even if its first copy would be expired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Absent <==> first is None,
    out is Repeated <==> first is Some && repeated,
    out is Unique <==> one_opening(first is Some, repeated),
    out matches Opening::Unique(live) ==> first == Some(live),
))]
pub fn opening<T>(first: Option<T>, repeated: bool) -> Opening<T> {
    match first {
        None => Opening::Absent,
        Some(_) if repeated => Opening::Repeated,
        Some(live) => Opening::Unique(live),
    }
}

/// Whether a cut lies in no future: neither past its bucket nor past `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == settled_time(covered, bucket, now),
    out <==> (covered <= bucket && bucket <= now),
    out ==> covered <= now,
))]
pub fn cut_settled(covered: i64, bucket: i64, now: i64) -> bool {
    !(covered > bucket || bucket > now)
}

/// Whether a restore may still select a cut of this version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (version >= floor)))]
pub fn cut_retained(version: u64, floor: u64) -> bool {
    floor <= version
}

/// Whether a point names its Cell and two regions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cell && source && partner && !same_region)))]
pub fn coordinates_named(cell: bool, source: bool, partner: bool, same_region: bool) -> bool {
    if same_region { false } else { cell && source && partner }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admits_place(place)))]
pub fn place_admitted(place: Place) -> bool {
    !place.whole && place.under && place.locator_under && place.source_served && place.partner_served
}

/// The time that selects the bucket of a new image: the later of the census and the commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == later(census, recorded),
    out >= census && out >= recorded,
))]
pub fn bucket_time(census: i64, recorded: i64) -> i64 {
    if census < recorded { recorded } else { census }
}

/// Whether a cut is the image that a pass asks for. `parked` says of a parked database whether the cut is its parked one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (exact && placed && match parked { Some(same) => same, None => timely }),
))]
pub fn image_admitted(exact: bool, parked: Option<bool>, timely: bool, placed: bool) -> bool {
    let selected = match parked {
        Some(same) => same,
        None => timely,
    };
    selected && placed && exact
}

/// Whether a pass certifies a cut: a new image, or the unchanged cut of the point before when none is parked.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (admitted || (!parked && unchanged))))]
pub fn cut_certified(admitted: bool, parked: bool, unchanged: bool) -> bool {
    if parked { admitted } else { admitted || unchanged }
}

/// Only the first certified shipment of a database requested at the barrier gets its slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == shipment_slot_spec(admitted, vacant)))]
pub(crate) fn shipment_slot<T>(admitted: Option<bool>, vacant: Option<T>) -> Option<T> {
    match admitted {
        Some(true) => vacant,
        _ => None,
    }
}

/// Keep a missed database's previous cut together with the time that certified it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retained_cut_spec(missed, census, cut)))]
pub(crate) fn retained_cut<T>(missed: Option<Option<i64>>, census: i64, cut: Option<T>) -> Option<(i64, T)> {
    match (census_time(missed, cut.is_some(), census), cut) {
        (Some(at), Some(held)) => Some((at, held)),
        _ => None,
    }
}

/// Whether a pass certified nothing although its census names a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (certified == 0 && census > 0)))]
pub fn pass_empty(certified: usize, census: usize) -> bool {
    census != 0 && certified == 0
}

/// A database without a cut still reserves its name in the source census.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == census_member_spec(behind, has_cut)))]
pub(crate) fn census_member(behind: bool, has_cut: bool) -> bool {
    behind || has_cut
}

/// A missed database has a retained census time exactly when the manifest holds its cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retention_matches_spec(kept, held)))]
pub(crate) fn retention_matches(kept: Option<i64>, held: bool) -> bool {
    kept.is_some() == held
}

/// The census that certified the cut of a database. `behind` is what the point says of one that its pass did not certify.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == census_time_spec(behind, held, census),
    behind matches Some(kept) ==> out == kept,
    behind is None ==> out == if held { Some(census) } else { None::<i64> },
))]
pub fn census_time(behind: Option<Option<i64>>, held: bool, census: i64) -> Option<i64> {
    match behind {
        Some(kept) => kept,
        None => if held { Some(census) } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_loss(loss)))]
pub fn loss_declared(loss: Declared) -> bool {
    !(loss.unnamed || loss.unplaced || loss.in_place) && loss.of_source && loss.to_partner && loss.of_cut
}

/// The witness must return the requested fence at the immediate successor of the lost generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled_grant_spec(source, same_fence, successor)))]
pub(crate) fn settled_grant(source: bool, same_fence: bool, successor: bool) -> bool {
    successor && source && same_fence
}

/// Whether a Cell still serves the generation that a writer names. A retired Cell serves none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (serving == Some(expected))))]
pub fn writer_serves(serving: Option<u64>, expected: u64) -> bool {
    match serving {
        Some(generation) => generation == expected,
        None => false,
    }
}

/// Whether a loss is still to be admitted: none is recorded, or the same one with an earlier end of its grant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> open_loss(recorded, expires)))]
pub fn loss_unrecorded(recorded: Option<(bool, i64)>, expires: i64) -> bool {
    match recorded {
        Some((same, held)) => if same { expires > held } else { false },
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> is_birth(birth)))]
pub fn birth_certified(birth: Birth) -> bool {
    !(birth.unnamed || birth.known || birth.blank)
}

/// Whether a digest names nothing: each of its bytes is zero.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the fixed length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (forall|at: int| 0 <= at < 32 ==> #[trigger] digest@[at] == 0),
))]
pub fn digest_blank(digest: &[u8; 32]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= 32,
            forall|at: int| 0 <= at < next ==> #[trigger] digest@[at] == 0,
        decreases 32 - next,
    ))]
    while next < 32 {
        if digest[next] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(digest@[next as int] != 0); }
            return false;
        }
        next += 1;
    }
    true
}

/// Whether an installation is at the Cell, the database and the birth that its binding names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (cell && database && birth)))]
pub fn installation_bound(cell: bool, database: bool, birth: bool) -> bool {
    if cell { database && birth } else { false }
}

/// The manifest names a distinct regional pair and accounts for every retained cut exactly once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (cell && source && partner && !same_region && strict_order && retention_agrees),
))]
pub fn manifest_admitted(
    cell: bool, source: bool, partner: bool, same_region: bool, strict_order: bool, retention_agrees: bool,
) -> bool {
    coordinates_named(cell, source, partner, same_region) && strict_order && retention_agrees
}

/// The reader and the witness must name this Cell, with a dated view from the certificate's issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (requested && witnessed && issuer != 0 && issuer == recorded && now > i64::MIN),
))]
pub fn witness_bound(requested: bool, witnessed: bool, issuer: u128, recorded: u128, now: i64) -> bool {
    requested && witnessed && recorded != 0 && recorded == issuer && now != i64::MIN
}

/// A new birth must bind both the source coordinates and the exact database certificate.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (at_cut && same_certificate && is_birth(birth)),
))]
pub fn birth_bound(at_cut: bool, same_certificate: bool, birth: Birth) -> bool {
    at_cut && same_certificate && birth_certified(birth)
}

/// Only the fenced Cell can expose a named replacement through a region of this cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_cell && replacement > 0 && listed),
))]
pub fn exposure_bound(same_cell: bool, replacement: u128, listed: bool) -> bool {
    same_cell && replacement != 0 && listed
}

/// A regional open must name both coordinates of one and the same listed generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (requested == left || requested == right),
))]
pub fn regional_generation(requested: (u128, u64), left: (u128, u64), right: (u128, u64)) -> bool {
    (requested.0 == left.0 && requested.1 == left.1)
        || (requested.0 == right.0 && requested.1 == right.1)
}

/// Only a nonempty collection of refusals fails the Cell. Return the first refusal in manifest order.
#[allow(clippy::indexing_slicing, reason = "The first cut exists after the empty check and the loop stays below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (judged@.len() > 0
        && (forall|i: int| 0 <= i < judged@.len() ==> (#[trigger] judged@[i]) is Err)),
    out matches Some(first) ==> judged@.len() > 0 && judged@[0] == Err(*first),
))]
pub fn collective_refusal<T, E>(judged: &[Result<T, E>]) -> Option<&E> {
    if judged.is_empty() {
        return None;
    }
    let first = match &judged[0] {
        Ok(_) => return None,
        Err(first) => first,
    };
    let mut next = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= next <= judged@.len(),
            judged@[0] == Err(*first),
            forall|i: int| 0 <= i < next ==> (#[trigger] judged@[i]) is Err,
        decreases judged@.len() - next,
    ))]
    while next < judged.len() {
        if judged[next].is_ok() {
            #[cfg(verus_keep_ghost)]
            proof! { assert(judged@[next as int] is Ok); }
            return None;
        }
        next += 1;
    }
    Some(first)
}

/// An absent selection authorizes no manifest, even one whose digest is all zeroes.
#[allow(clippy::indexing_slicing, reason = "Both digests have exactly 32 bytes.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (selected matches Some(held) &&
        (forall|i: int| 0 <= i < 32 ==> #[trigger] held@[i] == candidate@[i])),
))]
pub fn manifest_selected(selected: Option<&[u8; 32]>, candidate: &[u8; 32]) -> bool {
    let held = match selected {
        Some(held) => held,
        None => return false,
    };
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 32,
            selected == Some(held),
            forall|j: int| 0 <= j < i ==> #[trigger] held@[j] == candidate@[j],
        decreases 32 - i,
    ))]
    while i < 32 {
        if held[i] != candidate[i] {
            #[cfg(verus_keep_ghost)]
            proof! {
                if let Some(h) = selected {
                    assert(h@[i as int] != candidate@[i as int]);
                }
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(held@[i as int] != candidate@[i as int]); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn only_a_requested_certified_shipment_gets_a_vacant_slot() {
    assert_eq!(shipment_slot(None, Some(7)), None);
    assert_eq!(shipment_slot(Some(false), Some(7)), None);
    assert_eq!(shipment_slot(Some(true), None::<u8>), None);
    assert_eq!(shipment_slot(Some(true), Some(7)), Some(7));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn repeated_misses_never_redate_a_retained_cut() {
    assert_eq!(retained_cut(None, 11, Some(42)), Some((11, 42)));
    assert_eq!(retained_cut(Some(Some(7)), 11, Some(42)), Some((7, 42)));
    assert_eq!(retained_cut(Some(None), 11, Some(42)), None);
    assert_eq!(retained_cut(Some(Some(7)), 11, None::<u8>), None);
    assert_eq!(retained_cut(None, 11, None::<u8>), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_replacement_name_must_be_absent_from_both_lists() {
    assert!(!census_member(false, false));
    assert!(census_member(true, false));
    assert!(census_member(false, true));
    assert!(census_member(true, true));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_missed_database_keeps_its_own_census_time_or_none() {
    assert!(retention_matches(Some(7), true));
    assert!(retention_matches(None, false));
    assert!(!retention_matches(Some(7), false));
    assert!(!retention_matches(None, true));
    assert_eq!(census_time(Some(Some(7)), true, 11), Some(7));
    assert_eq!(census_time(Some(None), false, 11), None);
    assert_eq!(census_time(None, true, 11), Some(11));
    assert_eq!(census_time(None, false, 11), None);
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_grant_requires_the_source_fence_and_its_successor_generation() {
    assert!(settled_grant(true, true, true));
    assert!(!settled_grant(false, true, true));
    assert!(!settled_grant(true, false, true));
    assert!(!settled_grant(true, true, false));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> depth >= 2 && literal))]
pub(crate) fn regional_prefix(depth: usize, literal: bool) -> bool {
    depth >= 2 && literal
}
