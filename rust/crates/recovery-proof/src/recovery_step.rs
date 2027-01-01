//! Pure Verus-verified bucket validation, certificate inventory/continuity, tenure coverage,
//! revision bounds, manifest cut comparison, and refusal classification decisions for
//! `dr-recovery/src/family_head/recovery.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/recovery-proof` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: witness_record
pub enum Registration {
    Insert,
    Keep,
    Repeated,
    Conflict,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: witness_record = RTDB.Erase.FamilyHead.shipmentStep
pub open spec fn registration_spec(fresh: bool, prior: Option<bool>) -> Registration {
    if !fresh { Registration::Repeated }
    else {
        match prior {
            None => Registration::Insert,
            Some(same) => if same { Registration::Keep } else { Registration::Conflict },
        }
    }
}

// lean-link: witness_record = RTDB.Erase.FamilyHead.belongsToFamily
pub open spec fn bucket_family_matches_spec(domain: bool, founder: bool) -> bool {
    domain && founder
}

// lean-link: certified_cut = RTDB.System.RegionReturn.extentEnd
pub open spec fn advance_extent_spec(before: u64, first: u64, last: u64) -> Option<u64> {
    if first == before + 1 && first <= last { Some(last) } else { None }
}

// lean-link: certified_cut = RTDB.System.RegionReturn.suffixReachesCut
pub open spec fn suffix_reaches_cut_spec(through: u64, certified: u64) -> bool {
    through == certified
}

// lean-link: certified_cut = RTDB.System.RegionReturn.imageMatchesCut
pub open spec fn image_cut_matches_spec(
    same_basis: bool, position: u64, through: u64, time: i64, certified_time: i64,
) -> bool {
    same_basis && position == through && time == certified_time
}

/// Where the first `n` extents end when each begins right after the one before it. `None` once one does not.
#[verifier::opaque]
pub open spec fn extent_end(base: u64, extents: Seq<(u64, u64)>, n: int) -> Option<u64>
    decreases n,
{
    if n <= 0 {
        Some(base)
    } else {
        match extent_end(base, extents, n - 1) {
            Some(before) => advance_extent_spec(before, extents[n - 1].0, extents[n - 1].1),
            None => None,
        }
    }
}

/// No later extent closes a gap.
pub proof fn gap_stays(base: u64, extents: Seq<(u64, u64)>, n: int, m: int)
    requires extent_end(base, extents, n) is None, n <= m,
    ensures extent_end(base, extents, m) is None,
    decreases m - n,
{
    if n < m {
        gap_stays(base, extents, n, m - 1);
        reveal(extent_end);
    }
}

/// Each extent lies above the base and ends at or below the end of the walk.
pub proof fn extent_within(base: u64, extents: Seq<(u64, u64)>, n: int, i: int)
    requires 0 <= i < n, extent_end(base, extents, n) is Some,
    ensures
        base < extents[i].0,
        extents[i].0 <= extents[i].1,
        extents[i].1 <= extent_end(base, extents, n)->0,
    decreases n,
{
    reveal(extent_end);
    assert(extent_end(base, extents, n - 1) is Some);
    if i < n - 1 {
        extent_within(base, extents, n - 1, i);
    } else if n > 1 {
        extent_within(base, extents, n - 1, n - 2);
    } else {
        assert(extent_end(base, extents, 0) == Some(base));
    }
}

/// The extent that holds a position above the base. So an image at the base and its suffix miss none through the cut.
pub proof fn extent_holding(base: u64, extents: Seq<(u64, u64)>, n: int, position: u64) -> (at: int)
    requires 0 <= n, extent_end(base, extents, n) is Some, base < position <= extent_end(base, extents, n)->0,
    ensures 0 <= at < n, extents[at].0 <= position <= extents[at].1,
    decreases n,
{
    reveal(extent_end);
    if n == 0 {
        0
    } else {
        assert(extent_end(base, extents, n - 1) is Some);
        if position <= extent_end(base, extents, n - 1)->0 {
            extent_holding(base, extents, n - 1, position)
        } else {
            n - 1
        }
    }
}

/// An extent ends before every later one begins, so no position is replayed twice.
pub proof fn extents_apart(base: u64, extents: Seq<(u64, u64)>, n: int, i: int, j: int)
    requires 0 <= i < j < n, extent_end(base, extents, n) is Some,
    ensures extents[i].1 < extents[j].0,
{
    if extent_end(base, extents, j + 1) is None {
        gap_stays(base, extents, j + 1, n);
    }
    reveal(extent_end);
    assert(extent_end(base, extents, j) is Some);
    extent_within(base, extents, j, i);
}
}

/// What the extents of a certificate say of the cut that it signs.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Suffix {
    /// An extent does not begin right after the one before it.
    Gap,
    /// The extents end at another position than the signed one.
    Elsewhere,
    Reaches,
}

/// A locator is unique within each listing. Only its identical certificate may occur in both.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == registration_spec(fresh, prior)))]
pub fn registration(fresh: bool, prior: Option<bool>) -> Registration {
    if !fresh { return Registration::Repeated; }
    match prior {
        None => Registration::Insert,
        Some(true) => Registration::Keep,
        Some(false) => Registration::Conflict,
    }
}

#[cfg(test)]
#[test]
fn repeats_in_one_region_are_distinct_from_confirmations_by_the_other() {
    assert_eq!(registration(true, None), Registration::Insert);
    assert_eq!(registration(true, Some(true)), Registration::Keep);
    assert_eq!(registration(true, Some(false)), Registration::Conflict);
    for prior in [None, Some(true), Some(false)] {
        assert_eq!(registration(false, prior), Registration::Repeated);
    }
    assert!(!bucket_family_matches(true, false));
    assert!(!bucket_family_matches(false, true));
    assert!(bucket_family_matches(true, true));
}

/// A lost create reply cannot displace a readable winner. Keep the reply until the caller opens the bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match read {
        Ok(bytes) => Ok((bytes, put)),
        Err(reason) => match put { Err(original) => Err(original), Ok(()) => Err(reason) },
    },
))]
pub fn after_create<T, E>(put: Result<(), E>, read: Result<T, E>) -> Result<(T, Result<(), E>), E> {
    match read {
        Ok(stored) => Ok((stored, put)),
        Err(read_error) => match put {
            Ok(()) => Err(read_error),
            Err(create_error) => Err(create_error),
        },
    }
}

#[cfg(test)]
#[test]
fn readback_keeps_the_stored_seal_or_the_first_failure() {
    assert_eq!(after_create(Err(2), Ok(7)), Ok((7, Err(2))));
    assert_eq!(after_create(Err(2), Err::<u8, _>(3)), Err(2));
    assert_eq!(after_create(Ok(()), Err::<u8, _>(3)), Err(3));
    assert_eq!(after_create::<_, u8>(Ok(()), Ok(7)), Ok((7, Ok(()))));
}

/// Whether a `Bucket`'s metadata fields and capture timestamp lie within its computed policy term.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (
            !founder_nil
            && !class_empty
            && expires_matches
            && at_micros >= term_start
            && at_micros < term_end
        ),
))]
pub fn bucket_fields_valid(
    founder_nil: bool,
    class_empty: bool,
    expires_matches: bool,
    at_micros: i64,
    term_start: i64,
    term_end: i64,
) -> bool {
    !founder_nil
        && !class_empty
        && expires_matches
        && at_micros >= term_start
        && at_micros < term_end
}

/// Whether a `ClosureLink` strictly advances its issuer's position.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (next_pos > before_pos),
))]
pub fn closure_advances_position(before_pos: u64, next_pos: u64) -> bool {
    next_pos > before_pos
}

/// Whether opened plaintext matches an inventoried `Object`'s length and SHA-256 digest.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len_fits_u64 && size_matches && digest_matches),
))]
pub fn object_plaintext_matches(
    len_fits_u64: bool,
    size_matches: bool,
    digest_matches: bool,
) -> bool {
    len_fits_u64 && size_matches && digest_matches
}

/// Whether a recovery object's plaintext length is nonzero.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len > 0u64),
))]
pub fn object_size_nonzero(len: u64) -> bool {
    len > 0
}

/// Whether a recovery cut timestamp does not exceed its bucket admission timestamp.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (through_micros <= bucket_micros),
))]
pub fn cut_time_within_bucket(through_micros: i64, bucket_micros: i64) -> bool {
    through_micros <= bucket_micros
}

/// Whether an optional `open_erase` version lies within `1..=through_version`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!has_open_erase || (erase_version > 0u64 && erase_version <= through_version)),
))]
pub fn open_erase_within_cut(
    has_open_erase: bool,
    erase_version: u64,
    through_version: u64,
) -> bool {
    !has_open_erase || (erase_version > 0 && erase_version <= through_version)
}

/// Whether a `CertificateBody`'s base object spans a single position and names a nonzero revision.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (base_first == base_last && certified_revision > 0u64),
))]
pub fn certificate_base_valid(
    base_first: u64,
    base_last: u64,
    certified_revision: u64,
) -> bool {
    base_first == base_last && certified_revision > 0
}

/// Advance the inclusive end only across a nonempty extent starting at the next position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advance_extent_spec(before, first, last),
        out matches Some(end) ==> before < end && end == last,
))]
pub(crate) fn advance_extent(before: u64, first: u64, last: u64) -> Option<u64> {
    match before.checked_add(1) {
        Some(next) if next == first && first <= last => Some(last),
        _ => None,
    }
}

/// The base or the last suffix extent must end exactly at the signed position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == suffix_reaches_cut_spec(through, certified)))]
pub(crate) fn suffix_reaches_cut(through: u64, certified: u64) -> bool {
    certified == through
}

/// Walks the suffix from the last position of the base image. `extent_holding` and `extents_apart` say what `Reaches` gives:
/// the base and the suffix hold each position above the base through the signed cut, and each once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Reaches) == (extent_end(base, extents@, extents@.len() as int) == Some(certified)),
    (out is Gap) == (extent_end(base, extents@, extents@.len() as int) is None),
))]
pub(crate) fn suffix(base: u64, extents: &[(u64, u64)], certified: u64) -> Suffix {
    let mut through = base;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(extent_end); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= extents@.len(),
            extent_end(base, extents@, i as int) == Some(through),
        decreases extents@.len() - i,
    ))]
    while i < extents.len() {
        let extent = extents[i];
        #[cfg(verus_keep_ghost)]
        proof! { reveal(extent_end); }
        through = match advance_extent(through, extent.0, extent.1) {
            Some(end) => end,
            None => {
                #[cfg(verus_keep_ghost)]
                proof! { gap_stays(base, extents@, i as int + 1, extents@.len() as int); }
                return Suffix::Gap;
            }
        };
        i += 1;
    }
    if suffix_reaches_cut(through, certified) { Suffix::Reaches } else { Suffix::Elsewhere }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_suffix_extends_the_base_without_gaps_overlap_or_wraparound() {
    assert_eq!(advance_extent(7, 8, 11), Some(11));
    assert_eq!(advance_extent(7, 7, 11), None);
    assert_eq!(advance_extent(7, 9, 11), None);
    assert_eq!(advance_extent(7, 8, 7), None);
    assert_eq!(advance_extent(u64::MAX - 1, u64::MAX, u64::MAX), Some(u64::MAX));
    assert_eq!(advance_extent(u64::MAX, 0, 0), None);
    assert!(suffix_reaches_cut(11, 11));
    assert!(!suffix_reaches_cut(10, 11));
    assert!(!suffix_reaches_cut(12, 11));
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_certificate_holds_every_position_through_its_cut_once() {
    assert_eq!(suffix(7, &[], 7), Suffix::Reaches);
    assert_eq!(suffix(7, &[], 8), Suffix::Elsewhere);
    assert_eq!(suffix(7, &[(8, 9), (10, 12)], 12), Suffix::Reaches);
    assert_eq!(suffix(7, &[(8, 9), (10, 12)], 11), Suffix::Elsewhere);
    assert_eq!(suffix(7, &[(8, 9), (11, 12)], 12), Suffix::Gap);
    assert_eq!(suffix(7, &[(8, 9), (9, 12)], 12), Suffix::Gap);
    assert_eq!(suffix(7, &[(9, 9), (8, 12)], 12), Suffix::Gap);
}

/// The basis binds the database and logical version independently of the physical log position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == image_cut_matches_spec(same_basis, position, through, time, certified_time),
))]
pub(crate) fn image_cut_matches(
    same_basis: bool, position: u64, through: u64, time: i64, certified_time: i64,
) -> bool {
    position == through && same_basis && time == certified_time
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn an_image_must_match_the_basis_log_position_and_instant_together() {
    assert!(image_cut_matches(true, 7, 7, -1, -1));
    assert!(!image_cut_matches(false, 7, 7, -1, -1));
    assert!(!image_cut_matches(true, 6, 7, -1, -1));
    assert!(!image_cut_matches(true, 7, 7, -2, -1));
}

/// Whether a keeper-authenticated `Tenure` covers the certificate's domain, database, epoch, and position.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (
            domain_matches
            && db_matches
            && epoch_matches
            && start <= through
            && through < end
        ),
))]
pub fn tenure_covers_cut(
    domain_matches: bool,
    db_matches: bool,
    epoch_matches: bool,
    start: u64,
    through: u64,
    end: u64,
) -> bool {
    domain_matches && db_matches && epoch_matches && start <= through && through < end
}

/// Whether shipment plaintext map excludes the certificate locator and carries `suffix_len + 1` objects.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (
            !contains_cert_locator
            && suffix_len < usize::MAX
            && objects_len == suffix_len + 1usize
        ),
))]
pub fn shipment_inventory_count_ok(
    contains_cert_locator: bool,
    objects_len: usize,
    suffix_len: usize,
) -> bool {
    !contains_cert_locator && suffix_len < usize::MAX && objects_len == suffix_len + 1
}

/// Checked total available-region settlement bound (`window + width + deletion`) in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_none() <==> (window_micros as int + width_micros as int + deletion_micros as int > u64::MAX as int),
        out matches Some(bound) ==> (bound as int == window_micros as int + width_micros as int + deletion_micros as int),
))]
pub fn settlement_bound_micros(
    window_micros: u64,
    width_micros: u64,
    deletion_micros: u64,
) -> Option<u64> {
    match window_micros.checked_add(width_micros) {
        Some(base) => base.checked_add(deletion_micros),
        None => None,
    }
}

/// Whether a certified family revision is nonzero and does not exceed the observed chain tip.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (certified_rev > 0u64 && certified_rev <= tip_rev),
))]
pub fn certified_revision_valid(certified_rev: u64, tip_rev: u64) -> bool {
    certified_rev > 0 && certified_rev <= tip_rev
}

/// Whether a certificate body's cut coordinates match the Cell manifest's `DatabaseCut`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (epoch_ok && through_ok && version_ok && covered_time_ok && bucket_time_ok),
))]
pub fn manifest_cut_matches(
    epoch_ok: bool,
    through_ok: bool,
    version_ok: bool,
    covered_time_ok: bool,
    bucket_time_ok: bool,
) -> bool {
    epoch_ok && through_ok && version_ok && covered_time_ok && bucket_time_ok
}

/// Whether a certificate read failure represents an integrity violation rather than unavailability.
#[cfg_attr(verus_keep_ghost, verus_spec(integrity =>
    ensures
        integrity == (is_fault || is_incorrect || is_missing_object),
))]
pub fn refusal_is_integrity(
    is_fault: bool,
    is_incorrect: bool,
    is_missing_object: bool,
) -> bool {
    is_fault || is_incorrect || is_missing_object
}

/// Whether a bucket belongs to the exact requested family (domain and founder both match).
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == bucket_family_matches_spec(domain_matches, founder_matches),
))]
pub fn bucket_family_matches(domain_matches: bool, founder_matches: bool) -> bool {
    domain_matches && founder_matches
}

/// Whether a restore replacement member UUID is non-nil and not already named in the source manifest.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (!member_is_nil && !manifest_names_member),
))]
pub fn restore_member_valid(member_is_nil: bool, manifest_names_member: bool) -> bool {
    !member_is_nil && !manifest_names_member
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Inventory { Registration, Outside, Repeated, Accept }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Registration <==> reserved,
    out is Outside <==> !reserved && !under,
    out is Repeated <==> !reserved && under && !fresh,
    out is Accept <==> !reserved && under && fresh,
))]
pub(crate) fn inventory_entry(reserved: bool, under: bool, fresh: bool) -> Inventory {
    if reserved { Inventory::Registration }
    else if !under { Inventory::Outside }
    else if !fresh { Inventory::Repeated }
    else { Inventory::Accept }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy)]
pub(crate) enum Header { Late, Erase, Base, Accept }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Late <==> !timely,
    out is Erase <==> timely && !within,
    out is Base <==> timely && within && !valid,
    out is Accept <==> timely && within && valid,
))]
pub(crate) fn header_step(timely: bool, within: bool, valid: bool) -> Header {
    if !timely { Header::Late }
    else if !within { Header::Erase }
    else if !valid { Header::Base }
    else { Header::Accept }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (erase matches Some(v) ==> 0 < v <= through),
))]
pub(crate) fn erase_in_cut(erase: Option<u64>, through: u64) -> bool {
    match erase {
        Some(v) => open_erase_within_cut(true, v, through),
        None => true,
    }
}
