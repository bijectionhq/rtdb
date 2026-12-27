//! What time and later writes do to a session's claim.
//!
//! A claim read some row versions at one instant and the commit judges them at another. A version changes the claim if it
//! was written after the claim's cut (`written_after`), or if its valid time begins or ends between the two instants
//! (`crosses_boundary`), or if its lifetime does. [`unchanged`] asks this of each version that a claim covers.
//! An erase need not write a version, so [`erase_after`] asks what the head knows of erases. The two together let a claim
//! over a row be judged on the versions that stood at its cut and those written since, without the ones that had ended.
//! `verification/verus/claim_step` mounts this file; the link area `claim_step` proves `crosses`,
//! `boundary` and `later` equal to those of Lean `RTDB.Writer.SessionClaim`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;
#[cfg(verus_keep_ghost)]
use rtdb_domain::liveness::live;

use rtdb_domain::liveness::expiry_live_at;
use std::cmp::Ordering;

/// The cut of a claim, the instants its statements judged rows at, and the commit time.
pub struct Judged {
    pub position: u64,
    pub time: i64,
    pub live_at: i64,
    pub valid_at: i64,
    pub now: i64,
}

/// The times of one stored version.
pub struct Seen {
    pub written: Option<u64>,
    pub written_at: i64,
    pub lower: i64,
    pub upper: i64,
    pub expires: Option<i64>,
}

/// What the head shows of an erase that may have taken a version which a claim read. Positions are those of this history.
#[derive(Clone, Copy)]
// lean-link: claim_step
pub enum EraseSeen {
    /// Ledger entries of erases up to this position are retired, so none of them names its rows any more.
    Retired(u64),
    /// An erase closed its units here and has yet to name the rows that it took.
    Closing(u64),
    /// A ledger entry names the row. The position is that of its erase, or none if this history has not reflected it yet.
    Entry(Option<u64>),
    /// A mask hides the version since this position. A version that a ledger entry names too is judged by the entry, since
    /// the position of its mask may belong to another line.
    Mask { at: u64, named: bool },
    /// The erase wrote a record of the row.
    Record { written: Option<u64>, written_at: i64 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// `edge` lies after `start` and no later than `end`.
// lean-link: claim_step = RTDB.Writer.SessionClaim.crosses
pub open spec fn crosses(start: i64, end: i64, edge: i64) -> bool { start < edge && edge <= end }

/// A valid time that begins at `lower` and ends before `upper` begins or ends between the two instants.
// lean-link: claim_step = RTDB.Writer.SessionClaim.boundary
pub open spec fn boundary(start: i64, end: i64, lower: i64, upper: i64) -> bool {
    crosses(start, end, lower) || crosses(start, end, upper)
}

// lean-link: claim_step = RTDB.Writer.SessionClaim.numbered
pub open spec fn numbered_spec(transaction: i64) -> Option<nat> {
    if transaction < 0 { None } else { Some(transaction as nat) }
}

/// The version was written after the cut `(position, time)`: by its position where it has one, else by its system time.
// lean-link: claim_step = RTDB.Writer.SessionClaim.later
pub open spec fn later(position: u64, time: i64, written: Option<u64>, written_at: i64) -> bool {
    match written {
        Some(place) => position < place,
        None => time < written_at,
    }
}

/// Nothing about the version differs between what the claim read and what the commit finds: it was not written after the
/// cut, its valid time neither begins nor ends between the two instants, whichever is later, and its lifetime does not.
pub open spec fn stands(claim: Judged, version: Seen) -> bool {
    let (first, last) = if claim.valid_at <= claim.now { (claim.valid_at, claim.now) } else { (claim.now, claim.valid_at) };
    &&& !later(claim.position, claim.time, version.written, version.written_at)
    &&& !boundary(first, last, version.lower, version.upper)
    &&& live(version.expires, claim.live_at) == live(version.expires, claim.now)
}

/// The erase came after the cut `(position, time)`, or nothing says that it did not.
// lean-link: claim_step = RTDB.Writer.SessionClaim.takenSince
pub open spec fn taken_since(position: u64, time: i64, seen: EraseSeen) -> bool {
    match seen {
        EraseSeen::Retired(at) => position < at,
        EraseSeen::Closing(at) => position < at,
        EraseSeen::Entry(reflected) => match reflected {
            Some(local) => position < local,
            None => true,
        },
        EraseSeen::Mask { at, named } => position < at && !named,
        EraseSeen::Record { written, written_at } => later(position, time, written, written_at),
    }
}

// lean-link: claim_step = RTDB.Writer.SessionClaim.resolution
pub open spec fn resolution_spec(digest: bool, single: bool, empty: bool) -> bool {
    digest && single && empty
}

// lean-link: claim_step = RTDB.Writer.SessionClaim.vacant
pub open spec fn vacant_spec(validation: bool, resolution: bool, missed: bool) -> bool {
    validation || (resolution && missed)
}

} // verus!

/// A written basis or declaration is covered only by a comparable cut at or above it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (order == Some(Ordering::Less) || order == Some(Ordering::Equal)),
))]
pub(crate) fn covered(order: Option<Ordering>) -> bool {
    matches!(order, Some(Ordering::Less | Ordering::Equal))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resolution_spec(digest, single, empty),
))]
pub(crate) fn resolution(digest: bool, single: bool, empty: bool) -> bool {
    single && empty && digest
}

/// Only a missing local basis can count as a missed guard after the token is verified.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if unknown && local { Ok(false) } else { Err(error) },
))]
pub(crate) fn failed_claim<E>(unknown: bool, local: bool, error: E) -> Result<bool, E> {
    if local && unknown { Ok(false) } else { Err(error) }
}

/// The resolution of a session can change on retry without consuming its intent key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == vacant_spec(validation, resolution, missed),
))]
pub(crate) fn answer_only(validation: bool, resolution: bool, missed: bool) -> bool {
    validation || (missed && resolution)
}

/// Whether an end of the valid time `[lower, upper)` lies after `start` and no later than `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == boundary(start, end, lower, upper),
))]
pub fn crosses_boundary(start: i64, end: i64, lower: i64, upper: i64) -> bool {
    (start < lower && lower <= end) || (start < upper && upper <= end)
}

/// A negative transaction id has no version. Zero is a position and takes precedence over the clock.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (match out { Some(place) => Some(place as nat), None => None }) == numbered_spec(transaction),
        out is None <==> transaction < 0,
        out matches Some(place) ==> place == transaction,
))]
pub(crate) fn numbered(transaction: i64) -> Option<u64> {
    if transaction >= 0 { Some(transaction as u64) } else { None }
}

/// Whether a version at the log position `written` and the system time `written_at` came after the cut `(position, time)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == later(position, time, written, written_at),
))]
pub fn written_after(position: u64, time: i64, written: Option<u64>, written_at: i64) -> bool {
    match written {
        Some(place) => place > position,
        None => written_at > time,
    }
}

/// Whether the erase that a ledger entry records at `at` of this history came after `position`. One that this history has not
/// reflected yet did.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == taken_since(position, 0, EraseSeen::Entry(at)),
))]
pub fn entry_after(position: u64, at: Option<u64>) -> bool {
    match at {
        Some(at) => at > position,
        None => true,
    }
}

/// Whether an erase that the head shows as `seen` can have taken a version after the cut `(position, time)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == taken_since(position, time, seen),
))]
pub fn erase_after(position: u64, time: i64, seen: EraseSeen) -> bool {
    match seen {
        EraseSeen::Retired(at) => at > position,
        EraseSeen::Closing(at) => at > position,
        EraseSeen::Entry(at) => entry_after(position, at),
        EraseSeen::Mask { at, named } => at > position && !named,
        EraseSeen::Record { written, written_at } => written_after(position, time, written, written_at),
    }
}

/// Whether the claim still holds over every one of `versions`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> forall|i: int| 0 <= i < versions@.len() ==> stands(*claim, #[trigger] versions@[i]),
))]
pub fn unchanged(claim: &Judged, versions: &[Seen]) -> bool {
    let (first, last) = if claim.valid_at <= claim.now { (claim.valid_at, claim.now) } else { (claim.now, claim.valid_at) };
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= versions.len(),
            first == (if claim.valid_at <= claim.now { claim.valid_at } else { claim.now }),
            last == (if claim.valid_at <= claim.now { claim.now } else { claim.valid_at }),
            forall|j: int| 0 <= j < i ==> stands(*claim, #[trigger] versions@[j]),
        decreases versions.len() - i,
    ))]
    while i < versions.len() {
        let version = &versions[i];
        if written_after(claim.position, claim.time, version.written, version.written_at)
            || crosses_boundary(first, last, version.lower, version.upper)
            || expiry_live_at(version.expires, claim.live_at) != expiry_live_at(version.expires, claim.now)
        {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!stands(*claim, versions@[i as int])); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signed_sentinels_fall_back_to_the_clock_but_position_zero_does_not() {
        for id in [i64::MIN, -1] {
            assert!(written_after(0, 9, numbered(id), 10));
            assert!(!written_after(0, 9, numbered(id), 9));
        }
        assert!(!written_after(0, 9, numbered(0), 10));
        assert!(written_after(0, 9, numbered(1), 8));
        assert_eq!(numbered(i64::MAX), Some(i64::MAX as u64));
    }

    #[test]
    fn only_a_reflected_entry_can_clear_a_named_mask_on_another_line() {
        let changed = |seen| erase_after(10, 4, seen);
        assert!(changed(EraseSeen::Entry(None)));
        assert!(!changed(EraseSeen::Entry(Some(10))));
        assert!(changed(EraseSeen::Entry(Some(11))));
        assert!(!changed(EraseSeen::Mask { at: 11, named: true }));
        assert!(changed(EraseSeen::Mask { at: 11, named: false }));
        assert!(changed(EraseSeen::Retired(11)));
        assert!(changed(EraseSeen::Closing(11)));
        assert!(!changed(EraseSeen::Record { written: numbered(10), written_at: 5 }));
        assert!(changed(EraseSeen::Record { written: numbered(-1), written_at: 5 }));
    }
}
