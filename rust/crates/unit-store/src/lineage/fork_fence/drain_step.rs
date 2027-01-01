//! When a gate stops to wait for the publication of an ancestor's erase whose fence instance is gone.
//!
//! The instance goes after the mark of the issuer covers the erase, or after the issuer ended without publishing it. A gate
//! that opened before it knows which of the two holds would let a write past an erase.
//!
//! And when the instance of a retention hold ends whose issuer ended: never before it is on record, and where somebody may have been
//! told that the hold was placed, not before the retention authority decided. That holds for a hold whose erase was already committed too
//! ([`gates`]). Its settlement closes the slot for the ended database, so no hold is placed after it ([`enters`]). Verus area `closed_mark_gate`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::join;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::algebra::join::mark_covers;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An ancestor's masking mark as one read found it. A closed mark never moves again.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadMark {
    pub erase: Option<u64>,
    pub closed: bool,
}

/// Whether the wait for the erase at `published` is over. A mark that covers it ends the wait, because the same renewal reads
/// what the erase closed. A closed mark below it proves only that nobody will publish the erase any more. So it ends the wait
/// only where the issuer's stored record says that each living relative is `flagged` with what it never published.
#[cfg_attr(verus_keep_ghost, verus_spec(over => ensures
    over && !mark_covers(read.erase, Some(published)) ==> read.closed && flagged,
    mark_covers(read.erase, Some(published)) ==> over,
    read.closed && flagged ==> over,
))]
pub(crate) fn drained(read: ReadMark, published: u64, flagged: bool) -> bool {
    join::reaches(read.erase, Some(published)) || (read.closed && flagged)
}

/// What the stored record of an ended issuer says about one instance of a retention hold.
#[derive(Clone, Copy)]
pub struct HoldRecord {
    /// Whether the caller of a hold may have been told that it was placed.
    pub told: bool,
    /// Whether the instance is in the record.
    pub handed: bool,
    pub decided: bool,
}

/// Whether the instance may leave the slot of its family. Its units are gated from the record then, if at all.
#[cfg_attr(verus_keep_ghost, verus_spec(leaves => ensures
    leaves ==> closed && hold.handed,
    closed && hold.handed ==> leaves,
))]
pub fn leaves_slot(closed: bool, hold: HoldRecord) -> bool { closed && hold.handed }

/// Whether the hold gates nobody any more: it is on record, and either nobody was told of it or the retention authority decided.
#[cfg_attr(verus_keep_ghost, verus_spec(over => ensures
    over ==> closed && hold.handed,
    over && hold.told ==> hold.decided,
    closed && hold.handed && (hold.decided || !hold.told) ==> over,
))]
pub fn hold_over(closed: bool, hold: HoldRecord) -> bool { leaves_slot(closed, hold) && (!hold.told || hold.decided) }

/// What the slot of a family says of one database.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SlotPart {
    /// Whether an instance of the database stands.
    pub stands: bool,
    /// Whether the slot is closed for the database, which has ended.
    pub closed: bool,
}

/// What a hold, a publication or a restore of the database leaves in the slot. `None` where it is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> !part.closed,
    out matches Some(after) ==> after.stands && !after.closed,
))]
pub(crate) fn enters(part: SlotPart) -> Option<SlotPart> {
    if part.closed { None } else { Some(SlotPart { stands: true, closed: false }) }
}

/// What a settlement of the ended database leaves. `stays` where an instance can not leave yet. The slot is closed either way, by
/// the write that looked for what stands.
#[cfg_attr(verus_keep_ghost, verus_spec(after => ensures
    after.closed,
    after.stands <==> part.stands && stays,
))]
pub(crate) fn settled(part: SlotPart, stays: bool) -> SlotPart { SlotPart { stands: part.stands && stays, closed: true } }

/// What is known of the retention authority's decision about the retention holds that one ended database left.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HoldRuling {
    /// Nobody decided about this database, or nothing says so for certain.
    Unknown,
    /// The retention authority decided about this database. `current` where no hold can have been placed after what the decision saw.
    Decided { current: bool },
    /// The database never opened for writes, so it acknowledged no hold.
    NeverOpened,
}

/// Whether the ruling releases the holds that are on record. This is the only way to do so where somebody may have been told.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> ruling is NeverOpened || ruling == (HoldRuling::Decided { current: true }),
))]
pub fn releases(ruling: HoldRuling) -> bool {
    match ruling {
        HoldRuling::Decided { current } => current,
        HoldRuling::NeverOpened => true,
        HoldRuling::Unknown => false,
    }
}

/// What an instance of an issuer with a closed mark still gates.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Gates {
    Everything,
    /// The units of the retention hold that opened the instance.
    HeldUnits,
    Nothing,
}

/// What an instance gates whose issuer's mark is closed. `drained` says that no publication of it is waited for any more, and
/// `hold` what is on record about it, if a retention hold opened it. `named` says that the units of the hold are known. While they
/// are not, every unit counts as held.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !drained ==> out is Everything,
    hold matches Some(hold) && hold.told && !hold.decided ==> !(out is Nothing),
    hold is Some && !(out is Nothing) && !named ==> out is Everything,
    drained && (hold is None || (hold->0.handed && (hold->0.decided || !hold->0.told))) ==> out is Nothing,
    drained && named ==> !(out is Everything),
))]
pub(crate) fn gates(drained: bool, hold: Option<HoldRecord>, named: bool) -> Gates {
    if !drained { return Gates::Everything; }
    match hold {
        None => Gates::Nothing,
        Some(hold) => if hold_over(true, hold) { Gates::Nothing } else if named { Gates::HeldUnits } else { Gates::Everything },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures read matches Some(mark) ==> out == mark,
        read is None ==> out.erase is None && !out.closed,
))]
pub(crate) fn observed_mark(read: Option<ReadMark>) -> ReadMark {
    match read {
        Some(mark) => mark,
        None => ReadMark { erase: None, closed: false },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> held,
        held && record is Some ==> out == record,
        held && record is None ==> out == Some(HoldRecord { told: true, handed: false, decided: false }),
))]
pub(crate) fn hold_evidence(held: bool, record: Option<HoldRecord>) -> Option<HoldRecord> {
    if !held { return None; }
    match record {
        Some(hold) => Some(hold),
        None => Some(HoldRecord { told: true, handed: false, decided: false }),
    }
}
