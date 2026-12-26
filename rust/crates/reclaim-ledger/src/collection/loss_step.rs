//! Which decision about the legal holds on a lost log is recorded, and what may be destroyed meanwhile. Verus area
//! `loss_step`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: loss_record = RTDB.Reclaim.LossRecord.sameName
pub(super) open spec fn same_loss_name_spec(expected: (u128, u128, u64), recorded: (u128, u128, u64)) -> bool {
    recorded == expected
}

// lean-link: loss_record = RTDB.Reclaim.LossRecord.corroborates
pub(super) open spec fn corroborates_spec(
    sealed: bool, no_later_ack: bool, recorded: u64, requested: Option<u64>,
) -> bool {
    sealed == no_later_ack && match requested {
        Some(version) => version == recorded,
        None => true,
    }
}
}

/// Compare names on the same coordinate, either two durable positions or two end versions.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_loss_name_spec(expected, recorded),
    out <==> (expected == recorded),
))]
pub(super) fn same_loss_name(expected: (u128, u128, u64), recorded: (u128, u128, u64)) -> bool {
    expected.0 == recorded.0 && expected.1 == recorded.1 && expected.2 == recorded.2
}

/// Every read has the loss certificate. An opening also has the version line of the lost log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> corroborates_spec(sealed, no_later_ack, recorded, requested),
))]
pub(super) fn corroborates(sealed: bool, no_later_ack: bool, recorded: u64, requested: Option<u64>) -> bool {
    if sealed != no_later_ack { return false; }
    match requested {
        None => true,
        Some(version) => recorded == version,
    }
}

/// SealedEmpty is a read projection derived from the permanent marks and receipt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (format == current && !sealed_empty)))]
pub(super) fn storable_loss(format: u8, current: u8, sealed_empty: bool) -> bool {
    format == current && !sealed_empty
}

/// The recorded state, as one decision meets it.
pub(super) enum Standing<D> {
    Waiting,
    /// The same decision is recorded.
    Repeated,
    /// Another decision `D` is recorded.
    Other(D),
    /// A pass found nothing of the remains, so nobody decided. What came later still waits for a decision.
    NothingLeft,
}

/// What a statement that no hold stands was read from.
#[derive(Clone, Copy)]
pub(super) struct Reading {
    /// It rests on having read every commit up to the end.
    pub(super) rests_on_the_end: bool,
    /// Commits above the end may have been acknowledged.
    pub(super) end_unknown: bool,
    /// It was read in the successor, at a position that does not lie above the end.
    pub(super) before_the_successor: bool,
}

/// A successor reading must be strictly newer than the imported end version.
/// Its log position is a separate coordinate and cannot certify the reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.rests_on_the_end == rests_on_the_end,
    out.end_unknown == end_unknown,
    out.before_the_successor <==> (successor && version <= end_version),
))]
pub(super) fn loss_reading(
    rests_on_the_end: bool, end_unknown: bool, successor: bool, version: u64, end_version: u64,
) -> Reading {
    Reading { rests_on_the_end, end_unknown, before_the_successor: successor && version <= end_version }
}

/// What becomes of one decision.
pub(super) enum Verdict<D> {
    /// The record stays and answers.
    Stands,
    Record(D),
    OtherLoss,
    AlreadyDecided(D),
    UnreadAboveEnd,
    ReadTooEarly,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A statement that no hold stands covers every hold that the lost log can have acknowledged.
pub(super) open spec fn covers(reading: Reading) -> bool {
    !(reading.rests_on_the_end && reading.end_unknown) && !reading.before_the_successor
}

}

/// Judges a decision about the loss that the record names if `same_loss`. `reading` is absent where the decision does not
/// rest on having read the holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !same_loss <==> out is OtherLoss,
    out matches Verdict::Record(next) ==> next == proposed,
    same_loss ==> (match standing {
        Standing::Repeated => out is Stands,
        Standing::Other(decided) => out == Verdict::AlreadyDecided(decided),
        Standing::Waiting | Standing::NothingLeft => match reading {
            None => out is Record,
            Some(reading) => (out is Record <==> covers(reading)) && (out is Record || out is UnreadAboveEnd || out is ReadTooEarly)
                && (out is UnreadAboveEnd <==> (reading.rests_on_the_end && reading.end_unknown))
                && (out is ReadTooEarly <==> (!(reading.rests_on_the_end && reading.end_unknown) && reading.before_the_successor)),
        },
    }),
))]
pub(super) fn judge<D>(same_loss: bool, standing: Standing<D>, reading: Option<Reading>, proposed: D) -> Verdict<D> {
    if !same_loss { return Verdict::OtherLoss; }
    match standing {
        Standing::Repeated => Verdict::Stands,
        Standing::Other(decided) => Verdict::AlreadyDecided(decided),
        Standing::Waiting | Standing::NothingLeft => match reading {
            Some(reading) if reading.rests_on_the_end && reading.end_unknown => Verdict::UnreadAboveEnd,
            Some(reading) if reading.before_the_successor => Verdict::ReadTooEarly,
            _ => Verdict::Record(proposed),
        },
    }
}

/// What one claim on an object of a lost database says of the object's content.
#[derive(Clone, Copy)]
pub(super) enum Claimed {
    /// The record at this position of the lost log names the object.
    Record(u64),
    /// A writer uploaded it from the state at this version, and no record names it yet. Zero where it named no version.
    Upload(u64),
    /// It is a root object. Its name says its position, and a root past the end holds every object by itself.
    Root,
    /// A rewrite uploaded it, and nothing says from which state.
    Rewrite,
    /// An erase job patched a file that a root reaches. The successor reaches it too, or that root lies past the end.
    Patch,
}

/// Only an object known to be below this database's roots is exempt from the upload rule.
/// If the directory could not be constructed, retain the writer's projection, including zero for an unknown version.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if below_roots == Some(true) { Claimed::Root } else { Claimed::Upload(projected) },
))]
pub(super) fn writer_claim(projected: u64, below_roots: Option<bool>) -> Claimed {
    match below_roots {
        Some(true) => Claimed::Root,
        Some(false) | None => Claimed::Upload(projected),
    }
}

/// What a pass may destroy of a lost database.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LossRemains {
    /// The database was not lost, or the decision about its loss is recorded.
    Free,
    /// Nobody decided yet. What can hold a commit above the end stays. The end is a position of the lost log in `end` and a
    /// version in `end_version`, because an imported database counts the two apart.
    Kept { end: u64, end_version: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether an object with this claim can hold a commit above the end that nothing else holds.
pub(super) open spec fn past_the_end(claimed: Claimed, end: u64, end_version: u64) -> bool {
    match claimed {
        Claimed::Record(position) => position > end,
        Claimed::Upload(projected) => projected == 0 || projected > end_version,
        Claimed::Rewrite => true,
        Claimed::Root | Claimed::Patch => false,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LossRemains {
    /// Whether a pass must still check claims before destroying objects.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self is Kept))]
    pub fn kept(self) -> bool { matches!(self, Self::Kept { .. }) }

    /// Whether an object with this claim stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self matches LossRemains::Kept { end, end_version } && past_the_end(claimed, end, end_version)),
    ))]
    pub(super) fn keeps_claimed(self, claimed: Claimed) -> bool {
        let Self::Kept { end, end_version } = self else { return false };
        match claimed {
            Claimed::Record(position) => position > end,
            Claimed::Upload(projected) => projected == 0 || projected > end_version,
            Claimed::Rewrite => true,
            Claimed::Root | Claimed::Patch => false,
        }
    }
}

/// How far the record of a loss is.
#[derive(Clone, Copy)]
pub(super) enum Stage {
    Waiting,
    /// A pass found nothing of the remains. A writer that stood still can bring some later.
    NothingLeft,
    Decided,
}

/// A completed empty pass ends the wait without releasing any late upload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> stage is Waiting))]
pub(super) fn settled(stage: Stage) -> bool {
    matches!(stage, Stage::NothingLeft | Stage::Decided)
}

/// A second empty sweep must preserve both a prior decision and the time of the first empty pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if stage is Waiting { empty } else { held },
))]
pub(super) fn after_empty<T>(stage: Stage, held: T, empty: T) -> T {
    if settled(stage) { held } else { empty }
}

/// Only a custodian's decision authorizes hold release.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> stage is Decided))]
pub(super) fn decided(stage: Stage) -> bool {
    matches!(stage, Stage::Decided)
}

/// The recorded state of a loss, as a pass reads it.
#[derive(Clone, Copy)]
pub(super) struct Recorded {
    pub(super) stage: Stage,
    pub(super) end: u64,
    pub(super) end_version: u64,
}

/// What may go of a database, lost or not, whose loss record says how far it is and where the loss ends. Before a pass
/// opened the record no end is known, so everything that can hold a commit stays. Only a decision frees anything: a claim
/// comes before its object, so an upload that lands after a pass found nothing left shows itself to every later deletion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Free <==> !lost || (record matches Some(record) && record.stage is Decided),
    lost ==> (record matches Some(record) ==> (!(record.stage is Decided)
        ==> out == LossRemains::Kept { end: record.end, end_version: record.end_version })),
    lost && record is None ==> out == (LossRemains::Kept { end: 0, end_version: 0 }),
))]
pub(super) fn remains(lost: bool, record: Option<Recorded>) -> LossRemains {
    if !lost { return LossRemains::Free; }
    match record {
        Some(Recorded { stage: Stage::Decided, .. }) => LossRemains::Free,
        Some(Recorded { stage: Stage::Waiting | Stage::NothingLeft, end, end_version }) => LossRemains::Kept { end, end_version },
        None => LossRemains::Kept { end: 0, end_version: 0 },
    }
}

/// Whether a disposal closes the claims of its database now, so that no writer stores anything for it any more. `record` is
/// what is recorded about the loss, and `last_sweep` says that nothing is left to do but the last sweep.
///
/// A writer that stood still can hold acknowledged commits of a lost log that exist nowhere else, also those of a held
/// person. Until somebody decided, it may still store them, and the file then stays. Where a pass found nothing left, nobody
/// has to decide, so the last sweep closes the claims without a decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !lost || (record matches Some(record) && (record.stage is Decided || (record.stage is NothingLeft && last_sweep))),
))]
pub(super) fn closes_claims(lost: bool, record: Option<Recorded>, last_sweep: bool) -> bool {
    if !lost { return true; }
    match record {
        Some(Recorded { stage: Stage::Decided, .. }) => true,
        Some(Recorded { stage: Stage::NothingLeft, .. }) => last_sweep,
        Some(Recorded { stage: Stage::Waiting, .. }) | None => false,
    }
}

/// A completion can end the custody question only for an already empty loss.
/// This projection never supplies a custodian decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (writers_closed && erases_closed && empty && (receipt matches Some(end) && end >= lost_end)),
))]
pub(super) fn sealed_empty(
    receipt: Option<u64>, lost_end: u64, writers_closed: bool, erases_closed: bool, empty: bool,
) -> bool {
    match receipt {
        Some(end) => end >= lost_end && writers_closed && erases_closed && empty,
        None => false,
    }
}

/// Without a recorded end to the wait, a declared loss still blocks disposal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (lost && (stage is None || stage == Some(Stage::Waiting))),
))]
pub(super) fn loss_waits(lost: bool, stage: Option<Stage>) -> bool {
    match stage {
        Some(stage) => lost && !settled(stage),
        None => lost,
    }
}

/// Compare in a wider clock so even opposite ends of the timestamp range are exact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match waiting {
        Some(start) => if start + delay <= now { Some(start) } else { None },
        None => None,
    }),
))]
pub(super) fn overdue(waiting: Option<i64>, now: i64, delay: i64) -> Option<i64> {
    match waiting {
        Some(start) if now as i128 - start as i128 >= delay as i128 => Some(start),
        _ => None,
    }
}
