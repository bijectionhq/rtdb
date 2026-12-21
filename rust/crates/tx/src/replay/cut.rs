//! Check the physical placement of a cut and decide whether the opened root already supplied it.

#![allow(unexpected_cfgs)]

use rtdb_fold_persisted::live::Boundary;
use rtdb_fold_persisted::sections::FlushCut;
use rtdb_value::coord::{Lsn, Version};
use rtdb_value::position::TransactionKey;
use super::replay_order;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The two genesis facts that determine what can open a segment.
/// Both the writer and a seated replay derive them from the active segment.
#[derive(Clone, Copy)]
pub struct SegmentStart {
    base: Lsn,
    continues: bool,
}

/// A continuing segment owes its boundary immediately. A cold segment can
/// wait for a client record, or use a beacon before cutting its head.
pub enum SegmentOpening {
    Written,
    Boundary(Lsn),
    Beacon,
}

pub enum BoundaryError {
    Exhausted,
    Misplaced,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl SegmentStart {
        pub closed spec fn genesis(self) -> (u64, bool) { (self.base.0, self.continues) }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.genesis() == (base.0, continues)))]
pub(super) fn segment_start(base: Lsn, continues: bool) -> SegmentStart {
    SegmentStart { base, continues }
}

impl SegmentStart {
    /// A prefix below the predecessor does not yet justify any opening.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if applied.0 >= self.genesis().0 { Some(SegmentOpening::Written) }
            else if applied.0 + 1 != self.genesis().0 { None }
            else if self.genesis().1 { Some(SegmentOpening::Boundary(applied)) }
            else { Some(SegmentOpening::Beacon) },
    ))]
    pub fn opening(self, applied: Lsn) -> Option<SegmentOpening> {
        if applied.0 >= self.base.0 { return Some(SegmentOpening::Written); }
        if replay_order::following(applied.0) != Some(self.base.0) { return None; }
        if self.continues { Some(SegmentOpening::Boundary(applied)) } else { Some(SegmentOpening::Beacon) }
    }

    /// Recheck the promised end and the current seat at the append site.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if applied == end && end.0 == u64::MAX { Err(BoundaryError::Exhausted) }
            else if applied == end && end.0 + 1 == self.genesis().0 && self.genesis().1 {
                Ok(FlushCut::Boundary {
                    end,
                    through_tx: match live.frozen() {
                        None => None,
                        Some(k) => Some(Version(k.tx_id.0 as u64)),
                    },
                })
            } else { Err(BoundaryError::Misplaced) },
    ))]
    pub fn boundary(self, applied: Lsn, end: Lsn, live: Boundary) -> Result<FlushCut, BoundaryError> {
        if applied.0 != end.0 { return Err(BoundaryError::Misplaced); }
        if end.0 == u64::MAX { return Err(BoundaryError::Exhausted); }
        let Some(SegmentOpening::Boundary(owed)) = self.opening(applied) else {
            return Err(BoundaryError::Misplaced);
        };
        Ok(live.section(owed))
    }

    /// Position a record using the same physical base as the writer.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if at.0 < self.genesis().0 { FrameSegment::Unknown }
            else if at.0 > self.genesis().0 { FrameSegment::Interior }
            else { FrameSegment::First {
                boundary: if self.genesis().1 && self.genesis().0 > 0 {
                    Some(Lsn((self.genesis().0 - 1) as u64))
                } else { None },
            } },
    ))]
    pub(super) fn locate(self, at: Lsn) -> FrameSegment {
        if at.0 < self.base.0 { return FrameSegment::Unknown; }
        if at.0 > self.base.0 { return FrameSegment::Interior; }
        let boundary = if self.continues && self.base.0 > 0 {
            Some(Lsn(self.base.0 - 1))
        } else {
            None
        };
        FrameSegment::First { boundary }
    }
}

/// What the reader knows of the segment a frame lies in: a seated reader knows its segments, another reader does not.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, Eq, PartialEq))]
pub(super) enum FrameSegment {
    #[cfg_attr(not(verus_keep_ghost), default)]
    Unknown,
    /// The frame is not its segment's first.
    Interior,
    /// The frame is its segment's first; `boundary` is the end of the sealed segment it continues, when it continues one.
    First { boundary: Option<Lsn> },
}

pub(super) enum Misplaced {
    OwnFirst,
    Exhausted,
    NotAdjacent,
    NotFirst,
}

impl FrameSegment {
    /// A continuing segment owes its boundary unless its first record
    /// installs a database birth. An unseated reader cannot infer this debt.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self {
            Self::First { boundary } if at.0 != 1 && !fork => boundary,
            _ => None,
        },
    ))]
    pub(super) fn required(self, at: Lsn, fork: bool) -> Option<Lsn> {
        if at.0 == 1 || fork { return None; }
        match self {
            Self::First { boundary } => boundary,
            _ => None,
        }
    }

    /// Check the cut against the physical record before interpreting
    /// the opened root's logical frontier. Unknown placement does not
    /// excuse a gap or an exhausted predecessor.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == {
            let accepted = Ok(decision(*cut, position, frontier, opened));
            match *cut {
                FlushCut::Own { .. } =>
                    if self is First { Err(Misplaced::OwnFirst) } else { accepted },
                FlushCut::Boundary { end, .. } =>
                    if end.0 == u64::MAX { Err(Misplaced::Exhausted) }
                    else if at.0 != end.0 + 1 { Err(Misplaced::NotAdjacent) }
                    else if self is Unknown || (self matches Self::First { boundary: Some(_) }) { accepted }
                    else { Err(Misplaced::NotFirst) },
            }
        },
    ))]
    pub(super) fn replay(
        self, cut: &FlushCut, at: Lsn, position: Version, frontier: Option<Version>, opened: bool,
    ) -> Result<CutReplay, Misplaced> {
        match cut {
            FlushCut::Own { .. } => {
                if matches!(self, Self::First { .. }) { return Err(Misplaced::OwnFirst); }
            }
            FlushCut::Boundary { end, .. } => {
                let Some(next) = replay_order::following(end.0) else { return Err(Misplaced::Exhausted); };
                if next != at.0 { return Err(Misplaced::NotAdjacent); }
                if !matches!(self, Self::Unknown | Self::First { boundary: Some(_) }) {
                    return Err(Misplaced::NotFirst);
                }
            }
        }
        Ok(classify(cut, position, frontier, opened))
    }
}

/// A missing cut, an own cut and a different predecessor all fail the
/// obligation, even when the frame would be covered by an installed root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (cut matches Some(FlushCut::Boundary { end, .. }) && end == required),
))]
pub(super) fn opens(required: Lsn, cut: Option<FlushCut>) -> bool {
    matches!(cut, Some(FlushCut::Boundary { end, .. }) if end.0 == required.0)
}

/// Transactions and control records use the same inclusive frontier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (frontier matches Some(root) && position.0 <= root.0),
))]
pub(super) fn covered(position: Version, frontier: Option<Version>) -> bool {
    matches!(frontier, Some(root) if position.0 <= root.0)
}

/// An own cut freezes the exact completed version. Preserve the local time
/// of the matching key, even when other transactions share that time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match latest {
        Some(k) if k.tx_id.0 >= 0 && k.tx_id.0 == through.0 => Some(k),
        _ => None,
    },
))]
pub(super) fn own(latest: Option<TransactionKey>, through: Version) -> Option<TransactionKey> {
    let key = latest?;
    let version = key.version()?;
    if version.0 == through.0 { Some(key) } else { None }
}

pub(super) enum CutReplay {
    Covered,
    Opening,
    Pending,
}

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn decision(cut: FlushCut, position: Version, frontier: Option<Version>, opened: bool) -> CutReplay {
        match frontier {
            None => CutReplay::Pending,
            Some(root) =>
                if position.0 <= root.0 {
                    CutReplay::Covered
                } else if opened && position.0 == root.0 + 1 &&
                        !(cut matches FlushCut::Boundary { through_tx: None, .. }) {
                    CutReplay::Opening
                } else {
                    CutReplay::Pending
                },
        }
    }
}

/// A cut immediately after the opened frontier can be the root's own
/// only when it froze a transaction. An empty boundary still owes a root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decision(*cut, position, frontier, opened),
))]
pub(super) fn classify(cut: &FlushCut, position: Version, frontier: Option<Version>, opened: bool) -> CutReplay {
    if covered(position, frontier) { return CutReplay::Covered; }
    let Some(root) = frontier else { return CutReplay::Pending };
    if opened && root.0.checked_add(1) == Some(position.0) && cut.through_tx().is_some() {
        return CutReplay::Opening;
    }
    CutReplay::Pending
}
