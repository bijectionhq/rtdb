//! What one version of a row says at one point of valid time.
//!
//! The versions come newest first. The first that holds the point answers for it. The others only narrow the slice around the
//! point that no newer version holds.
//!
//! Verus area `point_cell`.
#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::time::EventOp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::steps::contains;
use super::steps::retain_uncovered;

/// What a version makes of the question.
pub(super) enum Met {
    /// An older version answers.
    Next,
    /// The row shows nothing at the point.
    Ends,
    /// The version shows its row in this slice, which has the point.
    Shown((i64, i64)),
    /// The row that would show was erased.
    Refused,
}

/// The slice around `point` that no version so far holds.
pub(super) struct Cell { point: i64, left: i64, right: i64 }

#[cfg(verus_keep_ghost)]
verus! {

impl Cell {
    pub(super) closed spec fn at(self) -> i64 { self.point }

    /// No version so far, as far as this cell reaches, holds the instant.
    pub(super) closed spec fn free(self, at: i64) -> bool { contains((self.left, self.right), at) }

    pub(super) closed spec fn wf(self) -> bool { self.left <= self.point < self.right }
}

/// The version is one that a read below `cap` sees, and it holds the point.
pub(super) open spec fn answers(from: i64, cap: i64, valid: (i64, i64), point: i64) -> bool { from < cap && contains(valid, point) }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cell {
    /// All of time around `point`. The unbounded end is no point.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires point < i64::MAX,
        ensures out.wf(), out.at() == point, forall|at: i64| #[trigger] out.free(at) == (at < i64::MAX),
    ))]
    pub(super) fn around(point: i64) -> Self { Self { point, left: i64::MIN, right: i64::MAX } }

    /// Breakpoints apply only to older versions of the same row.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).at() == old(self).at(),
            forall|at: i64| #[trigger] final(self).free(at) ==
                (if same_row { old(self).free(at) } else { at < i64::MAX }),
    ))]
    pub(super) fn begin_version(&mut self, same_row: bool) {
        if !same_row { *self = Self::around(self.point); }
    }

    /// Takes the next older version, which holds `valid` from the system time `from` on. An erase of the row ends the question at
    /// any time. A version at or above `cap` says nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).wf(),
        ensures
            final(self).wf(), final(self).at() == old(self).at(),
            out is Ends <==> op is Erase || (op is Delete && answers(from, cap, valid, old(self).at())),
            out is Refused <==> op is Redacted && answers(from, cap, valid, old(self).at()),
            out is Shown <==> op is Put && answers(from, cap, valid, old(self).at()),
            match out {
                Met::Shown(part) => {
                    &&& contains(part, old(self).at())
                    &&& forall|at: i64| #[trigger] contains(part, at) == (old(self).free(at) && contains(valid, at))
                },
                Met::Next => forall|at: i64| #[trigger] final(self).free(at) ==>
                    old(self).free(at) && (from < cap ==> !contains(valid, at)),
                _ => true,
            },
    ))]
    pub(super) fn meet(&mut self, op: EventOp, from: i64, cap: i64, valid: (i64, i64)) -> Met {
        if let EventOp::Erase = op { return Met::Ends; }
        if from >= cap || valid.0 >= valid.1 { return Met::Next; }
        if valid.0 <= self.point && self.point < valid.1 {
            return match op {
                EventOp::Put => Met::Shown((
                    if valid.0 < self.left { self.left } else { valid.0 },
                    if self.right < valid.1 { self.right } else { valid.1 },
                )),
                EventOp::Redacted => Met::Refused,
                EventOp::Delete | EventOp::Erase => Met::Ends,
            };
        }
        let (left, right) = retain_uncovered((self.left, self.right), valid, self.point);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|at: i64| contains((left, right), at) implies old(self).free(at) && !contains(valid, at) by {}
        }
        self.left = left;
        self.right = right;
        Met::Next
    }
}

/// A point read can request just its chronon or the whole uncovered slice around it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if clamp { requested } else { shown },
))]
pub(super) fn shown_slice(clamp: bool, requested: (i64, i64), shown: (i64, i64)) -> (i64, i64) {
    if clamp { requested } else { shown }
}

/// Whether a version hides every older one from a read of `asked` at system times from `lower` on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (op is Erase || (from <= lower && valid.0 <= asked.0 && asked.1 <= valid.1)),
))]
pub(super) fn hides_older(op: EventOp, from: i64, valid: (i64, i64), lower: i64, asked: (i64, i64)) -> bool {
    if let EventOp::Erase = op { return true; }
    from <= lower && valid.0 <= asked.0 && asked.1 <= valid.1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_row_starts_without_the_previous_rows_breakpoints() {
        let mut cell = Cell::around(0);
        assert!(matches!(cell.meet(EventOp::Put, 2, 3, (1, 7)), Met::Next));
        cell.begin_version(true);
        assert!(matches!(cell.meet(EventOp::Put, 1, 3, (-5, 6)), Met::Shown((-5, 1))));
        cell.begin_version(false);
        assert!(matches!(cell.meet(EventOp::Put, 1, 3, (-5, 6)), Met::Shown((-5, 6))));
        assert_eq!(shown_slice(true, (0, 1), (-5, 6)), (0, 1));
        assert_eq!(shown_slice(false, (0, 1), (-5, 6)), (-5, 6));
    }
}
