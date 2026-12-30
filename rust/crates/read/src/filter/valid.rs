//! Which valid times a predicate selects, and the window of an index that holds exactly those versions.

#![allow(unexpected_cfgs)]

use rtdb_index::section::ValidSlice;

use rtdb_schema::model::ValidTime;

#[cfg(verus_keep_ghost)]
use rtdb_value::valid_time::meets;
#[cfg(verus_keep_ghost)]
use rtdb_schema::model::valid_time::{holds, made, stored_end};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Which valid times a predicate selects.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
// lean-link: valid_selection
pub enum ValidSelect {
    All,
    At(i64),
    Overlaps(ValidTime),
    /// The reader's present from this instant on. A read selects every version that holds at or after it, which is
    /// what a read of the moving present needs to find its answer at the instant and the horizon after it.
    /// A guard is judged at its commit's own instant (Lean
    /// `RTDB.Transaction.GuardAnswers.an_absent_guard_finds_none`): an `absent` guard at
    /// that instant alone ([`Self::at_commit`]), an `unchanged` guard by every changed version that holds from the
    /// read's instant through it and by every stored version that holds at only one of the two
    /// in the unchanged guard. No stored start needs a bound before the commit, and no version dated
    /// after the commit refuses it. A commit ordered before the instant cannot be judged from the versions it selects, so it conflicts.
    Present(i64),
}

#[cfg(verus_keep_ghost)]
verus! {
/// The selection admits a version of this valid time. Lean `RTDB.Read.Visibility.Primary.Valid.admits`.
// lean-link: valid_selection = RTDB.Read.Visibility.Primary.Valid.admits
pub open spec fn admitted(select: ValidSelect, valid: ValidTime) -> bool {
    match select {
        ValidSelect::All => true,
        ValidSelect::At(instant) => holds(valid, instant),
        ValidSelect::Overlaps(interval) => meets(valid.from, valid.to, interval.from, interval.to),
        ValidSelect::Present(instant) => meets(valid.from, valid.to, instant, None),
    }
}

/// The slice an index stores for the version meets the window.
pub open spec fn in_window(window: ValidSlice, valid: ValidTime) -> bool {
    valid.from < window.to && window.from < stored_end(valid.to)
}

// lean-link: series_window = RTDB.Read.SeriesWindow.tooEarly
pub open spec fn before_start(start: Option<i64>, commit: i64) -> bool {
    match start { Some(first) => commit < first, None => false }
}

pub open spec fn spanned(select: ValidSelect) -> ValidSelect {
    match select {
        ValidSelect::Present(from) => ValidSelect::Overlaps(ValidTime { from, to: None }),
        other => other,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ValidSelect {
    /// The window that an index is read over. Where it is not empty, it meets the slice of exactly the versions that the
    /// selection admits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.from < out.to ==> forall|valid: ValidTime| made(valid.from, valid.to) is Some
            ==> #[trigger] in_window(out, valid) == admitted(self, valid),
    ))]
    pub fn section_window(self) -> ValidSlice {
        match self {
            Self::All => ValidSlice { from: i64::MIN, to: i64::MAX },
            Self::At(from) => ValidSlice { from, to: if from < i64::MAX { from + 1 } else { from } },
            Self::Present(from) => ValidSlice { from, to: i64::MAX },
            Self::Overlaps(interval) => ValidSlice { from: interval.from, to: interval.to.unwrap_or(i64::MAX) },
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(*self, *valid)))]
    pub fn admits(&self, valid: &ValidTime) -> bool {
        match self {
            Self::All => true,
            Self::At(instant) => valid.contains(*instant),
            Self::Present(instant) => match valid.to {
                Some(to) => *instant < to,
                None => true,
            },
            Self::Overlaps(interval) => valid.overlaps(interval),
        }
    }

    /// Every version `self` admits, `wider` admits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out ==> forall|valid: ValidTime| #[trigger] admitted(*self, valid) ==> admitted(*wider, valid),
    ))]
    pub fn within(&self, wider: &Self) -> bool {
        match (self.span(), wider.span()) {
            (_, Self::All) => true,
            (Self::At(instant), Self::At(other)) => instant == other,
            (Self::At(instant), Self::Overlaps(interval)) => interval.contains(instant),
            (Self::Overlaps(inner), Self::Overlaps(outer)) => {
                inner.from >= outer.from && match (inner.to, outer.to) {
                    (_, None) => true,
                    (Some(to), Some(end)) => to <= end,
                    (None, Some(_)) => false,
                }
            }
            _ => false,
        }
    }

    /// The same selection with a present stated as the interval it admits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == spanned(*self),
            forall|valid: ValidTime| #[trigger] admitted(out, valid) == admitted(*self, valid),
    ))]
    fn span(&self) -> Self {
        match self {
            Self::Present(from) => Self::Overlaps(ValidTime { from: *from, to: None }),
            other => *other,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*self is Present)))]
    pub fn is_present(&self) -> bool {
        matches!(self, Self::Present(_))
    }

    /// The read's instant, where the selection is the present.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match *self { ValidSelect::Present(instant) => Some(instant), _ => None },
    ))]
    pub fn present(&self) -> Option<i64> {
        match self {
            Self::Present(instant) => Some(*instant),
            Self::All | Self::At(_) | Self::Overlaps(_) => None,
        }
    }

    /// The selection an `absent` guard is judged with at a commit of time `commit`. From the present's instant on, it
    /// admits no version that the read did not select.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == match self { ValidSelect::Present(_) => ValidSelect::At(commit), other => other },
            !(self matches ValidSelect::Present(instant) && commit < instant) ==>
                forall|valid: ValidTime| #[trigger] admitted(out, valid) ==> admitted(self, valid),
    ))]
    pub fn at_commit(self, commit: i64) -> Self {
        match self {
            Self::Present(_) => Self::At(commit),
            other => other,
        }
    }

    /// Whether a commit of time `commit` is ordered before a present selection's instant, where the versions it
    /// selects cannot judge it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == (*self matches ValidSelect::Present(instant) && commit < instant),
            out == before_start(match *self { ValidSelect::Present(t) => Some(t), _ => None }, commit),
    ))]
    pub fn before_present(&self, commit: i64) -> bool {
        match self {
            Self::Present(instant) => commit < *instant,
            Self::All | Self::At(_) | Self::Overlaps(_) => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_index_window_meets_the_versions_that_the_selection_admits() {
        let ends = [Some(-1), Some(2), Some(4), Some(i64::MAX), None];
        let times = || [i64::MIN, -3, 0, 2, 3, i64::MAX - 1].into_iter()
            .flat_map(|from| ends.into_iter().filter_map(move |to| ValidTime::new(from, to)));
        let selections: Vec<ValidSelect> = [ValidSelect::All].into_iter()
            .chain([i64::MIN, 0, 2, i64::MAX - 1].into_iter().flat_map(|at| [ValidSelect::At(at), ValidSelect::Present(at)]))
            .chain(times().map(ValidSelect::Overlaps)).collect();
        for select in &selections {
            let window = select.section_window();
            for valid in times() {
                let meets = valid.from < window.to && window.from < valid.to.unwrap_or(i64::MAX);
                assert_eq!(meets, select.admits(&valid), "{select:?} {valid:?}");
                for wider in selections.iter().filter(|wider| select.within(wider)) {
                    assert!(!select.admits(&valid) || wider.admits(&valid), "{select:?} {wider:?} {valid:?}");
                }
            }
        }
    }
}
