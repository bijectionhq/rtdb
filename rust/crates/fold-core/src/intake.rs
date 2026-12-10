#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
use std::collections::BTreeMap;

#[cfg(not(verus_keep_ghost))]
use {rtdb_value::coord::Coord, rtdb_value::coord::Src};

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Watermarks {
    by_source: BTreeMap<Src, Coord>,
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IntakeDecision {
    Apply,
    Skip,
}

#[cfg(not(verus_keep_ghost))]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ResumePoint {
    Start,
    At(Coord),
    Exhausted,
}

#[cfg(not(verus_keep_ghost))]
impl Watermarks {
    pub fn from_checkpoint(by_source: BTreeMap<Src, Coord>) -> Self {
        Self { by_source }
    }

    pub fn hw(&self, source: &Src) -> Option<&Coord> {
        self.by_source.get(source)
    }

    pub fn admit(&self, source: &Src, coordinate: &Coord) -> IntakeDecision {
        if self.hw(source).is_some_and(|last| {
            !advances_coordinate(last.t.0, last.ord, coordinate.t.0, coordinate.ord)
        }) {
            IntakeDecision::Skip
        } else {
            IntakeDecision::Apply
        }
    }

    pub(crate) fn advance(&mut self, source: Src, coordinate: Coord) {
        self.by_source.insert(source, coordinate);
    }

    pub fn resume_point(&self, source: &Src) -> ResumePoint {
        match self.hw(source) {
            Some(coordinate) => match next_ordinal(coordinate.ord) {
                Some(ord) => ResumePoint::At(Coord { ord, ..*coordinate }),
                None => ResumePoint::Exhausted,
            },
            None => ResumePoint::Start,
        }
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&Src, &Coord)> {
        self.by_source.iter()
    }
}

#[cfg(not(verus_keep_ghost))]
pub fn trim_bound_src(through_trim: &Watermarks) -> Option<&Coord> {
    through_trim.hw(&Src::Source)
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn advances_coordinate_order(
    previous_time: int, previous_ordinal: nat, next_time: int, next_ordinal: nat,
) -> bool {
    previous_time < next_time || (previous_time == next_time && previous_ordinal < next_ordinal)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advances_coordinate_order(
        previous_time as int, previous_ordinal as nat, next_time as int, next_ordinal as nat,
    ),
))]
pub(crate) fn advances_coordinate(
    previous_time: i64,
    previous_ordinal: u64,
    next_time: i64,
    next_ordinal: u64,
) -> bool {
    previous_time < next_time || (previous_time == next_time && previous_ordinal < next_ordinal)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if ordinal < u64::MAX { Some((ordinal + 1) as u64) } else { None }),
))]
pub(crate) fn next_ordinal(ordinal: u64) -> Option<u64> {
    ordinal.checked_add(1)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use rtdb_value::timestamp::Timestamp;

    use super::*;

    #[test]
    fn source_resume_distinguishes_fresh_from_exhausted() {
        let fresh = Watermarks::default();
        assert_eq!(fresh.resume_point(&Src::Source), ResumePoint::Start);

        let coordinate = Coord {
            t: Timestamp(10),
            ord: u64::MAX - 1,
        };
        let mut checkpoint =
            Watermarks::from_checkpoint(BTreeMap::from([(Src::Source, coordinate)]));
        let last = Coord {
            ord: u64::MAX,
            ..coordinate
        };
        assert_eq!(checkpoint.resume_point(&Src::Source), ResumePoint::At(last));
        checkpoint.advance(Src::Source, last);
        assert_eq!(
            checkpoint.resume_point(&Src::Source),
            ResumePoint::Exhausted
        );
        assert_eq!(checkpoint.admit(&Src::Source, &last), IntakeDecision::Skip);
        assert_eq!(checkpoint.hw(&Src::Source), Some(&last));
    }
}
