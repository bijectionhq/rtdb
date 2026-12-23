// A value on one version line (`fold-persisted/src/history/value_line.rs`) is a `FoldableLog`.
//
// Its checkpoint holds the entries that a cut from the history floor on can read (`kept`, the contract of
// `ValueLine::trim_below`). Two lines agree when they have one floor, end at one version and answer every such cut alike.
use crate::coord::Version;
use crate::foldable_log::FoldableLog;
use crate::value_line::{entered, kept, kept_reads, standing};
use vstd::prelude::*;

verus! {

pub ghost struct Line<T> {
    pub floor: u64,
    pub entries: Seq<(Version, T)>,
}

pub ghost enum LineEvent<T> {
    Enter { at: Version, value: T },
    Raise { floor: u64 },
}

pub ghost struct LineLog<T> {
    pub birth: Line<T>,
}

/// Whether [`crate::value_line::ValueLine::enter`] takes an entry at `at`.
pub open spec fn above<T>(entries: Seq<(Version, T)>, at: Version) -> bool {
    entries.len() == 0 || entries.last().0.0 < at.0
}

impl<T> FoldableLog for LineLog<T> {
    type Event = LineEvent<T>;
    type State = Line<T>;
    type Checkpoint = Line<T>;

    open spec fn init(self) -> Line<T> { self.birth }

    open spec fn step(self, state: Line<T>, event: LineEvent<T>) -> Line<T> {
        match event {
            LineEvent::Enter { at, value } => {
                if above(state.entries, at) {
                    Line { floor: state.floor, entries: state.entries.push((at, value)) }
                } else { state }
            },
            LineEvent::Raise { floor } =>
                Line { floor: if state.floor < floor { floor } else { state.floor }, entries: state.entries },
        }
    }

    open spec fn checkpoint(self, state: Line<T>) -> Line<T> {
        Line { floor: state.floor, entries: kept(state.entries, state.floor) }
    }

    open spec fn restore(self, image: Line<T>) -> Line<T> { image }

    open spec fn agree(self, left: Line<T>, right: Line<T>) -> bool {
        &&& left.floor == right.floor
        &&& left.entries.len() == 0 <==> right.entries.len() == 0
        &&& left.entries.len() > 0 ==> left.entries.last().0 == right.entries.last().0
        &&& forall|through: u64| right.floor <= through ==>
            #[trigger] standing(left.entries, through) == standing(right.entries, through)
    }

    proof fn checkpoint_sound(self, state: Line<T>) {
        kept_reads(state.entries, state.floor, state.floor);
        let image = self.checkpoint(state);
        assert forall|through: u64| state.floor <= through implies
            #[trigger] standing(image.entries, through) == standing(state.entries, through) by {
            kept_reads(state.entries, state.floor, through);
        }
    }

    proof fn step_homomorphism(self, left: Line<T>, right: Line<T>, event: LineEvent<T>) {
        let l = self.step(left, event);
        let r = self.step(right, event);
        match event {
            LineEvent::Enter { at, value } => {
                assert(above(left.entries, at) == above(right.entries, at));
                if above(right.entries, at) {
                    assert(l.entries.last() == (at, value));
                    assert(r.entries.last() == (at, value));
                    assert forall|through: u64| r.floor <= through implies
                        #[trigger] standing(l.entries, through) == standing(r.entries, through) by {
                        entered(left.entries, (at, value), through);
                        entered(right.entries, (at, value), through);
                        assert(standing(left.entries, through) == standing(right.entries, through));
                    }
                }
            },
            LineEvent::Raise { .. } => {
                assert forall|through: u64| r.floor <= through implies
                    #[trigger] standing(l.entries, through) == standing(r.entries, through) by {}
            },
        }
    }
}

}
