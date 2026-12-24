//! The search as it runs, over a log whose versions grow with its positions.

use crate::search_window::*;
use vstd::prelude::*;

verus! {

/// What a read finds at a position of the log: none below the released edge.
pub trait Log {
    spec fn version(&self, at: int) -> int;

    spec fn edge(&self) -> int;

    fn read(&self, at: u64) -> (out: Option<u64>)
        ensures
            out is None <==> (at as int) < self.edge(),
            out matches Some(version) ==> version == self.version(at as int),
    ;
}

/// The frame of a version that the range still holds is found, and nothing is found for another version.
pub fn the_frame_of_a_version_is_found<L: Log>(log: &L, version: u64, first: u64, last: u64) -> (out: Option<u64>)
    requires
        0 < first,
        last < u64::MAX,
        forall|a: int, b: int| a < b ==> #[trigger] log.version(a) < #[trigger] log.version(b),
    ensures
        out matches Some(at) ==> first <= at <= last && log.edge() <= at && log.version(at as int) == version,
        out is None ==> forall|at: int| first <= at <= last && log.edge() <= at ==> #[trigger] log.version(at) != version,
{
    let mut window = match Window::new(first, last) { Some(window) => window, None => return None };
    let ghost all = window;
    loop
        invariant
            window.wf(),
            last < u64::MAX,
            forall|a: int, b: int| a < b ==> #[trigger] log.version(a) < #[trigger] log.version(b),
            forall|at: int| #[trigger] window.holds(at) ==> first <= at <= last,
            forall|at: int| first <= at <= last && log.edge() <= at && !#[trigger] window.holds(at)
                ==> log.version(at) != version,
        decreases window.size(),
    {
        let at = match window.middle() {
            Some(at) => at,
            None => {
                proof {
                    assert forall|at: int| first <= at <= last && log.edge() <= at implies #[trigger] log.version(at) != version by {
                        assert(!window.holds(at));
                    }
                }
                return None;
            }
        };
        let ghost before = window;
        match log.read(at) {
            None => {
                window = match window.above(at) { Some(rest) => rest, None => return None };
                proof {
                    assert forall|other: int| first <= other <= last && log.edge() <= other && !#[trigger] window.holds(other)
                        implies log.version(other) != version by { assert(!before.holds(other) || other <= at); }
                }
            }
            Some(found) => {
                if found == version { return Some(at); }
                if found < version {
                    window = match window.above(at) { Some(rest) => rest, None => return None };
                } else {
                    window = window.below(at);
                }
                proof {
                    assert forall|other: int| first <= other <= last && log.edge() <= other && !#[trigger] window.holds(other)
                        implies log.version(other) != version by {
                        if before.holds(other) && other != at {
                            if found < version { assert(other < at); } else { assert(at < other); }
                        }
                    }
                }
            }
        }
    }
}

}
