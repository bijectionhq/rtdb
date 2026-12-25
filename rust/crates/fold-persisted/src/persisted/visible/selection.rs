//! One valid-time winner in a newest-first history. An erase takes
//! precedence for every valid time once its system cut is reached.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) struct Coordinate {
    pub system: i64,
    pub lower: i64,
    pub upper: i64,
    pub erase: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Coordinate {
    pub(super) open spec fn active(self, valid: i64, system: Option<i64>) -> bool {
        &&& system matches Some(cut) ==> self.system <= cut
        &&& self.erase || self.lower <= valid < self.upper
    }
}

pub(super) open spec fn clear(
    history: Seq<Coordinate>, valid: i64, system: Option<i64>, end: int,
) -> bool {
    forall|i: int| 0 <= i < end ==> !(#[trigger] history[i]).active(valid, system)
}

pub(super) open spec fn wins(
    history: Seq<Coordinate>, valid: i64, system: Option<i64>, i: int,
) -> bool {
    &&& 0 <= i < history.len()
    &&& !history[i].erase
    &&& history[i].active(valid, system)
    &&& clear(history, valid, system, i)
}

pub(super) open spec fn projects<'a, E: 'a, Project: Fn(&'a E) -> Coordinate>(
    events: Seq<E>, project: Project, history: Seq<Coordinate>,
) -> bool {
    &&& events.len() == history.len()
    &&& forall|i: int| 0 <= i < events.len() ==> #[trigger] call_requires(project, (&events[i],))
    &&& forall|i: int, reply: Coordinate| 0 <= i < events.len()
        && #[trigger] call_ensures(project, (&events[i],), reply) ==> reply == history[i]
}

} // verus!

/// A deletion or redaction can win. The reader decides how to present
/// that event. An erase instead bars every older answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|i: int| 0 <= i < events@.len() ==> #[trigger] call_requires(project, (&events@[i],)),
    ensures forall|history: Seq<Coordinate>| #[trigger] projects(events@, project, history) ==> {
        &&& out is Some <==> (exists|i: int| #[trigger] wins(history, valid, system, i))
        &&& forall|i: int| #[trigger] wins(history, valid, system, i) ==> out == Some(&events@[i])
    },
))]
pub(super) fn select<'a, E: 'a, Project: Fn(&'a E) -> Coordinate>(
    events: &'a [E], valid: i64, system: Option<i64>, project: Project,
) -> Option<&'a E> {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= events@.len(),
            forall|k: int| 0 <= k < events@.len() ==> #[trigger] call_requires(project, (&events@[k],)),
            forall|history: Seq<Coordinate>| #[trigger] projects(events@, project, history) ==>
                clear(history, valid, system, i as int),
        decreases events@.len() - i,
    ))]
    while i < events.len() {
        let row = project(&events[i]);
        if let Some(cut) = system {
            if row.system > cut {
                i += 1;
                continue;
            }
        }
        if row.erase { return None; }
        if row.lower <= valid && valid < row.upper {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|history: Seq<Coordinate>| #[trigger] projects(events@, project, history)
                    implies wins(history, valid, system, i as int) by {
                    assert(wins(history, valid, system, i as int));
                }
            };
            return Some(&events[i]);
        }
        i += 1;
    }
    None
}
