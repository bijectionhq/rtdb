//! A run that is dropped after an act, and the run that starts again.
//!
//! A flow has a record that outlives a run, and a world that its acts change. The record alone names the next act. A run
//! that is dropped after the act and before the record leaves the changed world behind, and the next run sends the same act
//! again. [`same_end`] says when that shows nowhere, however often it happens. It is the law of
//! `Bijection.Laws.Theory.CrashedFlow`.
//!
//! What a plan has to show is a [`Flow`]: `follows` relates a state after dropped runs to the state without them, and
//! survives each event. The usual way is an act that knows its own result. Two things don't follow: that an act is done once
//! where others use its result up in between, and anything about a request that lands after the run went on.

use vstd::prelude::*;

verus! {

pub trait Flow: Sized {
    /// What a new run starts from.
    type Record;
    type World;
    /// Something that others do.
    type Other;
    type Shown;

    /// The world after the act that the record names.
    spec fn acts(record: Self::Record, world: Self::World) -> Self::World;

    /// The record after the answer to that act, which found `world`.
    spec fn records(record: Self::Record, world: Self::World) -> Self::Record;

    spec fn others(other: Self::Other, world: Self::World) -> Self::World;

    /// What others may do while the flow lasts.
    spec fn allowed(other: Self::Other) -> bool;

    /// What counts of a state. An act that isn't recorded yet must not show.
    spec fn shows(record: Self::Record, world: Self::World) -> Self::Shown;

    /// `now` is a state after dropped runs, where without them it would be `clean`.
    spec fn follows(now: (Self::Record, Self::World), clean: (Self::Record, Self::World)) -> bool;

    proof fn starts(state: (Self::Record, Self::World))
        ensures Self::follows(state, state);

    proof fn after_a_dropped_run(now: (Self::Record, Self::World), clean: (Self::Record, Self::World))
        requires Self::follows(now, clean),
        ensures Self::follows((now.0, Self::acts(now.0, now.1)), clean);

    proof fn after_an_act(now: (Self::Record, Self::World), clean: (Self::Record, Self::World))
        requires Self::follows(now, clean),
        ensures Self::follows(
            (Self::records(now.0, now.1), Self::acts(now.0, now.1)),
            (Self::records(clean.0, clean.1), Self::acts(clean.0, clean.1)),
        );

    proof fn after_others(other: Self::Other, now: (Self::Record, Self::World), clean: (Self::Record, Self::World))
        requires Self::follows(now, clean), Self::allowed(other),
        ensures Self::follows((now.0, Self::others(other, now.1)), (clean.0, Self::others(other, clean.1)));

    proof fn shows_the_same(now: (Self::Record, Self::World), clean: (Self::Record, Self::World))
        requires Self::follows(now, clean),
        ensures Self::shows(now.0, now.1) == Self::shows(clean.0, clean.1);
}

pub ghost enum Event<N> {
    /// The act was carried out, and the run was dropped before the record.
    Dropped,
    Recorded,
    Other(N),
}

pub open spec fn moved<F: Flow>(state: (F::Record, F::World), event: Event<F::Other>) -> (F::Record, F::World) {
    match event {
        Event::Dropped => (state.0, F::acts(state.0, state.1)),
        Event::Recorded => (F::records(state.0, state.1), F::acts(state.0, state.1)),
        Event::Other(other) => (state.0, F::others(other, state.1)),
    }
}

pub open spec fn after<F: Flow>(events: Seq<Event<F::Other>>, state: (F::Record, F::World)) -> (F::Record, F::World)
    decreases events.len(),
{
    if events.len() == 0 { state } else { after::<F>(events.drop_first(), moved::<F>(state, events[0])) }
}

/// The same history without its dropped runs.
pub open spec fn undropped<N>(events: Seq<Event<N>>) -> Seq<Event<N>>
    decreases events.len(),
{
    if events.len() == 0 {
        events
    } else if events[0] is Dropped {
        undropped(events.drop_first())
    } else {
        seq![events[0]] + undropped(events.drop_first())
    }
}

pub open spec fn others_allowed<F: Flow>(events: Seq<Event<F::Other>>) -> bool {
    forall|i: int| 0 <= i < events.len() ==> ((#[trigger] events[i]) matches Event::Other(other) ==> F::allowed(other))
}

proof fn follows_through<F: Flow>(
    events: Seq<Event<F::Other>>, now: (F::Record, F::World), clean: (F::Record, F::World),
)
    requires
        F::follows(now, clean),
        others_allowed::<F>(events),
    ensures
        F::follows(after::<F>(events, now), after::<F>(undropped(events), clean)),
    decreases events.len(),
{
    if events.len() > 0 {
        let rest = events.drop_first();
        assert forall|i: int| 0 <= i < rest.len() implies
            ((#[trigger] rest[i]) matches Event::Other(other) ==> F::allowed(other)) by { assert(rest[i] == events[i + 1]); }
        let next = moved::<F>(now, events[0]);
        if events[0] is Dropped {
            F::after_a_dropped_run(now, clean);
            follows_through::<F>(rest, next, clean);
        } else {
            match events[0] {
                Event::Dropped => {}
                Event::Recorded => F::after_an_act(now, clean),
                Event::Other(other) => F::after_others(other, now, clean),
            }
            follows_through::<F>(rest, next, moved::<F>(clean, events[0]));
            let kept = undropped(events);
            assert(kept[0] == events[0]);
            assert(kept.drop_first() =~= undropped(rest));
        }
    }
}

/// Whatever acts were carried out by runs that were dropped, the runs after them end as if there had been none.
pub proof fn same_end<F: Flow>(events: Seq<Event<F::Other>>, start: (F::Record, F::World))
    requires others_allowed::<F>(events),
    ensures ({
        let (now, clean) = (after::<F>(events, start), after::<F>(undropped(events), start));
        F::shows(now.0, now.1) == F::shows(clean.0, clean.1)
    }),
{
    F::starts(start);
    follows_through::<F>(events, start, start);
    F::shows_the_same(after::<F>(events, start), after::<F>(undropped(events), start));
}

/// A register that takes one change. `stands` when it holds the change, or something that makes it needless.
pub ghost struct Register {
    pub stands: bool,
    pub rest: int,
}

/// The usual way: the act reads first and writes only where its change doesn't stand yet. The record says that the caller
/// was told.
pub ghost struct Change {}

impl Flow for Change {
    type Record = bool;
    type World = Register;
    type Other = spec_fn(Register) -> Register;
    type Shown = Option<bool>;

    open spec fn acts(record: bool, world: Register) -> Register {
        if record || world.stands { world } else { Register { stands: true, ..world } }
    }

    open spec fn records(record: bool, world: Register) -> bool { true }

    open spec fn others(other: spec_fn(Register) -> Register, world: Register) -> Register { other(world) }

    /// Nobody undoes the change.
    open spec fn allowed(other: spec_fn(Register) -> Register) -> bool {
        forall|world: Register| world.stands ==> (#[trigger] other(world)).stands
    }

    open spec fn shows(record: bool, world: Register) -> Option<bool> { if record { Some(world.stands) } else { None } }

    open spec fn follows(now: (bool, Register), clean: (bool, Register)) -> bool {
        now == clean || (now.0 == clean.0 && (now.0 ==> now.1.stands && clean.1.stands))
    }

    proof fn starts(state: (bool, Register)) {}

    proof fn after_a_dropped_run(now: (bool, Register), clean: (bool, Register)) {}

    proof fn after_an_act(now: (bool, Register), clean: (bool, Register)) {}

    proof fn after_others(other: spec_fn(Register) -> Register, now: (bool, Register), clean: (bool, Register)) {}

    proof fn shows_the_same(now: (bool, Register), clean: (bool, Register)) {}
}

/// Once a run was told that its change stands, it does, however many runs before it were dropped.
proof fn a_change_stands_once(events: Seq<Event<spec_fn(Register) -> Register>>, start: Register)
    requires others_allowed::<Change>(events),
    ensures ({
        let (now, clean) = (after::<Change>(events, (false, start)), after::<Change>(undropped(events), (false, start)));
        now.0 == clean.0 && (now.0 ==> now.1.stands == clean.1.stands)
    }),
{
    same_end::<Change>(events, (false, start));
}

}
