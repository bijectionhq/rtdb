//! Erase attempts and disposal passes of one issuer, over every order of their steps. Any of them can stop after any step,
//! because nothing says that it takes another one, and an act without an answer may have landed.
//!
//! The steps are the ones that production takes: [`SendRun`] for an attempt and [`EndRun`] for a pass of the disposal. What each
//! act does to the store is stated here, and that the adapters do that is read. A number stands for one attempt with one
//! intent, so a job that starts again takes a new number. A closed intent is one whose keyrings all refuse its swaps.
//! No attempt can swap for an intent that is closed: the keyring decides that, and it is no part of this model.
//!
//! That no relative comes back once none was found is a premise, `reader` never rises again. It is read for a child: the disposal
//! closes the database to children before it asks. It does not hold for a fork that stands beside a declared loss. A swap of an
//! attempt that was left over can land in a file of such a fork after the first look and before the mark. No file is lost,
//! because the disposal asks for the readers of each patch again after the mark and keeps the patch. But the mark then stands
//! while that fork reads, and a later write to this ledger for a new fork of it is refused.

use crate::{contract::Next, end_run, end_run::EndRun, send_run, send_run::SendRun};
use vstd::prelude::*;

verus! {

pub type SendTold = send_run::Told<()>;
pub type SendTurn = send_run::Turn<()>;
pub type EndTold = end_run::Told<(), (), ()>;
pub type EndTurn = end_run::Turn<(), (), ()>;

pub ghost struct Shared {
    /// The erases of the issuer are ended.
    pub mark: bool,
    /// A relative still reads files that an erase of the issuer has to change.
    pub reader: bool,
    pub stored: spec_fn(nat) -> bool,
    pub closed: spec_fn(nat) -> bool,
}

/// One attempt of an erase job.
pub ghost enum Attempt {
    Idle,
    Runs(send_run::Stage),
    /// It sends its swaps from here on.
    Sends,
    Over,
}

/// One pass of the disposal.
pub ghost enum Pass {
    Idle,
    /// `found`: the intents that the last act listed, once it did.
    Runs { stage: end_run::Stage<()>, found: Option<spec_fn(nat) -> bool> },
    /// It deletes from here on. `marks`: it wrote the mark, and so it deletes the evidence of the erases too.
    Deletes { marks: bool },
    Over,
}

pub ghost struct World {
    pub shared: Shared,
    pub attempts: spec_fn(nat) -> Attempt,
    pub passes: spec_fn(nat) -> Pass,
}

pub open spec fn put<A>(all: spec_fn(nat) -> A, n: nat, one: A) -> spec_fn(nat) -> A {
    |m: nat| if m == n { one } else { all(m) }
}

// What an attempt does.

pub open spec fn attempt_after(turn: SendTurn) -> Attempt {
    match turn {
        Next::Ask(_, run) => Attempt::Runs(run.stage),
        Next::Done(Ok(_)) => Attempt::Sends,
        Next::Done(Err(_)) => Attempt::Over,
    }
}

pub open spec fn attempt_does(shared: Shared, n: nat, stage: send_run::Stage) -> Shared {
    if stage is Announcing { Shared { stored: put(shared.stored, n, true), ..shared } } else { shared }
}

/// `told` is a true answer over the store as it stands.
pub open spec fn attempt_hears(shared: Shared, stage: send_run::Stage, told: SendTold) -> bool {
    match (stage, told) {
        (_, send_run::Told::Failed(_)) => true,
        (send_run::Stage::Announcing, send_run::Told::Announced) => true,
        (send_run::Stage::Asking, send_run::Told::Ended(ended)) => ended == shared.mark,
        _ => false,
    }
}

pub open spec fn attempt_moves(w: World, n: nat, told: SendTold, landed: bool) -> World
    recommends (w.attempts)(n) is Runs,
{
    let stage = (w.attempts)(n)->Runs_0;
    World {
        shared: if told is Failed && !landed { w.shared } else { attempt_does(w.shared, n, stage) },
        attempts: put(w.attempts, n, attempt_after(SendRun { stage }.follows(told))),
        ..w
    }
}

// What a pass of the disposal does.

pub open spec fn pass_after(turn: EndTurn, marks: bool) -> Pass {
    match turn {
        Next::Ask(_, run) => Pass::Runs { stage: run.stage, found: None },
        Next::Done(Ok(_)) => Pass::Deletes { marks },
        Next::Done(Err(_)) => Pass::Over,
    }
}

pub open spec fn pass_does(shared: Shared, stage: end_run::Stage<()>) -> Shared {
    if stage is Marking { Shared { mark: true, ..shared } } else { shared }
}

/// The last act lists the intents and closes them one after another. It says that all are closed only if each is that it found.
pub open spec fn pass_hears(
    shared: Shared, stage: end_run::Stage<()>, found: Option<spec_fn(nat) -> bool>, told: EndTold,
) -> bool {
    match (stage, told) {
        (_, end_run::Told::Failed(_)) => true,
        (end_run::Stage::Marking, end_run::Told::Marked) => true,
        (end_run::Stage::Listing { .. }, end_run::Told::Listed(_) | end_run::Told::Waits(_)) => true,
        (end_run::Stage::Closing { .. }, end_run::Told::Closed(all)) =>
            all ==> (found matches Some(found) && forall|n: nat| #[trigger] found(n) ==> (shared.closed)(n)),
        _ => false,
    }
}

pub open spec fn pass_moves(w: World, d: nat, told: EndTold, landed: bool) -> World
    recommends (w.passes)(d) is Runs,
{
    let run = EndRun { stage: (w.passes)(d)->stage };
    World {
        shared: if told is Failed && !landed { w.shared } else { pass_does(w.shared, run.stage) },
        passes: put(w.passes, d, pass_after(run.follows(told), run.marks())),
        ..w
    }
}

pub open spec fn intents_listed(w: World, d: nat) -> World {
    World { passes: put(w.passes, d, Pass::Runs { stage: (w.passes)(d)->stage, found: Some(w.shared.stored) }), ..w }
}

pub open spec fn intent_closed(w: World, n: nat) -> World {
    World { shared: Shared { closed: put(w.shared.closed, n, true), ..w.shared }, ..w }
}

// What holds after every step.

pub open spec fn attempt_stands(shared: Shared, n: nat, attempt: Attempt) -> bool {
    match attempt {
        Attempt::Idle => !(shared.stored)(n),
        Attempt::Runs(send_run::Stage::Asking) | Attempt::Sends => (shared.stored)(n),
        _ => true,
    }
}

/// Every attempt that may still send has its intent among `these`.
pub open spec fn senders_in(attempts: spec_fn(nat) -> Attempt, these: spec_fn(nat) -> bool) -> bool {
    forall|n: nat| (#[trigger] attempts(n)) is Sends ==> these(n)
}

pub open spec fn pass_stands(w: World, pass: Pass) -> bool {
    match pass {
        Pass::Runs { stage: end_run::Stage::Marking, .. } => !w.shared.reader,
        Pass::Runs { stage: end_run::Stage::Listing { marks }, .. } => marks ==> w.shared.mark,
        Pass::Runs { stage: end_run::Stage::Closing { marks, .. }, found } => marks ==> {
            &&& w.shared.mark
            &&& found matches Some(found) ==> senders_in(w.attempts, found)
        },
        Pass::Deletes { marks } => marks ==> w.shared.mark && senders_in(w.attempts, w.shared.closed),
        _ => true,
    }
}

pub open spec fn sound(w: World) -> bool {
    &&& w.shared.mark ==> !w.shared.reader
    &&& forall|n: nat| #[trigger] (w.shared.closed)(n) ==> (w.shared.stored)(n)
    &&& forall|n: nat| attempt_stands(w.shared, n, #[trigger] (w.attempts)(n))
    &&& forall|d: nat| pass_stands(w, #[trigger] (w.passes)(d))
}

pub open spec fn begins(w: World) -> bool {
    &&& !w.shared.mark
    &&& forall|n: nat| !(#[trigger] (w.shared.stored)(n))
    &&& forall|n: nat| !(#[trigger] (w.shared.closed)(n))
    &&& forall|n: nat| (#[trigger] (w.attempts)(n)) is Idle
    &&& forall|d: nat| (#[trigger] (w.passes)(d)) is Idle
}

proof fn a_new_issuer_is_sound(w: World)
    requires begins(w),
    ensures sound(w),
{
}

/// **At most one of the two goes on.** Once a pass wrote the mark and closed what it found, no attempt has a swap left that
/// can land. That stays so, because every step keeps the world sound.
proof fn no_swap_lands_after_the_disposal(w: World, n: nat, d: nat)
    requires
        sound(w),
        (w.passes)(d) == (Pass::Deletes { marks: true }),
        (w.attempts)(n) is Sends,
    ensures (w.shared.closed)(n),
{
    assert(pass_stands(w, (w.passes)(d)));
}

/// An attempt begins as production begins it.
proof fn an_attempt_that_begins_keeps_it(w: World, n: nat, turn: SendTurn)
    requires
        sound(w),
        (w.attempts)(n) is Idle,
        turn == send_run::first::<()>(),
    ensures sound(World { attempts: put(w.attempts, n, attempt_after(turn)), ..w }),
{
    let next = World { attempts: put(w.attempts, n, attempt_after(turn)), ..w };
    assert forall|m: nat| attempt_stands(next.shared, m, #[trigger] (next.attempts)(m)) by {
        assert(attempt_stands(w.shared, m, (w.attempts)(m)));
    }
    no_new_sender(w, next);
}

/// A pass begins as production begins it. It finds no reader before it may write the mark.
proof fn a_pass_that_begins_keeps_it(w: World, d: nat, needed: bool, turn: EndTurn)
    requires
        sound(w),
        (w.passes)(d) is Idle,
        !needed ==> !w.shared.reader,
        turn == end_run::first::<(), (), ()>(needed),
    ensures sound(World { passes: put(w.passes, d, pass_after(turn, !needed)), ..w }),
{
    let next = World { passes: put(w.passes, d, pass_after(turn, !needed)), ..w };
    assert forall|e: nat| pass_stands(next, #[trigger] (next.passes)(e)) by {
        assert(pass_stands(w, (w.passes)(e)));
    }
}

/// Where no attempt begins to send, and no intent or closed swap goes, every pass stands as before.
proof fn no_new_sender(w: World, next: World)
    requires
        sound(w),
        next.passes == w.passes,
        next.shared.mark == w.shared.mark,
        next.shared.reader == w.shared.reader,
        forall|n: nat| (w.shared.closed)(n) ==> #[trigger] (next.shared.closed)(n),
        forall|n: nat| (#[trigger] (next.attempts)(n)) is Sends ==> (w.attempts)(n) is Sends,
    ensures forall|d: nat| pass_stands(next, #[trigger] (next.passes)(d)),
{
    assert forall|d: nat| pass_stands(next, #[trigger] (next.passes)(d)) by {
        assert(pass_stands(w, (w.passes)(d)));
        match (w.passes)(d) {
            Pass::Runs { stage: end_run::Stage::Closing { marks: true, .. }, found: Some(found) } => {
                assert forall|n: nat| (#[trigger] (next.attempts)(n)) is Sends implies found(n) by {
                    assert((w.attempts)(n) is Sends);
                }
            }
            Pass::Deletes { marks: true } => {
                assert forall|n: nat| (#[trigger] (next.attempts)(n)) is Sends implies (next.shared.closed)(n) by {
                    assert((w.attempts)(n) is Sends);
                    assert((w.shared.closed)(n));
                }
            }
            _ => {}
        }
    }
}

/// **An attempt that takes a step leaves it so**, whatever it hears.
proof fn a_step_of_an_attempt_keeps_it(w: World, n: nat, told: SendTold, landed: bool)
    requires
        sound(w),
        (w.attempts)(n) is Runs,
        attempt_hears(w.shared, (w.attempts)(n)->Runs_0, told),
    ensures sound(attempt_moves(w, n, told, landed)),
{
    let next = attempt_moves(w, n, told, landed);
    assert(attempt_stands(w.shared, n, (w.attempts)(n)));
    assert forall|m: nat| attempt_stands(next.shared, m, #[trigger] (next.attempts)(m)) by {
        assert(attempt_stands(w.shared, m, (w.attempts)(m)));
    }
    assert forall|m: nat| #[trigger] (next.shared.closed)(m) implies (next.shared.stored)(m) by {
        assert((w.shared.closed)(m));
    }
    if (next.attempts)(n) is Sends {
        // It asked over its stored intent, and there was no mark. So no pass that marks has listed the intents yet.
        assert(!w.shared.mark);
        assert forall|d: nat| pass_stands(next, #[trigger] (next.passes)(d)) by {
            assert(pass_stands(w, (w.passes)(d)));
        }
    } else {
        no_new_sender(w, next);
    }
}

/// **A pass of the disposal that takes a step leaves it so**, whatever it hears.
proof fn a_step_of_a_pass_keeps_it(w: World, d: nat, told: EndTold, landed: bool)
    requires
        sound(w),
        (w.passes)(d) is Runs,
        pass_hears(w.shared, (w.passes)(d)->stage, (w.passes)(d)->found, told),
    ensures sound(pass_moves(w, d, told, landed)),
{
    let next = pass_moves(w, d, told, landed);
    assert(pass_stands(w, (w.passes)(d)));
    assert forall|n: nat| attempt_stands(next.shared, n, #[trigger] (next.attempts)(n)) by {
        assert(attempt_stands(w.shared, n, (w.attempts)(n)));
    }
    assert forall|e: nat| pass_stands(next, #[trigger] (next.passes)(e)) by {
        assert(pass_stands(w, (w.passes)(e)));
    }
}

/// The last act lists the intents that stand now. Under the mark no attempt can begin to send any more.
proof fn a_listing_of_the_intents_keeps_it(w: World, d: nat)
    requires
        sound(w),
        (w.passes)(d) matches Pass::Runs { stage: end_run::Stage::Closing { .. }, found: None },
    ensures sound(intents_listed(w, d)),
{
    let next = intents_listed(w, d);
    assert(pass_stands(w, (w.passes)(d)));
    assert(senders_in(w.attempts, w.shared.stored)) by {
        assert forall|n: nat| (#[trigger] (w.attempts)(n)) is Sends implies (w.shared.stored)(n) by {
            assert(attempt_stands(w.shared, n, (w.attempts)(n)));
        }
    }
    assert forall|e: nat| pass_stands(next, #[trigger] (next.passes)(e)) by {
        assert(pass_stands(w, (w.passes)(e)));
    }
}

/// **An attempt that died holds nobody.** Its intent is closed without it: this asks only that the intent stands.
proof fn a_closed_intent_keeps_it(w: World, n: nat)
    requires
        sound(w),
        (w.shared.stored)(n),
    ensures
        sound(intent_closed(w, n)),
        (intent_closed(w, n).shared.closed)(n),
        intent_closed(w, n).attempts == w.attempts,
{
    let next = intent_closed(w, n);
    assert forall|m: nat| attempt_stands(next.shared, m, #[trigger] (next.attempts)(m)) by {
        assert(attempt_stands(w.shared, m, (w.attempts)(m)));
    }
    assert forall|m: nat| #[trigger] (next.shared.closed)(m) implies (next.shared.stored)(m) by {
        assert(m == n || (w.shared.closed)(m));
    }
    no_new_sender(w, next);
}

/// Then the pass goes on, whatever became of the attempts.
proof fn a_pass_ends_without_the_attempts(w: World, d: nat, found: spec_fn(nat) -> bool)
    requires
        (w.passes)(d) matches Pass::Runs { stage: end_run::Stage::Closing { .. }, found: Some(listed) } && listed == found,
        forall|n: nat| #[trigger] found(n) ==> (w.shared.closed)(n),
    ensures
        pass_hears(w.shared, (w.passes)(d)->stage, (w.passes)(d)->found, end_run::Told::Closed(true)),
        (pass_moves(w, d, end_run::Told::Closed(true), true).passes)(d) is Deletes,
{
}

/// The last relative ends.
proof fn a_reader_that_leaves_keeps_it(w: World)
    requires sound(w),
    ensures sound(World { shared: Shared { reader: false, ..w.shared }, ..w }),
{
    let next = World { shared: Shared { reader: false, ..w.shared }, ..w };
    assert forall|n: nat| attempt_stands(next.shared, n, #[trigger] (next.attempts)(n)) by {
        assert(attempt_stands(w.shared, n, (w.attempts)(n)));
    }
    assert forall|d: nat| pass_stands(next, #[trigger] (next.passes)(d)) by {
        assert(pass_stands(w, (w.passes)(d)));
    }
}

/// **While a relative reads the files, a new attempt can swap them.** A disposal may have closed the ones before it, and it
/// never says that the erases ended.
proof fn a_reader_keeps_the_swap_possible(w: World, n: nat)
    requires
        sound(w),
        w.shared.reader,
        (w.attempts)(n) is Idle,
    ensures ({
        let begun = World { attempts: put(w.attempts, n, attempt_after(send_run::first::<()>())), ..w };
        let announced = attempt_moves(begun, n, send_run::Told::Announced, true);
        let sends = attempt_moves(announced, n, send_run::Told::Ended(false), true);
        &&& attempt_hears(begun.shared, (begun.attempts)(n)->Runs_0, send_run::Told::Announced)
        &&& forall|ended: bool| #[trigger] attempt_hears(announced.shared, (announced.attempts)(n)->Runs_0, send_run::Told::Ended(ended))
            ==> !ended
        &&& (sends.attempts)(n) is Sends
        &&& !(sends.shared.closed)(n)
    }),
{
    assert(attempt_stands(w.shared, n, (w.attempts)(n)));
}

}
