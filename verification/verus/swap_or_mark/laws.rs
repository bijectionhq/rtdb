//! Erase attempts and disposal passes of one issuer, over every order of their steps. Any of them can stop after any step,
//! because nothing says that it takes another one, and an act without an answer may have landed.
//!
//! The steps are the ones that production takes: [`SendRun`] for an attempt and [`EndRun`] for a pass of the disposal. What each
//! act does to the store is stated here. That a pass calls the intents closed only if each is, is proved over the step that joins the
//! closings ([`one_more_closing_keeps_it`], [`what_is_called_closed_is_closed`]). That each adapter makes the calls that this file names, in their order, is a shell
//! rule: the intent is written and its names are published before it counts as announced, and a pass lists before it closes
//! (shells `shared-reach`, `page-successors`). What one call does to the store is stated. A number stands for one attempt with one
//! intent, so a job that starts again takes a new number. A closed intent is one whose keyrings all refuse its swaps.
//! No attempt can swap for an intent that is closed: the keyring decides that, and it is no part of this model.
//!
//! No relative comes back once a pass that is about to write the mark found none ([`a_swap_that_lands_keeps_it`]). A relative
//! comes to read what an erase stored only where a swap lands in a file of it. A pass begins only once every erase of the issuer
//! is retired or no relative is left. It closes the left swaps before it asks for a reader, and an attempt for a retired erase
//! sends none. That a retired erase stays retired, and that no relative joins once none is left, is proved by the area
//! `erase_relatives`, so `retired` and `alone` never turn back here.

use crate::{closing_step, contract::Next, end_run, end_run::EndRun, send_run, send_run::SendRun};
use vstd::prelude::*;

verus! {

pub type SendTold = send_run::Told<()>;
pub type SendTurn = send_run::Turn<()>;
pub type EndTold = end_run::Told<(), (), ()>;
pub type EndTurn = end_run::Turn<(), (), ()>;

pub ghost struct Shared {
    /// The erases of the issuer are ended.
    pub mark: bool,
    /// The ledger retired the erase that this attempt works for.
    pub retired: spec_fn(nat) -> bool,
    /// No relative is left, and none can join.
    pub alone: bool,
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

pub(crate) open spec fn put<A>(all: spec_fn(nat) -> A, n: nat, one: A) -> spec_fn(nat) -> A {
    |m: nat| if m == n { one } else { all(m) }
}

// What an attempt does.

pub(crate) open spec fn attempt_after(turn: SendTurn) -> Attempt {
    match turn {
        Next::Ask(_, run) => Attempt::Runs(run.stage),
        Next::Done(Ok(_)) => Attempt::Sends,
        Next::Done(Err(_)) => Attempt::Over,
    }
}

pub(crate) open spec fn attempt_does(shared: Shared, n: nat, stage: send_run::Stage) -> Shared {
    if stage is Announcing { Shared { stored: put(shared.stored, n, true), ..shared } } else { shared }
}

/// `told` is a true answer over the store as it stands.
pub(crate) open spec fn attempt_hears(shared: Shared, n: nat, stage: send_run::Stage, told: SendTold) -> bool {
    match (stage, told) {
        (_, send_run::Told::Failed(_)) => true,
        (send_run::Stage::Announcing, send_run::Told::Announced) => true,
        (send_run::Stage::Asking, send_run::Told::Ended(ended)) => ended == (shared.mark || (shared.retired)(n)),
        _ => false,
    }
}

pub(crate) open spec fn attempt_moves(w: World, n: nat, told: SendTold, landed: bool) -> World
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

pub(crate) open spec fn pass_after(turn: EndTurn) -> Pass {
    match turn {
        Next::Ask(_, run) => Pass::Runs { stage: run.stage, found: None },
        Next::Done(Ok((_, marks))) => Pass::Deletes { marks },
        Next::Done(Err(_)) => Pass::Over,
    }
}

pub(crate) open spec fn pass_does(shared: Shared, stage: end_run::Stage<()>) -> Shared {
    if stage is Marking { Shared { mark: true, ..shared } } else { shared }
}

/// The first and the last act list the intents and close them one after another. Each says that all are closed only if each is
/// that it found.
pub(crate) open spec fn pass_hears(
    shared: Shared, stage: end_run::Stage<()>, found: Option<spec_fn(nat) -> bool>, told: EndTold,
) -> bool {
    match (stage, told) {
        (_, end_run::Told::Failed(_)) => true,
        (end_run::Stage::Looking, end_run::Told::Read(read)) => !read ==> !shared.reader,
        (end_run::Stage::Marking, end_run::Told::Marked) => true,
        (end_run::Stage::Listing { .. }, end_run::Told::Listed(_) | end_run::Told::Waits(_)) => true,
        (end_run::Stage::Settling | end_run::Stage::Closing { .. }, end_run::Told::Closed(all)) =>
            all ==> (found matches Some(found) && forall|n: nat| #[trigger] found(n) ==> (shared.closed)(n)),
        _ => false,
    }
}

pub(crate) open spec fn pass_moves(w: World, d: nat, told: EndTold, landed: bool) -> World
    recommends (w.passes)(d) is Runs,
{
    let run = EndRun { stage: (w.passes)(d)->stage };
    World {
        shared: if told is Failed && !landed { w.shared } else { pass_does(w.shared, run.stage) },
        passes: put(w.passes, d, pass_after(run.follows(told))),
        ..w
    }
}

pub(crate) open spec fn intents_listed(w: World, d: nat) -> World {
    World { passes: put(w.passes, d, Pass::Runs { stage: (w.passes)(d)->stage, found: Some(w.shared.stored) }), ..w }
}

pub(crate) open spec fn intent_closed(w: World, n: nat) -> World {
    World { shared: Shared { closed: put(w.shared.closed, n, true), ..w.shared }, ..w }
}

/// What a pass has called closed so far is closed: `refuses` says of a keyring that it takes no swap of the intents any more, and
/// `visited` are the keyrings that the pass closed at.
pub(crate) open spec fn closed_so_far(said: Result<bool, ()>, visited: Set<int>, refuses: spec_fn(int) -> bool) -> bool {
    closing_step::all_closed(said) ==> forall|i: int| #[trigger] visited.contains(i) ==> refuses(i)
}

fn confirmation_requires_every_receipt(required: usize, received: usize, failure: Option<u64>) {
    let ready = closing_step::closure_barrier(required, received, failure);
    assert(closing_step::all_closed(ready) <==> (failure is None && received == required));
    if let Some(first) = failure {
        assert(ready == Err(first));
    }
}

/// **One more closing keeps what is called closed closed.** A pass begins with `Ok(true)` and has visited nothing.
fn one_more_closing_keeps_it(
    so_far: Result<bool, ()>, next: Result<bool, ()>, Ghost(visited): Ghost<Set<int>>, Ghost(ring): Ghost<int>,
    Ghost(refuses): Ghost<spec_fn(int) -> bool>,
) -> (all: Result<bool, ()>)
    requires
        closed_so_far(so_far, visited, refuses),
        closing_step::all_closed(next) ==> refuses(ring),
    ensures
        closed_so_far(Ok(true), Set::empty(), refuses),
        closed_so_far(all, visited.insert(ring), refuses),
{
    closing_step::with(so_far, next)
}

/// **The intents that a pass calls closed are closed.** `parts` are the keyrings that an intent names.
proof fn what_is_called_closed_is_closed(
    all: Result<bool, ()>, visited: Set<int>, refuses: spec_fn(int) -> bool, parts: spec_fn(nat) -> Set<int>,
    found: spec_fn(nat) -> bool, closed: spec_fn(nat) -> bool,
)
    requires
        closed_so_far(all, visited, refuses),
        // The pass closes at each keyring that an intent names, through at least the time until which the intent may be sent.
        forall|n: nat, i: int| found(n) && #[trigger] parts(n).contains(i) ==> visited.contains(i),
        forall|n: nat| (forall|i: int| #[trigger] parts(n).contains(i) ==> refuses(i)) ==> #[trigger] closed(n),
    ensures all == Ok::<bool, ()>(true) ==> forall|n: nat| #[trigger] found(n) ==> closed(n),
{
    if all == Ok::<bool, ()>(true) {
        assert(closing_step::all_closed(all));
        assert forall|n: nat| #[trigger] found(n) implies closed(n) by {
            assert forall|i: int| #[trigger] parts(n).contains(i) implies refuses(i) by {
                assert(visited.contains(i));
            }
        }
    }
}

// What holds after every step.

pub(crate) open spec fn attempt_stands(shared: Shared, n: nat, attempt: Attempt) -> bool {
    match attempt {
        Attempt::Idle => !(shared.stored)(n),
        Attempt::Runs(send_run::Stage::Asking) | Attempt::Sends => (shared.stored)(n),
        _ => true,
    }
}

/// Every attempt that may still send has its intent among `these`.
pub(crate) open spec fn senders_in(attempts: spec_fn(nat) -> Attempt, these: spec_fn(nat) -> bool) -> bool {
    forall|n: nat| (#[trigger] attempts(n)) is Sends ==> these(n)
}

/// No attempt starts to send any more, or no relative is left that it could matter to.
pub(crate) open spec fn over(shared: Shared) -> bool { shared.alone || forall|n: nat| #[trigger] (shared.retired)(n) }

/// No swap can land any more in a file of a relative.
pub(crate) open spec fn quiet(w: World) -> bool { over(w.shared) && (w.shared.alone || senders_in(w.attempts, w.shared.closed)) }

pub(crate) open spec fn pass_stands(w: World, pass: Pass) -> bool {
    match pass {
        Pass::Runs { stage: end_run::Stage::Settling, found } => {
            &&& over(w.shared)
            &&& found matches Some(found) ==> w.shared.alone || senders_in(w.attempts, found)
        },
        Pass::Runs { stage: end_run::Stage::Looking, .. } => quiet(w),
        Pass::Runs { stage: end_run::Stage::Marking, .. } => quiet(w) && !w.shared.reader,
        Pass::Runs { stage: end_run::Stage::Listing { marks }, .. } => marks ==> w.shared.mark,
        Pass::Runs { stage: end_run::Stage::Closing { marks, .. }, found } => marks ==> {
            &&& w.shared.mark
            &&& found matches Some(found) ==> senders_in(w.attempts, found)
        },
        Pass::Deletes { marks } => marks ==> w.shared.mark && senders_in(w.attempts, w.shared.closed),
        _ => true,
    }
}

pub(crate) open spec fn sound(w: World) -> bool {
    &&& w.shared.mark ==> !w.shared.reader && quiet(w)
    &&& w.shared.alone ==> !w.shared.reader
    &&& forall|n: nat| #[trigger] (w.shared.closed)(n) ==> (w.shared.stored)(n)
    &&& forall|n: nat| attempt_stands(w.shared, n, #[trigger] (w.attempts)(n))
    &&& forall|d: nat| pass_stands(w, #[trigger] (w.passes)(d))
}

pub(crate) open spec fn begins(w: World) -> bool {
    &&& !w.shared.mark
    &&& w.shared.alone ==> !w.shared.reader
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

/// A pass begins as production begins it. Where nobody needs the erases, each is retired or no relative is left.
proof fn a_pass_that_begins_keeps_it(w: World, d: nat, needed: bool, turn: EndTurn)
    requires
        sound(w),
        (w.passes)(d) is Idle,
        !needed ==> over(w.shared),
        turn == end_run::first::<(), (), ()>(needed),
    ensures sound(World { passes: put(w.passes, d, pass_after(turn)), ..w }),
{
    let next = World { passes: put(w.passes, d, pass_after(turn)), ..w };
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
        next.shared.reader ==> w.shared.reader,
        w.shared.alone ==> next.shared.alone,
        forall|n: nat| (w.shared.retired)(n) ==> #[trigger] (next.shared.retired)(n),
        forall|n: nat| (w.shared.closed)(n) ==> #[trigger] (next.shared.closed)(n),
        forall|n: nat| (#[trigger] (next.attempts)(n)) is Sends ==> (w.attempts)(n) is Sends,
    ensures
        forall|d: nat| pass_stands(next, #[trigger] (next.passes)(d)),
        quiet(w) ==> quiet(next),
{
    if over(w.shared) && !w.shared.alone {
        assert forall|n: nat| #[trigger] (next.shared.retired)(n) by {
            assert((w.shared.retired)(n));
        }
    }
    if quiet(w) && !w.shared.alone {
        assert forall|n: nat| (#[trigger] (next.attempts)(n)) is Sends implies (next.shared.closed)(n) by {
            assert((w.attempts)(n) is Sends);
            assert((w.shared.closed)(n));
        }
    }
    assert forall|d: nat| pass_stands(next, #[trigger] (next.passes)(d)) by {
        assert(pass_stands(w, (w.passes)(d)));
        match (w.passes)(d) {
            Pass::Runs { stage: end_run::Stage::Settling, found: Some(found) } => {
                if !w.shared.alone {
                    assert forall|n: nat| (#[trigger] (next.attempts)(n)) is Sends implies found(n) by {
                        assert((w.attempts)(n) is Sends);
                    }
                }
            }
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
        attempt_hears(w.shared, n, (w.attempts)(n)->Runs_0, told),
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
        // It asked over its stored intent, and there was no mark and its erase was not retired. So no pass that marks has closed or
        // listed the intents yet, unless no relative is left.
        assert(!w.shared.mark);
        assert(!(w.shared.retired)(n));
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
    let (stage, found) = ((w.passes)(d)->stage, (w.passes)(d)->found);
    if stage is Settling && told == end_run::Told::<(), (), ()>::Closed(true) && !w.shared.alone {
        assert forall|n: nat| (#[trigger] (w.attempts)(n)) is Sends implies (w.shared.closed)(n) by {
            assert(found->0(n));
        }
        assert(quiet(w));
    }
    assert forall|n: nat| attempt_stands(next.shared, n, #[trigger] (next.attempts)(n)) by {
        assert(attempt_stands(w.shared, n, (w.attempts)(n)));
    }
    assert forall|e: nat| pass_stands(next, #[trigger] (next.passes)(e)) by {
        assert(pass_stands(w, (w.passes)(e)));
    }
}

/// The first and the last act list the intents that stand now. No attempt can begin to send any more, under the mark or once
/// every erase is retired.
proof fn a_listing_of_the_intents_keeps_it(w: World, d: nat)
    requires
        sound(w),
        (w.passes)(d) matches Pass::Runs { stage, found: None } && (stage is Settling || stage is Closing),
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
        (w.passes)(d) matches Pass::Runs { stage, found: Some(listed) } && (stage is Settling || stage is Closing) && listed == found,
        forall|n: nat| #[trigger] found(n) ==> (w.shared.closed)(n),
    ensures
        pass_hears(w.shared, (w.passes)(d)->stage, (w.passes)(d)->found, end_run::Told::Closed(true)),
        (w.passes)(d)->stage is Closing ==> (pass_moves(w, d, end_run::Told::Closed(true), true).passes)(d) is Deletes,
        (w.passes)(d)->stage is Settling ==> (pass_moves(w, d, end_run::Told::Closed(true), true).passes)(d)
            == (Pass::Runs { stage: end_run::Stage::Looking, found: None }),
{
}

/// **No relative comes back behind a pass that is about to write the mark, or behind the mark.** A swap that lands is the only way
/// in which one comes to read what an erase stored. While such a swap can land no pass has got that far.
proof fn a_swap_that_lands_keeps_it(w: World, n: nat)
    requires
        sound(w),
        !w.shared.alone,
        (w.attempts)(n) is Sends,
        !(w.shared.closed)(n),
    ensures sound(World { shared: Shared { reader: true, ..w.shared }, ..w }),
{
    let next = World { shared: Shared { reader: true, ..w.shared }, ..w };
    assert(!quiet(w));
    assert forall|m: nat| attempt_stands(next.shared, m, #[trigger] (next.attempts)(m)) by {
        assert(attempt_stands(w.shared, m, (w.attempts)(m)));
    }
    assert forall|d: nat| pass_stands(next, #[trigger] (next.passes)(d)) by {
        assert(pass_stands(w, (w.passes)(d)));
    }
}

/// The ledger retires an erase.
proof fn an_erase_that_retires_keeps_it(w: World, n: nat)
    requires sound(w),
    ensures sound(World { shared: Shared { retired: put(w.shared.retired, n, true), ..w.shared }, ..w }),
{
    let next = World { shared: Shared { retired: put(w.shared.retired, n, true), ..w.shared }, ..w };
    assert forall|m: nat| attempt_stands(next.shared, m, #[trigger] (next.attempts)(m)) by {
        assert(attempt_stands(w.shared, m, (w.attempts)(m)));
    }
    no_new_sender(w, next);
}

/// A relative stops reading. `last`: it was the last one, and none can join.
proof fn a_reader_that_leaves_keeps_it(w: World, last: bool)
    requires sound(w),
    ensures sound(World { shared: Shared { reader: false, alone: w.shared.alone || last, ..w.shared }, ..w }),
{
    let next = World { shared: Shared { reader: false, alone: w.shared.alone || last, ..w.shared }, ..w };
    assert forall|n: nat| attempt_stands(next.shared, n, #[trigger] (next.attempts)(n)) by {
        assert(attempt_stands(w.shared, n, (w.attempts)(n)));
    }
    no_new_sender(w, next);
}

/// **While a relative reads the files, a new attempt can swap them, for an erase that is not retired.** A disposal may have closed
/// the ones before it, and it never says that the erases ended.
proof fn a_reader_keeps_the_swap_possible(w: World, n: nat)
    requires
        sound(w),
        w.shared.reader,
        !(w.shared.retired)(n),
        (w.attempts)(n) is Idle,
    ensures ({
        let begun = World { attempts: put(w.attempts, n, attempt_after(send_run::first::<()>())), ..w };
        let announced = attempt_moves(begun, n, send_run::Told::Announced, true);
        let sends = attempt_moves(announced, n, send_run::Told::Ended(false), true);
        &&& attempt_hears(begun.shared, n, (begun.attempts)(n)->Runs_0, send_run::Told::Announced)
        &&& forall|ended: bool| #[trigger] attempt_hears(announced.shared, n, (announced.attempts)(n)->Runs_0, send_run::Told::Ended(ended))
            ==> !ended
        &&& (sends.attempts)(n) is Sends
        &&& !(sends.shared.closed)(n)
    }),
{
    assert(attempt_stands(w.shared, n, (w.attempts)(n)));
}

}
