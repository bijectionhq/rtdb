//! The publication of a birth against the timer that ends an unpublished one, over every order of their steps.
//!
//! The model is one head with a version, a mark and a name. Each write of the head compares the version, as the head register
//! does. Two attempts and the timer run the shipped steps, and any of them can stop after any step. Another writer, such as a
//! wake, a suspension or a due, can move the head at any time and keeps the mark (`standing_step`).

use crate::{bind_run::*, contract::Next};
use vstd::prelude::*;

verus! {

pub enum Slot { Unpublished, Published, Ended }

pub struct World {
    pub version: u64,
    pub slot: Slot,
    /// The name leads to the database.
    pub named: bool,
}

/// Somebody who publishes the birth.
pub enum Caller {
    Waits { act: Act<u64, ()>, run: BindRun },
    /// Its process ended. Nobody was told anything.
    Stopped,
    Told { born: bool },
}

pub enum Timer {
    Idle,
    /// It read that the name does not lead to the database.
    Unnamed,
    /// The name leads to the database, so it publishes the birth that a stopped attempt left.
    Publishes(Caller),
    /// It read an unpublished head at `version` and sends the End over that one.
    Ends { version: u64 },
    Over,
}

#[derive(Clone, Copy)]
pub enum Who { First, Second, Timer, Edit, StopFirst, StopSecond, StopTimer, Restore }

pub struct Outcome {
    pub world: World,
    pub first: Caller,
    pub second: Caller,
    /// The restore replaced the head of the parent. The first caller bears the fork that keeps the replaced history.
    pub restored: bool,
}

impl Caller {
    pub open spec fn born(self) -> bool { self matches Caller::Told { born } && born }
}

pub open spec fn fits(stage: Stage, act: Act<u64, ()>) -> bool {
    match (stage, act) {
        (Stage::Binding, Act::Bind) => true,
        (Stage::Looking, Act::Look) => true,
        (Stage::Publishing, Act::Publish(_)) => true,
        (Stage::GivingBack, Act::GiveBack(_)) => true,
        _ => false,
    }
}

/// A head that was read unpublished at `version` still is, unless it moved.
pub open spec fn read_unpublished(version: u64, world: World) -> bool {
    version <= world.version && (version == world.version ==> world.slot is Unpublished)
}

pub open spec fn sound(caller: Caller, world: World) -> bool {
    match caller {
        Caller::Waits { act, run } => fits(run.stage, act)
            && (act matches Act::Publish(version) ==> read_unpublished(version, world)),
        Caller::Stopped => true,
        Caller::Told { born } => born ==> world.slot is Published,
    }
}

pub open spec fn timer_sound(timer: Timer, world: World) -> bool {
    match timer {
        Timer::Publishes(caller) => sound(caller, world),
        Timer::Ends { version } => read_unpublished(version, world),
        _ => true,
    }
}

/// One step leads from `before` to `after`. A published or an ended head stays so, and a changed one has another version.
pub open spec fn follows(before: World, after: World) -> bool {
    &&& before.version <= after.version <= before.version + 1
    &&& before.version == after.version ==> before.slot == after.slot
    &&& before.slot is Published ==> after.slot is Published
    &&& before.slot is Ended ==> after.slot is Ended
}

/// The compare of the head register.
fn compare(world: &World, version: u64) -> (out: bool)
    ensures out == (world.version == version),
{
    world.version == version
}

/// Carries out one act of a publication on the head.
fn carry_out(world: &mut World, act: Act<u64, ()>) -> (told: Told<u64, (), ()>)
    requires
        old(world).version < u64::MAX,
        act matches Act::Publish(version) ==> read_unpublished(version, *old(world)),
    ensures
        follows(*old(world), *final(world)),
        match act {
            Act::Bind => told is Bound,
            Act::Look => final(world).version == old(world).version && match old(world).slot {
                Slot::Published => told == Told::<u64, (), ()>::Found(Found::Published),
                Slot::Unpublished => told == Told::<u64, (), ()>::Found(Found::Unpublished(old(world).version)),
                Slot::Ended => told == Told::<u64, (), ()>::Found(Found::Over(())),
            },
            Act::Publish(_) => told is Moved || (told is Published && final(world).slot is Published),
            Act::GiveBack(_) => told is GivenBack,
        },
{
    match act {
        Act::Bind => {
            world.named = true;
            Told::Bound
        }
        Act::Look => match world.slot {
            Slot::Published => Told::Found(Found::Published),
            Slot::Unpublished => Told::Found(Found::Unpublished(world.version)),
            Slot::Ended => Told::Found(Found::Over(())),
        },
        Act::Publish(version) => {
            if !compare(world, version) { return Told::Moved; }
            world.slot = Slot::Published;
            world.version = world.version + 1;
            Told::Published
        }
        Act::GiveBack(_) => {
            world.named = false;
            Told::GivenBack
        }
    }
}

fn heard(turn: Turn<u64, (), ()>) -> (out: Caller)
    ensures match turn {
        Next::Ask(act, run) => out == (Caller::Waits { act, run }),
        Next::Done(end) => out == (Caller::Told { born: end is Ok }),
    },
{
    match turn {
        Next::Ask(act, run) => Caller::Waits { act, run },
        Next::Done(Ok(())) => Caller::Told { born: true },
        Next::Done(Err(_)) => Caller::Told { born: false },
    }
}

/// One act of a caller, and the shipped step that hears its answer.
fn goes_on(world: &mut World, caller: Caller) -> (out: Caller)
    requires
        old(world).version < u64::MAX,
        sound(caller, *old(world)),
    ensures
        follows(*old(world), *final(world)),
        sound(out, *final(world)),
{
    match caller {
        Caller::Waits { act, run } => {
            let told = carry_out(world, act);
            heard(run.on(told))
        }
        other => other,
    }
}

/// One step of the timer: it reads the name, then the head, and then it publishes the birth or ends the database.
fn fires(world: &mut World, timer: Timer) -> (out: Timer)
    requires
        old(world).version < u64::MAX,
        timer_sound(timer, *old(world)),
    ensures
        follows(*old(world), *final(world)),
        timer_sound(out, *final(world)),
{
    match timer {
        Timer::Idle => if world.named { Timer::Publishes(heard(begin(true))) } else { Timer::Unnamed },
        Timer::Unnamed => match world.slot {
            Slot::Unpublished => Timer::Ends { version: world.version },
            _ => Timer::Over,
        },
        Timer::Publishes(caller) => Timer::Publishes(goes_on(world, caller)),
        Timer::Ends { version } => {
            if compare(world, version) {
                world.slot = Slot::Ended;
                world.version = world.version + 1;
            }
            Timer::Over
        }
        Timer::Over => Timer::Over,
    }
}

/// A restore goes on only after its kept fork was born.
fn may_restore(kept: &Caller) -> (out: bool)
    ensures out ==> kept.born(),
{
    match kept {
        Caller::Told { born } => *born,
        _ => false,
    }
}

/// **Whoever was told "born" has a database that this timer never ends.** That holds for every order of the timer, two attempts
/// and other writers of the head, with a stop after each step, and so at every moment of it. A restore replaces the head of the
/// parent only while the fork that keeps its history stands.
fn whoever_is_told_born_has_a_database(orders: &Vec<Who>) -> (out: Outcome)
    requires orders@.len() < u64::MAX - 1,
    ensures
        out.first.born() || out.second.born() || out.restored ==> out.world.slot is Published,
        out.world.slot is Ended ==> !out.first.born() && !out.second.born() && !out.restored,
{
    let mut world = World { version: 1, slot: Slot::Unpublished, named: false };
    let mut first = heard(begin(false));
    let mut second = heard(begin(false));
    let mut timer = Timer::Idle;
    let mut restored = false;
    let mut at: usize = 0;
    while at < orders.len()
        invariant
            at <= orders@.len(),
            orders@.len() < u64::MAX - 1,
            world.version <= at + 1,
            sound(first, world),
            sound(second, world),
            timer_sound(timer, world),
            restored ==> world.slot is Published,
        decreases orders@.len() - at,
    {
        match orders[at] {
            Who::First => { first = goes_on(&mut world, first); }
            Who::Second => { second = goes_on(&mut world, second); }
            Who::Timer => { timer = fires(&mut world, timer); }
            Who::Edit => { world.version = world.version + 1; }
            Who::StopFirst => { first = Caller::Stopped; }
            Who::StopSecond => { second = Caller::Stopped; }
            Who::StopTimer => { timer = Timer::Idle; }
            Who::Restore => { if may_restore(&first) { restored = true; } }
        }
        at += 1;
    }
    Outcome { world, first, second, restored }
}

/// **An unknown answer is never taken as "born".** The write that publishes got none. A retry reads the head.
fn a_publication_without_an_answer_is_told_as_such<S, L, F>(again: u8, why: F) -> (out: Turn<S, L, F>)
    ensures out == ends::<S, L, F>(Err(Unborn::Failed(why))),
{
    let run = BindRun { stage: Stage::Publishing, again };
    run.on(Told::Failed(why))
}

/// **The name goes back before the caller hears "not born".** The database ended after its name was bound.
fn an_ended_birth_gives_its_name_back<S, L, F>(again: u8, head: L) -> (out: (Turn<S, L, F>, Turn<S, L, F>))
    ensures
        out.0 == next::<S, L, F>(Act::GiveBack(head), Stage::GivingBack, 0),
        out.1 == ends::<S, L, F>(Err(Unborn::Over)),
{
    let looks = BindRun { stage: Stage::Looking, again };
    let gives = BindRun { stage: Stage::GivingBack, again: 0 };
    (looks.on(Told::Found(Found::Over(head))), gives.on(Told::GivenBack))
}

}
